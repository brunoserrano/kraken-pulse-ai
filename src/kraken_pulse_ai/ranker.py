import math
from datetime import datetime, timezone
import numpy as np
from kraken_pulse_ai.db import get_redis, init_pg
from kraken_pulse_ai.features import compute_embedding

async def get_personalized_feed(
        user_id: str,
        limit: int = 10,
        variant: str = "treatment_personalized",
) -> list[dict]:
    """Fetches a personalized news feed for the given user based on their embeddings and recent news articles."""
    pool = await init_pg()
    r = get_redis()

    async with pool.acquire() as conn:
        user = await conn.fetchrow(
            "SELECT * FROM users WHERE user_id = $1", user_id)
        if not user:
            raise ValueError(f"Unknown user_id: {user_id}")

        held = set(user["held_assets"])
        watchlist = set(user["watchlist_assets"])

        user_vec = user["interest_embedding"]
        if user_vec is None:
            profile_text = (
                f"Crypto trader holding {', '.join(held)} and watching {', '.join(watchlist)}. "
                f"Risk profile: {user['risk_profile']}. "
            )
            user_vec = np.array(await compute_embedding(profile_text), dtype=np.float32)
            await conn.execute(
                "UPDATE users SET interest_embedding = $1 WHERE user_id = $2",
                user_vec, user_id
            )

        candidates = await conn.fetch(
            """
            SELECT
                id, title, summary, url, published_at, mentioned_assets,
                1 - (embedding <=> $1) AS semantic_sim
            FROM articles
            WHERE published_at >= NOW() - INTERVAL '72 hours'
            ORDER BY embedding <=> $1
            LIMIT 50
            """,
            user_vec
        )

    now = datetime.now(timezone.utc)
    scored_articles = []

    for row in candidates:
        age_hours = max(0.0, (now - row["published_at"]).total_seconds() / 3600)
        freshness_score = math.exp(-0.058 * age_hours)

        if variant == "control_recency":
            final_score = freshness_score
            reasons = ["Recency-based scoring"]
        elif variant == "treatment_personalized":
            assets = set(row["mentioned_assets"])
            held_overlap = len(assets & held)
            watch_overlap = len(assets & watchlist)

            volatility_boost = 0.0
            volatile_tickers = []
            for asset in assets:
                feat = await r.hgetall(f"feature:asset:{asset}")
                if feat.get("is_volatile") == "1":
                    volatility_boost += 0.25
                    volatile_tickers.append(f"{asset} ({feat.get('change_pct')}%)")

            affinity_score = min(1.0, 0.5 * held_overlap + 0.25 * watch_overlap)
            semantic_score = max(0.0, float(row["semantic_sim"] or 0.0))

            final_score = (
                0.35 * affinity_score
                + 0.25 * semantic_score
                + 0.25 * freshness_score
                + volatility_boost
            )

            reasons = []
            if held_overlap:
                reasons.append(f"In your portfolio: {', '.join(assets & held)}")
            if watch_overlap:
                reasons.append(f"On your watchlist: {', '.join(assets & watchlist)}")
            if volatile_tickers:
                reasons.append(f"Live volatility alert: {', '.join(volatile_tickers)}")
            if not reasons:
                reasons.append("Fresh news article")
        else:
            raise ValueError(f"Unknown variant: {variant}")

        scored_articles.append(
            {
                "article_id": row["id"],
                "title": row["title"],
                "summary": row["summary"],
                "url": row["url"],
                "mentioned_assets": row["mentioned_assets"],
                "published_at": row["published_at"].isoformat(),
                "score": round(final_score, 4),
                "reasons": reasons,
            }
        )

    scored_articles.sort(key=lambda x: x["score"], reverse=True)
    return scored_articles[:limit]
        