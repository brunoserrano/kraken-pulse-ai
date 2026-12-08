import logging
import re
from datetime import datetime
import numpy as np
from openai import AsyncOpenAI
from kraken_pulse_ai.config import settings
from kraken_pulse_ai.db import get_redis, init_pg

logger = logging.getLogger(__name__)
llm_client = AsyncOpenAI(api_key=settings.openai_api_key, base_url=settings.openai_base_url)

ASSET_KEYWORDS = {
    "BTC": [r"\bbitcoin\b", r"\bbtc\b"],
    "ETH": [r"\bethereum\b", r"\beth\b"],
    "SOL": [r"\bsolana\b", r"\bsol\b"],
    "LINK": [r"\bchainlink\b", r"\blink\b"],
    "AVAX": [r"\bavalanche\b", r"\bavax\b"],
    "AAVE": [r"\baave\b"],
}

def extract_assets(text: str) -> list[str]:
    """Extracts asset symbols from the given text based on predefined keywords."""
    lowered = text.lower()
    matched = [
        asset
        for asset, patterns in ASSET_KEYWORDS.items()
        if any(re.search(pat, lowered) for pat in patterns)
    ]
    return matched or ["MARKET"]

async def compute_embedding(text: str) -> list[float]:
    if settings.openai_api_key.startswith("sk-placeholder"):
        rng = np.random.default_rng(abs(hash(text)) % (2**32))
        vec = rng.normal(size=1536)
        return (vec / np.linalg.norm(vec)).tolist()

    resp = await llm_client.embeddings.create(
        model=settings.embedding_model,
        input=text[:4000],
    )
    return resp.data[0].embedding

async def consume_tick_features():
    """Updates real-time asset volatility & price features in Redis hashes."""
    r = get_redis()
    last_id = "$"

    while True:
        streams = await r.xread({"stream:ticks": last_id}, count=100, block=2000)
        for _, messages in streams:
            for msg_id, data in messages:
                last_id = msg_id
                asset = data.get("asset")
                if not asset:
                    continue

                try:
                    last_price = float(data.get("last", 0.0))
                    change_pct = float(data.get("change_pct", 0.0))
                    is_volatile = 1 if abs(change_pct) > 3.0 else 0
                except ValueError:
                    logger.warning(f"Invalid tick data: {data}")
                    continue

                # Update Redis hash for the asset
                await r.hset(
                    f"feature:asset:{asset}",
                    mapping={
                        "last_price": last_price,
                        "change_pct": str(change_pct),
                        "is_volatile": is_volatile,
                        "updated_at": data.get("ts")
                    },
                )

async def consume_news_features():
    """Enriches incoming news articles with entity tags + embeddings and writes to Postgres."""
    r = get_redis()
    pool = await init_pg()
    last_id = "0-0"

    while True:
        streams = await r.xread({"stream:news": last_id}, count=20, block=3000)
        for _, messages in streams:
            for msg_id, data in messages:
                last_id = msg_id
                title = data.get("title", "")
                summary = data.get("summary", "")
                full_text = f"{title}\n{summary}"
                url = data.get("url", "")

                assets = extract_assets(full_text)
                embedding = await compute_embedding(full_text)

                if not full_text.strip():
                    continue

                assets = extract_assets(full_text)
                embedding = await compute_embedding(full_text)

                async with pool.acquire() as conn:
                    await conn.execute(
                        """
                        INSERT INTO news_articles (id, title, summary, url, published_at, mentioned_assets, embedding, created_at)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
                        ON CONFLICT (id) DO NOTHING
                        """,
                        data.get("id"),
                        title,
                        summary,
                        url,
                        datetime.fromisoformat(data.get("published_at")),
                        assets,
                        np.array(embedding, dtype=np.float32),
                    )

                logger.info("Indexed article %s mentioning %s", data["id"], assets)