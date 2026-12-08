import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from kraken_pulse_ai.db import init_pg
from kraken_pulse_ai.features import consume_news_features, consume_tick_features
from kraken_pulse_ai.ingestion import poll_news_feeds, stream_kraken_ticks
from kraken_pulse_ai.llm_summarizer import summarize_for_user
from kraken_pulse_ai.ranker import get_personalized_feed

logging.basicConfig(level=logging.INFO)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager to initialize background tasks."""
    await init_pg()
    tasks = [
        asyncio.create_task(stream_kraken_ticks()),
        asyncio.create_task(poll_news_feeds()),
        asyncio.create_task(consume_tick_features()),
        asyncio.create_task(consume_news_features())
    ]
    yield
    for task in tasks:
        task.cancel()

app = FastAPI(title="Kraken Pulse AI - Personalized Market Feed", lifespan=lifespan)

class ClickEvent(BaseModel):
    impression_id: int

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/feed/{user_id}")
async def read_feed(
    user_id: str,
    limit: int = Query(5, ge=1, le=20),
    variant: str = Query("treatment_personalized", regex="^(control_recency|treatment_personalized)$"),
    include_ai_summary: bool = True,
):
    try:
        items = await get_personalized_feed(user_id, limit, variant)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))

    pool = await init_pg()
    async with pool.acquire() as conn:
        user = await conn.fetchrow("SELECT held_assets FROM users WHERE user_id = $1", user_id)
        held_assets = list(user["held_assets"] if user else [])

        for idx, item in enumerate(items, start=1):
            imp_id = await conn.fetchval(
                """
                INSERT INTO impressions (user_id, article_id, variant, position)
                VALUES ($1, $2, $3, $4)
                RETURNING id
                """,
                user_id, item["article_id"], variant, idx
            )
            item["impression_id"] = imp_id
            
            if include_ai_summary:
                ai_summary, latency_ms, cached = await summarize_for_user(
                    article_id=item["article_id"],
                    title=item["title"],
                    summary=item["summary"],
                    held_assets=held_assets,
                )
                item["ai_insight"] = ai_summary.dict()
                item["llm_latency_ms"] = latency_ms
                item["cache_hit"] = cached

    return {"user_id": user_id, "variant": variant, "feed": items}

@app.post("/events/click")
async def log_click(event: ClickEvent):
    pool = await init_pg()
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE feed_impressions SET clicked = TRUE WHERE id = $1",
            event.impression_id
        )
    return {"status": "click logged", "impression_id": event.impression_id}