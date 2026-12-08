import time
from openai import AsyncOpenAI
from pydantic import BaseModel, Field
from kraken_pulse_ai.config import settings
from kraken_pulse_ai.db import get_redis

llm_client = AsyncOpenAI(api_key=settings.openai_api_key, base_url=settings.openai_base_url)

class MarketImpactSummary(BaseModel):
    tldr: str = Field(..., description="One concise sentence grounded strictly in the article text.")
    sentiment: str = Field(..., pattern="^(bullish|bearish|neutral)$", description="Overall sentiment of the article.")
    affected_assets: list[str] = Field(..., description="List of affected assets mentioned in the article.")
    confidence: float = Field(..., ge=0.0, le=1.0, description="Confidence score of the summary and sentiment.")

async def summarize_for_user(
        article_id: str,
        title: str,
        summary: str,
        held_assets: list[str],
) -> tuple[MarketImpactSummary, float, bool]:
    r = get_redis()
    cache_key = f"llm:summary:{article_id}:{','.join(sorted(held_assets))}"
    start = time.perf_counter()

    cached = await r.get(cache_key)
    if cached:
        latency_ms = (time.perf_counter() - start) * 1000
        return MarketImpactSummary.model_validate_json(cached), round(latency_ms, 2), True

    if settings.openai_api_key.startswith("sk-placeholder"):
        # Return a dummy summary for testing purposes
        result = MarketImpactSummary(
            tldr=f"{title} - relevant to {', '.join(held_assets) or 'crypto markets'}",
            sentiment="neutral",
            affected_assets=held_assets or ["BTC"],
            confidence=0.85
        )
    else:
        prompt = (
            f"User holds: {', '.join(held_assets) or 'no specific assets'}.\n"
            f"Article Title: {title}\n"
            f"Article Body: {summary}\n\n"
            "Summarize the direct market impact in 1 sentence using ONLY facts stated in the article. "
            "Do not invent price targets or external facts."
        )
        completion = await llm_client.beta.chat.completions.parse(
            model=settings.chat_model,
            messages=[
                {"role": "system", "content": "You are a factual financial news summarizer."},
                {"role": "user", "content": prompt},
            ],
            response_format=MarketImpactSummary,
            temperature=0.0,
        )
        result = completion.choices[0].message.parsed

    await r.setex(cache_key, 3600, result.model_dump_json())
    latency_ms = (time.perf_counter() - start) * 1000
    return result, round(latency_ms, 2), False