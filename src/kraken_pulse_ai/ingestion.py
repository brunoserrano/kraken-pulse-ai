import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
import feedparser
import httpx
import websockets
from kraken_pulse_ai.db import get_redis

logger = logging.getLogger(__name__)

KRAKEN_WS_V2 = "wss://ws.kraken.com/v2"
TRACKED_PAIRS = ["BTC/USD", "ETH/USD", "SOL/USD", "LINK/USD", "AVAX/USD"]
RSS_FEEDS = [
    "https://cointelegraph.com/rss",
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
]

async def stream_kraken_ticks():
    """Ingests live Level-1 ticker ticks from Kraken WebSocket v2 into Redis Streams."""
    r = get_redis()
    backoff = 1

    while True:
        try:
            async with websockets.connect(KRAKEN_WS_V2, ping_interval=20) as ws:
                subscribe_msg = {
                    "method": "subscribe",
                    "params": {
                        "channel": "ticker",
                        "symbol": TRACKED_PAIRS,
                        "event_trigger": "trades"
                    }
                }
                await ws.send(json.dumps(subscribe_msg))
                logger.info("Subscribed to Kraken WS v2 ticker channel: %s", TRACKED_PAIRS)
                backoff = 1

                async for raw_msg in ws:
                    msg = json.loads(raw_msg)
                    if msg.get("channel") == "ticker" and msg.get("type") in ("snapshot", "update"):
                        for tick in msg.get("data", []):
                            base_asset = tick["symbol"].split("/")[0]
                            tick_data = {
                                "asset": base_asset,
                                "last": str(tick["last"]),
                                "change_pct": str(tick.get("change_pct", 0.0)),
                                "volume": str(tick.get("volume", 0.0)),
                                "ts": datetime.now(timezone.utc).isoformat(),
                            }
                            
                            await r.xadd("stream:ticks", tick_data, maxlen=5000)

        except (websockets.ConnectionClosed, httpx.RequestError) as e:
            logger.error(f"WebSocket connection error: {e}. Retrying in {backoff} seconds...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)  # Exponential backoff up to 30 seconds
        except Exception as e:
            logger.exception(f"Unexpected error: {e}. Retrying in {backoff} seconds...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

async def poll_news_feeds(interval_sec: int = 120):
    """Fetches crypto news RSS feeds and pushes unseen items to stream:news."""
    r = get_redis()
    async with httpx.AsyncClient(timeout=15.0) as client:
        while True:
            for feed_url in RSS_FEEDS:
                try:
                    response = await client.get(feed_url)
                    response.raise_for_status()
                    feed = feedparser.parse(response.text)

                    for entry in feed.entries[:15]:
                        link = entry.get("link", "")
                        article_id = hashlib.sha256(link.encode()).hexdigest()[:16]
                        is_new = await r.sadd("seen:articles", article_id)
                        if is_new:
                            await r.add(
                                "stream:news",
                                {
                                    "id": article_id,
                                    "title": entry.get("title", ""),
                                    "summary": entry.get("summary", "")[:1000],
                                    "url": link,
                                    "published_at": datetime.now(timezone.utc).isoformat(),
                                },
                                maxlen=2000
                            )

                except Exception as e:
                    logger.error(f"Error fetching/parsing RSS feed {feed_url}: {e}")

            await asyncio.sleep(interval_sec)