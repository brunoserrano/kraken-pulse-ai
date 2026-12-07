import asyncpg
import redis.asyncio as redis
from pgvector.asyncpg import register_vector
from kraken_pulse_ai.config import settings

_pg_pool: asyncpg.Pool | None = None
_redis_client: redis.Redis | None = None

async def init_pg() -> asyncpg.Pool:
    global _pg_pool

    if _pg_pool is None:
        async def _init_con(conn: asyncpg.Connection):
            await register_vector(conn)

        _pg_pool = await asyncpg.create_pool(
            dsn=settings.database_url,
            min_size=2,
            max_size=10,
            init=_init_con,
        )

    return _pg_pool

def get_redis() -> redis.Redis:
    global _redis_client

    if _redis_client is None:
        _redis_client = redis.from_url(settings.redis_url, decode_responses=True)

    return _redis_client