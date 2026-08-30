import redis.asyncio as aioredis

from task_engine.config.settings import settings

# Global connection pool reference
_redis_pool: aioredis.ConnectionPool | None = None


def get_redis_pool() -> aioredis.ConnectionPool:
    """Initialize or return the existing Redis connection pool."""
    global _redis_pool
    if _redis_pool is None:
        _redis_pool = aioredis.ConnectionPool.from_url(
            settings.redis_url,
            decode_responses=True,  # Decodes byte responses to UTF-8 strings automatically
            max_connections=20,  # Caps concurrent sockets to prevent connection exhaustion
        )
    return _redis_pool


async def get_redis_client() -> aioredis.Redis:
    """Create a Redis client instance attached to the shared connection pool."""
    pool = get_redis_pool()
    return aioredis.Redis(connection_pool=pool)


async def close_redis_pool() -> None:
    """Gracefully close all open connections in the pool on application shutdown."""
    global _redis_pool
    if _redis_pool is not None:
        await _redis_pool.disconnect()
        _redis_pool = None
