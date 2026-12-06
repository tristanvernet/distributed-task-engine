from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from task_engine.api.routes import router
from task_engine.core.producer import TaskProducer
from task_engine.core.redis import close_redis_pool, get_redis_client


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """
    Application startup and shutdown event management.
    Initializes Redis consumer groups on startup and drains pools on shutdown.
    """
    # Startup: Ensure Redis Stream and Consumer Group exist
    redis_client = await get_redis_client()
    producer = TaskProducer(redis_client)
    await producer.initialize_stream_and_group()
    await redis_client.aclose()

    yield

    # Shutdown: Close all shared connections in the pool
    await close_redis_pool()


app = FastAPI(
    title="Distributed Task Processing Engine",
    description="Asynchronous distributed task processing backend using Redis Streams and Worker Pools.",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(router)
