from collections.abc import AsyncGenerator
from unittest.mock import patch

import pytest
import pytest_asyncio
from fakeredis.aioredis import FakeRedis
from fastapi.testclient import TestClient

from task_engine.api.routes import get_producer
from task_engine.core.producer import TaskProducer
from task_engine.core.redis import get_redis_client
from task_engine.main import app


@pytest_asyncio.fixture
async def fake_redis() -> AsyncGenerator[FakeRedis, None]:
    """Provides an isolated in-memory FakeRedis instance per test."""
    server = FakeRedis(decode_responses=True)
    yield server
    await server.flushall()
    await server.aclose()


@pytest_asyncio.fixture
async def task_producer(fake_redis: FakeRedis) -> TaskProducer:
    """Provides an initialized TaskProducer attached to FakeRedis."""
    producer = TaskProducer(fake_redis)
    await producer.initialize_stream_and_group()
    return producer


@pytest.fixture
def client(fake_redis: FakeRedis, task_producer: TaskProducer) -> TestClient:
    """FastAPI test client with dependency overrides and mocked lifespan Redis client."""
    app.dependency_overrides[get_redis_client] = lambda: fake_redis
    app.dependency_overrides[get_producer] = lambda: task_producer

    with (
        patch("task_engine.main.get_redis_client", return_value=fake_redis),
        patch("task_engine.main.close_redis_pool"),
        TestClient(app) as test_client,
    ):
        yield test_client

    app.dependency_overrides.clear()
