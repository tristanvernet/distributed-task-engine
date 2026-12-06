from typing import Annotated

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status

from task_engine.core.producer import TaskProducer
from task_engine.core.redis import get_redis_client
from task_engine.models.schemas import CreateTaskRequest, TaskRecord

router = APIRouter(tags=["tasks"])


async def get_producer(
    redis_client: Annotated[aioredis.Redis, Depends(get_redis_client)],
) -> TaskProducer:
    """Dependency injection providing an initialized TaskProducer instance."""
    return TaskProducer(redis_client)


@router.post(
    "/tasks",
    response_model=TaskRecord,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue a new asynchronous background task",
)
async def create_task(
    request: CreateTaskRequest,
    producer: Annotated[TaskProducer, Depends(get_producer)],
) -> TaskRecord:
    """Submits a background task to the Redis stream and returns HTTP 202 Accepted."""
    task = await producer.enqueue_task(request)
    return task


@router.get(
    "/tasks/{task_id}",
    response_model=TaskRecord,
    summary="Get task status and result by ID",
)
async def get_task(
    task_id: str,
    producer: Annotated[TaskProducer, Depends(get_producer)],
) -> TaskRecord:
    """Retrieves the current execution status and result of a task."""
    task = await producer.get_task_status(task_id)
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task with ID '{task_id}' not found.",
        )
    return task


@router.get(
    "/health",
    summary="Service and Redis connectivity healthcheck",
)
async def healthcheck(
    redis_client: Annotated[aioredis.Redis, Depends(get_redis_client)],
) -> dict[str, str]:
    """Pings Redis to confirm backend connectivity."""
    try:
        await redis_client.ping()
        return {"status": "healthy", "redis": "connected"}
    except aioredis.RedisError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Redis connection failed: {exc}",
        ) from exc
