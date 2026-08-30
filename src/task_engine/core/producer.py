import json
import time

import redis.asyncio as aioredis

from task_engine.config.settings import settings
from task_engine.models.schemas import CreateTaskRequest, TaskRecord, TaskStatus


class TaskProducer:
    """Handles task creation, state storage in Redis Hashes, and stream publishing."""

    def __init__(self, redis_client: aioredis.Redis) -> None:
        self.redis = redis_client

    async def initialize_stream_and_group(self) -> None:
        """
        Idempotently creates the Redis Stream and Consumer Group on startup.
        If the group already exists, the BUSYGROUP error is safely ignored.
        """
        try:
            # mkstream=True creates the stream key if it does not exist yet.
            # id="0" instructs the consumer group to start reading from the beginning.
            await self.redis.xgroup_create(
                name=settings.stream_name,
                groupname=settings.consumer_group,
                id="0",
                mkstream=True,
            )
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def enqueue_task(self, request: CreateTaskRequest) -> TaskRecord:
        """
        Stores structured task state in a Redis Hash and appends task ID to the Redis Stream.
        """
        now = time.time()
        task = TaskRecord(
            task_type=request.task_type,
            status=TaskStatus.PENDING,
            payload=request.payload,
            max_retries=request.max_retries,
            created_at=now,
            updated_at=now,
        )

        task_hash_key = f"tasks:{task.task_id}"

        # Flatten nested data for Redis Hash storage
        task_data = {
            "task_id": task.task_id,
            "task_type": task.task_type.value,
            "status": task.status.value,
            "payload": json.dumps(task.payload),
            "result": json.dumps(task.result) if task.result else "",
            "error": task.error or "",
            "retry_count": str(task.retry_count),
            "max_retries": str(task.max_retries),
            "created_at": str(task.created_at),
            "updated_at": str(task.updated_at),
        }

        # Atomic pipeline: guarantees both hash and stream entry are committed together
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(task_hash_key, mapping=task_data)
            pipe.expire(task_hash_key, settings.task_ttl_seconds)

            # XADD appends a message to the stream
            pipe.xadd(
                name=settings.stream_name,
                fields={"task_id": task.task_id, "task_type": task.task_type.value},
            )
            await pipe.execute()

        return task

    async def get_task_status(self, task_id: str) -> TaskRecord | None:
        """Fetch and reconstruct a TaskRecord from its Redis Hash."""
        task_hash_key = f"tasks:{task_id}"
        raw_data = await self.redis.hgetall(task_hash_key)

        if not raw_data:
            return None

        return TaskRecord(
            task_id=raw_data["task_id"],
            task_type=raw_data["task_type"],
            status=TaskStatus(raw_data["status"]),
            payload=json.loads(raw_data["payload"]) if raw_data.get("payload") else {},
            result=json.loads(raw_data["result"]) if raw_data.get("result") else None,
            error=raw_data.get("error") or None,
            retry_count=int(raw_data.get("retry_count", 0)),
            max_retries=int(raw_data.get("max_retries", 3)),
            created_at=float(raw_data["created_at"]),
            updated_at=float(raw_data["updated_at"]),
        )
