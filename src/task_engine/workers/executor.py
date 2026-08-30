import asyncio
import json
import time
from typing import Any

import redis.asyncio as aioredis

from task_engine.models.schemas import TaskRecord, TaskStatus, TaskType


class TaskExecutor:
    """Executes business logic for specific task types and updates Redis state."""

    def __init__(self, redis_client: aioredis.Redis) -> None:
        self.redis = redis_client

    async def update_task_state(
        self,
        task_id: str,
        status: TaskStatus,
        result: dict[str, Any] | None = None,
        error: str | None = None,
        increment_retry: bool = False,
    ) -> None:
        """Atomically updates task fields in the Redis Hash store."""
        task_hash_key = f"tasks:{task_id}"
        updates: dict[str, str] = {
            "status": status.value,
            "updated_at": str(time.time()),
        }

        if result is not None:
            updates["result"] = json.dumps(result)
        if error is not None:
            updates["error"] = error

        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(task_hash_key, mapping=updates)
            if increment_retry:
                pipe.hincrby(task_hash_key, "retry_count", 1)
            await pipe.execute()

    async def execute(self, task: TaskRecord) -> dict[str, Any]:
        """Dispatches tasks to specific handler routines based on TaskType."""
        match task.task_type:
            case TaskType.COMPUTE_METRICS:
                return await self._handle_compute_metrics(task.payload)
            case TaskType.GENERATE_REPORT:
                return await self._handle_generate_report(task.payload)
            case TaskType.SEND_NOTIFICATION:
                return await self._handle_send_notification(task.payload)
            case _:
                raise ValueError(f"Unsupported task type: {task.task_type}")

    async def _handle_compute_metrics(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Simulates CPU-bound metric aggregation."""
        numbers: list[int | float] = payload.get("data", [])
        if not numbers:
            raise ValueError("Payload missing 'data' list for metric computation.")

        # Simulate async compute latency
        await asyncio.sleep(0.5)

        total = sum(numbers)
        avg = total / len(numbers)
        return {
            "count": len(numbers),
            "sum": total,
            "average": avg,
            "min": min(numbers),
            "max": max(numbers),
        }

    async def _handle_generate_report(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Simulates report generation job."""
        report_name = payload.get("report_name", "standard_report")
        await asyncio.sleep(1.0)
        return {
            "report_name": report_name,
            "download_url": f"https://storage.internal/reports/{report_name}.pdf",
            "pages": 12,
        }

    async def _handle_send_notification(
        self, payload: dict[str, Any]
    ) -> dict[str, Any]:
        """Simulates sending a webhook or email notification."""
        recipient = payload.get("recipient")
        if not recipient:
            raise ValueError("Payload missing 'recipient' field.")

        await asyncio.sleep(0.3)
        return {
            "recipient": recipient,
            "delivered": True,
            "timestamp": time.time(),
        }
