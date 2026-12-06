import asyncio
import logging
import signal
import socket
import uuid

import redis.asyncio as aioredis

from task_engine.config.settings import settings
from task_engine.core.producer import TaskProducer
from task_engine.core.redis import close_redis_pool, get_redis_client
from task_engine.models.schemas import TaskStatus
from task_engine.workers.executor import TaskExecutor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s): %(message)s",
)
logger = logging.getLogger("TaskWorker")


class StreamWorker:
    """Distributed stream consumer worker with recovery and dead-letter handling."""

    def __init__(self, consumer_name: str | None = None) -> None:
        self.consumer_name = (
            consumer_name or f"worker-{socket.gethostname()}-{uuid.uuid4().hex[:6]}"
        )
        self.is_running = False
        self.redis: aioredis.Redis | None = None
        self.producer: TaskProducer | None = None
        self.executor: TaskExecutor | None = None

    async def start(self) -> None:
        """Starts worker loop and hooks signal handlers."""
        self.redis = await get_redis_client()
        self.producer = TaskProducer(self.redis)
        self.executor = TaskExecutor(self.redis)
        self.is_running = True

        # Ensure stream and group exist before reading
        await self.producer.initialize_stream_and_group()

        logger.info("Worker '%s' started. Listening for tasks...", self.consumer_name)

        while self.is_running:
            try:
                # 1. Recover stalled / unacknowledged tasks from dead workers
                await self._claim_stalled_tasks()

                # 2. Read new messages from the stream
                # ">" means only fetch messages never delivered to any consumer in this group
                streams_data = await self.redis.xreadgroup(
                    groupname=settings.consumer_group,
                    consumername=self.consumer_name,
                    streams={settings.stream_name: ">"},
                    count=5,
                    block=settings.block_timeout_ms,
                )

                if not streams_data:
                    continue

                for _, messages in streams_data:
                    for message_id, raw_fields in messages:
                        await self._process_message(message_id, raw_fields)

            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error during consumer loop execution")
                await asyncio.sleep(1.0)

    async def _claim_stalled_tasks(self) -> None:
        """
        Scans Pending Entries List (PEL) using XAUTOCLAIM.
        Reassigns tasks that have been idle > min_idle_time_ms to this worker.
        """
        try:
            # Reclaim up to 10 idle messages starting from PEL cursor "0-0"
            result = await self.redis.xautoclaim(
                name=settings.stream_name,
                groupname=settings.consumer_group,
                consumername=self.consumer_name,
                min_idle_time=settings.min_idle_time_ms,
                start_id="0-0",
                count=10,
            )

            # result format: (next_start_id, [(message_id, fields), ...], [deleted_message_ids])
            claimed_messages = result[1]
            if claimed_messages:
                logger.warning(
                    "Recovered %d stalled message(s) from PEL.", len(claimed_messages)
                )
                for message_id, raw_fields in claimed_messages:
                    if raw_fields:  # Ensure message was not deleted
                        await self._process_message(message_id, raw_fields)
        except aioredis.RedisError as exc:
            logger.error("XAUTOCLAIM failed: %s", exc)

    async def _process_message(
        self, message_id: str, raw_fields: dict[str, str]
    ) -> None:
        """Processes a single task, handles retries, DLQ routing, and acknowledgment."""
        task_id = raw_fields.get("task_id")
        if not task_id or not self.producer or not self.executor:
            # Malformed message in stream; ACK to drop from PEL
            await self.redis.xack(
                settings.stream_name, settings.consumer_group, message_id
            )
            return

        task = await self.producer.get_task_status(task_id)
        if not task:
            logger.error("Task '%s' not found in Redis Hash. Dropping.", task_id)
            await self.redis.xack(
                settings.stream_name, settings.consumer_group, message_id
            )
            return

        logger.info(
            "Processing task '%s' (Type: %s, Attempt: %d/%d)",
            task.task_id,
            task.task_type,
            task.retry_count + 1,
            task.max_retries,
        )

        # Mark task as PROCESSING
        await self.executor.update_task_state(task.task_id, TaskStatus.PROCESSING)

        try:
            result = await self.executor.execute(task)
            # Mark completed and acknowledge
            await self.executor.update_task_state(
                task.task_id, TaskStatus.COMPLETED, result=result
            )
            await self.redis.xack(
                settings.stream_name, settings.consumer_group, message_id
            )
            logger.info("Task '%s' completed successfully.", task.task_id)

        except Exception as exc:  # noqa: BLE001
            logger.error("Task '%s' execution failed: %s", task.task_id, exc)
            new_retry_count = task.retry_count + 1

            if new_retry_count >= task.max_retries:
                # Max retries exceeded: Route to Dead Letter Queue (DLQ)
                logger.critical(
                    "Task '%s' exceeded max retries (%d). Routing to DLQ.",
                    task.task_id,
                    task.max_retries,
                )
                await self.executor.update_task_state(
                    task.task_id,
                    TaskStatus.DEAD_LETTER,
                    error=f"Exceeded max retries: {exc}",
                    increment_retry=True,
                )
                # Push task to DLQ stream for audit/manual intervention
                await self.redis.xadd(
                    name=settings.dlq_stream_name,
                    fields={"task_id": task.task_id, "error": str(exc)},
                )
                # Acknowledge in main stream to remove from active processing
                await self.redis.xack(
                    settings.stream_name, settings.consumer_group, message_id
                )
            else:
                # Mark failed and record retry count for next attempt
                await self.executor.update_task_state(
                    task.task_id,
                    TaskStatus.FAILED,
                    error=str(exc),
                    increment_retry=True,
                )

    async def stop(self) -> None:
        """Gracefully shuts down the worker process."""
        logger.info("Shutting down worker '%s'...", self.consumer_name)
        self.is_running = False
        if self.redis:
            await self.redis.aclose()
        await close_redis_pool()


async def run_worker() -> None:
    """Worker process standalone entrypoint."""
    worker = StreamWorker()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(worker.stop()))

    try:
        await worker.start()
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(run_worker())
