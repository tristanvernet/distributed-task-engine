import pytest
from fakeredis.aioredis import FakeRedis
from fastapi.testclient import TestClient

from task_engine.config.settings import settings
from task_engine.core.producer import TaskProducer
from task_engine.models.schemas import CreateTaskRequest, TaskStatus, TaskType
from task_engine.workers.executor import TaskExecutor
from task_engine.workers.worker import StreamWorker

# ==========================================
# 1. API Route & Producer Unit Tests
# ==========================================


def test_health_endpoint(client: TestClient) -> None:
    """Verify healthcheck endpoint connects and returns 200 OK."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy", "redis": "connected"}


def test_enqueue_task_endpoint(client: TestClient) -> None:
    """Verify POST /tasks stores task state and returns HTTP 202 Accepted."""
    payload = {
        "task_type": "COMPUTE_METRICS",
        "payload": {"data": [10, 20, 30, 40]},
        "max_retries": 3,
    }
    response = client.post("/tasks", json=payload)
    assert response.status_code == 202
    data = response.json()
    assert data["task_type"] == "COMPUTE_METRICS"
    assert data["status"] == "PENDING"
    assert "task_id" in data


def test_get_task_not_found(client: TestClient) -> None:
    """Verify GET /tasks/{id} returns 404 for unknown task IDs."""
    response = client.get("/tasks/non-existent-id")
    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


# ==========================================
# 2. Worker Execution & State Machine Tests
# ==========================================


@pytest.mark.asyncio
async def test_compute_metrics_execution(
    fake_redis: FakeRedis, task_producer: TaskProducer
) -> None:
    """Verify TaskExecutor accurately computes metric aggregates."""
    executor = TaskExecutor(fake_redis)

    request = CreateTaskRequest(
        task_type=TaskType.COMPUTE_METRICS,
        payload={"data": [5, 15, 25]},
    )
    task = await task_producer.enqueue_task(request)

    result = await executor.execute(task)
    assert result["count"] == 3
    assert result["sum"] == 45
    assert result["average"] == 15.0
    assert result["min"] == 5
    assert result["max"] == 25


@pytest.mark.asyncio
async def test_end_to_end_worker_processing(
    fake_redis: FakeRedis, task_producer: TaskProducer
) -> None:
    """Verify worker pulls task from stream, processes it, and marks status COMPLETED."""
    worker = StreamWorker(consumer_name="test-worker-1")
    worker.redis = fake_redis
    worker.producer = task_producer
    worker.executor = TaskExecutor(fake_redis)

    # 1. Enqueue task
    request = CreateTaskRequest(
        task_type=TaskType.GENERATE_REPORT,
        payload={"report_name": "monthly_q3_report"},
    )
    task = await task_producer.enqueue_task(request)

    # 2. Read from stream
    stream_data = await fake_redis.xreadgroup(
        groupname=settings.consumer_group,
        consumername="test-worker-1",
        streams={settings.stream_name: ">"},
        count=1,
    )
    assert len(stream_data) == 1
    messages = stream_data[0][1]
    message_id, raw_fields = messages[0]

    # 3. Process message through worker
    await worker._process_message(message_id, raw_fields)

    # 4. Assert task status is COMPLETED and contains output result
    updated_task = await task_producer.get_task_status(task.task_id)
    assert updated_task is not None
    assert updated_task.status == TaskStatus.COMPLETED
    assert updated_task.result["report_name"] == "monthly_q3_report"
    assert "download_url" in updated_task.result


@pytest.mark.asyncio
async def test_worker_dead_letter_queue_threshold(
    fake_redis: FakeRedis, task_producer: TaskProducer
) -> None:
    """Verify failing tasks exceeding max_retries route to DEAD_LETTER and DLQ stream."""
    worker = StreamWorker(consumer_name="test-worker-dlq")
    worker.redis = fake_redis
    worker.producer = task_producer
    worker.executor = TaskExecutor(fake_redis)

    # Enqueue a task with invalid payload and max_retries=1 to trigger instant DLQ
    request = CreateTaskRequest(
        task_type=TaskType.SEND_NOTIFICATION,
        payload={},  # Missing required 'recipient' field
        max_retries=1,
    )
    task = await task_producer.enqueue_task(request)

    stream_data = await fake_redis.xreadgroup(
        groupname=settings.consumer_group,
        consumername="test-worker-dlq",
        streams={settings.stream_name: ">"},
        count=1,
    )
    message_id, raw_fields = stream_data[0][1][0]

    # Process failure
    await worker._process_message(message_id, raw_fields)

    # Verify status changed to DEAD_LETTER
    updated_task = await task_producer.get_task_status(task.task_id)
    assert updated_task is not None
    assert updated_task.status == TaskStatus.DEAD_LETTER
    assert "recipient" in updated_task.error.lower()

    # Verify task was published to the DLQ stream
    dlq_messages = await fake_redis.xrange(settings.dlq_stream_name)
    assert len(dlq_messages) == 1
    assert dlq_messages[0][1]["task_id"] == task.task_id
