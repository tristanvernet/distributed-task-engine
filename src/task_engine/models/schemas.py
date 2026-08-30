import uuid
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class TaskStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEAD_LETTER = "DEAD_LETTER"


class TaskType(StrEnum):
    COMPUTE_METRICS = "COMPUTE_METRICS"
    GENERATE_REPORT = "GENERATE_REPORT"
    SEND_NOTIFICATION = "SEND_NOTIFICATION"


class CreateTaskRequest(BaseModel):
    """Payload submitted to the ingestion API."""

    task_type: TaskType
    payload: dict[str, Any] = Field(default_factory=dict)
    max_retries: int = Field(default=3, ge=1, le=10)


class TaskRecord(BaseModel):
    """Full task state representation stored in Redis."""

    task_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_type: TaskType
    status: TaskStatus = TaskStatus.PENDING
    payload: dict[str, Any]
    result: dict[str, Any] | None = None
    error: str | None = None
    retry_count: int = 0
    max_retries: int = 3
    created_at: float
    updated_at: float
