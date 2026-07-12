"""Data classes, enums, and validation for job engine entities."""

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any
import re
import uuid


_VALID_NAME = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_.\-]*$")


class Status(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


def validate_name(name: str, field: str = "name") -> str:
    if not _VALID_NAME.match(name):
        raise ValueError(
            f"{field} must start with a letter and contain only "
            f"letters, digits, hyphens, dots, or underscores"
        )
    return name


@dataclass
class Job:
    id: str
    queue: str
    handler: str
    args: list[Any]
    kwargs: dict[str, Any]
    priority: int
    status: Status
    scheduled_at: float | None
    created_at: float
    started_at: float | None
    completed_at: float | None
    attempts: int
    max_attempts: int
    last_error: str | None
    failure_history: list[dict[str, Any]] | None = None
    leased_until: float | None = None
    idempotency: str | None = None

    @property
    def is_scheduled(self) -> bool:
        if self.scheduled_at is None:
            return False
        return self.scheduled_at > datetime.now(timezone.utc).timestamp()

    @classmethod
    def new(
        cls,
        handler: str,
        *,
        queue: str = "default",
        args: list[Any] | None = None,
        kwargs: dict[str, Any] | None = None,
        priority: int = 0,
        scheduled_at: float | None = None,
        max_attempts: int = 3,
        idempotency: str | None = None,
        job_id: str | None = None,
    ) -> "Job":
        validate_name(handler, "handler")
        validate_name(queue, "queue")
        now = datetime.now(timezone.utc).timestamp()
        return cls(
            id=job_id or str(uuid.uuid4()),
            queue=queue,
            handler=handler,
            args=args or [],
            kwargs=kwargs or {},
            priority=priority,
            status=Status.PENDING,
            scheduled_at=scheduled_at,
            created_at=now,
            started_at=None,
            completed_at=None,
            attempts=0,
            max_attempts=max_attempts,
            last_error=None,
            failure_history=[],
            leased_until=None,
            idempotency=idempotency,
        )


@dataclass
class DeadLetter:
    id: str
    queue: str
    handler: str
    args: list[Any]
    kwargs: dict[str, Any]
    priority: int
    scheduled_at: float | None
    created_at: float
    died_at: float
    attempts: int
    max_attempts: int
    last_error: str | None
    failure_history: list[dict[str, Any]]
    idempotency: str | None = None


@dataclass
class QueueStats:
    pending: int
    running: int
    completed: int
    failed: int
    dead: int
    scheduled: int
