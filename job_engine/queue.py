"""Core queue operations: enqueue, atomic claim, complete, fail with backoff, cancel."""

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

from job_engine.backoff import compute_backoff
from job_engine.db import JobEngineDB
from job_engine.models import Job, QueueStats, Status


class Queue:
    def __init__(self, db: JobEngineDB):
        self.db = db

    def enqueue(
        self,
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
    ) -> str:
        job = Job.new(
            handler=handler,
            queue=queue,
            args=args,
            kwargs=kwargs,
            priority=priority,
            scheduled_at=scheduled_at,
            max_attempts=max_attempts,
            idempotency=idempotency,
            job_id=job_id,
        )
        try:
            self.db.execute(
                """INSERT INTO jobs
                   (id, queue, handler, args, kwargs, priority, status,
                    scheduled_at, created_at, attempts, max_attempts,
                    failure_history, idempotency)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?,
                    '[]', ?)""",
                (
                    job.id,
                    job.queue,
                    job.handler,
                    json.dumps(job.args),
                    json.dumps(job.kwargs),
                    job.priority,
                    job.status.value,
                    job.scheduled_at,
                    job.created_at,
                    job.max_attempts,
                    job.idempotency,
                ),
            )
            self.db.commit()
            return job.id
        except sqlite3.IntegrityError:
            self.db.commit()
            if idempotency:
                existing = self.db.execute(
                    "SELECT id FROM jobs WHERE idempotency = ?", (idempotency,)
                ).fetchone()
                if existing:
                    return existing["id"]
            raise ValueError(
                f"Job with idempotency key '{idempotency}' already "
                f"exists with a different job_id"
            )

    def claim_job(
        self, lease_duration: float = 60.0, queue_name: str | None = None
    ) -> Job | None:
        now = datetime.now(timezone.utc).timestamp()
        leased_until = now + lease_duration

        base_where = (
            "(scheduled_at IS NULL OR scheduled_at <= ?) "
            "AND attempts < max_attempts "
            "AND ((status = ?) OR (status = ? AND leased_until < ?))"
        )
        params_start = [now, Status.PENDING.value, Status.RUNNING.value, now]

        params = [Status.RUNNING.value, now, leased_until, *params_start]
        if queue_name:
            params.append(queue_name)
        queue_clause = "AND queue = ?" if queue_name else ""

        row = self.db.execute(
            f"""UPDATE jobs
               SET status = ?, started_at = ?, leased_until = ?,
                   attempts = attempts + 1
               WHERE id = (
                   SELECT id FROM jobs
                   WHERE {base_where}
                   {queue_clause}
                   ORDER BY priority DESC, created_at ASC
                   LIMIT 1
               )
               RETURNING *""",
            tuple(params),
        ).fetchone()
        self.db.commit()
        return self._row_to_job(row) if row else None

    def renew_lease(self, job_id: str, lease_duration: float = 60.0) -> bool:
        now = datetime.now(timezone.utc).timestamp()
        leased_until = now + lease_duration
        cur = self.db.execute(
            "UPDATE jobs SET leased_until = ? WHERE id = ? AND status = ?",
            (leased_until, job_id, Status.RUNNING.value),
        )
        self.db.commit()
        return cur.rowcount > 0

    def complete_job(self, job_id: str):
        now = datetime.now(timezone.utc).timestamp()
        job_row = self.db.execute(
            "SELECT idempotency FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if job_row and job_row["idempotency"]:
            self.db.execute(
                """INSERT OR IGNORE INTO completed_idempotency
                   (idempotency_key, job_id, completed_at) VALUES (?, ?, ?)""",
                (job_row["idempotency"], job_id, now),
            )
        self.db.execute(
            "UPDATE jobs SET status = ?, completed_at = ?, leased_until = NULL WHERE id = ?",
            (Status.COMPLETED.value, now, job_id),
        )
        self.db.commit()

    def fail_job(
        self,
        job_id: str,
        error: str,
        failure_history: list[dict[str, Any]],
        dead_letter_mgr=None,
    ):
        row = self.db.execute(
            "SELECT attempts, max_attempts, failure_history FROM jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
        if not row:
            return
        existing_history = (
            json.loads(row["failure_history"]) if row["failure_history"] else []
        )
        merged_history = existing_history + failure_history
        now = datetime.now(timezone.utc).timestamp()
        if row["attempts"] >= row["max_attempts"]:
            if dead_letter_mgr:
                dead_letter_mgr.move_to_dead(job_id, error, merged_history)
            else:
                self.db.execute(
                    "UPDATE jobs SET status = ?, last_error = ?, "
                    "failure_history = ?, leased_until = NULL WHERE id = ?",
                    (Status.FAILED.value, error, json.dumps(merged_history), job_id),
                )
                self.db.commit()
        else:
            backoff = compute_backoff(row["attempts"])
            scheduled_at = now + backoff
            self.db.execute(
                "UPDATE jobs SET status = ?, last_error = ?, scheduled_at = ?, "
                "failure_history = ?, leased_until = NULL WHERE id = ?",
                (
                    Status.PENDING.value,
                    error,
                    scheduled_at,
                    json.dumps(merged_history),
                    job_id,
                ),
            )
            self.db.commit()

    def cancel_job(self, job_id: str) -> bool:
        cur = self.db.execute(
            "UPDATE jobs SET status = ?, completed_at = ?, leased_until = NULL "
            "WHERE id = ? AND status = ?",
            (Status.FAILED.value, datetime.now(timezone.utc).timestamp(),
             job_id, Status.PENDING.value),
        )
        self.db.commit()
        return cur.rowcount > 0

    def stats(self) -> QueueStats:
        rows = self.db.execute(
            "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
        ).fetchall()
        counts = {r["status"]: r["cnt"] for r in rows}
        scheduled = self.db.execute(
            """SELECT COUNT(*) AS cnt FROM jobs
               WHERE status = 'pending'
                 AND scheduled_at IS NOT NULL
                 AND scheduled_at > ?""",
            (datetime.now(timezone.utc).timestamp(),),
        ).fetchone()["cnt"]
        dead = self.db.execute(
            "SELECT COUNT(*) AS cnt FROM dead_letters"
        ).fetchone()["cnt"]
        return QueueStats(
            pending=counts.get("pending", 0) - scheduled,
            running=counts.get("running", 0),
            completed=counts.get("completed", 0),
            failed=counts.get("failed", 0),
            dead=dead,
            scheduled=scheduled,
        )

    def list_jobs(
        self,
        status: Status | None = None,
        queue: str | None = None,
        limit: int = 100,
    ) -> list[Job]:
        parts = ["SELECT * FROM jobs WHERE 1=1"]
        params: list[Any] = []
        if status is not None:
            parts.append("AND status = ?")
            params.append(status.value)
        if queue:
            parts.append("AND queue = ?")
            params.append(queue)
        parts.append("ORDER BY priority DESC, created_at ASC LIMIT ?")
        params.append(limit)
        rows = self.db.execute(" ".join(parts), tuple(params)).fetchall()
        return [self._row_to_job(r) for r in rows]

    def get_job(self, job_id: str) -> Job | None:
        row = self.db.execute(
            "SELECT * FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        return self._row_to_job(row) if row else None

    def check_idempotency(self, idempotency_key: str) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM completed_idempotency WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        return row is not None

    @staticmethod
    def _row_to_job(row) -> Job | None:
        if row is None:
            return None
        return Job(
            id=row["id"],
            queue=row["queue"],
            handler=row["handler"],
            args=json.loads(row["args"]),
            kwargs=json.loads(row["kwargs"]),
            priority=row["priority"],
            status=Status(row["status"]),
            scheduled_at=row["scheduled_at"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            completed_at=row["completed_at"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            last_error=row["last_error"],
            failure_history=json.loads(row["failure_history"]) if row["failure_history"] else [],
            leased_until=row["leased_until"],
            idempotency=row["idempotency"],
        )
