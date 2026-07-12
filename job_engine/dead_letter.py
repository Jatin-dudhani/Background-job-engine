"""Dead-letter queue management: move, replay, purge, list, and count."""

import json
from datetime import datetime, timezone
from typing import Any

from job_engine.db import JobEngineDB
from job_engine.models import DeadLetter


class DeadLetterManager:
    def __init__(self, db: JobEngineDB):
        self.db = db

    def list_all(self, queue: str | None = None) -> list[DeadLetter]:
        if queue:
            rows = self.db.execute(
                "SELECT * FROM dead_letters WHERE queue = ? ORDER BY died_at DESC",
                (queue,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM dead_letters ORDER BY died_at DESC"
            ).fetchall()
        return [self._row_to_dead(r) for r in rows]

    def get(self, dead_id: str) -> DeadLetter | None:
        row = self.db.execute(
            "SELECT * FROM dead_letters WHERE id = ?", (dead_id,)
        ).fetchone()
        return self._row_to_dead(row) if row else None

    def move_to_dead(
        self,
        job_id: str,
        last_error: str,
        failure_history: list[dict[str, Any]],
    ):
        row = self.db.execute(
            "SELECT * FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if not row:
            return
        now = datetime.now(timezone.utc).timestamp()
        conn = self.db._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """INSERT INTO dead_letters
                   (id, queue, handler, args, kwargs, priority, scheduled_at,
                    created_at, died_at, attempts, max_attempts, last_error,
                    failure_history, idempotency)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    row["id"],
                    row["queue"],
                    row["handler"],
                    row["args"],
                    row["kwargs"],
                    row["priority"],
                    row["scheduled_at"],
                    row["created_at"],
                    now,
                    row["attempts"],
                    row["max_attempts"],
                    last_error,
                    json.dumps(failure_history),
                    row["idempotency"],
                ),
            )
            conn.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def replay(self, dead_id: str) -> str | None:
        dead = self.get(dead_id)
        if not dead:
            return None
        now = datetime.now(timezone.utc).timestamp()
        conn = self.db._get_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """INSERT INTO jobs
                   (id, queue, handler, args, kwargs, priority, scheduled_at,
                    created_at, status, attempts, max_attempts, last_error,
                    failure_history, idempotency)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, NULL,
                    '[]', ?)""",
                (
                    dead.id,
                    dead.queue,
                    dead.handler,
                    json.dumps(dead.args),
                    json.dumps(dead.kwargs),
                    dead.priority,
                    dead.scheduled_at,
                    now,
                    dead.max_attempts,
                    dead.idempotency,
                ),
            )
            conn.execute("DELETE FROM dead_letters WHERE id = ?", (dead_id,))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return dead.id

    def purge(self, queue: str | None = None):
        if queue:
            self.db.execute("DELETE FROM dead_letters WHERE queue = ?", (queue,))
        else:
            self.db.execute("DELETE FROM dead_letters")
        self.db.commit()

    def count(self) -> int:
        row = self.db.execute("SELECT COUNT(*) AS cnt FROM dead_letters").fetchone()
        return row["cnt"] if row else 0

    @staticmethod
    def _row_to_dead(row) -> DeadLetter | None:
        if row is None:
            return None
        return DeadLetter(
            id=row["id"],
            queue=row["queue"],
            handler=row["handler"],
            args=json.loads(row["args"]),
            kwargs=json.loads(row["kwargs"]),
            priority=row["priority"],
            scheduled_at=row["scheduled_at"],
            created_at=row["created_at"],
            died_at=row["died_at"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            last_error=row["last_error"],
            failure_history=json.loads(row["failure_history"]),
            idempotency=row["idempotency"],
        )
