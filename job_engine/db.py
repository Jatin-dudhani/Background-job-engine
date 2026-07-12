"""SQLite connection management, schema creation, and WAL mode configuration."""

import sqlite3
import threading
from pathlib import Path


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    queue           TEXT NOT NULL DEFAULT 'default',
    handler         TEXT NOT NULL,
    args            TEXT NOT NULL DEFAULT '[]',
    kwargs          TEXT NOT NULL DEFAULT '{}',
    priority        INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'pending',
    scheduled_at    REAL,
    created_at      REAL NOT NULL,
    started_at      REAL,
    completed_at    REAL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 3,
    last_error      TEXT,
    failure_history TEXT NOT NULL DEFAULT '[]',
    leased_until    REAL,
    idempotency     TEXT UNIQUE
);

CREATE TABLE IF NOT EXISTS dead_letters (
    id              TEXT PRIMARY KEY,
    queue           TEXT NOT NULL,
    handler         TEXT NOT NULL,
    args            TEXT NOT NULL DEFAULT '[]',
    kwargs          TEXT NOT NULL DEFAULT '{}',
    priority        INTEGER NOT NULL DEFAULT 0,
    scheduled_at    REAL,
    created_at      REAL NOT NULL,
    died_at         REAL NOT NULL,
    attempts        INTEGER NOT NULL,
    max_attempts    INTEGER NOT NULL,
    last_error      TEXT,
    failure_history TEXT NOT NULL DEFAULT '[]',
    idempotency     TEXT
);

CREATE TABLE IF NOT EXISTS completed_idempotency (
    idempotency_key TEXT PRIMARY KEY,
    job_id          TEXT NOT NULL,
    completed_at    REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_status ON jobs(queue, status);
CREATE INDEX IF NOT EXISTS idx_jobs_priority ON jobs(priority DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_scheduled ON jobs(scheduled_at);
CREATE INDEX IF NOT EXISTS idx_jobs_leased ON jobs(leased_until);
CREATE INDEX IF NOT EXISTS idx_jobs_idempotency ON jobs(idempotency);
CREATE INDEX IF NOT EXISTS idx_dead_died ON dead_letters(died_at DESC);
"""


class JobEngineDB:
    """Thread-safe SQLite wrapper with per-thread connections and WAL mode."""

    def __init__(self, db_path: str):
        self.db_path = str(Path(db_path).expanduser().resolve())
        self._local = threading.local()
        self._lock = threading.Lock()
        self._init_schema()

    def _init_schema(self):
        conn = self._get_conn()
        conn.executescript(SCHEMA_SQL)
        conn.commit()

    def _get_conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            conn = sqlite3.connect(self.db_path)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            conn.row_factory = sqlite3.Row
            self._local.conn = conn
        return self._local.conn

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        return self._get_conn().execute(sql, params)

    def executemany(self, sql: str, params: list[tuple]) -> sqlite3.Cursor:
        return self._get_conn().executemany(sql, params)

    def commit(self):
        self._get_conn().commit()

    def close(self):
        if hasattr(self._local, "conn") and self._local.conn is not None:
            self._local.conn.close()
            self._local.conn = None
