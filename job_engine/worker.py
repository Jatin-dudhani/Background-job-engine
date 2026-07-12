"""Worker process: claim loop, concurrent job execution, lease renewal, signal handling."""

import logging
import os
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Any

from job_engine.db import JobEngineDB
from job_engine.dead_letter import DeadLetterManager
from job_engine.queue import Queue
from job_engine.registry import get_handler

logger = logging.getLogger("job_engine.worker")

_DEFAULT_CONCURRENCY = int(os.environ.get("JOB_ENGINE_CONCURRENCY", "1"))
_DEFAULT_POLL_INTERVAL = float(os.environ.get("JOB_ENGINE_POLL_INTERVAL", "1.0"))
_DEFAULT_LEASE_DURATION = float(os.environ.get("JOB_ENGINE_LEASE_DURATION", "60.0"))
_DEFAULT_LEASE_RENEWAL = float(os.environ.get("JOB_ENGINE_LEASE_RENEWAL", "30.0"))


class Worker:
    def __init__(
        self,
        db: JobEngineDB,
        *,
        queue_name: str | None = None,
        concurrency: int | None = None,
        poll_interval: float | None = None,
        lease_duration: float | None = None,
        lease_renewal_interval: float | None = None,
    ):
        self.db = db
        self.queue = Queue(db)
        self.dead_letter = DeadLetterManager(db)
        self.queue_name = queue_name
        self.concurrency = concurrency if concurrency is not None else _DEFAULT_CONCURRENCY
        self.poll_interval = poll_interval if poll_interval is not None else _DEFAULT_POLL_INTERVAL
        self.lease_duration = lease_duration if lease_duration is not None else _DEFAULT_LEASE_DURATION
        self.lease_renewal_interval = lease_renewal_interval if lease_renewal_interval is not None else _DEFAULT_LEASE_RENEWAL
        self._shutdown = threading.Event()
        self._active_slots: dict[int, threading.Thread] = {}

    def start(self):
        logger.info(
            "Worker starting: concurrency=%d, queue=%s",
            self.concurrency,
            self.queue_name or "*",
        )
        self._register_signal_handlers()
        self._run_loop()

    def start_in_thread(self, max_time: float = 5.0):
        thread = threading.Thread(target=self.start, daemon=True)
        thread.start()
        deadline = time.time() + max_time
        while time.time() < deadline:
            if self._shutdown.is_set():
                break
            time.sleep(0.1)
        self._shutdown.set()
        thread.join(timeout=10)

    def _register_signal_handlers(self):
        def handle_signal(signum, frame):
            logger.info("Received signal %d, shutting down...", signum)
            self._shutdown.set()

        try:
            signal.signal(signal.SIGINT, handle_signal)
            signal.signal(signal.SIGTERM, handle_signal)
        except ValueError:
            pass

    def _run_loop(self):
        while not self._shutdown.is_set():
            self._cleanup_finished_slots()

            available = self.concurrency - len(self._active_slots)
            for _ in range(available):
                job = self.queue.claim_job(
                    lease_duration=self.lease_duration,
                    queue_name=self.queue_name,
                )
                if job is None:
                    break
                slot_id = id(job)
                thread = threading.Thread(
                    target=self._process_job,
                    args=(job,),
                    daemon=True,
                )
                self._active_slots[slot_id] = thread
                thread.start()

            if len(self._active_slots) == 0:
                self._shutdown.wait(self.poll_interval)

        self._drain_active_jobs(timeout=30.0)

    def _drain_active_jobs(self, timeout: float):
        deadline = time.time() + timeout
        while self._active_slots and time.time() < deadline:
            self._cleanup_finished_slots()
            if self._active_slots:
                time.sleep(0.1)

    def _cleanup_finished_slots(self):
        finished = [
            sid for sid, t in self._active_slots.items() if not t.is_alive()
        ]
        for sid in finished:
            del self._active_slots[sid]

    def _process_job(self, job):
        local_history: list[dict[str, Any]] = []
        lease_renewer = _LeaseRenewer(
            self.db, job.id, self.lease_duration, self.lease_renewal_interval
        )
        lease_renewer.start()

        try:
            if job.idempotency and self.queue.check_idempotency(job.idempotency):
                logger.info("Job %s skipped (idempotency key already processed)", job.id)
                self.queue.complete_job(job.id)
                return

            handler = get_handler(job.handler)
            if handler is None:
                raise ValueError(f"No handler registered for '{job.handler}'")

            logger.info("Processing job %s (%s)", job.id, job.handler)
            handler(*job.args, **job.kwargs)
            self.queue.complete_job(job.id)
            logger.info("Job %s completed successfully", job.id)

        except Exception as e:
            error_msg = f"{type(e).__name__}: {e}"
            local_history.append({
                "attempt": job.attempts,
                "error": error_msg,
                "timestamp": datetime.now(timezone.utc).timestamp(),
            })
            logger.warning(
                "Job %s failed (attempt %d/%d): %s",
                job.id, job.attempts, job.max_attempts, error_msg,
            )
            self.queue.fail_job(
                job.id, error_msg, local_history, self.dead_letter,
            )
        finally:
            lease_renewer.stop()


class _LeaseRenewer:
    def __init__(self, db: JobEngineDB, job_id: str, lease_duration: float, interval: float):
        self.db = db
        self.job_id = job_id
        self.lease_duration = lease_duration
        self.interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _run(self):
        while not self._stop.wait(self.interval):
            Queue(self.db).renew_lease(self.job_id, self.lease_duration)
