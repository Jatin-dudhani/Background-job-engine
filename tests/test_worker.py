import time

from job_engine.models import Status
from job_engine.registry import job
from job_engine.worker import Worker


_results = {}


@job("add")
def add_handler(a, b):
    _results["sum"] = a + b


@job("failer")
def fail_handler():
    raise ValueError("intentional")


@job("idempotent-add")
def idempotent_add(a, b):
    if "idem_result" not in _results:
        _results["idem_result"] = a + b


class TestWorker:
    def _run_worker(self, db, max_time=3.0, **kwargs):
        worker = Worker(db, poll_interval=0.1, lease_duration=10, **kwargs)
        worker.start_in_thread(max_time=max_time)
        return worker

    def test_worker_processes_job(self, db, queue):
        _results.clear()
        jid = queue.enqueue("add", args=[2, 3])
        self._run_worker(db)
        job = queue.get_job(jid)
        assert job is not None
        assert job.status == Status.COMPLETED
        assert _results.get("sum") == 5

    def test_worker_retries_on_failure(self, db, queue):
        jid = queue.enqueue("failer", max_attempts=3)
        self._run_worker(db, max_time=4.0)
        job = queue.get_job(jid)
        assert job is not None
        assert job.attempts >= 1
        assert job.last_error is not None

    def test_worker_moves_to_dead_after_exhaustion(self, db, queue):
        jid = queue.enqueue("failer", max_attempts=1)
        self._run_worker(db, max_time=3.0)
        job = queue.get_job(jid)
        assert job is None

    def test_worker_idempotency_skip(self, db, queue):
        _results.clear()
        jid = queue.enqueue("idempotent-add", args=[5, 5], idempotency="idem-1")
        queue.claim_job()
        queue.complete_job(jid)
        queue.enqueue("idempotent-add", args=[5, 5], idempotency="idem-1")
        self._run_worker(db, max_time=3.0)
        assert _results.get("idem_result") is None
