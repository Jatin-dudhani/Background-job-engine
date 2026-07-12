import time
from datetime import datetime, timezone

from job_engine.models import Status


class TestEnqueue:
    def test_enqueue_returns_job_id(self, queue):
        job_id = queue.enqueue("test.handler", args=["a"], kwargs={"b": 1})
        assert job_id is not None
        assert isinstance(job_id, str)

    def test_enqueue_stores_job(self, queue):
        job_id = queue.enqueue("test.handler", queue="myqueue", priority=5)
        job = queue.get_job(job_id)
        assert job is not None
        assert job.handler == "test.handler"
        assert job.queue == "myqueue"
        assert job.priority == 5
        assert job.status == Status.PENDING

    def test_enqueue_with_scheduled_at(self, queue):
        future = datetime.now(timezone.utc).timestamp() + 3600
        job_id = queue.enqueue("test.handler", scheduled_at=future)
        job = queue.get_job(job_id)
        assert job is not None
        assert job.scheduled_at == future


class TestClaim:
    def test_claim_returns_pending_job(self, queue):
        queue.enqueue("test.handler")
        job = queue.claim_job(lease_duration=10)
        assert job is not None
        assert job.status == Status.RUNNING

    def test_claim_returns_none_when_empty(self, queue):
        job = queue.claim_job()
        assert job is None

    def test_claim_marks_job_running(self, queue):
        jid = queue.enqueue("test.handler")
        claimed = queue.claim_job(lease_duration=10)
        assert claimed is not None
        assert claimed.id == jid
        assert claimed.status == Status.RUNNING
        assert claimed.attempts == 1

    def test_claim_respects_queue_filter(self, queue):
        queue.enqueue("a", queue="q1")
        queue.enqueue("b", queue="q2")
        job = queue.claim_job(queue_name="q1")
        assert job is not None
        assert job.queue == "q1"

    def test_claim_prioritizes_by_priority(self, queue):
        queue.enqueue("low", priority=1)
        queue.enqueue("high", priority=10)
        job = queue.claim_job()
        assert job is not None
        assert job.handler == "high"

    def test_claim_respects_scheduled_at(self, queue):
        future = datetime.now(timezone.utc).timestamp() + 3600
        queue.enqueue("delayed", scheduled_at=future)
        job = queue.claim_job()
        assert job is None

    def test_claim_skips_leased_jobs(self, queue):
        jid = queue.enqueue("test")
        queue.claim_job(lease_duration=60)
        job2 = queue.claim_job()
        assert job2 is None

    def test_claim_reclaims_expired_lease(self, queue):
        queue.enqueue("test")
        queue.claim_job(lease_duration=0)
        job2 = queue.claim_job()
        assert job2 is not None

    def test_claim_reclaims_failed_jobs(self, queue):
        jid = queue.enqueue("test")
        job = queue.claim_job()
        queue.fail_job(job.id, "temporary error", [])
        db = queue.db
        db.execute("UPDATE jobs SET scheduled_at = NULL WHERE id = ?", (jid,))
        db.commit()
        job2 = queue.claim_job()
        assert job2 is not None
        assert job2.id == jid
        assert job2.attempts == 2


class TestComplete:
    def test_complete_marks_job_completed(self, queue):
        jid = queue.enqueue("test")
        queue.claim_job()
        queue.complete_job(jid)
        job = queue.get_job(jid)
        assert job is not None
        assert job.status == Status.COMPLETED


class TestFail:
    def test_fail_resets_to_pending_with_backoff(self, queue):
        jid = queue.enqueue("test", max_attempts=3)
        queue.claim_job()
        queue.fail_job(jid, "error", [])
        job = queue.get_job(jid)
        assert job is not None
        assert job.status == Status.PENDING

    def test_fail_exhausted_moves_to_dead(self, queue, dead_letter):
        jid = queue.enqueue("test", max_attempts=1)
        queue.claim_job()
        queue.fail_job(jid, "final error", [], dead_letter)
        job = queue.get_job(jid)
        assert job is None
        deads = dead_letter.list_all()
        assert len(deads) == 1
        assert deads[0].last_error == "final error"


class TestList:
    def test_list_jobs_by_status(self, queue):
        queue.enqueue("a")
        queue.enqueue("b")
        jobs = queue.list_jobs(status=Status.PENDING)
        assert len(jobs) == 2

    def test_list_jobs_by_queue(self, queue):
        queue.enqueue("a", queue="x")
        queue.enqueue("b", queue="y")
        jobs = queue.list_jobs(queue="x")
        assert len(jobs) == 1


class TestStats:
    def test_stats(self, queue):
        queue.enqueue("a")
        queue.enqueue("b")
        stats = queue.stats()
        assert stats.pending == 2

    def test_stats_includes_dead(self, queue, dead_letter):
        jid = queue.enqueue("test", max_attempts=1)
        queue.claim_job()
        queue.fail_job(jid, "err", [], dead_letter)
        stats = queue.stats()
        assert stats.dead == 1
