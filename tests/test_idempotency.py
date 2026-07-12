from job_engine.models import Status
from job_engine.registry import job, get_handler, dispatch


class TestIdempotency:
    def test_idempotency_check(self, queue):
        key = "email-42"
        assert not queue.check_idempotency(key)
        jid = queue.enqueue("test", idempotency=key)
        queue.claim_job()
        queue.complete_job(jid)
        assert queue.check_idempotency(key)

    def test_same_key_not_reprocessed(self, queue):
        key = "dedup-key"
        jid1 = queue.enqueue("test", idempotency=key)
        jid2 = queue.enqueue("test", idempotency=key)
        assert jid2 == jid1
        jobs = queue.list_jobs(status=Status.PENDING)
        assert len(jobs) == 1
        assert jobs[0].id == jid1

    def test_idempotency_after_dead_letter_replay(self, queue, dead_letter):
        key = "replay-key"
        jid = queue.enqueue("test", idempotency=key, max_attempts=1)
        queue.claim_job()
        queue.fail_job(jid, "err", [], dead_letter)
        replayed_id = dead_letter.replay(jid)
        assert replayed_id == jid
        job = queue.get_job(jid)
        assert job is not None
        assert job.idempotency == key
