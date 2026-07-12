import json

from job_engine.dead_letter import DeadLetterManager


class TestDeadLetterManager:
    def test_move_to_dead(self, queue, dead_letter):
        jid = queue.enqueue("test", max_attempts=1)
        queue.claim_job()
        dead_letter.move_to_dead(jid, "oops", [{"attempt": 1, "error": "oops"}])
        assert queue.get_job(jid) is None
        items = dead_letter.list_all()
        assert len(items) == 1
        assert items[0].last_error == "oops"

    def test_replay_returns_job_to_queue(self, queue, dead_letter):
        jid = queue.enqueue("test", max_attempts=1)
        queue.claim_job()
        dead_letter.move_to_dead(jid, "oops", [])
        replayed_id = dead_letter.replay(jid)
        assert replayed_id == jid
        job = queue.get_job(jid)
        assert job is not None
        assert job.status.value == "pending"
        assert dead_letter.list_all() == []

    def test_replay_unknown(self, dead_letter):
        result = dead_letter.replay("nonexistent")
        assert result is None

    def test_purge_all(self, queue, dead_letter):
        for _ in range(3):
            jid = queue.enqueue("test", max_attempts=1)
            queue.claim_job()
            dead_letter.move_to_dead(jid, "err", [])
        dead_letter.purge()
        assert dead_letter.count() == 0

    def test_purge_by_queue(self, queue, dead_letter):
        for q in ["a", "b"]:
            jid = queue.enqueue("test", queue=q, max_attempts=1)
            queue.claim_job(queue_name=q)
            dead_letter.move_to_dead(jid, "err", [])
        dead_letter.purge(queue="a")
        assert dead_letter.count() == 1

    def test_preserves_args_kwargs(self, queue, dead_letter):
        jid = queue.enqueue("test", args=[1, 2], kwargs={"x": 3}, max_attempts=1)
        queue.claim_job()
        dead_letter.move_to_dead(jid, "err", [])
        items = dead_letter.list_all()
        assert items[0].args == [1, 2]
        assert items[0].kwargs == {"x": 3}
