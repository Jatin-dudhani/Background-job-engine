"""Your background job worker — add @job handlers, then run it.

Usage:
    python worker.py             # start processing jobs
    python worker.py enqueue     # enqueue sample jobs
    python worker.py status      # check queue + dead letters
    python worker.py api         # open web dashboard
"""

import logging
import os
import sys
import time

from job_engine import (
    DeadLetterManager, JobEngineDB, Queue, Worker, job,
)

DB = os.environ.get("JOB_ENGINE_DB", "queue.db")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("worker")


# ═══════════════════════════════════════════════════════════════
#  Your job handlers — add as many as you want
# ═══════════════════════════════════════════════════════════════

@job("send_email")
def send_email(to: str, subject: str, body: str = ""):
    logger.info("Email → %s: %s", to, subject)


@job("resize_image")
def resize_image(image_path: str, width: int = 800, height: int = 600):
    logger.info("Image  → %s → %dx%d", image_path, width, height)


@job("generate_report")
def generate_report(user_id: int, report_type: str = "summary"):
    logger.info("Report → user=%d type=%s", user_id, report_type)


@job("webhook")
def webhook(url: str, payload: dict):
    logger.info("Hook   → POST %s", url)


@job("flaky")
def flaky_task():
    """Demo: fails ~50% of the time to test retry → dead-letter."""
    import random
    if random.random() < 0.5:
        raise RuntimeError("Simulated network error")
    logger.info("Flaky  → OK")


@job("dedup_demo")
def dedup_demo(item_id: int):
    logger.info("Dedup  → processed item %d", item_id)


# ═══════════════════════════════════════════════════════════════
#  Sample enqueue
# ═══════════════════════════════════════════════════════════════

def enqueue():
    q = Queue(JobEngineDB(DB))
    now = time.time()

    jobs = [
        ("send_email",       ["alice@example.com", "Welcome!"],                             {"priority": 5}),
        ("send_email",       ["bob@example.com", "Invoice #42", "See attached."],            {"priority": 3}),
        ("resize_image",     ["/tmp/photo.jpg"],                                             {"kwargs": {"width": 1920, "height": 1080}}),
        ("generate_report",  [42],                                                           {"kwargs": {"report_type": "annual"}}),
        ("webhook",          ["https://api.example.com/hook"],                               {"kwargs": {"payload": {"event": "deploy"}}, "priority": 10}),
        ("flaky",            [],                                                             {"max_attempts": 3}),
        ("dedup_demo",       [1],                                                            {"idempotency": "item-1"}),
        ("dedup_demo",       [1],                                                            {"idempotency": "item-1"}),  # dedup
        ("send_email",       ["later@example.com", "Scheduled"],                             {"scheduled_at": now + 3600}),
    ]

    ids = []
    for handler, args, opts in jobs:
        jid = q.enqueue(handler, args=args, **opts)
        ids.append(jid)

    s = q.stats()
    logger.info("Enqueued %d jobs  (pending=%d  scheduled=%d)", len(jobs), s.pending, s.scheduled)
    for jid in ids:
        logger.info("  %s", jid[:8])
    logger.info("Run:  python worker.py")


# ═══════════════════════════════════════════════════════════════
#  Status
# ═══════════════════════════════════════════════════════════════

def status():
    db = JobEngineDB(DB)
    q = Queue(db)
    dead = DeadLetterManager(db)
    s = q.stats()
    print(f"Pending    {s.pending}")      # deliberate: status is user-facing output
    print(f"Running    {s.running}")
    print(f"Completed  {s.completed}")
    print(f"Scheduled  {s.scheduled}")
    print(f"Dead       {s.dead}")
    if s.dead:
        for d in dead.list_all():
            print(f"  dead  {d.id[:8]}  {d.handler}  ({d.attempts}/{d.max_attempts})  {d.last_error}")
    db.close()


# ═══════════════════════════════════════════════════════════════
#  CLI
# ═══════════════════════════════════════════════════════════════

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "worker"

    if cmd == "enqueue":
        enqueue()
        return

    if cmd == "status":
        status()
        return

    if cmd == "dead":
        db = JobEngineDB(DB)
        dead = DeadLetterManager(db)
        sub = sys.argv[2] if len(sys.argv) > 2 else "list"
        if sub == "list":
            for d in dead.list_all():
                logger.info("  %s  %s  (%d/%d)  %s", d.id, d.handler, d.attempts, d.max_attempts, d.last_error)
        elif sub == "purge":
            dead.purge()
            logger.info("Purged dead letters")
        elif sub == "replay" and len(sys.argv) > 3:
            jid = dead.replay(sys.argv[3])
            logger.info("Replayed → %s", jid[:8] if jid else "Not found")
        db.close()
        return

    if cmd == "api":
        import uvicorn
        from job_engine.server import create_app
        port = int(sys.argv[2]) if len(sys.argv) > 2 else 8000
        uvicorn.run(create_app(db_path=DB), host="127.0.0.1", port=port, log_level="info")
        return

    if cmd == "worker":
        db = JobEngineDB(DB)
        dead = DeadLetterManager(db)
        if dead.count():
            logger.warning("%d dead letter(s). Replay or purge them first:", dead.count())
            logger.warning("  python worker.py dead list")
        worker = Worker(db, concurrency=4, poll_interval=1.0)
        logger.info("Worker running  db=%s  concurrency=4  (Ctrl+C to stop)", DB)
        try:
            worker.start()
        except KeyboardInterrupt:
            logger.info("Stopped")
        finally:
            db.close()
        return

    print(__doc__)


if __name__ == "__main__":
    main()
