"""Example: email-sending job with retry and dead-letter handling.

Usage:
    python examples/email_worker.py
"""
import logging
import time

from job_engine import JobEngineDB, Queue, Worker, job

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("example.email")


_sent_emails: list[str] = []


@job("send_email")
def send_email(to: str, subject: str, body: str):
    import random
    if random.random() < 0.4:
        raise RuntimeError("SMTP connection timeout")
    _sent_emails.append(to)
    logger.info("Email sent to %s: %s", to, subject)


if __name__ == "__main__":
    db = JobEngineDB("example_email.db")
    queue = Queue(db)

    for i in range(5):
        jid = queue.enqueue(
            "send_email",
            args=[f"user{i}@example.com", f"Hello #{i}", f"Body {i}"],
            max_attempts=3,
            idempotency=f"email-{i}",
        )
        logger.info("Enqueued: %s", jid[:8])

    worker = Worker(db, concurrency=2, poll_interval=0.5)
    logger.info("Worker started. Press Ctrl+C to stop.")
    try:
        worker.start()
    except KeyboardInterrupt:
        logger.info("Stopped.")
