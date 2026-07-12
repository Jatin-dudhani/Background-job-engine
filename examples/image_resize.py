"""Example: image resizing with idempotency.

Demonstrates partial-completion safety: re-running produces the same result.
"""
import hashlib
import logging
import time
from pathlib import Path

from job_engine import JobEngineDB, Queue, Worker, job

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("example.resize")

_processed_checksums: set[str] = set()


@job("resize_image")
def resize_image(image_path: str, width: int, height: int):
    path = Path(image_path)
    if not path.exists():
        raise FileNotFoundError(f"Image not found: {image_path}")

    content = path.read_bytes()
    checksum = hashlib.sha256(content + str(width).encode() + str(height).encode()).hexdigest()

    if checksum in _processed_checksums:
        logger.info("SKIP %s → %dx%d (already processed)", image_path, width, height)
        return

    time.sleep(0.2)
    _processed_checksums.add(checksum)
    logger.info("RESIZE %s → %dx%d (checksum=%s)", image_path, width, height, checksum[:8])


def demo_idempotency():
    db = JobEngineDB("example_resize.db")
    queue = Queue(db)

    tmp = Path("/tmp/demo_image.jpg")
    tmp.write_text("fake-image-content")

    key = f"resize-{hashlib.sha256(b'demo').hexdigest()}"
    for _ in range(2):
        jid = queue.enqueue(
            "resize_image",
            args=[str(tmp), 800, 600],
            idempotency=key,
        )
        logger.info("Enqueued: %s (idempotency=%s)", jid[:8], key[:8])

    worker = Worker(db, concurrency=1, poll_interval=0.3)
    logger.info("Worker processing...")
    try:
        t = time.time()
        while time.time() - t < 5:
            job = queue.claim_job(lease_duration=5)
            if job is None:
                break
            if job.idempotency and queue.check_idempotency(job.idempotency):
                logger.info("SKIP (idempotency check): %s", job.id[:8])
                queue.complete_job(job.id)
            else:
                resize_image(*job.args, **job.kwargs)
                queue.complete_job(job.id)
        tmp.unlink(missing_ok=True)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    demo_idempotency()
