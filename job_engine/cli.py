"""Click-based command-line interface for the job engine."""

import json
import logging
import os
import sys
from datetime import datetime, timezone

import click

from job_engine.db import JobEngineDB
from job_engine.dead_letter import DeadLetterManager
from job_engine.queue import Queue
from job_engine.worker import Worker

DEFAULT_DB_PATH = os.environ.get("JOB_ENGINE_DB", "job_engine.db")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def _parse_json(value: str | None, label: str) -> dict | list:
    if not value:
        return {} if label == "kwargs" else []
    try:
        return json.loads(value)
    except json.JSONDecodeError as e:
        click.echo(f"Error: {label} is not valid JSON — {e}", err=True)
        sys.exit(1)


@click.group()
@click.option("--db", default=DEFAULT_DB_PATH, help="SQLite database path", show_default=True)
@click.pass_context
def cli(ctx, db):
    """Reliable background job queue with dead-letter recovery."""
    ctx.ensure_object(dict)
    ctx.obj["db_path"] = db


def _get_queue(ctx):
    db = JobEngineDB(ctx.obj["db_path"])
    return Queue(db), db


@cli.group()
def worker():
    """Manage workers."""


@worker.command("start")
@click.option("--queue", "-q", default=None, help="Queue name to consume from")
@click.option("--concurrency", "-c", default=1, type=int, help="Number of concurrent workers", show_default=True)
@click.option("--poll-interval", default=1.0, type=float, help="Poll interval (seconds)", show_default=True)
@click.option("--lease-duration", default=60.0, type=float, help="Lease duration (seconds)", show_default=True)
@click.pass_context
def worker_start(ctx, queue, concurrency, poll_interval, lease_duration):
    """Start a worker that processes jobs."""
    db = JobEngineDB(ctx.obj["db_path"])
    Worker(
        db,
        queue_name=queue,
        concurrency=concurrency,
        poll_interval=poll_interval,
        lease_duration=lease_duration,
    ).start()


@cli.group()
def queue():
    """Manage job queues."""


@queue.command("enqueue")
@click.argument("handler")
@click.argument("args", nargs=-1)
@click.option("--queue", "-q", default="default", help="Queue name")
@click.option("--priority", "-p", default=0, type=int, help="Priority (higher = more important)", show_default=True)
@click.option("--delay", default=0.0, type=float, help="Delay in seconds before job becomes available")
@click.option("--max-attempts", default=3, type=int, help="Maximum retry attempts", show_default=True)
@click.option("--idempotency-key", default=None, help="Idempotency key for deduplication")
@click.option("--kwargs", default=None, help="JSON object of keyword arguments")
@click.pass_context
def queue_enqueue(ctx, handler, args, queue, priority, delay, max_attempts, idempotency_key, kwargs):
    """Enqueue a new job."""
    q, db = _get_queue(ctx)
    parsed_kwargs = _parse_json(kwargs, "kwargs")
    scheduled_at = None
    if delay > 0:
        scheduled_at = datetime.now(timezone.utc).timestamp() + delay
    try:
        job_id = q.enqueue(
            handler=handler,
            queue=queue,
            args=list(args),
            kwargs=parsed_kwargs,
            priority=priority,
            scheduled_at=scheduled_at,
            max_attempts=max_attempts,
            idempotency=idempotency_key,
        )
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)
    click.echo(job_id)


@queue.command("status")
@click.pass_context
def queue_status(ctx):
    """Show queue statistics."""
    q, db = _get_queue(ctx)
    stats = q.stats()
    click.echo(f"Pending:   {stats.pending}")
    click.echo(f"Running:   {stats.running}")
    click.echo(f"Completed: {stats.completed}")
    click.echo(f"Failed:    {stats.failed}")
    click.echo(f"Scheduled: {stats.scheduled}")
    click.echo(f"Dead:      {stats.dead}")


@queue.command("inspect")
@click.option("--status", "-s", default=None, help="Filter by status (pending, running, completed, failed)")
@click.option("--queue", "-q", default=None, help="Filter by queue name")
@click.option("--limit", "-l", default=100, type=int, help="Maximum jobs to show", show_default=True)
@click.pass_context
def queue_inspect(ctx, status, queue, limit):
    """List jobs with optional filters."""
    q, db = _get_queue(ctx)
    from job_engine.models import Status
    status_enum = Status(status) if status else None
    jobs = q.list_jobs(status=status_enum, queue=queue, limit=limit)
    if not jobs:
        click.echo("No jobs found.")
        return
    for j in jobs:
        scheduled = ""
        if j.scheduled_at and j.scheduled_at > datetime.now(timezone.utc).timestamp():
            scheduled = " (scheduled)"
        click.echo(
            f"{j.id[:8]}  {j.handler:20s}  {j.status.value:10s}  "
            f"attempts={j.attempts}/{j.max_attempts}  "
            f"priority={j.priority}{scheduled}"
        )


@queue.command("cancel")
@click.argument("job-id")
@click.pass_context
def queue_cancel(ctx, job_id):
    """Cancel a pending job by ID."""
    q, db = _get_queue(ctx)
    if q.cancel_job(job_id):
        click.echo(f"Job {job_id[:8]} cancelled.")
    else:
        click.echo(f"Job {job_id[:8]} not found or not pending.", err=True)


@cli.group()
def dead():
    """Manage dead-letter queue."""


@dead.command("list")
@click.option("--queue", "-q", default=None, help="Filter by queue name")
@click.pass_context
def dead_list(ctx, queue):
    """List dead-letter jobs."""
    db = JobEngineDB(ctx.obj["db_path"])
    items = DeadLetterManager(db).list_all(queue=queue)
    if not items:
        click.echo("No dead letters.")
        return
    for d in items:
        click.echo(
            f"{d.id[:8]}  {d.handler:20s}  attempts={d.attempts}/{d.max_attempts}  "
            f"error={d.last_error or ''}"
        )


@dead.command("replay")
@click.argument("dead-id")
@click.pass_context
def dead_replay(ctx, dead_id):
    """Replay a dead-letter job back to the queue."""
    db = JobEngineDB(ctx.obj["db_path"])
    job_id = DeadLetterManager(db).replay(dead_id)
    if job_id:
        click.echo(f"Replayed dead letter {dead_id[:8]} as job {job_id[:8]}")
    else:
        click.echo(f"Dead letter {dead_id[:8]} not found.", err=True)


@dead.command("purge")
@click.option("--queue", "-q", default=None, help="Queue name to purge (omit for all)")
@click.pass_context
def dead_purge(ctx, queue):
    """Purge dead-letter jobs."""
    db = JobEngineDB(ctx.obj["db_path"])
    DeadLetterManager(db).purge(queue=queue)
    click.echo("Dead letters purged.")


@cli.command("api")
@click.option("--host", default="127.0.0.1", help="Bind address", show_default=True)
@click.option("--port", default=8000, type=int, help="Port", show_default=True)
@click.pass_context
def api_start(ctx, host, port):
    """Start the HTTP API and web dashboard."""
    import uvicorn
    from job_engine.server import create_app
    app = create_app(db_path=ctx.obj["db_path"])
    click.echo(f"Dashboard: http://{host}:{port}")
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    cli()
