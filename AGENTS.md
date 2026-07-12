# Job Engine — Agent Guide

## Project Structure

```
job_engine/           # Main package
├── __init__.py       # Public API exports
├── db.py             # SQLite connection, schema, WAL mode
├── models.py         # Job, DeadLetter, QueueStats dataclasses, Status enum
├── registry.py       # @job() decorator, handler dispatch
├── queue.py          # Enqueue, claim (atomic UPDATE...RETURNING), complete, fail
├── backoff.py        # Exponential backoff with jitter
├── dead_letter.py    # DLQ: move, replay, purge, list
├── worker.py         # Worker with claim-loop, lease renew, signal handling
├── cli.py            # Click commands (worker, queue, dead, api)
├── server.py         # FastAPI app + Jinja2/HTMX dashboard
└── templates/        # Web UI templates
    ├── index.html
    └── partials/     # HTMX partials (stats, jobs, dead)
        ├── stats.html
        ├── jobs.html
        └── dead.html
tests/                # Pytest test suite (35 tests)
examples/             # Example usage scripts
```

## Key Design Decisions

| Concept | Implementation |
|---|---|
| Durability | SQLite with WAL mode, synchronous=NORMAL |
| Atomic claim | `UPDATE ... SET status='running' WHERE id=(SELECT id FROM jobs WHERE ... LIMIT 1) RETURNING *` |
| Lease expiry | Workers set `leased_until = now + 60s`. Claims also check `status='running' AND leased_until < now` |
| Retry backoff | `min(BASE * 2^(attempt-1), MAX) * uniform(0.5, 1.5)` — default BASE=10s, MAX=3600s |
| Dead letter | Job moved to `dead_letters` table when `attempts >= max_attempts` |
| Idempotency | UNIQUE constraint on `jobs.idempotency`. `completed_idempotency` table tracks processed keys |
| Priority | Higher integer = processed first. Sorted `ORDER BY priority DESC, created_at ASC` |

## CLI Usage

```bash
job-engine --db path/to/db.db worker start --concurrency 4
job-engine --db path/to/db.db queue enqueue send_email --args user@example.com --kwargs '{"subject":"Hi"}'
job-engine --db path/to/db.db queue status
job-engine --db path/to/db.db queue inspect --status pending
job-engine --db path/to/db.db dead list
job-engine --db path/to/db.db dead replay <dead-id>
job-engine --db path/to/db.db api --port 8000
```

## API Endpoints (when server is running)

- `GET /api/status` — Queue statistics
- `GET /api/jobs` — List jobs (?status=&queue=&limit=)
- `POST /api/jobs` — Enqueue job (form data)
- `GET /api/jobs/{id}` — Get job details
- `GET /api/dead` — List dead letters
- `POST /api/dead/{id}/replay` — Replay dead letter
- `DELETE /api/dead` — Purge dead letters
- `GET /` — Web dashboard (HTMX auto-refresh)

## Tests

```bash
python3 -m pytest tests/ -v
```

## Conventions

- Handlers are registered with `@job("name")` decorator at module level
- Workers must be started in the same process as handler definitions (registry is in-process)
- Idempotency keys are optional; pass `idempotency="unique-key"` at enqueue time
- Jobs with `scheduled_at` in the future are not claimable until that time
- Failed jobs automatically get exponential backoff before retry
