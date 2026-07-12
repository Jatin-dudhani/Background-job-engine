# Job Engine

A durable, priority-based background job engine for Python with dead-letter recovery, exponential backoff retries, and idempotency support.

## Features

- **Durable** — SQLite-backed with WAL mode; no lost jobs on crash
- **Atomic claims** — `UPDATE ... RETURNING *` prevents double-processing
- **Priority queues** — Higher integer = processed first
- **Scheduled jobs** — Future-dated jobs are invisible until their time
- **Retry with backoff** — Exponential backoff with jitter (10s base, 1h cap)
- **Dead-letter queue** — Jobs that exhaust retries are archived for replay or purge
- **Lease-based workers** — Workers hold leases; expired leases are reclaimed
- **Idempotency** — Deduplicate by unique key (optional)
- **Web dashboard** — FastAPI + Jinja2 + HTMX auto-refreshing UI
- **CLI** — Full control via `job-engine` command

## Quick Start

```bash
pip install job-engine

# Start a worker (requires handler registration)
job-engine --db myqueue.db worker start --concurrency 4

# Enqueue a job
job-engine --db myqueue.db queue enqueue send_email user@example.com --kwargs '{"subject":"Hello"}'

# Check status
job-engine --db myqueue.db queue status

# Launch web dashboard
job-engine --db myqueue.db api --port 8000
```

## Architecture

```
┌──────────┐     ┌──────────┐     ┌───────────┐
│  Client  │────▶│  Queue   │────▶│  Worker   │
│ (CLI/API)│     │ (SQLite) │     │ (threads) │
└──────────┘     └────┬─────┘     └───────────┘
                      │ exhausted
                      ▼
              ┌───────────────┐
              │ Dead Letter   │──▶ replay/purge
              └───────────────┘
```

## Project Structure

```
job_engine/
├── db.py          # SQLite connection, schema, WAL mode
├── models.py      # Job, DeadLetter, QueueStats dataclasses
├── registry.py    # @job() decorator, handler dispatch
├── queue.py       # Enqueue, claim, complete, fail, cancel
├── backoff.py     # Exponential backoff with jitter
├── dead_letter.py # DLQ: move, replay, purge, list
├── worker.py      # Worker with claim-loop, lease renew, signal handling
├── cli.py         # Click commands
├── server.py      # FastAPI app + Jinja2/HTMX dashboard
└── templates/     # Web UI templates
```

## Handler Registration

```python
from job_engine.registry import job

@job("send_email")
def send_email(to: str, subject: str, body: str = ""):
    logger.info("Sending email to %s: %s", to, subject)

# Workers must be started in the process where handlers are registered
```

## API Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/api/status` | GET | Queue statistics |
| `/api/jobs` | GET | List jobs (?status=&queue=&limit=) |
| `/api/jobs` | POST | Enqueue job (form data) |
| `/api/jobs/{id}` | GET | Get job details |
| `/api/dead` | GET | List dead letters |
| `/api/dead/{id}/replay` | POST | Replay dead letter |
| `/api/dead` | DELETE | Purge dead letters |
| `/` | GET | Web dashboard |

## Configuration

- `JOB_ENGINE_DB` env var — default database path
- Backoff: `BASE=10s`, `MAX=3600s` (configurable in `backoff.py`)
- Lease duration: 60s default, renews every 30s
- Concurrency: configurable per worker (`-c` flag)

## Tests

```bash
python3 -m pytest tests/ -v
```

## License

MIT
