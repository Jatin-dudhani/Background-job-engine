"""FastAPI application providing REST API and HTMX-powered web dashboard."""

import json
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from starlette import status as http_status

from job_engine.db import JobEngineDB
from job_engine.dead_letter import DeadLetterManager
from job_engine.models import Status
from job_engine.queue import Queue

TEMPLATE_DIR = Path(__file__).parent / "templates"


def _timestamp_to_str(ts: float | None) -> str:
    if ts is None:
        return "-"
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S")


def _parse_json_body(value: str, label: str):
    try:
        return json.loads(value)
    except json.JSONDecodeError as e:
        raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid JSON in {label}: {e}",
        )


def create_app(db_path: str = "job_engine.db") -> FastAPI:
    db = JobEngineDB(db_path)
    queue = Queue(db)
    dead_letter = DeadLetterManager(db)
    templates = Jinja2Templates(directory=str(TEMPLATE_DIR))
    templates.env.filters["timestamp_to_str"] = _timestamp_to_str

    app = FastAPI(title="Job Engine Dashboard")

    @app.exception_handler(ValueError)
    def value_error_handler(request: Request, exc: ValueError):
        return JSONResponse(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            content={"detail": str(exc)},
        )

    def _stats():
        s = queue.stats()
        return {
            "pending": s.pending,
            "running": s.running,
            "completed": s.completed,
            "failed": s.failed,
            "dead": s.dead,
            "scheduled": s.scheduled,
        }

    def _job_to_dict(j):
        return {
            "id": j.id,
            "queue": j.queue,
            "handler": j.handler,
            "args": j.args,
            "kwargs": j.kwargs,
            "priority": j.priority,
            "status": j.status.value,
            "scheduled_at": j.scheduled_at,
            "created_at": j.created_at,
            "started_at": j.started_at,
            "completed_at": j.completed_at,
            "attempts": j.attempts,
            "max_attempts": j.max_attempts,
            "last_error": j.last_error,
            "idempotency": j.idempotency,
        }

    @app.get("/api/status")
    def api_status():
        return _stats()

    @app.get("/api/jobs")
    def api_list_jobs(
        status: str | None = Query(None),
        queue_name: str | None = Query(None, alias="queue"),
        limit: int = Query(100),
    ):
        status_enum = Status(status) if status else None
        jobs = queue.list_jobs(status=status_enum, queue=queue_name, limit=limit)
        return [_job_to_dict(j) for j in jobs]

    @app.post("/api/jobs")
    def api_enqueue(
        handler: str = Form(...),
        queue_name: str = Form("default", alias="queue"),
        args: str = Form("[]"),
        kwargs: str = Form("{}"),
        priority: int = Form(0),
        delay: float = Form(0.0),
        max_attempts: int = Form(3),
        idempotency_key: str | None = Form(None),
    ):
        scheduled_at = None
        if delay > 0:
            scheduled_at = datetime.now(timezone.utc).timestamp() + delay
        job_id = queue.enqueue(
            handler=handler,
            queue=queue_name,
            args=_parse_json_body(args, "args"),
            kwargs=_parse_json_body(kwargs, "kwargs"),
            priority=priority,
            scheduled_at=scheduled_at,
            max_attempts=max_attempts,
            idempotency=idempotency_key,
        )
        return {"job_id": job_id}

    @app.get("/api/jobs/{job_id}")
    def api_get_job(job_id: str):
        job = queue.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return _job_to_dict(job)

    @app.get("/api/dead")
    def api_list_dead(queue_name: str | None = Query(None, alias="queue")):
        items = dead_letter.list_all(queue=queue_name)
        return [
            {
                "id": d.id,
                "queue": d.queue,
                "handler": d.handler,
                "args": d.args,
                "kwargs": d.kwargs,
                "priority": d.priority,
                "created_at": d.created_at,
                "died_at": d.died_at,
                "attempts": d.attempts,
                "max_attempts": d.max_attempts,
                "last_error": d.last_error,
            }
            for d in items
        ]

    @app.post("/api/dead/{dead_id}/replay")
    def api_replay_dead(dead_id: str):
        job_id = dead_letter.replay(dead_id)
        if job_id is None:
            raise HTTPException(status_code=404, detail="Dead letter not found")
        return {"job_id": job_id}

    @app.delete("/api/dead")
    def api_purge_dead(queue_name: str | None = Query(None, alias="queue")):
        dead_letter.purge(queue=queue_name)
        return {"ok": True}

    @app.get("/", response_class=HTMLResponse)
    def dashboard(request: Request):
        return templates.TemplateResponse(
            request, "index.html", {"stats": _stats()},
        )

    @app.get("/partials/stats", response_class=HTMLResponse)
    def partial_stats(request: Request):
        return templates.TemplateResponse(
            request, "partials/stats.html", {"stats": _stats()},
        )

    @app.get("/partials/jobs", response_class=HTMLResponse)
    def partial_jobs(
        request: Request,
        status: str | None = Query(None),
        queue_name: str | None = Query(None, alias="queue"),
    ):
        status_enum = Status(status) if status else None
        jobs = queue.list_jobs(status=status_enum, queue=queue_name, limit=50)
        return templates.TemplateResponse(
            request, "partials/jobs.html", {"jobs": jobs},
        )

    @app.get("/partials/dead", response_class=HTMLResponse)
    def partial_dead(request: Request, queue_name: str | None = Query(None, alias="queue")):
        items = dead_letter.list_all(queue=queue_name)
        return templates.TemplateResponse(
            request, "partials/dead.html", {"dead_items": items},
        )

    return app
