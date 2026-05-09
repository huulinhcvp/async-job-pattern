"""
Async Job Queue Pattern — API Gateway

Endpoints:
  POST /jobs          Submit a job → 202 { job_id }
  GET  /jobs/{id}     Poll job status / result
  WS   /jobs/{id}/ws  Real-time push when status changes
  GET  /jobs/{id}/stream  SSE alternative to WebSocket
"""
import json
import uuid
from pathlib import Path

from celery import Celery
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.requests import Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from redis.asyncio import Redis as AsyncRedis

from shared.job_store import create_job, get_job
from shared.settings import REDIS_URL

app = FastAPI(
    title="Async Job Queue Pattern",
    description="Generic pattern for handling long-running tasks without HTTP timeout.",
    version="1.0.0",
)

_STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=str(_STATIC)), name="static")

_redis: AsyncRedis | None = None
_celery = Celery(broker=REDIS_URL, backend=REDIS_URL)


@app.on_event("startup")
async def _startup() -> None:
    global _redis
    _redis = AsyncRedis.from_url(REDIS_URL, decode_responses=True)


@app.on_event("shutdown")
async def _shutdown() -> None:
    if _redis:
        await _redis.aclose()


# ── Health ───────────────────────────────────────────────────────────────────

@app.get("/health", include_in_schema=False)
async def health() -> dict:
    return {"status": "ok"}


# ── UI ───────────────────────────────────────────────────────────────────────

@app.get("/", include_in_schema=False)
async def index() -> FileResponse:
    return FileResponse(str(_STATIC / "index.html"))


# ── Job submission ────────────────────────────────────────────────────────────

class JobRequest(BaseModel):
    """
    Replace the fields below with whatever input your task needs.
    `duration_seconds` is kept here only for the demo worker simulation.
    """
    payload: dict = {}
    duration_seconds: int = 10  # how long the simulated task runs


@app.post(
    "/jobs",
    status_code=202,
    summary="Submit a long-running job",
    tags=["jobs"],
    responses={202: {"description": "Job accepted — returns job_id immediately"}},
)
async def submit_job(body: JobRequest) -> dict:
    job_id = str(uuid.uuid4())

    await create_job(_redis, job_id, {
        "payload":          body.payload,
        "duration_seconds": body.duration_seconds,
    })

    # Fire-and-forget: worker picks this up independently of the HTTP request
    _celery.send_task(
        "worker.tasks.process_job",
        args=[job_id, body.payload, body.duration_seconds],
    )

    return {"job_id": job_id, "status": "pending"}


# ── Polling ───────────────────────────────────────────────────────────────────

@app.get(
    "/jobs/{job_id}",
    summary="Poll job status",
    tags=["jobs"],
)
async def get_job_status(job_id: str) -> dict:
    job = await get_job(_redis, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


# ── WebSocket push ────────────────────────────────────────────────────────────

@app.websocket("/jobs/{job_id}/ws")
async def job_websocket(websocket: WebSocket, job_id: str) -> None:
    """
    Subscribe to real-time status updates for a job.
    The server sends a JSON message every time the job state changes,
    then closes the connection when the job reaches done or failed.
    """
    await websocket.accept()

    # Push current state immediately so the client doesn't wait for the first event
    job = await get_job(_redis, job_id)
    if job:
        await websocket.send_text(json.dumps(job))
        if job["status"] in ("done", "failed"):
            await websocket.close()
            return

    pubsub = _redis.pubsub()
    await pubsub.subscribe(f"job:{job_id}")
    try:
        async for message in pubsub.listen():
            if message["type"] != "message":
                continue
            await websocket.send_text(message["data"])
            data = json.loads(message["data"])
            if data["status"] in ("done", "failed"):
                break
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(f"job:{job_id}")
        await pubsub.aclose()

    await websocket.close()


# ── SSE push (alternative to WebSocket) ──────────────────────────────────────

from starlette.responses import StreamingResponse


@app.get(
    "/jobs/{job_id}/stream",
    summary="SSE stream for job status (alternative to WebSocket)",
    tags=["jobs"],
)
async def job_sse(job_id: str, request: Request) -> StreamingResponse:
    """
    Server-Sent Events alternative — works through proxies that block WebSocket.
    Client: new EventSource('/jobs/{id}/stream')
    """
    async def event_stream():
        job = await get_job(_redis, job_id)
        if job:
            yield f"data: {json.dumps(job)}\n\n"
            if job["status"] in ("done", "failed"):
                return

        pubsub = _redis.pubsub()
        await pubsub.subscribe(f"job:{job_id}")
        try:
            async for message in pubsub.listen():
                if await request.is_disconnected():
                    break
                if message["type"] != "message":
                    continue
                yield f"data: {message['data']}\n\n"
                data = json.loads(message["data"])
                if data["status"] in ("done", "failed"):
                    break
        finally:
            await pubsub.unsubscribe(f"job:{job_id}")
            await pubsub.aclose()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # disable nginx buffering
        },
    )
