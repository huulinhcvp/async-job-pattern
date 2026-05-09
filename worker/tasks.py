"""
Generic worker task — replace the body of `_run_job` with your own logic.

The surrounding scaffold (state transitions, retry, pub/sub notify) stays the same
regardless of what the task actually does.
"""
import asyncio
import time

from redis.asyncio import Redis as AsyncRedis

from shared.job_store import update_job
from shared.settings import REDIS_URL
from worker.celery_app import celery_app


# ── Redis helper (sync wrapper for the async job_store) ──────────────────────

def _sync_update(job_id: str, **kwargs) -> None:
    """Call the async update_job from a sync Celery task."""
    async def _inner():
        r = AsyncRedis.from_url(REDIS_URL, decode_responses=True)
        try:
            await update_job(r, job_id, **kwargs)
        finally:
            await r.aclose()

    asyncio.run(_inner())


# ── Your task logic goes here ─────────────────────────────────────────────────

def _run_job(payload: dict, duration_seconds: int) -> dict:
    """
    Replace this function with your actual long-running work.

    Examples of what this could be:
      - Call an LLM / vLLM / Ollama API
      - Run OCR on a document
      - Encode a video
      - Generate a heavy report
      - Execute a multi-step ML pipeline

    The function receives the raw payload submitted by the client and should
    return a JSON-serialisable result dict.
    """

    # ── Demo: simulate work with intermediate progress updates ────────────────
    steps = [
        ("Validating input",    0.15),
        ("Processing data",     0.55),
        ("Finalising output",   0.85),
    ]

    step_duration = duration_seconds / len(steps)

    for step_name, progress in steps:
        # Optional: report intermediate progress to the client in real-time
        _sync_update(
            _run_job._current_job_id,   # set before calling, see below
            status="processing",
            progress=progress,
            step=step_name,
        )
        time.sleep(step_duration)

    # Return your actual result here
    return {
        "message":          f"Job completed after {duration_seconds}s",
        "received_payload": payload,
        "processed_at":     time.time(),
    }

    # ── End of demo — replace everything above with your logic ────────────────


# ── Celery task wrapper (do not modify) ──────────────────────────────────────

@celery_app.task(
    bind=True,
    name="worker.tasks.process_job",
    max_retries=3,
    default_retry_delay=30,
)
def process_job(self, job_id: str, payload: dict, duration_seconds: int = 10) -> None:
    """
    Celery task wrapper around your job logic.

    State machine:
      pending → processing → done
                           ↘ failed  (retried up to max_retries times)
    """
    try:
        _sync_update(job_id, status="processing", progress=0.0, step="Starting")

        # Pass job_id into the business logic so it can send progress updates
        _run_job._current_job_id = job_id
        result = _run_job(payload, duration_seconds)

        _sync_update(job_id, status="done", progress=1.0, result=result, step=None)

    except Exception as exc:
        _sync_update(job_id, status="failed", error=str(exc), step=None)
        raise self.retry(exc=exc)
