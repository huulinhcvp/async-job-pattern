from celery import Celery

from shared.settings import REDIS_URL

celery_app = Celery(
    "async_job_pattern",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=["worker.tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    # Acknowledge the task only after it finishes — safe retry on pod/process restart
    task_acks_late=True,
    # One task at a time per worker thread.
    # Critical when tasks are slow (LLM, video, heavy I/O): prevents a worker
    # from grabbing more tasks than it can actually run concurrently.
    worker_prefetch_multiplier=1,
)
