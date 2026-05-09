import json
import time

from redis.asyncio import Redis


async def create_job(r: Redis, job_id: str, meta: dict) -> None:
    payload = {
        "job_id":     job_id,
        "status":     "pending",
        "result":     None,
        "error":      None,
        "created_at": time.time(),
        "updated_at": time.time(),
        **meta,
    }
    await r.hset(f"job:{job_id}", mapping={"data": json.dumps(payload)})
    await r.expire(f"job:{job_id}", 86400)  # auto-clean after 24h


async def update_job(r: Redis, job_id: str, **kwargs) -> None:
    raw = await r.hget(f"job:{job_id}", "data")
    if not raw:
        return
    data = json.loads(raw)
    data.update({"updated_at": time.time(), **kwargs})
    await r.hset(f"job:{job_id}", mapping={"data": json.dumps(data)})
    # Notify any WebSocket subscribers listening on this job's channel
    await r.publish(f"job:{job_id}", json.dumps(data))


async def get_job(r: Redis, job_id: str) -> dict | None:
    raw = await r.hget(f"job:{job_id}", "data")
    return json.loads(raw) if raw else None
