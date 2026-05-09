# Async Job Queue Pattern

A minimal, production-ready template for handling **long-running tasks** without HTTP timeouts.

Use this when your task takes longer than your reverse proxy's timeout (Cloudflare: 120s, nginx default: 60s, ALB: 60s). Drop in your own logic — LLM inference, video encoding, OCR pipelines, heavy report generation, anything.

---

## Architecture

```
Client ──POST /jobs──▶ FastAPI ──▶ Redis Queue ──▶ Celery Worker
Client ◀──WebSocket──  FastAPI ◀── Redis Pub/Sub ◀─────────────
```

```
                    ┌──────────────────────────────────┐
                    │       Reverse Proxy / CDN         │
                    │  (timeout N seconds — unchanged)  │
                    └─────────────────┬────────────────┘
                                      │ HTTPS (< 1s responses only)
                    ┌─────────────────▼────────────────┐
                    │          FastAPI Gateway           │
                    │                                    │
                    │  POST /jobs      → 202 {job_id}   │
                    │  GET  /jobs/{id} → poll status    │
                    │  WS   /jobs/{id}/ws → realtime    │
                    │  GET  /jobs/{id}/stream → SSE     │
                    └──────┬─────────────────────────┬──┘
                           │ enqueue     pub/sub notify│
               ┌───────────▼──────┐   ┌──────────────▼───┐
               │   Redis Queue    │   │   Redis State     │
               │ (Celery broker)  │   │  (job:* hashes)   │
               └───────────┬──────┘   └──────────────────┘
                           │ dequeue          ▲ update
               ┌───────────▼──────────────────┴──────────┐
               │             Celery Worker                 │
               │  No proxy — no timeout — retry on crash  │
               └──────────────────────────────────────────┘
```

---

## Quick Start

```bash
git clone <this-repo>
cd async-job-pattern

docker compose up --build
```

Open **http://localhost:8000** — submit a job and watch it complete in real-time.

Monitor workers at **http://localhost:5555** (Flower).

---

## Project Structure

```
async-job-pattern/
├── shared/
│   ├── models.py        # JobStatus enum, JobResult Pydantic model
│   ├── job_store.py     # Redis helpers: create / update / get job
│   └── settings.py      # REDIS_URL from env
├── api/
│   ├── main.py          # FastAPI: POST /jobs, GET, WS, SSE
│   └── static/
│       └── index.html   # Demo UI (WebSocket / SSE / Polling switcher)
├── worker/
│   ├── celery_app.py    # Celery init + production config
│   └── tasks.py         # ← PUT YOUR LOGIC HERE
├── Dockerfile           # Single image, role set by command
├── docker-compose.yml   # Local dev (api + worker + redis + flower)
└── requirements.txt
```

---

## Adapting to Your Use Case

### 1. Replace the task logic

Open [worker/tasks.py](worker/tasks.py) and replace `_run_job`:

```python
def _run_job(payload: dict, duration_seconds: int) -> dict:
    # Before: simulated sleep
    # After: your actual work

    result = call_your_llm(payload["prompt"])           # LLM
    # result = encode_video(payload["video_path"])      # Video
    # result = run_ocr_pipeline(payload["file_path"])   # OCR
    # result = generate_report(payload["report_id"])    # Reports

    return {"result": result}
```

### 2. Change the input schema

In [api/main.py](api/main.py), update `JobRequest` to match your input:

```python
class JobRequest(BaseModel):
    file_path: str          # or UploadFile for direct uploads
    prompt:    str = ""
    options:   dict = {}
```

### 3. Add intermediate progress updates (optional)

Inside `_run_job`, call `_sync_update` at any point to push progress to the client:

```python
_sync_update(job_id, status="processing", progress=0.4, step="Running OCR")
# ... do work ...
_sync_update(job_id, status="processing", progress=0.8, step="Calling LLM")
```

The demo UI picks up `progress` and `step` fields automatically.

---

## API Reference

| Method    | Path                  | Description                                |
|-----------|-----------------------|--------------------------------------------|
| `POST`    | `/jobs`               | Submit job → `202 { job_id, status }`      |
| `GET`     | `/jobs/{id}`          | Poll state → `{ status, result, error, … }`|
| `WS`      | `/jobs/{id}/ws`       | Real-time push (WebSocket)                 |
| `GET`     | `/jobs/{id}/stream`   | Real-time push (SSE — proxy-friendly)      |
| `GET`     | `/health`             | Health check                               |
| `GET`     | `/docs`               | Swagger UI                                 |

### Job lifecycle

```
pending → processing → done
                    ↘ failed  (retried up to 3 times)
```

### Example request / response

```bash
# Submit
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"payload": {"message": "hello"}, "duration_seconds": 5}'
# → {"job_id": "abc-123", "status": "pending"}

# Poll
curl http://localhost:8000/jobs/abc-123
# → {"job_id": "abc-123", "status": "done", "result": {...}, ...}
```

---

## Client Integration

### JavaScript (WebSocket)

```js
const { job_id } = await fetch('/jobs', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ payload: { message: 'hi' }, duration_seconds: 10 }),
}).then(r => r.json());

const ws = new WebSocket(`ws://localhost:8000/jobs/${job_id}/ws`);
ws.onmessage = ({ data }) => {
  const job = JSON.parse(data);
  console.log(job.status, job.result);
  if (job.status === 'done' || job.status === 'failed') ws.close();
};
```

### JavaScript (SSE — works through most proxies)

```js
const { job_id } = await fetch('/jobs', { method: 'POST', ... }).then(r => r.json());

const es = new EventSource(`/jobs/${job_id}/stream`);
es.onmessage = ({ data }) => {
  const job = JSON.parse(data);
  if (job.status === 'done' || job.status === 'failed') es.close();
};
```

### Python (polling)

```python
import httpx, time

r = httpx.post("http://localhost:8000/jobs", json={"payload": {}, "duration_seconds": 5})
job_id = r.json()["job_id"]

while True:
    job = httpx.get(f"http://localhost:8000/jobs/{job_id}").json()
    if job["status"] in ("done", "failed"):
        break
    time.sleep(2)

print(job["result"])
```

---

## Environment Variables

| Variable    | Default                  | Description                   |
|-------------|--------------------------|-------------------------------|
| `REDIS_URL` | `redis://redis:6379/0`   | Redis connection string       |

---

## Production Checklist

- [ ] Replace `_run_job` in [worker/tasks.py](worker/tasks.py) with your logic
- [ ] Update `JobRequest` in [api/main.py](api/main.py) to match your input
- [ ] Add authentication (API key / JWT) to the FastAPI routes
- [ ] Set `REDIS_URL` to a persistent Redis instance (not ephemeral)
- [ ] Scale workers independently: `docker compose up --scale worker=4`
- [ ] Set up Flower behind auth for production monitoring
- [ ] Configure `max_retries` and `default_retry_delay` per your SLA
- [ ] Add dead-letter handling for jobs that exhaust all retries

---

## Deploying to Kubernetes

```yaml
# api-deployment.yaml
containers:
  - name: api
    image: your-image:tag
    command: ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
    env:
      - name: REDIS_URL
        value: redis://redis-service:6379/0

# worker-deployment.yaml
containers:
  - name: worker
    image: your-image:tag   # same image, different command
    command: ["celery", "-A", "worker.celery_app", "worker", "--loglevel=info"]
    env:
      - name: REDIS_URL
        value: redis://redis-service:6379/0
```

Scale workers based on queue depth:
```bash
kubectl scale deployment worker --replicas=4
```

---

## License

MIT — see [LICENSE](LICENSE).
