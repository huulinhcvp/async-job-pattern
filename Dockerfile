FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Default command runs the API server.
# Override in docker-compose / K8s to run the worker instead:
#   command: celery -A worker.celery_app worker --loglevel=info
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
