from enum import Enum
from typing import Any
from pydantic import BaseModel


class JobStatus(str, Enum):
    PENDING    = "pending"
    PROCESSING = "processing"
    DONE       = "done"
    FAILED     = "failed"


class JobResult(BaseModel):
    job_id:     str
    status:     JobStatus
    result:     Any | None = None
    error:      str | None = None
    created_at: float
    updated_at: float
