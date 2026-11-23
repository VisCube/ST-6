from datetime import datetime
from uuid import UUID

from pydantic import BaseModel


class JobRequest(BaseModel):
    text: str


class JobTask(JobRequest):
    id: UUID


class JobCompleted(BaseModel):
    id: UUID
    result: dict[str, int]
    completedAt: datetime
