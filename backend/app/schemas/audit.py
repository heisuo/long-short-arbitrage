from datetime import datetime
from typing import Any

from pydantic import BaseModel


class AuditLogResponse(BaseModel):
    id: int
    event_type: str
    result: str
    resource_type: str | None
    resource_id: str | None
    detail: dict[str, Any]
    created_at: datetime

