import json
from typing import Any

from sqlalchemy.orm import Session

from app.core.logging import redact_sensitive
from app.models import AuditLog


def add_audit_log(
    session: Session,
    *,
    event_type: str,
    result: str,
    actor_user_id: int | None,
    resource_type: str | None = None,
    resource_id: str | int | None = None,
    detail: dict[str, Any] | None = None,
) -> None:
    safe_detail = redact_sensitive(detail or {})
    session.add(
        AuditLog(
            event_type=event_type,
            result=result,
            actor_user_id=actor_user_id,
            resource_type=resource_type,
            resource_id=str(resource_id) if resource_id is not None else None,
            redacted_detail=json.dumps(safe_detail, ensure_ascii=False, sort_keys=True),
        )
    )

