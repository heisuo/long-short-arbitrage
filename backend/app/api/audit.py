import json

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session
from app.models import AuditLog, UserSession
from app.schemas.audit import AuditLogResponse


router = APIRouter(prefix="/audit-logs", tags=["audit logs"])


@router.get("", response_model=list[AuditLogResponse])
def list_audit_logs(
    limit: int = Query(default=100, ge=1, le=500),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[AuditLogResponse]:
    logs = list(
        db.scalars(select(AuditLog).order_by(AuditLog.created_at.desc()).limit(limit))
    )
    return [
        AuditLogResponse(
            id=log.id,
            event_type=log.event_type,
            result=log.result,
            resource_type=log.resource_type,
            resource_id=log.resource_id,
            detail=json.loads(log.redacted_detail or "{}"),
            created_at=log.created_at,
        )
        for log in logs
    ]

