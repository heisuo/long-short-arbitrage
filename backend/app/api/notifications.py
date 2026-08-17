from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import NotificationSetting, UserSession
from app.schemas.notifications import (
    NotificationSettingsResponse,
    NotificationSettingsUpdate,
    NotificationTestResponse,
)
from app.services.audit import add_audit_log
from app.services.notifications import (
    NotificationSettingsError,
    NotificationEvent,
    enqueue_notification,
    notification_settings_response,
    update_notification_settings,
)


router = APIRouter(prefix="/notifications", tags=["Notifications"])


@router.get("/settings", response_model=NotificationSettingsResponse)
def get_notification_settings(
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> NotificationSettingsResponse:
    return notification_settings_response(db.get(NotificationSetting, 1))


@router.patch("/settings", response_model=NotificationSettingsResponse)
def patch_notification_settings(
    payload: NotificationSettingsUpdate,
    request: Request,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> NotificationSettingsResponse:
    try:
        setting, token_changed = update_notification_settings(
            db, request.app.state.secret_box, payload
        )
    except NotificationSettingsError as error:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(error)) from error
    add_audit_log(
        db,
        event_type="notification.settings.update",
        result="success",
        actor_user_id=current.user_id,
        resource_type="notification_settings",
        resource_id=1,
        detail={
            "enabled": setting.enabled,
            "token_changed": token_changed,
            "quiet_minutes": setting.quiet_minutes,
        },
    )
    db.commit()
    db.refresh(setting)
    return notification_settings_response(setting)


@router.post(
    "/test",
    response_model=NotificationTestResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def queue_test_notification(
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> NotificationTestResponse:
    event = enqueue_notification(
        db,
        NotificationEvent(
            category="service",
            notification_type="service",
            environment="system",
            event_code="pushplus_test",
            summary="PushPlus 测试消息已进入持久队列",
            action="等待后台发送器处理",
            evictable=True,
        ),
        now=datetime.now(timezone.utc),
        deduplicate=False,
    )
    if event is None:
        setting = db.get(NotificationSetting, 1)
        if setting is not None and setting.enabled and setting.service_enabled:
            db.commit()
            raise HTTPException(status_code=503, detail="通知队列暂时无法接收新消息")
        raise HTTPException(status_code=422, detail="PushPlus 当前未启用")
    add_audit_log(
        db,
        event_type="notification.test.queue",
        result="success",
        actor_user_id=current.user_id,
        resource_type="notification_outbox",
        resource_id=event.id,
        detail={"status": "queued"},
    )
    db.commit()
    return NotificationTestResponse()
