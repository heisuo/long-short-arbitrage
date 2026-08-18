from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.security import SecretBox
from app.models import NotificationOutbox, NotificationSetting
from app.services.pushplus_client import PushPlusSendResult
from app.schemas.notifications import (
    NotificationSettingsResponse,
    NotificationSettingsUpdate,
)


_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{16,128}\Z")
_EVENT_CODE_RE = re.compile(r"[a-z0-9][a-z0-9_.:-]{0,119}\Z")
_INCIDENT_SCOPE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}\Z")
_SECRET_LIKE_RE = re.compile(
    r"(?<![A-Za-z0-9_-])"
    r"(?=[A-Za-z0-9_-]{16,128}(?![A-Za-z0-9_-]))"
    r"(?=[A-Za-z0-9_-]*\d)"
    r"[A-Za-z0-9_-]{16,128}"
    r"(?![A-Za-z0-9_-])"
)
_OUTBOX_CAPACITY = 10_000
_EXECUTION_ERROR_QUIET_MINUTES = 10
_CATEGORY_SWITCH = {
    "transaction": "transaction_enabled",
    "network": "network_enabled",
    "risk": "risk_enabled",
    "service": "service_enabled",
}
_NOTIFICATION_PROFILE = {
    "position_change": ("transaction", "仓位变动", "normal"),
    "execution_error": ("transaction", "交易异常", "critical"),
    "network": ("network", "网络与恢复", "high"),
    "risk": ("risk", "风险告警", "critical"),
    "service": ("service", "服务故障", "high"),
}


def is_mandatory_execution_error(event_code: object) -> bool:
    return isinstance(event_code, str) and event_code.startswith("live_execution_")


class NotificationSettingsError(ValueError):
    pass


@dataclass(frozen=True)
class NotificationEvent:
    category: str
    notification_type: str
    environment: str
    event_code: str
    summary: str
    action: str
    strategy_id: int | None = None
    strategy_name: str | None = None
    symbol: str | None = None
    side: str | None = None
    evictable: bool = False
    headline: str | None = None
    incident_scope: str | None = None


def _safe_notification_text(value: object, *, name: str, maximum: int) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} is invalid")
    normalized = " ".join(value.split())
    if not normalized or len(normalized) > maximum or "\x00" in normalized:
        raise ValueError(f"{name} is invalid")
    return _SECRET_LIKE_RE.sub("[已脱敏]", normalized)


def _validate_event(event: NotificationEvent) -> NotificationEvent:
    if not isinstance(event, NotificationEvent):
        raise ValueError("notification event is invalid")
    if event.category not in _CATEGORY_SWITCH:
        raise ValueError("notification category is invalid")
    profile = _NOTIFICATION_PROFILE.get(event.notification_type)
    if profile is None or profile[0] != event.category:
        raise ValueError("notification type and category conflict")
    if event.environment not in {"testnet", "live", "system"}:
        raise ValueError("notification environment is invalid")
    if event.side not in {None, "long", "short"}:
        raise ValueError("notification side is invalid")
    if event.strategy_id is not None and (
        type(event.strategy_id) is not int or event.strategy_id <= 0
    ):
        raise ValueError("notification strategy identity is invalid")
    if type(event.evictable) is not bool:
        raise ValueError("notification evictable flag is invalid")
    if event.evictable and event.category in {"transaction", "risk"}:
        raise ValueError("critical notification cannot be evictable")
    if _EVENT_CODE_RE.fullmatch(event.event_code) is None:
        raise ValueError("notification event code is invalid")
    if event.notification_type == "execution_error":
        if (
            event.incident_scope is None
            or _INCIDENT_SCOPE_RE.fullmatch(event.incident_scope) is None
        ):
            raise ValueError("execution error incident scope is invalid")
    elif event.incident_scope is not None:
        raise ValueError("incident scope is only valid for execution errors")
    return NotificationEvent(
        category=event.category,
        notification_type=event.notification_type,
        environment=event.environment,
        event_code=event.event_code,
        summary=_safe_notification_text(event.summary, name="summary", maximum=500),
        action=_safe_notification_text(event.action, name="action", maximum=500),
        strategy_id=event.strategy_id,
        strategy_name=None
        if event.strategy_name is None
        else _safe_notification_text(
            event.strategy_name, name="strategy_name", maximum=160
        ),
        symbol=None
        if event.symbol is None
        else _safe_notification_text(event.symbol, name="symbol", maximum=80),
        side=event.side,
        evictable=event.evictable,
        headline=None
        if event.headline is None
        else _safe_notification_text(event.headline, name="headline", maximum=80),
        incident_scope=None
        if event.incident_scope is None
        else _safe_notification_text(
            event.incident_scope, name="incident_scope", maximum=80
        ),
    )


def _notification_presentation(event: NotificationEvent) -> tuple[str, str]:
    _category, label, priority = _NOTIFICATION_PROFILE[event.notification_type]
    parts = [label]
    if event.symbol is not None:
        parts.append(event.symbol)
    parts.append(event.headline or event.event_code)
    return " · ".join(parts), priority


def _notification_body(
    event: NotificationEvent, *, occurred_at: datetime, repeat_count: int
) -> str:
    environment = {"testnet": "TestNet", "live": "正式盘", "system": "系统"}[
        event.environment
    ]
    direction = {None: "系统", "long": "多", "short": "空"}[event.side]
    return "\n".join(
        (
            f"环境：{environment}",
            f"策略：{event.strategy_name or '系统'}",
            f"币种：{event.symbol or '无'}",
            f"方向：{direction}",
            f"事件摘要：{event.summary}",
            f"系统动作：{event.action}",
            f"发生时间：{occurred_at.astimezone(timezone.utc).isoformat()}",
            f"重复次数：{repeat_count}",
        )
    )


def _reserve_outbox_capacity(
    session: Session,
    setting: NotificationSetting,
    *,
    capacity: int,
) -> bool:
    """Bound active backlog without ever evicting transaction or risk events."""

    active_statuses = ("pending", "retry", "dispatching")
    active_count = session.scalar(
        select(func.count(NotificationOutbox.id)).where(
            NotificationOutbox.status.in_(active_statuses)
        )
    )
    if active_count < capacity:
        return True
    disposable = session.scalar(
        select(NotificationOutbox)
        .where(
            NotificationOutbox.evictable.is_(True),
            NotificationOutbox.status.in_(("pending", "retry")),
        )
        .order_by(NotificationOutbox.occurred_at, NotificationOutbox.id)
        .limit(1)
    )
    if disposable is not None:
        session.delete(disposable)
        setting.dropped_count += 1
        session.flush()
        return True
    setting.dropped_count += 1
    session.flush()
    return False


def enqueue_notification(
    session: Session,
    event: NotificationEvent,
    *,
    now: datetime | None = None,
    deduplicate: bool = True,
    capacity: int = _OUTBOX_CAPACITY,
) -> NotificationOutbox | None:
    """Persist an enabled notification without performing network I/O."""

    event = _validate_event(event)
    title, priority = _notification_presentation(event)
    occurred_at = now or datetime.now(timezone.utc)
    if occurred_at.tzinfo is None or occurred_at.utcoffset() is None:
        raise ValueError("notification clock must be timezone-aware")
    occurred_at = occurred_at.astimezone(timezone.utc)
    if type(deduplicate) is not bool:
        raise ValueError("notification deduplication flag is invalid")
    if type(capacity) is not int or not 1 <= capacity <= 1_000_000:
        raise ValueError("notification outbox capacity is invalid")
    setting = session.get(NotificationSetting, 1)
    if setting is None or not setting.enabled:
        return None
    if (
        not getattr(setting, _CATEGORY_SWITCH[event.category])
        and not is_mandatory_execution_error(event.event_code)
    ):
        return None
    identity_scope = (
        event.incident_scope
        if event.notification_type == "execution_error"
        else event.side
    )
    dedup_key = (
        f"{event.strategy_id or 'system'}:"
        f"{identity_scope or 'none'}:{event.event_code}"
    )
    existing = None
    if deduplicate:
        query = select(NotificationOutbox).where(
            NotificationOutbox.dedup_key == dedup_key,
            NotificationOutbox.occurred_at <= occurred_at,
        )
        if event.notification_type != "position_change":
            quiet_minutes = (
                _EXECUTION_ERROR_QUIET_MINUTES
                if event.notification_type == "execution_error"
                else setting.quiet_minutes
            )
            query = query.where(
                NotificationOutbox.occurred_at
                >= occurred_at - timedelta(minutes=quiet_minutes)
            )
        existing = session.scalar(
            query.order_by(
                NotificationOutbox.occurred_at.desc(),
                NotificationOutbox.id.desc(),
            ).limit(1)
        )
    if existing is not None and event.notification_type == "position_change":
        return existing
    if existing is not None and event.notification_type == "execution_error":
        if existing.status == "dispatching":
            return existing
        existing.repeat_count += 1
        if existing.status in {"pending", "retry"}:
            existing.body = _notification_body(
                event,
                occurred_at=existing.occurred_at,
                repeat_count=existing.repeat_count,
            )
        session.flush()
        return existing
    if existing is not None and existing.status in {"pending", "retry"}:
        existing.repeat_count += 1
        existing.body = _notification_body(
            event,
            occurred_at=existing.occurred_at,
            repeat_count=existing.repeat_count,
        )
        session.flush()
        return existing
    repeat_count = 1
    next_attempt_at = occurred_at
    if existing is not None:
        repeat_count = existing.repeat_count + 1
        next_attempt_at = max(
            occurred_at,
            existing.occurred_at + timedelta(minutes=setting.quiet_minutes),
        )
    if not _reserve_outbox_capacity(session, setting, capacity=capacity):
        return None
    stored = NotificationOutbox(
        category=event.category,
        priority=priority,
        dedup_key=dedup_key,
        environment=event.environment,
        strategy_id=event.strategy_id,
        side=event.side,
        event_code=event.event_code,
        title=title,
        body=_notification_body(
            event,
            occurred_at=occurred_at,
            repeat_count=repeat_count,
        ),
        occurred_at=occurred_at,
        repeat_count=repeat_count,
        evictable=event.evictable,
        next_attempt_at=next_attempt_at,
    )
    session.add(stored)
    session.flush()
    return stored


def apply_delivery_result(
    session: Session,
    event_id: int,
    claim_token: str,
    result: PushPlusSendResult,
    *,
    now: datetime | None = None,
) -> NotificationOutbox:
    """Apply one claimed result; critical execution errors keep a slow retry."""

    if type(event_id) is not int or event_id <= 0:
        raise ValueError("notification event identity is invalid")
    if (
        not isinstance(claim_token, str)
        or not 1 <= len(claim_token) <= 120
        or not claim_token.isascii()
        or not claim_token.isprintable()
    ):
        raise ValueError("notification claim is invalid")
    if not isinstance(result, PushPlusSendResult):
        raise ValueError("notification delivery result is invalid")
    completed_at = now or datetime.now(timezone.utc)
    if completed_at.tzinfo is None or completed_at.utcoffset() is None:
        raise ValueError("notification clock must be timezone-aware")
    completed_at = completed_at.astimezone(timezone.utc)
    stored = session.get(NotificationOutbox, event_id)
    if (
        stored is None
        or stored.status != "dispatching"
        or stored.claim_token != claim_token
        or stored.attempt_count >= 3
    ):
        raise ValueError("notification delivery claim is stale")
    stored.attempt_count += 1
    stored.claim_token = None
    setting = session.get(NotificationSetting, 1)
    if result.accepted:
        if result.message_id is None:
            raise ValueError("accepted notification has no message identity")
        stored.status = "accepted"
        stored.pushplus_message_id = result.message_id
        stored.error_code = None
        request_status = "accepted"
    elif result.retryable and (
        stored.attempt_count < 3
        or is_mandatory_execution_error(stored.event_code)
    ):
        stored.status = "retry"
        if stored.attempt_count < 3:
            delay_seconds = (10, 30)[stored.attempt_count - 1]
            stored.next_attempt_at = completed_at + timedelta(seconds=delay_seconds)
            stored.error_code = result.error_code or "retryable_failure"
        else:
            stored.attempt_count = 0
            stored.next_attempt_at = completed_at + timedelta(minutes=5)
            stored.error_code = "extended_retry"
        request_status = "retry"
    else:
        stored.status = "failed"
        stored.error_code = (
            "retry_exhausted"
            if result.retryable
            else (result.error_code or "delivery_rejected")
        )
        request_status = "failed"
    if setting is not None:
        setting.last_request_at = completed_at
        setting.last_request_status = request_status
        setting.last_message_id = stored.pushplus_message_id
        setting.version += 1
    session.flush()
    return stored


def notification_settings_response(
    setting: NotificationSetting | None,
) -> NotificationSettingsResponse:
    if setting is None:
        return NotificationSettingsResponse(
            configured=False,
            enabled=False,
            token_masked=None,
            transaction_enabled=True,
            network_enabled=True,
            risk_enabled=True,
            service_enabled=True,
            quiet_minutes=5,
            version=1,
            last_request_at=None,
            last_request_status=None,
            last_message_id=None,
        )
    return NotificationSettingsResponse(
        configured=setting.token_encrypted is not None,
        enabled=setting.enabled,
        token_masked=setting.token_masked,
        transaction_enabled=setting.transaction_enabled,
        network_enabled=setting.network_enabled,
        risk_enabled=setting.risk_enabled,
        service_enabled=setting.service_enabled,
        quiet_minutes=setting.quiet_minutes,
        version=setting.version,
        last_request_at=setting.last_request_at,
        last_request_status=setting.last_request_status,
        last_message_id=setting.last_message_id,
    )


def update_notification_settings(
    session: Session,
    secret_box: SecretBox,
    payload: NotificationSettingsUpdate,
) -> tuple[NotificationSetting, bool]:
    setting = session.get(NotificationSetting, 1)
    if setting is None:
        setting = NotificationSetting(id=1)
        session.add(setting)
        session.flush()
    token_changed = False
    if payload.token:
        if _TOKEN_RE.fullmatch(payload.token) is None:
            raise NotificationSettingsError("PushPlus 配置格式无效")
        setting.token_encrypted = secret_box.encrypt(payload.token)
        setting.token_masked = f"••••{payload.token[-4:]}"
        token_changed = True
    for name in (
        "transaction_enabled",
        "network_enabled",
        "risk_enabled",
        "service_enabled",
        "quiet_minutes",
    ):
        value = getattr(payload, name)
        if value is not None:
            setattr(setting, name, value)
    if payload.enabled is not None:
        if payload.enabled and setting.token_encrypted is None:
            raise NotificationSettingsError("请先配置 PushPlus")
        setting.enabled = payload.enabled
    setting.version += 1
    session.flush()
    return setting, token_changed
