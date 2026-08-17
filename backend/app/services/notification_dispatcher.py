from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import secrets
from typing import Callable

from sqlalchemy import case, select, update

from app.core.database import Database
from app.core.security import SecretBox
from app.models import NotificationOutbox, NotificationSetting
from app.services.notifications import apply_delivery_result, is_mandatory_execution_error
from app.services.pushplus_client import PushPlusClient, PushPlusSendResult


_CATEGORY_SWITCH = {
    "transaction": "transaction_enabled",
    "network": "network_enabled",
    "risk": "risk_enabled",
    "service": "service_enabled",
}
_STALE_CLAIM_SECONDS = 60
_logger = logging.getLogger(__name__)


def _utc_now(value: datetime | None = None) -> datetime:
    current = value or datetime.now(timezone.utc)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("notification clock must be timezone-aware")
    return current.astimezone(timezone.utc)


def _claim_token(value: str) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 120
        or not value.isascii()
        or not value.isprintable()
    ):
        raise ValueError("notification claim is invalid")
    return value


def claim_next_notification(
    database: Database,
    claim_token: str,
    *,
    now: datetime | None = None,
) -> NotificationOutbox | None:
    """Atomically claim one due event; concurrent losers retry another candidate."""

    claim_token = _claim_token(claim_token)
    current = _utc_now(now)
    priority = case(
        (NotificationOutbox.priority == "critical", 0),
        (NotificationOutbox.priority == "high", 1),
        else_=2,
    )
    candidate = (
        select(NotificationOutbox.id)
        .where(
            NotificationOutbox.status.in_(("pending", "retry")),
            NotificationOutbox.next_attempt_at <= current,
        )
        .order_by(priority, NotificationOutbox.next_attempt_at, NotificationOutbox.id)
        .limit(1)
        .scalar_subquery()
    )
    with database.session() as session:
        claimed_id = session.scalar(
            update(NotificationOutbox)
            .where(
                NotificationOutbox.id == candidate,
                NotificationOutbox.status.in_(("pending", "retry")),
                NotificationOutbox.next_attempt_at <= current,
            )
            .values(status="dispatching", claim_token=claim_token)
            .returning(NotificationOutbox.id)
        )
        if claimed_id is None:
            session.rollback()
            return None
        session.commit()
        stored = session.get(NotificationOutbox, claimed_id)
        session.expunge(stored)
        return stored


def recover_stale_notification_claims(
    database: Database,
    *,
    now: datetime | None = None,
    stale_after_seconds: int = _STALE_CLAIM_SECONDS,
) -> int:
    """Return claims interrupted by a previous process to the durable queue."""

    if type(stale_after_seconds) is not int or not 1 <= stale_after_seconds <= 3600:
        raise ValueError("notification stale-claim timeout is outside bounds")
    current = _utc_now(now)
    cutoff = current - timedelta(seconds=stale_after_seconds)
    with database.session() as session:
        changed = session.execute(
            update(NotificationOutbox)
            .where(
                NotificationOutbox.status == "dispatching",
                NotificationOutbox.updated_at <= cutoff,
            )
            .values(
                status="retry",
                claim_token=None,
                next_attempt_at=current,
                error_code="dispatcher_restarted",
                updated_at=current,
            )
        )
        session.commit()
        return changed.rowcount


def _skip_claimed_notification(
    database: Database,
    event_id: int,
    claim_token: str,
) -> None:
    with database.session() as session:
        changed = session.execute(
            update(NotificationOutbox)
            .where(
                NotificationOutbox.id == event_id,
                NotificationOutbox.status == "dispatching",
                NotificationOutbox.claim_token == claim_token,
            )
            .values(status="skipped", claim_token=None, error_code="notifications_disabled")
        )
        if changed.rowcount != 1:
            raise ValueError("notification delivery claim is stale")
        session.commit()


class NotificationDispatcher:
    def __init__(
        self,
        database: Database,
        secret_box: SecretBox,
        client: PushPlusClient,
        *,
        clock: Callable[[], datetime] | None = None,
        interval_seconds: float = 1.0,
    ) -> None:
        if not 0.1 <= interval_seconds <= 60:
            raise ValueError("notification dispatch interval is outside bounds")
        self._database = database
        self._secret_box = secret_box
        self._client = client
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._interval = interval_seconds
        self._stop = asyncio.Event()

    async def dispatch_once(self) -> bool:
        current = _utc_now(self._clock())
        claim = f"notification-{secrets.token_hex(16)}"
        event = claim_next_notification(
            self._database,
            claim,
            now=current,
        )
        if event is None:
            return False
        with self._database.session() as session:
            setting = session.get(NotificationSetting, 1)
            enabled = (
                setting is not None
                and setting.enabled
                and setting.token_encrypted is not None
                and (
                    getattr(setting, _CATEGORY_SWITCH[event.category])
                    or is_mandatory_execution_error(event.event_code)
                )
            )
            encrypted_token = setting.token_encrypted if enabled else None
        if encrypted_token is None:
            _skip_claimed_notification(self._database, event.id, claim)
            return True
        try:
            token = self._secret_box.decrypt(encrypted_token)
        except Exception:
            result = PushPlusSendResult(
                False, False, error_code="credential_decryption_failed"
            )
        else:
            try:
                result = await self._client.send(token, event.title, event.body)
            except Exception:
                result = PushPlusSendResult(
                    False, True, error_code="unexpected_client_error"
                )
        with self._database.session() as session:
            apply_delivery_result(
                session,
                event.id,
                claim,
                result,
                now=_utc_now(self._clock()),
            )
            session.commit()
        return True

    async def run(self) -> None:
        while not self._stop.is_set():
            try:
                recover_stale_notification_claims(
                    self._database,
                    now=_utc_now(self._clock()),
                )
                for _item in range(20):
                    if not await self.dispatch_once():
                        break
            except Exception:
                _logger.error("notification dispatcher cycle failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass

    def stop(self) -> None:
        self._stop.set()
