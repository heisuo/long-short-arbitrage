"""Durable, redacted runtime health for the single execution worker."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Callable, Literal, cast

from sqlalchemy.orm import Session

from app.core.database import Database
from app.models import WorkerLease, WorkerRuntimeStatus


WorkerPhase = Literal[
    "stopped", "starting", "reconciling", "observing", "paused", "error"
]
_PHASES = frozenset(
    {"stopped", "starting", "reconciling", "observing", "paused", "error"}
)
_TRANSITIONS = {
    "stopped": frozenset({"starting"}),
    "starting": frozenset({"reconciling", "paused", "error", "stopped"}),
    "reconciling": frozenset({"observing", "paused", "error", "stopped"}),
    "observing": frozenset({"reconciling", "paused", "error", "stopped"}),
    "paused": frozenset({"starting", "reconciling", "error", "stopped"}),
    "error": frozenset({"starting", "reconciling", "stopped"}),
}
_HOLDER_RE = re.compile(r"[A-Za-z0-9_.:-]{1,120}\Z")
_ERROR_RE = re.compile(r"[A-Z][A-Z0-9_.:-]{0,119}\Z")
_NAME = "execution-observer"
_LEASE_RE = re.compile(r"[A-Za-z0-9_.:-]{1,80}\Z")


class WorkerRuntimeError(RuntimeError):
    pass


class WorkerRuntimeValidationError(WorkerRuntimeError, ValueError):
    pass


class WorkerRuntimeConflict(WorkerRuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class WorkerPublicStatus:
    enabled: bool
    phase: WorkerPhase
    online: bool
    environment: Literal["testnet", "live"]
    observer_only: bool
    active_runs: int
    active_contracts: int
    consecutive_rest_failures: int
    last_heartbeat_at: datetime | None
    last_ws_message_at: datetime | None
    last_rest_success_at: datetime | None
    last_error_code: str | None


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _aware_utc(name: str, value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise WorkerRuntimeValidationError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _bounded_count(name: str, value: object, maximum: int) -> int:
    if type(value) is not int or not 0 <= value <= maximum:
        raise WorkerRuntimeValidationError(f"{name} is outside bounds")
    return value


class WorkerRuntimeRepository:
    def __init__(
        self,
        database: Database,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._database = database
        self._clock = clock

    def _now(self) -> datetime:
        value = _aware_utc("clock", self._clock())
        if value is None:
            raise WorkerRuntimeValidationError("clock is unavailable")
        return value

    @staticmethod
    def _holder(holder_id: object) -> str:
        if not isinstance(holder_id, str) or _HOLDER_RE.fullmatch(holder_id) is None:
            raise WorkerRuntimeValidationError("holder_id is invalid")
        return holder_id

    @staticmethod
    def _detach(session: Session, row: WorkerRuntimeStatus) -> WorkerRuntimeStatus:
        session.flush()
        session.expunge(row)
        return row

    @staticmethod
    def _row(session: Session, *, create: bool) -> WorkerRuntimeStatus | None:
        row = session.get(WorkerRuntimeStatus, _NAME)
        if row is None and create:
            row = WorkerRuntimeStatus(name=_NAME)
            session.add(row)
            session.flush()
        return row

    def ensure_row(self) -> WorkerRuntimeStatus:
        with self._database.immediate_session() as session:
            row = self._row(session, create=True)
            assert row is not None
            return self._detach(session, row)

    def claim_holder(
        self,
        holder_id: str,
        *,
        allow_error_takeover: bool = False,
    ) -> WorkerRuntimeStatus:
        holder_id = self._holder(holder_id)
        if type(allow_error_takeover) is not bool:
            raise WorkerRuntimeValidationError(
                "allow_error_takeover must be a boolean"
            )
        now = self._now()
        with self._database.immediate_session() as session:
            row = self._row(session, create=True)
            assert row is not None
            if (
                row.holder_id not in {None, holder_id}
                and not (allow_error_takeover and row.phase == "error")
                and row.phase != "stopped"
            ):
                raise WorkerRuntimeConflict("worker runtime is owned by another holder")
            row.holder_id = holder_id
            row.phase = "starting"
            row.last_heartbeat_at = now
            row.consecutive_rest_failures = 0
            row.active_runs = 0
            row.active_contracts = 0
            row.last_error_code = None
            row.version += 1
            row.updated_at = now
            return self._detach(session, row)

    def claim_holder_for_lease(
        self,
        holder_id: str,
        *,
        lease_name: str,
        allow_error_takeover: bool = False,
    ) -> WorkerRuntimeStatus:
        holder_id = self._holder(holder_id)
        if not isinstance(lease_name, str) or _LEASE_RE.fullmatch(lease_name) is None:
            raise WorkerRuntimeValidationError("lease_name is invalid")
        if type(allow_error_takeover) is not bool:
            raise WorkerRuntimeValidationError(
                "allow_error_takeover must be a boolean"
            )
        now = self._now()
        with self._database.immediate_session() as session:
            lease = session.get(WorkerLease, lease_name)
            if (
                lease is None
                or lease.holder_id != holder_id
                or lease.expires_at <= now
            ):
                raise WorkerRuntimeConflict("required worker lease is not current")
            row = self._row(session, create=True)
            assert row is not None
            if (
                row.holder_id not in {None, holder_id}
                and not (allow_error_takeover and row.phase == "error")
                and row.phase != "stopped"
            ):
                raise WorkerRuntimeConflict("worker runtime is owned by another holder")
            row.holder_id = holder_id
            row.phase = "starting"
            row.last_heartbeat_at = now
            row.consecutive_rest_failures = 0
            row.active_runs = 0
            row.active_contracts = 0
            row.last_error_code = None
            row.version += 1
            row.updated_at = now
            return self._detach(session, row)

    def heartbeat(
        self,
        holder_id: str,
        *,
        last_ws_message_at: datetime | None = None,
    ) -> WorkerRuntimeStatus:
        holder_id = self._holder(holder_id)
        now = self._now()
        ws_at = _aware_utc("last_ws_message_at", last_ws_message_at)
        if ws_at is not None and ws_at > now:
            raise WorkerRuntimeValidationError("last_ws_message_at is in the future")
        with self._database.immediate_session() as session:
            row = self._row(session, create=False)
            if row is None or row.holder_id != holder_id or row.phase == "stopped":
                raise WorkerRuntimeConflict("worker runtime holder does not match")
            row.last_heartbeat_at = now
            if ws_at is not None and (
                row.last_ws_message_at is None or ws_at > row.last_ws_message_at
            ):
                row.last_ws_message_at = ws_at
            row.version += 1
            row.updated_at = now
            return self._detach(session, row)

    def transition(
        self,
        holder_id: str,
        phase: WorkerPhase,
        *,
        active_runs: int = 0,
        active_contracts: int = 0,
        rest_failures: int = 0,
        last_rest_success_at: datetime | None = None,
        error_code: str | None = None,
    ) -> WorkerRuntimeStatus:
        holder_id = self._holder(holder_id)
        if not isinstance(phase, str) or phase not in _PHASES:
            raise WorkerRuntimeValidationError("worker phase is invalid")
        active_runs = _bounded_count("active_runs", active_runs, 10_000)
        active_contracts = _bounded_count("active_contracts", active_contracts, 1_000)
        rest_failures = _bounded_count("rest_failures", rest_failures, 3)
        rest_at = _aware_utc("last_rest_success_at", last_rest_success_at)
        if error_code is not None and (
            not isinstance(error_code, str) or _ERROR_RE.fullmatch(error_code) is None
        ):
            raise WorkerRuntimeValidationError("error_code is invalid")
        now = self._now()
        if rest_at is not None and rest_at > now:
            raise WorkerRuntimeValidationError("last_rest_success_at is in the future")
        with self._database.immediate_session() as session:
            row = self._row(session, create=False)
            if row is None or row.holder_id != holder_id or row.phase == "stopped":
                raise WorkerRuntimeConflict("worker runtime holder does not match")
            if phase != row.phase and phase not in _TRANSITIONS[row.phase]:
                raise WorkerRuntimeConflict("worker phase transition is invalid")
            if phase == "stopped":
                row.holder_id = None
            row.phase = phase
            row.active_runs = active_runs
            row.active_contracts = active_contracts
            row.consecutive_rest_failures = rest_failures
            if rest_at is not None:
                row.last_rest_success_at = rest_at
            row.last_error_code = error_code
            row.last_heartbeat_at = now
            row.version += 1
            row.updated_at = now
            return self._detach(session, row)

    def release_holder(self, holder_id: str) -> WorkerRuntimeStatus:
        holder_id = self._holder(holder_id)
        now = self._now()
        with self._database.immediate_session() as session:
            row = self._row(session, create=False)
            if row is None or row.holder_id != holder_id:
                raise WorkerRuntimeConflict("worker runtime holder does not match")
            row.holder_id = None
            row.phase = "stopped"
            row.active_runs = 0
            row.active_contracts = 0
            row.consecutive_rest_failures = 0
            row.last_error_code = None
            row.version += 1
            row.updated_at = now
            return self._detach(session, row)

    def public_status(
        self,
        *,
        enabled: bool,
        stale_after_seconds: int = 10,
        environment: Literal["testnet", "live"] = "testnet",
        observer_only: bool = True,
    ) -> WorkerPublicStatus:
        if type(enabled) is not bool:
            raise WorkerRuntimeValidationError("enabled must be a boolean")
        if environment not in {"testnet", "live"}:
            raise WorkerRuntimeValidationError("worker environment is invalid")
        if type(observer_only) is not bool:
            raise WorkerRuntimeValidationError("observer_only must be a boolean")
        stale_after_seconds = _bounded_count(
            "stale_after_seconds", stale_after_seconds, 86_400
        )
        if stale_after_seconds == 0:
            raise WorkerRuntimeValidationError("stale_after_seconds must be positive")
        now = self._now()
        with self._database.session() as session:
            row = self._row(session, create=False)
            if row is None:
                return WorkerPublicStatus(
                    enabled=enabled,
                    phase="stopped",
                    online=False,
                    environment=environment,
                    observer_only=observer_only,
                    active_runs=0,
                    active_contracts=0,
                    consecutive_rest_failures=0,
                    last_heartbeat_at=None,
                    last_ws_message_at=None,
                    last_rest_success_at=None,
                    last_error_code=None,
                )
            heartbeat_age = (
                None
                if row.last_heartbeat_at is None
                else (now - row.last_heartbeat_at).total_seconds()
            )
            online = bool(
                enabled
                and row.phase != "stopped"
                and row.holder_id is not None
                and heartbeat_age is not None
                and 0 <= heartbeat_age <= stale_after_seconds
            )
            return WorkerPublicStatus(
                enabled=enabled,
                phase=cast(WorkerPhase, row.phase),
                online=online,
                environment=environment,
                observer_only=observer_only,
                active_runs=row.active_runs,
                active_contracts=row.active_contracts,
                consecutive_rest_failures=row.consecutive_rest_failures,
                last_heartbeat_at=row.last_heartbeat_at,
                last_ws_message_at=row.last_ws_message_at,
                last_rest_success_at=row.last_rest_success_at,
                last_error_code=row.last_error_code,
            )
