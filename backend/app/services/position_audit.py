"""Append-only, event-driven Gate/local position audit snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import hashlib
import re
from typing import Callable, Literal

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.database import Database
from app.core.sql_types import CanonicalDecimal
from app.models import (
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyRun,
    VirtualBatch,
)


AuditSide = Literal["long", "short"]
_REASONS = frozenset(
    {
        "startup_reconcile",
        "initial_fill",
        "replenishment_fill",
        "base_refill_fill",
        "take_profit_fill",
        "cross_take_profit_fill",
        "cross_aggregate_completed",
        "order_reconciled",
        "cycle_started",
        "cycle_stopped",
        "cycle_reset",
        "position_mismatch",
        "execution_error",
    }
)
_EVENT_KEY_RE = re.compile(r"[A-Za-z0-9_.:-]{1,240}\Z")
_ERROR_RE = re.compile(r"[A-Z][A-Z0-9_.:-]{0,119}\Z")
_ACTIVE_ORDER_STATUSES = frozenset(
    {"prepared", "submitted", "open", "partially_filled", "cancel_pending", "unknown"}
)
_DECIMAL_TYPE = CanonicalDecimal()
_QUANTIZER = Decimal("0.000000000000000001")


@dataclass(frozen=True, slots=True)
class AuditedGateSide:
    side: AuditSide
    size: Decimal
    entry_price: Decimal | None = None
    mark_price: Decimal | None = None
    margin: Decimal | None = None
    unrealized_pnl: Decimal | None = None
    liquidation_price: Decimal | None = None
    leverage: Decimal | None = None


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _aware_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("audit observation time must be timezone-aware")
    return value.astimezone(timezone.utc)


def _decimal(value: object, *, field: str, nonnegative: bool = False) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"{field} must be a finite Decimal")
    if nonnegative and value < 0:
        raise ValueError(f"{field} must be nonnegative")
    _DECIMAL_TYPE.process_bind_param(value, None)
    return value


def _optional_decimal(
    value: object | None, *, field: str, nonnegative: bool = False
) -> Decimal | None:
    if value is None:
        return None
    return _decimal(value, field=field, nonnegative=nonnegative)


def _weighted_average(
    batches: list[tuple[Decimal, Decimal]],
) -> tuple[Decimal, Decimal | None]:
    total = sum((quantity for quantity, _price in batches), Decimal("0"))
    if total == 0:
        return Decimal("0"), None
    with localcontext() as context:
        context.prec = 80
        average = (
            sum((quantity * price for quantity, price in batches), Decimal("0"))
            / total
        ).quantize(_QUANTIZER, rounding=ROUND_HALF_EVEN)
    _decimal(total, field="local size", nonnegative=True)
    _decimal(average, field="local average price", nonnegative=True)
    return total, average


class PositionAuditService:
    def __init__(
        self,
        database: Database,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._database = database
        self._clock = clock

    @staticmethod
    def _fingerprint(run_id: int, reason: str, event_key: str) -> str:
        return hashlib.sha256(
            f"{run_id}\0{reason}\0{event_key}".encode("ascii")
        ).hexdigest()

    def event_exists(self, run_id: int, *, reason: str, event_key: str) -> bool:
        if type(run_id) is not int or run_id < 1 or reason not in _REASONS:
            raise ValueError("audit event identity is invalid")
        if not isinstance(event_key, str) or _EVENT_KEY_RE.fullmatch(event_key) is None:
            raise ValueError("audit event key is invalid")
        fingerprint = self._fingerprint(run_id, reason, event_key)
        with self._database.session() as session:
            return session.scalar(
                select(PositionAuditSnapshot.id).where(
                    PositionAuditSnapshot.event_fingerprint == fingerprint
                )
            ) is not None

    @staticmethod
    def _local_sides(
        session: Session, run_id: int
    ) -> dict[AuditSide, tuple[Decimal, Decimal | None]]:
        rows = session.execute(
            select(
                SideCycle.side,
                VirtualBatch.remaining_quantity,
                VirtualBatch.average_price,
            )
            .join(VirtualBatch, VirtualBatch.side_cycle_id == SideCycle.id)
            .where(
                SideCycle.run_id == run_id,
                VirtualBatch.remaining_quantity > Decimal("0"),
            )
        ).all()
        grouped: dict[AuditSide, list[tuple[Decimal, Decimal]]] = {
            "long": [],
            "short": [],
        }
        for side, quantity, price in rows:
            if side not in grouped:
                raise ValueError("local audit side is invalid")
            grouped[side].append((quantity, price))
        return {
            "long": _weighted_average(grouped["long"]),
            "short": _weighted_average(grouped["short"]),
        }

    @staticmethod
    def _open_order_counts(session: Session, run_id: int) -> tuple[int, int]:
        kinds = session.scalars(
            select(ManagedOrder.kind).where(
                ManagedOrder.run_id == run_id,
                ManagedOrder.status.in_(_ACTIVE_ORDER_STATUSES),
            )
        ).all()
        ordinary = sum(kind == "ordinary" for kind in kinds)
        condition = sum(kind == "price_triggered" for kind in kinds)
        if ordinary > 10_000 or condition > 10_000:
            raise ValueError("open audit order count is outside bounds")
        return ordinary, condition

    @staticmethod
    def _gate_pair(
        gate_sides: tuple[AuditedGateSide, ...] | None,
        safe_error_code: str | None,
    ) -> tuple[dict[AuditSide, AuditedGateSide] | None, str | None]:
        if gate_sides is None:
            if not isinstance(safe_error_code, str) or _ERROR_RE.fullmatch(
                safe_error_code
            ) is None:
                raise ValueError("unavailable audit requires a safe error code")
            return None, safe_error_code
        if safe_error_code is not None:
            raise ValueError("available audit cannot include an error code")
        if not isinstance(gate_sides, tuple) or len(gate_sides) != 2:
            raise ValueError("Gate audit requires exactly two sides")
        by_side: dict[AuditSide, AuditedGateSide] = {}
        for item in gate_sides:
            if not isinstance(item, AuditedGateSide) or item.side not in {"long", "short"}:
                raise ValueError("Gate audit side is invalid")
            if item.side in by_side:
                raise ValueError("Gate audit side is duplicated")
            _decimal(item.size, field=f"Gate {item.side} size", nonnegative=True)
            for field in (
                "entry_price",
                "mark_price",
                "margin",
                "liquidation_price",
                "leverage",
            ):
                _optional_decimal(
                    getattr(item, field),
                    field=f"Gate {item.side} {field}",
                    nonnegative=True,
                )
            _optional_decimal(
                item.unrealized_pnl,
                field=f"Gate {item.side} unrealized_pnl",
            )
            by_side[item.side] = item
        if set(by_side) != {"long", "short"}:
            raise ValueError("Gate audit side pair is incomplete")
        return by_side, None

    def record_event(
        self,
        run_id: int,
        *,
        reason: str,
        event_key: str,
        gate_sides: tuple[AuditedGateSide, ...] | None,
        safe_error_code: str | None = None,
        observed_at: datetime | None = None,
    ) -> PositionAuditSnapshot:
        if type(run_id) is not int or run_id < 1:
            raise ValueError("audit run_id is invalid")
        if reason not in _REASONS:
            raise ValueError("audit reason is invalid")
        if not isinstance(event_key, str) or _EVENT_KEY_RE.fullmatch(event_key) is None:
            raise ValueError("audit event key is invalid")
        at = _aware_utc(self._clock() if observed_at is None else observed_at)
        gate_pair, safe_error_code = self._gate_pair(gate_sides, safe_error_code)
        fingerprint = self._fingerprint(run_id, reason, event_key)

        with self._database.immediate_session() as session:
            existing = session.scalar(
                select(PositionAuditSnapshot).where(
                    PositionAuditSnapshot.event_fingerprint == fingerprint
                )
            )
            if existing is not None:
                session.expunge(existing)
                return existing
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise ValueError("audit run does not exist")
            local = self._local_sides(session, run_id)
            ordinary_count, condition_count = self._open_order_counts(session, run_id)
            if gate_pair is None:
                consistency = "unavailable"
            else:
                consistency = (
                    "matched"
                    if gate_pair["long"].size == local["long"][0]
                    and gate_pair["short"].size == local["short"][0]
                    else "mismatch"
                )

            values: dict[str, object] = {}
            if gate_pair is not None:
                for side in ("long", "short"):
                    item = gate_pair[side]
                    values.update(
                        {
                            f"gate_{side}_size": item.size,
                            f"gate_{side}_entry_price": item.entry_price,
                            f"gate_{side}_mark_price": item.mark_price,
                            f"gate_{side}_margin": item.margin,
                            f"gate_{side}_unrealized_pnl": item.unrealized_pnl,
                            f"gate_{side}_liquidation_price": item.liquidation_price,
                            f"gate_{side}_leverage": item.leverage,
                        }
                    )
            row = PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=at,
                reason=reason,
                consistency_status=consistency,
                safe_error_code=safe_error_code,
                event_fingerprint=fingerprint,
                local_long_size=local["long"][0],
                local_long_average_price=local["long"][1],
                local_short_size=local["short"][0],
                local_short_average_price=local["short"][1],
                open_ordinary_orders=ordinary_count,
                open_condition_orders=condition_count,
                created_at=at,
                **values,
            )
            session.add(row)
            session.flush()
            session.expunge(row)
            return row
