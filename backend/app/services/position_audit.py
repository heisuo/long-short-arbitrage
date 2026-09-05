"""Append-only, event-driven Gate/local position audit snapshots."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import hashlib
import json
import queue
import re
import threading
from typing import Callable, Literal, Mapping

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.database import Database
from app.core.sql_types import CanonicalDecimal
from app.models import (
    AuditLog,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyRun,
    VirtualBatch,
)
from app.services.market_engine_protocol import EngineFrame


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
_MARKET_ENGINE_CHECKPOINT_EVENT = "market_engine.health_checkpoint"
_MARKET_ENGINE_MODES = frozenset({"shadow", "rust"})
_MARKET_ENGINE_FIXED18_RE = re.compile(r"-?(?:0|[1-9][0-9]*)\.[0-9]{18}\Z")
_MARKET_ENGINE_HEALTH_FIELDS = frozenset(
    {
        "ws_generation",
        "plan_epoch",
        "gate_plan_epoch",
        "subscription_count",
        "subscriptions",
        "last_control_frame_at",
        "last_public_frame_at",
        "last_public_receipt_at",
        "batch_count",
        "batch_events",
        "last_batch_at",
        "last_batch_events",
        "last_batch_duration_us",
        "batch_duration_us_p50",
        "batch_duration_us_p99",
        "batch_duration_us_max",
        "buffer_depth",
        "buffer_high_water",
        "evaluation_mode",
        "market_event_count",
        "evaluation_count",
        "market_queue_depth",
        "market_queue_high_water",
        "market_queue_capacity",
        "queue_latency_us_p50",
        "queue_latency_us_p99",
        "queue_latency_us_max",
        "evaluation_duration_us_p50",
        "evaluation_duration_us_p99",
        "evaluation_duration_us_max",
        "last_evaluation_at",
        "last_evaluated_sequence",
        "execution_fence_open",
        "candidate_count",
        "ready",
        "resnapshot_reason",
        "faults",
        "symbol_quotes",
        "strategy_audits",
        "aggregate_audits",
    }
)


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


def _milliseconds_utc(value: int) -> datetime:
    if type(value) is not int or value <= 0:
        raise ValueError("market engine timestamp is invalid")
    try:
        return datetime.fromtimestamp(value / 1_000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as error:
        raise ValueError("market engine timestamp is invalid") from error


class MarketEngineAuditCheckpointService:
    """Coalesce one rebuildable, bounded engine audit checkpoint per group."""

    def __init__(
        self,
        database: Database,
        *,
        strategy_group_id: int,
        mode: Literal["shadow", "rust"],
        interval_seconds: float = 1.0,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        if not isinstance(database, Database):
            raise ValueError("market engine audit database is invalid")
        if type(strategy_group_id) is not int or strategy_group_id <= 0:
            raise ValueError("market engine audit strategy group is invalid")
        if mode not in _MARKET_ENGINE_MODES:
            raise ValueError("market engine audit mode is invalid")
        if (
            not isinstance(interval_seconds, (int, float))
            or isinstance(interval_seconds, bool)
            or not 1 <= float(interval_seconds) <= 5
            or not callable(clock)
        ):
            raise ValueError("market engine audit interval is invalid")
        self._database = database
        self._strategy_group_id = strategy_group_id
        self._mode = mode
        self._interval_seconds = float(interval_seconds)
        self._clock = clock
        self._checkpoint_id: int | None = None
        self._last_persisted_at: datetime | None = None
        self._state: dict[str, object] = {
            "schema_version": 1,
            "mode": mode,
            "engine_generation": None,
            "observed_at": None,
            "health_observed_at": None,
            "health": None,
            "candidates": {},
        }
        self._restore()

    def _restore(self) -> None:
        with self._database.session() as session:
            row = session.scalar(
                select(AuditLog)
                .where(
                    AuditLog.event_type == _MARKET_ENGINE_CHECKPOINT_EVENT,
                    AuditLog.resource_type == "strategy_group",
                    AuditLog.resource_id == str(self._strategy_group_id),
                )
                .order_by(AuditLog.id.desc())
                .limit(1)
            )
            if row is None:
                return
            self._checkpoint_id = row.id
            stored_at = row.created_at
            if stored_at.tzinfo is None or stored_at.utcoffset() is None:
                stored_at = stored_at.replace(tzinfo=timezone.utc)
            self._last_persisted_at = _aware_utc(stored_at)
            try:
                restored = json.loads(row.redacted_detail or "")
            except (TypeError, ValueError):
                return
            if (
                isinstance(restored, dict)
                and restored.get("schema_version") == 1
                and restored.get("mode") == self._mode
                and isinstance(restored.get("candidates"), dict)
            ):
                self._state = restored

    @staticmethod
    def _validate_health(payload: Mapping[str, object]) -> dict[str, object]:
        if set(payload) != _MARKET_ENGINE_HEALTH_FIELDS:
            raise ValueError("market engine audit health payload is invalid")
        nonnegative_fields = (
            "ws_generation",
            "plan_epoch",
            "gate_plan_epoch",
            "subscription_count",
            "batch_count",
            "batch_events",
            "last_batch_events",
            "last_batch_duration_us",
            "batch_duration_us_p50",
            "batch_duration_us_p99",
            "batch_duration_us_max",
            "buffer_depth",
            "buffer_high_water",
            "market_event_count",
            "evaluation_count",
            "market_queue_depth",
            "market_queue_high_water",
            "queue_latency_us_p50",
            "queue_latency_us_p99",
            "queue_latency_us_max",
            "evaluation_duration_us_p50",
            "evaluation_duration_us_p99",
            "evaluation_duration_us_max",
            "candidate_count",
        )
        if (
            payload.get("evaluation_mode") not in {"micro_batch", "event_driven"}
            or type(payload.get("execution_fence_open")) is not bool
            or any(
                type(payload.get(field)) is not int or payload[field] < 0
                for field in nonnegative_fields
            )
            or type(payload.get("market_queue_capacity")) is not int
            or payload["market_queue_capacity"] <= 0
            or payload["market_queue_depth"] > payload["market_queue_capacity"]
            or payload["market_queue_high_water"] > payload["market_queue_capacity"]
            or payload["market_queue_depth"] != payload["buffer_depth"]
            or payload["market_queue_high_water"] != payload["buffer_high_water"]
            or payload["market_event_count"] != payload["batch_events"]
            or payload["evaluation_count"] != payload["batch_count"]
            or (
                payload.get("last_evaluated_sequence") is not None
                and (
                    type(payload["last_evaluated_sequence"]) is not int
                    or payload["last_evaluated_sequence"] <= 0
                )
            )
        ):
            raise ValueError("market engine audit health payload is invalid")
        for timestamp in ("last_evaluation_at", "last_batch_at"):
            value = payload.get(timestamp)
            if value is not None:
                _milliseconds_utc(value)
        quotes = payload.get("symbol_quotes")
        subscriptions = payload.get("subscriptions")
        if (
            not isinstance(quotes, list)
            or not isinstance(subscriptions, list)
            or any(not isinstance(item, str) or not item for item in subscriptions)
        ):
            raise ValueError("market engine audit symbol quotes are invalid")
        contracts: list[str] = []
        for quote in quotes:
            if not isinstance(quote, dict) or set(quote) != {
                "contract",
                "bid",
                "ask",
                "received_at",
            }:
                raise ValueError("market engine audit symbol quote is invalid")
            contract = quote.get("contract")
            if not isinstance(contract, str) or not contract:
                raise ValueError("market engine audit symbol quote is invalid")
            for field in ("bid", "ask"):
                value = quote.get(field)
                if not isinstance(value, str) or not value:
                    raise ValueError("market engine audit symbol quote is invalid")
            _milliseconds_utc(quote.get("received_at"))
            contracts.append(contract)
        if contracts != sorted(set(contracts)):
            raise ValueError("market engine audit symbol quotes are not canonical")
        strategy_audits = payload.get("strategy_audits")
        if not isinstance(strategy_audits, list):
            raise ValueError("market engine strategy audits are invalid")
        strategy_keys: list[tuple[str, str]] = []
        fields = {
            "contract",
            "side",
            "dynamic_layer",
            "replenishment_armed",
            "replenishment_peak",
            "replenishment_callback_price",
            "take_profit_tier",
            "take_profit_peak_rate",
            "take_profit_callback_price",
        }
        for audit in strategy_audits:
            if (
                not isinstance(audit, dict)
                or set(audit) not in (fields, fields | {"take_profit_basis_layer"})
                or audit.get("contract") not in subscriptions
                or audit.get("side") not in {"long", "short"}
                or (
                    audit.get("dynamic_layer") is not None
                    and (
                        type(audit["dynamic_layer"]) is not int
                        or not 0 <= audit["dynamic_layer"] <= 31
                    )
                )
                or (
                    audit.get("take_profit_basis_layer") is not None
                    and (
                        type(audit["take_profit_basis_layer"]) is not int
                        or not 1 <= audit["take_profit_basis_layer"] <= 31
                    )
                )
                or type(audit.get("replenishment_armed")) is not bool
                or (
                    audit.get("take_profit_tier") is not None
                    and (
                        type(audit["take_profit_tier"]) is not int
                        or not 1 <= audit["take_profit_tier"] <= 4
                    )
                )
            ):
                raise ValueError("market engine strategy audit is invalid")
            decimals: dict[str, Decimal | None] = {}
            for field in (
                "replenishment_peak",
                "replenishment_callback_price",
                "take_profit_peak_rate",
                "take_profit_callback_price",
            ):
                value = audit.get(field)
                if value is None:
                    decimals[field] = None
                    continue
                if (
                    not isinstance(value, str)
                    or _MARKET_ENGINE_FIXED18_RE.fullmatch(value) is None
                ):
                    raise ValueError("market engine strategy audit is invalid")
                parsed = Decimal(value)
                if not parsed.is_finite() or parsed < 0:
                    raise ValueError("market engine strategy audit is invalid")
                decimals[field] = parsed
            if decimals["take_profit_peak_rate"] is None:
                raise ValueError("market engine strategy audit is invalid")
            if audit["replenishment_armed"]:
                if any(
                    decimals[field] is None or decimals[field] <= 0
                    for field in (
                        "replenishment_peak",
                        "replenishment_callback_price",
                    )
                ):
                    raise ValueError("market engine strategy audit is invalid")
            elif any(
                decimals[field] is not None
                for field in (
                    "replenishment_peak",
                    "replenishment_callback_price",
                )
            ):
                raise ValueError("market engine strategy audit is invalid")
            if audit["take_profit_tier"] is None:
                if decimals["take_profit_callback_price"] is not None:
                    raise ValueError("market engine strategy audit is invalid")
            elif (
                decimals["take_profit_peak_rate"] <= 0
                or decimals["take_profit_callback_price"] is None
                or decimals["take_profit_callback_price"] <= 0
            ):
                raise ValueError("market engine strategy audit is invalid")
            strategy_keys.append((audit["contract"], audit["side"]))
        if strategy_keys != sorted(set(strategy_keys)):
            raise ValueError("market engine strategy audits are not canonical")
        aggregate_audits = payload.get("aggregate_audits")
        aggregate_keys: list[tuple[str, int]] = []
        aggregate_fields = {
            "kind",
            "aggregate_group_id",
            "source_contract",
            "source_side",
            "target_contract",
            "target_side",
            "current_rate",
            "dynamic_layer",
            "selection_share",
            "active_tier",
            "peak_rate",
            "trigger_rate",
            "callback_price",
        }
        if not isinstance(aggregate_audits, list):
            raise ValueError("market engine aggregate audits are invalid")
        for audit in aggregate_audits:
            if (
                not isinstance(audit, dict)
                or set(audit) != aggregate_fields
                or audit.get("kind") not in {"same_symbol", "cross_symbol"}
                or type(audit.get("aggregate_group_id")) is not int
                or audit["aggregate_group_id"] <= 0
                or audit.get("source_contract") not in subscriptions
                or audit.get("target_contract") not in subscriptions
                or audit.get("source_side") not in {"long", "short"}
                or audit.get("target_side") not in {"long", "short"}
                or type(audit.get("dynamic_layer")) is not int
                or not 1 <= audit["dynamic_layer"] <= 31
                or (
                    audit.get("active_tier") is not None
                    and (
                        type(audit["active_tier"]) is not int
                        or not 1 <= audit["active_tier"] <= 4
                    )
                )
                or (
                    audit["kind"] == "same_symbol"
                    and audit["source_contract"] != audit["target_contract"]
                )
                or (
                    audit["kind"] == "cross_symbol"
                    and audit["source_contract"] == audit["target_contract"]
                )
            ):
                raise ValueError("market engine aggregate audit is invalid")
            aggregate_decimals: dict[str, Decimal | None] = {}
            for field in (
                "current_rate",
                "selection_share",
                "peak_rate",
                "trigger_rate",
                "callback_price",
            ):
                value = audit.get(field)
                if value is None:
                    aggregate_decimals[field] = None
                    continue
                if (
                    not isinstance(value, str)
                    or _MARKET_ENGINE_FIXED18_RE.fullmatch(value) is None
                ):
                    raise ValueError("market engine aggregate audit is invalid")
                parsed = Decimal(value)
                if not parsed.is_finite():
                    raise ValueError("market engine aggregate audit is invalid")
                aggregate_decimals[field] = parsed
            if (
                aggregate_decimals["selection_share"] is None
                or aggregate_decimals["selection_share"] <= 0
                or aggregate_decimals["peak_rate"] is None
                or aggregate_decimals["peak_rate"] < 0
            ):
                raise ValueError("market engine aggregate audit is invalid")
            if audit["active_tier"] is None:
                if (
                    aggregate_decimals["trigger_rate"] is not None
                    or aggregate_decimals["callback_price"] is not None
                ):
                    raise ValueError("market engine aggregate audit is invalid")
            elif (
                aggregate_decimals["peak_rate"] <= 0
                or aggregate_decimals["trigger_rate"] is None
                or aggregate_decimals["trigger_rate"] <= 0
                or (
                    audit["kind"] == "same_symbol"
                    and (
                        aggregate_decimals["callback_price"] is None
                        or aggregate_decimals["callback_price"] <= 0
                    )
                )
                or (
                    audit["kind"] == "cross_symbol"
                    and aggregate_decimals["callback_price"] is not None
                )
            ):
                raise ValueError("market engine aggregate audit is invalid")
            aggregate_keys.append((audit["kind"], audit["aggregate_group_id"]))
        if aggregate_keys != sorted(set(aggregate_keys)):
            raise ValueError("market engine aggregate audits are not canonical")
        # Round-trip through JSON so no caller-owned mutable values enter memory.
        return json.loads(json.dumps(dict(payload), sort_keys=True))

    def observe_frame(self, frame: EngineFrame) -> bool:
        if not isinstance(frame, EngineFrame):
            raise ValueError("market engine audit frame is invalid")
        if frame.header.strategy_group_id != self._strategy_group_id:
            raise ValueError("market engine audit strategy group is invalid")
        if frame.message_type not in {"engine_health", "order_candidate"}:
            raise ValueError("market engine audit frame type is invalid")
        observed_at = _milliseconds_utc(frame.header.sent_at)
        generation = frame.header.engine_generation
        if self._state.get("engine_generation") not in {None, generation}:
            self._state["candidates"] = {}
            self._state["health"] = None
        self._state["engine_generation"] = generation
        self._state["observed_at"] = observed_at.isoformat()
        if frame.message_type == "engine_health":
            self._state["health"] = self._validate_health(frame.payload)
            self._state["health_observed_at"] = observed_at.isoformat()
        else:
            candidate = frame.order_candidate
            if candidate is None:
                raise ValueError("market engine audit candidate is unavailable")
            candidates = self._state.get("candidates")
            if not isinstance(candidates, dict):
                candidates = {}
                self._state["candidates"] = candidates
            candidates[candidate.contract] = asdict(candidate)
        return self._persist_if_due(observed_at)

    def _persist_if_due(self, observed_at: datetime, *, force: bool = False) -> bool:
        now = _aware_utc(self._clock())
        last = self._last_persisted_at
        if not force and (
            self._state.get("health") is None
            or last is not None
            and (now - last).total_seconds() < self._interval_seconds
        ):
            return False
        if self._state.get("health") is None:
            return False
        health = self._state["health"]
        assert isinstance(health, dict)
        result = "healthy" if health.get("ready") is True else "failed"
        serialized = json.dumps(
            self._state,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        with self._database.immediate_session() as session:
            row = (
                None
                if self._checkpoint_id is None
                else session.get(AuditLog, self._checkpoint_id)
            )
            if row is None:
                row = AuditLog(
                    event_type=_MARKET_ENGINE_CHECKPOINT_EVENT,
                    result=result,
                    actor_user_id=None,
                    resource_type="strategy_group",
                    resource_id=str(self._strategy_group_id),
                    redacted_detail=serialized,
                    created_at=observed_at,
                )
                session.add(row)
                session.flush()
                self._checkpoint_id = row.id
            else:
                row.result = result
                row.redacted_detail = serialized
                row.created_at = observed_at
        self._last_persisted_at = now
        return True

    def record_failure(self, error_code: str, *, engine_generation: str) -> None:
        if (
            not isinstance(error_code, str)
            or _ERROR_RE.fullmatch(error_code) is None
            or not isinstance(engine_generation, str)
            or not engine_generation
        ):
            raise ValueError("market engine audit failure is invalid")
        now = _aware_utc(self._clock())
        if self._state.get("engine_generation") not in {
            None,
            engine_generation,
        }:
            self._state["health"] = None
            self._state["candidates"] = {}
            self._state["health_observed_at"] = None
        health = self._state.get("health")
        if not isinstance(health, dict):
            health = {
                "ws_generation": 0,
                "plan_epoch": 0,
                "gate_plan_epoch": 0,
                "subscription_count": 0,
                "subscriptions": [],
                "last_control_frame_at": None,
                "last_public_frame_at": None,
                "last_public_receipt_at": None,
                "batch_count": 0,
                "batch_events": 0,
                "last_batch_at": None,
                "last_batch_events": 0,
                "last_batch_duration_us": 0,
                "batch_duration_us_p50": 0,
                "batch_duration_us_p99": 0,
                "batch_duration_us_max": 0,
                "buffer_depth": 0,
                "buffer_high_water": 0,
                "evaluation_mode": "event_driven",
                "market_event_count": 0,
                "evaluation_count": 0,
                "market_queue_depth": 0,
                "market_queue_high_water": 0,
                "market_queue_capacity": 16_384,
                "queue_latency_us_p50": 0,
                "queue_latency_us_p99": 0,
                "queue_latency_us_max": 0,
                "evaluation_duration_us_p50": 0,
                "evaluation_duration_us_p99": 0,
                "evaluation_duration_us_max": 0,
                "last_evaluation_at": None,
                "last_evaluated_sequence": None,
                "execution_fence_open": False,
                "candidate_count": 0,
                "ready": False,
                "resnapshot_reason": None,
                "faults": [],
                "symbol_quotes": [],
                "strategy_audits": [],
                "aggregate_audits": [],
            }
            self._state["health"] = health
        faults = health.get("faults")
        if not isinstance(faults, list):
            faults = []
            health["faults"] = faults
        faults[:] = [item for item in faults if item != error_code][-15:]
        faults.append(error_code)
        health["ready"] = False
        self._state["engine_generation"] = engine_generation
        self._state["observed_at"] = now.isoformat()
        self._state["health_observed_at"] = now.isoformat()
        self._persist_if_due(now, force=True)


class QueuedMarketEngineAuditCheckpointService:
    """Serialize audit writes off the execution loop without gating candidates."""

    def __init__(
        self,
        delegate: MarketEngineAuditCheckpointService,
        *,
        capacity: int = 64,
    ) -> None:
        if (
            not isinstance(delegate, MarketEngineAuditCheckpointService)
            or type(capacity) is not int
            or not 1 <= capacity <= 1_024
        ):
            raise ValueError("queued market engine audit service is invalid")
        self._delegate = delegate
        self._queue: queue.Queue[tuple[str, object, str | None]] = queue.Queue(
            maxsize=capacity
        )
        self._failed = threading.Event()
        self._stop_requested = threading.Event()
        self._closed = False
        self._worker = threading.Thread(
            target=self._run,
            name="market-engine-audit-checkpoint",
            daemon=True,
        )
        self._worker.start()

    @property
    def failed(self) -> bool:
        return self._failed.is_set()

    def _offer(self, item: tuple[str, object, str | None]) -> None:
        if self._closed or self.failed:
            raise RuntimeError("queued market engine audit service is unavailable")
        try:
            self._queue.put_nowait(item)
        except queue.Full:
            self._failed.set()
            raise RuntimeError("queued market engine audit service is full") from None

    def observe_frame(self, frame: EngineFrame) -> None:
        if not isinstance(frame, EngineFrame):
            raise ValueError("market engine audit frame is invalid")
        self._offer(("frame", frame, None))

    def record_failure(self, error_code: str, *, engine_generation: str) -> None:
        if not isinstance(error_code, str) or not isinstance(engine_generation, str):
            raise ValueError("market engine audit failure is invalid")
        self._offer(("failure", error_code, engine_generation))

    def _run(self) -> None:
        while True:
            if self._stop_requested.is_set() and self._queue.empty():
                return
            try:
                item = self._queue.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                kind, value, generation = item
                if self.failed:
                    continue
                if kind == "frame":
                    self._delegate.observe_frame(value)
                else:
                    self._delegate.record_failure(
                        value, engine_generation=generation
                    )
            except Exception:
                self._failed.set()
            finally:
                self._queue.task_done()

    def flush(self, timeout: float = 1.0) -> bool:
        if (
            not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or timeout < 0
        ):
            raise ValueError("queued market engine audit flush timeout is invalid")
        completed = threading.Event()

        def wait_for_queue() -> None:
            self._queue.join()
            completed.set()

        waiter = threading.Thread(target=wait_for_queue, daemon=True)
        waiter.start()
        return completed.wait(float(timeout)) and not self.failed

    def close(self, timeout: float = 0.25) -> bool:
        if (
            not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or timeout < 0
        ):
            raise ValueError("queued market engine audit close timeout is invalid")
        if self._closed:
            return not self._worker.is_alive()
        self._closed = True
        self._stop_requested.set()
        self._worker.join(float(timeout))
        if self._worker.is_alive():
            self._failed.set()
            return False
        return not self.failed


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
