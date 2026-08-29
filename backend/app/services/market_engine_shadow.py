"""Canonical Python/Rust decision traces and fail-open shadow comparison.

Shadow comparison can close a future promotion gate, but it must never become
an execution gate for the currently authoritative Python worker.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import json
import queue
import threading
import time
from typing import Literal, Protocol

from sqlalchemy import select

from app.core.database import Database
from app.domain.execution.types import Side
from app.services.audit import add_audit_log
from app.services.execution_engine import CreateOrdinaryAction
from app.models import (
    CrossSymbolAggregateLeg,
    CrossSymbolBatchAllocation,
    ExecutionCycleRuntime,
    SideCycle,
    StrategyRun,
    VirtualBatch,
)
from app.services.cross_symbol_executor import CrossSymbolDecisionObservation
from app.services.market_engine_protocol import OrderCandidate


TraceSource = Literal["python", "rust"]


def _canonical_decimal(value: object, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if isinstance(value, bool):
        raise ValueError("decision decimal is invalid")
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as error:
        raise ValueError("decision decimal is invalid") from error
    if not parsed.is_finite():
        raise ValueError("decision decimal is invalid")
    try:
        quantized = parsed.quantize(Decimal("0.000000000000000001"))
    except InvalidOperation as error:
        raise ValueError("decision decimal is invalid") from error
    if parsed != quantized:
        raise ValueError("decision decimal is not exact at Fixed18 scale")
    result = format(quantized, "f")
    return "0.000000000000000000" if result == "-0.000000000000000000" else result


def _identity(value: object, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if not isinstance(value, str) or not value or len(value.encode("utf-8")) > 512:
        raise ValueError("decision identity is invalid")
    return value


@dataclass(frozen=True, slots=True)
class DecisionAllocation:
    allocation_id: int | None
    installed_at_candidate: bool
    batch_id: int
    planned_quantity: str
    applied_quantity: str

    def __post_init__(self) -> None:
        if self.allocation_id is not None and (
            type(self.allocation_id) is not int or self.allocation_id <= 0
        ):
            raise ValueError("decision allocation id is invalid")
        if type(self.installed_at_candidate) is not bool:
            raise ValueError("decision allocation install flag is invalid")
        if type(self.batch_id) is not int or self.batch_id <= 0:
            raise ValueError("decision allocation batch is invalid")
        object.__setattr__(
            self,
            "planned_quantity",
            _canonical_decimal(self.planned_quantity),
        )
        object.__setattr__(
            self,
            "applied_quantity",
            _canonical_decimal(self.applied_quantity),
        )


@dataclass(frozen=True, slots=True)
class DecisionEvidence:
    trigger_price: str
    bid: str
    ask: str
    interval_peak: str | None = None
    callback_price: str | None = None
    actual_layer: int | None = None
    share: str | None = None
    source_value: str | None = None
    target_reference_price: str | None = None
    quantity_before_rounding: str | None = None
    quantity_after_rounding: str | None = None
    batch_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for field in ("trigger_price", "bid", "ask"):
            object.__setattr__(self, field, _canonical_decimal(getattr(self, field)))
        for field in (
            "interval_peak",
            "callback_price",
            "share",
            "source_value",
            "target_reference_price",
            "quantity_before_rounding",
            "quantity_after_rounding",
        ):
            object.__setattr__(
                self,
                field,
                _canonical_decimal(getattr(self, field), optional=True),
            )
        if self.actual_layer is not None and (
            type(self.actual_layer) is not int or self.actual_layer <= 0
        ):
            raise ValueError("decision evidence layer is invalid")
        if (
            not isinstance(self.batch_ids, tuple)
            or any(_identity(item) is None for item in self.batch_ids)
            or tuple(sorted(set(self.batch_ids))) != self.batch_ids
        ):
            raise ValueError("decision evidence batches are not canonical")


@dataclass(frozen=True, slots=True)
class DecisionTrace:
    source: TraceSource
    trigger_identity: str
    config_version: int
    position_version: int
    aggregate_group_version: int
    leg_identity: str
    purpose: str
    contract: str
    side: Literal["buy", "sell"]
    quantity: str
    reduce_only: bool
    layer_no: int
    target_identity: str | None
    allocations: tuple[DecisionAllocation, ...]
    evidence: DecisionEvidence

    def __post_init__(self) -> None:
        if self.source not in {"python", "rust"}:
            raise ValueError("decision trace source is invalid")
        for field in ("trigger_identity", "leg_identity", "purpose", "contract"):
            object.__setattr__(self, field, _identity(getattr(self, field)))
        object.__setattr__(
            self,
            "target_identity",
            _identity(self.target_identity, optional=True),
        )
        if self.side not in {"buy", "sell"} or type(self.reduce_only) is not bool:
            raise ValueError("decision order direction is invalid")
        if any(
            type(item) is not int or item <= 0
            for item in (
                self.config_version,
                self.position_version,
                self.aggregate_group_version,
                self.layer_no,
            )
        ):
            raise ValueError("decision state version is invalid")
        object.__setattr__(self, "quantity", _canonical_decimal(self.quantity))
        if self.quantity == "0.000000000000000000":
            raise ValueError("decision quantity must be positive")
        if not isinstance(self.allocations, tuple) or any(
            not isinstance(item, DecisionAllocation) for item in self.allocations
        ):
            raise ValueError("decision allocations are invalid")
        ordered = tuple(
            sorted(
                self.allocations,
                key=lambda item: (
                    item.batch_id,
                    -1 if item.allocation_id is None else item.allocation_id,
                ),
            )
        )
        if len({(item.allocation_id, item.batch_id) for item in ordered}) != len(
            ordered
        ):
            raise ValueError("decision allocations are duplicated")
        object.__setattr__(self, "allocations", ordered)
        if not isinstance(self.evidence, DecisionEvidence):
            raise ValueError("decision evidence is invalid")

    @property
    def match_key(self) -> tuple[object, ...]:
        return (
            self.trigger_identity,
            self.config_version,
            self.position_version,
            self.aggregate_group_version,
            self.leg_identity,
        )

    def comparison_payload(self) -> dict[str, object]:
        payload = asdict(self)
        payload.pop("source")
        return payload

    def canonical_json(self) -> str:
        return json.dumps(
            asdict(self),
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )


@dataclass(frozen=True, slots=True)
class ShadowMismatch:
    match_key: tuple[object, ...]
    python: DecisionTrace | None
    rust: DecisionTrace | None
    observed_at_ms: int


@dataclass(frozen=True, slots=True)
class ShadowSummary:
    engine_generation: str | None
    observed_at_ms: int
    event_count: int
    candidate_count: int
    matched: int
    mismatched: int
    pending_python: int
    pending_rust: int
    buffer_high_water: int
    promotion_eligible: bool
    persistence_errors: int


@dataclass(frozen=True, slots=True)
class PythonDecisionBatch:
    """The final Python action set observed immediately before Gate execution."""

    loaded: object
    quote: object
    decision: object
    trigger_states: tuple[object | None, ...]

    def __post_init__(self) -> None:
        actions = getattr(self.decision, "actions", None)
        if (
            not isinstance(actions, tuple)
            or not isinstance(self.trigger_states, tuple)
            or len(actions) != len(self.trigger_states)
        ):
            raise ValueError("Python shadow decision batch is invalid")


@dataclass(frozen=True, slots=True)
class PythonShadowContext:
    engine_generation: str
    strategy_group_id: int
    config_version: int
    state_version: int

    def __post_init__(self) -> None:
        _identity(self.engine_generation)
        if any(
            type(item) is not int or item <= 0
            for item in (
                self.strategy_group_id,
                self.config_version,
                self.state_version,
            )
        ):
            raise ValueError("Python shadow context is invalid")


class ShadowSink(Protocol):
    def record_mismatch(self, mismatch: ShadowMismatch) -> None: ...

    def record_summary(self, summary: ShadowSummary) -> None: ...


class DatabaseShadowSink:
    """Persist coalesced promotion evidence in the existing audit journal."""

    def __init__(self, *, database: Database, strategy_group_id: int) -> None:
        if not isinstance(database, Database):
            raise ValueError("shadow database is invalid")
        if type(strategy_group_id) is not int or strategy_group_id <= 0:
            raise ValueError("shadow strategy group is invalid")
        self._database = database
        self._strategy_group_id = strategy_group_id

    def record_mismatch(self, mismatch: ShadowMismatch) -> None:
        if not isinstance(mismatch, ShadowMismatch):
            raise ValueError("shadow mismatch is invalid")
        with self._database.immediate_session() as session:
            add_audit_log(
                session,
                event_type="market_engine.shadow_mismatch",
                result="mismatch",
                actor_user_id=None,
                resource_type="strategy_group",
                resource_id=self._strategy_group_id,
                detail=asdict(mismatch),
            )

    def record_summary(self, summary: ShadowSummary) -> None:
        if not isinstance(summary, ShadowSummary):
            raise ValueError("shadow summary is invalid")
        with self._database.immediate_session() as session:
            add_audit_log(
                session,
                event_type="market_engine.shadow_summary",
                result=("success" if summary.promotion_eligible else "ineligible"),
                actor_user_id=None,
                resource_type="strategy_group",
                resource_id=self._strategy_group_id,
                detail=asdict(summary),
            )


class QueuedShadowSink:
    """Bounded, nonblocking adapter keeping SQLite off the execution loop."""

    def __init__(self, delegate: ShadowSink, *, capacity: int = 256) -> None:
        if (
            not callable(getattr(delegate, "record_mismatch", None))
            or not callable(getattr(delegate, "record_summary", None))
            or type(capacity) is not int
            or not 1 <= capacity <= 10_000
        ):
            raise ValueError("queued shadow sink is invalid")
        self._delegate = delegate
        self._queue: queue.Queue[tuple[str, object] | None] = queue.Queue(
            maxsize=capacity
        )
        self._failure_callback = None
        self._failed = threading.Event()
        self._stop_requested = threading.Event()
        self._idle = threading.Event()
        self._idle.set()
        self._closed = False
        self._worker = threading.Thread(
            target=self._run,
            name="market-engine-shadow-sink",
            daemon=True,
        )
        self._worker.start()

    @property
    def pending(self) -> int:
        return self._queue.unfinished_tasks

    @property
    def failed(self) -> bool:
        return self._failed.is_set()

    @property
    def worker_alive(self) -> bool:
        return self._worker.is_alive()

    def set_failure_callback(self, callback) -> None:
        if not callable(callback) or self._failure_callback is not None:
            raise ValueError("queued shadow failure callback is invalid")
        self._failure_callback = callback
        if self.failed:
            callback()

    def _mark_failed(self) -> None:
        if self._failed.is_set():
            return
        self._failed.set()
        callback = self._failure_callback
        if callback is not None:
            try:
                callback()
            except Exception:
                pass

    def _offer(self, kind: str, value: object) -> None:
        if self._closed or self.failed:
            raise RuntimeError("queued shadow sink is unavailable")
        self._idle.clear()
        try:
            self._queue.put_nowait((kind, value))
        except queue.Full:
            self._mark_failed()
            raise RuntimeError("queued shadow sink is full") from None

    def record_mismatch(self, mismatch: ShadowMismatch) -> None:
        if not isinstance(mismatch, ShadowMismatch):
            raise ValueError("shadow mismatch is invalid")
        self._offer("mismatch", mismatch)

    def record_summary(self, summary: ShadowSummary) -> None:
        if not isinstance(summary, ShadowSummary):
            raise ValueError("shadow summary is invalid")
        self._offer("summary", summary)

    def _run(self) -> None:
        while True:
            if self._stop_requested.is_set() and self._queue.empty():
                return
            try:
                item = self._queue.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                kind, value = item
                if self.failed:
                    continue
                if kind == "mismatch":
                    self._delegate.record_mismatch(value)
                else:
                    self._delegate.record_summary(value)
            except Exception:
                self._mark_failed()
            finally:
                self._queue.task_done()
                if self._queue.unfinished_tasks == 0:
                    self._idle.set()

    def wait_failed(self, timeout: float) -> bool:
        return self._failed.wait(timeout)

    def flush(self, timeout: float) -> bool:
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout < 0:
            raise ValueError("queued shadow flush timeout is invalid")
        return self._idle.wait(float(timeout)) and not self.failed

    def close(self, timeout: float = 0.25) -> bool:
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout < 0:
            raise ValueError("queued shadow close timeout is invalid")
        if self._closed and not self.worker_alive:
            return True
        self._closed = True
        self._stop_requested.set()
        self._worker.join(float(timeout))
        if self.worker_alive:
            self._mark_failed()
            return False
        return True

class ShadowComparator:
    """Pair independently arriving traces without entering execution control."""

    def __init__(self, *, sink: ShadowSink, summary_interval_ms: int = 1_000) -> None:
        if not callable(getattr(sink, "record_mismatch", None)) or not callable(
            getattr(sink, "record_summary", None)
        ):
            raise ValueError("shadow sink is invalid")
        if type(summary_interval_ms) is not int or summary_interval_ms < 1:
            raise ValueError("shadow summary interval is invalid")
        self._sink = sink
        self._summary_interval_ms = summary_interval_ms
        self._engine_generation: str | None = None
        self._pending: dict[tuple[object, ...], dict[str, DecisionTrace]] = {}
        self._last_summary_at_ms: int | None = None
        self._event_count = 0
        self._candidate_count = 0
        self._buffer_high_water = 0
        self.matched = 0
        self.mismatched = 0
        self.persistence_errors = 0
        self.promotion_eligible = True
        self._persistence_failed = False
        self._persistence_lock = threading.Lock()

    def start_generation(self, engine_generation: str) -> None:
        generation = _identity(engine_generation)
        if generation == self._engine_generation:
            return
        self._engine_generation = generation
        self._pending.clear()
        self._last_summary_at_ms = None
        self._event_count = 0
        self._candidate_count = 0
        self._buffer_high_water = 0
        self.matched = 0
        self.mismatched = 0
        if not self._persistence_failed:
            self.persistence_errors = 0
            self.promotion_eligible = True

    def mark_persistence_failure(self) -> None:
        with self._persistence_lock:
            if self._persistence_failed:
                return
            self._persistence_failed = True
            self.persistence_errors += 1
            self.promotion_eligible = False

    def _safe_mismatch(self, mismatch: ShadowMismatch) -> None:
        try:
            self._sink.record_mismatch(mismatch)
        except Exception:
            self.mark_persistence_failure()

    def _safe_summary(self, summary: ShadowSummary) -> None:
        try:
            self._sink.record_summary(summary)
        except Exception:
            self.mark_persistence_failure()

    def observe(self, trace: DecisionTrace, *, observed_at_ms: int) -> str:
        if not isinstance(trace, DecisionTrace):
            raise ValueError("shadow trace is invalid")
        if type(observed_at_ms) is not int or observed_at_ms < 0:
            raise ValueError("shadow observation time is invalid")
        self._candidate_count += 1
        pair = self._pending.setdefault(trace.match_key, {})
        prior = pair.get(trace.source)
        if prior is not None:
            if prior == trace:
                self.checkpoint(observed_at_ms=observed_at_ms)
                return "duplicate"
            self.promotion_eligible = False
            self.mismatched += 1
            self._safe_mismatch(
                ShadowMismatch(
                    match_key=trace.match_key,
                    python=trace if trace.source == "python" else pair.get("python"),
                    rust=trace if trace.source == "rust" else pair.get("rust"),
                    observed_at_ms=observed_at_ms,
                )
            )
            self.checkpoint(observed_at_ms=observed_at_ms)
            return "mismatched"
        pair[trace.source] = trace
        if len(pair) < 2:
            self.checkpoint(observed_at_ms=observed_at_ms)
            return "pending"
        python = pair.get("python")
        rust = pair.get("rust")
        if python is None or rust is None:
            raise RuntimeError("shadow pair is invalid")
        del self._pending[trace.match_key]
        if python.comparison_payload() == rust.comparison_payload():
            self.matched += 1
            result = "matched"
        else:
            self.mismatched += 1
            self.promotion_eligible = False
            self._safe_mismatch(
                ShadowMismatch(
                    match_key=trace.match_key,
                    python=python,
                    rust=rust,
                    observed_at_ms=observed_at_ms,
                )
            )
            result = "mismatched"
        self.checkpoint(observed_at_ms=observed_at_ms)
        return result

    def resolve_identity_mismatch(
        self,
        *,
        python_identities: tuple[str, ...],
        rust_identities: tuple[str, ...],
        observed_at_ms: int,
    ) -> None:
        """Persist differently keyed traces together and remove both pending sides."""

        if (
            not isinstance(python_identities, tuple)
            or not isinstance(rust_identities, tuple)
            or not python_identities
            or len(python_identities) != len(rust_identities)
            or any(_identity(item) is None for item in (*python_identities, *rust_identities))
            or type(observed_at_ms) is not int
            or observed_at_ms < 0
        ):
            raise ValueError("shadow identity mismatch evidence is invalid")

        def locate(source: TraceSource, identity: str):
            matches = [
                (key, pair[source])
                for key, pair in self._pending.items()
                if source in pair and pair[source].trigger_identity == identity
            ]
            if len(matches) != 1:
                raise ValueError("shadow identity mismatch trace is unavailable")
            return matches[0]

        located = tuple(
            (
                locate("python", python_identity),
                locate("rust", rust_identity),
            )
            for python_identity, rust_identity in zip(
                python_identities, rust_identities, strict=True
            )
        )
        if len(
            {
                (source, key)
                for python, rust in located
                for source, (key, _trace) in (("python", python), ("rust", rust))
            }
        ) != len(located) * 2:
            raise ValueError("shadow identity mismatch traces are duplicated")

        for (python_key, python), (rust_key, rust) in located:
            for key, source in ((python_key, "python"), (rust_key, "rust")):
                pair = self._pending[key]
                del pair[source]
                if not pair:
                    del self._pending[key]
            self.mismatched += 1
            self.promotion_eligible = False
            self._safe_mismatch(
                ShadowMismatch(
                    match_key=(
                        "trigger_identity_mismatch",
                        python.trigger_identity,
                        rust.trigger_identity,
                    ),
                    python=python,
                    rust=rust,
                    observed_at_ms=observed_at_ms,
                )
            )
        self.checkpoint(observed_at_ms=observed_at_ms)

    def resolve_pair_timeout(
        self,
        *,
        python_identities: tuple[str, ...],
        rust_identities: tuple[str, ...],
        observed_at_ms: int,
    ) -> None:
        """Persist the actual unmatched side(s) and remove their pending traces."""

        identities = (
            ("python", python_identities),
            ("rust", rust_identities),
        )
        if (
            any(not isinstance(values, tuple) for _source, values in identities)
            or not python_identities
            and not rust_identities
            or any(
                _identity(identity) is None
                for _source, values in identities
                for identity in values
            )
            or type(observed_at_ms) is not int
            or observed_at_ms < 0
        ):
            raise ValueError("shadow pair timeout evidence is invalid")
        located = []
        for source, values in identities:
            for identity in values:
                matches = [
                    (key, pair[source])
                    for key, pair in self._pending.items()
                    if source in pair and pair[source].trigger_identity == identity
                ]
                if len(matches) != 1:
                    raise ValueError("shadow pair timeout trace is unavailable")
                located.append((source, *matches[0]))
        if len({(source, key) for source, key, _trace in located}) != len(located):
            raise ValueError("shadow pair timeout traces are duplicated")

        for source, key, trace in located:
            pair = self._pending[key]
            del pair[source]
            if not pair:
                del self._pending[key]
            self.mismatched += 1
            self.promotion_eligible = False
            self._safe_mismatch(
                ShadowMismatch(
                    match_key=("shadow_pair_timeout", source, trace.trigger_identity),
                    python=trace if source == "python" else None,
                    rust=trace if source == "rust" else None,
                    observed_at_ms=observed_at_ms,
                )
            )
        self.checkpoint(observed_at_ms=observed_at_ms)

    def checkpoint(
        self,
        *,
        observed_at_ms: int,
        event_count: int | None = None,
        buffer_high_water: int | None = None,
    ) -> bool:
        if type(observed_at_ms) is not int or observed_at_ms < 0:
            raise ValueError("shadow checkpoint time is invalid")
        if event_count is not None:
            if type(event_count) is not int or event_count < self._event_count:
                raise ValueError("shadow event count is invalid")
            self._event_count = event_count
        if buffer_high_water is not None:
            if type(buffer_high_water) is not int or buffer_high_water < 0:
                raise ValueError("shadow buffer high-water is invalid")
            self._buffer_high_water = max(
                self._buffer_high_water, buffer_high_water
            )
        last = self._last_summary_at_ms
        if last is not None and observed_at_ms - last < self._summary_interval_ms:
            return False
        pending_python = sum("python" in item for item in self._pending.values())
        pending_rust = sum("rust" in item for item in self._pending.values())
        self._safe_summary(
            ShadowSummary(
                engine_generation=self._engine_generation,
                observed_at_ms=observed_at_ms,
                event_count=self._event_count,
                candidate_count=self._candidate_count,
                matched=self.matched,
                mismatched=self.mismatched,
                pending_python=pending_python,
                pending_rust=pending_rust,
                buffer_high_water=self._buffer_high_water,
                promotion_eligible=(
                    self.promotion_eligible
                    and pending_python == 0
                    and pending_rust == 0
                    and self.persistence_errors == 0
                ),
                persistence_errors=self.persistence_errors,
            )
        )
        self._last_summary_at_ms = observed_at_ms
        return True

    def finalize(self, *, observed_at_ms: int) -> bool:
        """Close the promotion gate unless every observed trace was paired."""

        if type(observed_at_ms) is not int or observed_at_ms < 0:
            raise ValueError("shadow finalize time is invalid")
        if self._pending:
            self.promotion_eligible = False
            for key, pair in tuple(self._pending.items()):
                self.mismatched += 1
                self._safe_mismatch(
                    ShadowMismatch(
                        match_key=key,
                        python=pair.get("python"),
                        rust=pair.get("rust"),
                        observed_at_ms=observed_at_ms,
                    )
                )
            self._pending.clear()
        self.checkpoint(observed_at_ms=observed_at_ms)
        return (
            self.promotion_eligible
            and self.persistence_errors == 0
            and not self._pending
        )

    def disqualify(self, reason: str, *, observed_at_ms: int) -> None:
        """Persist a non-comparable observation without raising to execution."""

        _identity(reason)
        if type(observed_at_ms) is not int or observed_at_ms < 0:
            raise ValueError("shadow disqualification time is invalid")
        self.promotion_eligible = False
        self.mismatched += 1
        key = ("shadow_observer_error", reason, self.mismatched, observed_at_ms)
        self._safe_mismatch(
            ShadowMismatch(
                match_key=key,
                python=None,
                rust=None,
                observed_at_ms=observed_at_ms,
            )
        )
        self.checkpoint(observed_at_ms=observed_at_ms)


def rust_trigger_identity(
    *,
    engine_generation: str,
    strategy_group_id: int,
    config_version: int,
    state_version: int,
    conflict_position_versions: tuple[tuple[int, int], ...],
    aggregate_version: int,
    receive_sequence: int,
    conflict_identity: str,
    purpose: str,
    layer_no: int,
) -> str:
    """Reproduce ``engine.rs::candidate`` trigger material byte-for-byte."""

    for value in (engine_generation, conflict_identity, purpose):
        if not isinstance(value, str) or not value:
            raise ValueError("Rust trigger material identity is invalid")
        try:
            value.encode("ascii")
        except UnicodeEncodeError as error:
            raise ValueError("Rust trigger material identity is invalid") from error
    for value in (
        strategy_group_id,
        config_version,
        state_version,
        aggregate_version,
        receive_sequence,
        layer_no,
    ):
        if type(value) is not int or value <= 0:
            raise ValueError("Rust trigger material version is invalid")
    if not isinstance(conflict_position_versions, tuple) or any(
        not isinstance(item, tuple)
        or len(item) != 2
        or any(type(value) is not int or value <= 0 for value in item)
        for item in conflict_position_versions
    ):
        raise ValueError("Rust conflict position versions are invalid")
    positions = ",".join(
        f"{identity}:{version}"
        for identity, version in sorted(set(conflict_position_versions))
    )
    if not positions:
        raise ValueError("Rust conflict position versions are empty")
    material = "|".join(
        (
            engine_generation,
            str(strategy_group_id),
            str(config_version),
            str(state_version),
            positions,
            str(aggregate_version),
            str(receive_sequence),
            conflict_identity,
            purpose,
            str(layer_no),
        )
    )
    return "trg:" + hashlib.sha256(material.encode("ascii")).hexdigest()


def _order_side(side: Side, reduce_only: bool) -> Literal["buy", "sell"]:
    if side is Side.LONG:
        return "sell" if reduce_only else "buy"
    if side is Side.SHORT:
        return "buy" if reduce_only else "sell"
    raise ValueError("Python decision side is invalid")


def _direct_leg_identity(contract: str, side: str) -> str:
    return f"cycle:{contract}:{side}"


def _aggregate_leg_identity(
    kind: str,
    group_id: int,
    role: str,
    contract: str,
    side: str,
    leg_id: int | None,
) -> str:
    durable_leg = "none" if leg_id is None else str(leg_id)
    return f"{kind}:{group_id}:{role}:{durable_leg}:{contract}:{side}"


def _side_state(loaded: object, side: Side) -> object:
    states = getattr(getattr(loaded, "state", None), "sides", None)
    if not isinstance(states, tuple):
        raise ValueError("Python decision side state is invalid")
    matches = tuple(item for item in states if getattr(item, "side", None) is side)
    if len(matches) != 1:
        raise ValueError("Python decision side state is ambiguous")
    return matches[0]


def decision_traces_from_python_batch(
    batch: PythonDecisionBatch,
    context: PythonShadowContext,
) -> tuple[DecisionTrace, ...]:
    """Convert the final Python Gate actions using the Rust identity formula."""

    if not isinstance(batch, PythonDecisionBatch) or not isinstance(
        context, PythonShadowContext
    ):
        raise ValueError("Python shadow conversion context is invalid")
    loaded = batch.loaded
    quote = batch.quote
    state = getattr(loaded, "state", None)
    run_id = getattr(state, "run_id", None)
    contract = getattr(state, "contract", None)
    run_version = getattr(loaded, "run_version", None)
    cycle_ids = getattr(loaded, "cycle_ids", None)
    cycle_versions = getattr(loaded, "cycle_versions", None)
    receive_sequence = getattr(quote, "bbo_sequence", None)
    bid = getattr(quote, "bid", None)
    ask = getattr(quote, "ask", None)
    if (
        type(run_id) is not int
        or run_id <= 0
        or not isinstance(contract, str)
        or not contract
        or type(run_version) is not int
        or run_version <= 0
        or not isinstance(cycle_ids, dict)
        or not isinstance(cycle_versions, dict)
        or type(receive_sequence) is not int
        or receive_sequence <= 0
    ):
        raise ValueError("Python decision projection is invalid")
    traces: list[DecisionTrace] = []
    for action, trigger_state in zip(
        batch.decision.actions, batch.trigger_states, strict=True
    ):
        if not isinstance(action, CreateOrdinaryAction):
            continue
        side = action.side
        side_name = side.value
        cycle_id = cycle_ids.get(side_name)
        cycle_version = cycle_versions.get(side_name)
        if (
            type(cycle_id) is not int
            or cycle_id <= 0
            or type(cycle_version) is not int
            or cycle_version <= 0
        ):
            raise ValueError("Python decision cycle is invalid")
        order_side = _order_side(side, action.reduce_only)
        layer_no = max(1, action.layer_no)
        callback_price = (
            bid
            if side is Side.LONG and action.reduce_only
            else ask
            if side is Side.LONG
            else ask
            if action.reduce_only
            else bid
        )
        if trigger_state is None:
            if action.purpose != "initial":
                raise ValueError("Python trigger evidence is missing")
            trigger_price = callback_price
        else:
            trigger_price = getattr(trigger_state, "trigger_price", None)
        # Direct candidates use the cycle version for aggregate_version.  The
        # aggregate branches below replace this with their durable group root.
        aggregate_version = cycle_version
        conflict_identity = f"cycle:{cycle_id}"
        leg_identity = _direct_leg_identity(contract, order_side)
        target_identity = None
        allocations: tuple[DecisionAllocation, ...] = ()
        side_state = _side_state(loaded, side)
        interval_peak = None
        target_reference_price = None
        batch_ids: tuple[str, ...] = ()
        if action.purpose == "cross_take_profit":
            groups = tuple(
                item.cross_aggregate_group
                for item in state.sides
                if getattr(item, "cross_aggregate_group", None) is not None
            )
            if len(groups) != 1:
                raise ValueError("Python same-symbol aggregate is ambiguous")
            group = groups[0]
            role = action.cross_aggregate_leg
            if (
                action.cross_aggregate_group_id != group.id
                or action.cross_aggregate_group_version != group.version
                or role not in {"initiator", "opposite"}
                or side
                is not (
                    group.initiator_side
                    if role == "initiator"
                    else group.opposite_side
                )
            ):
                raise ValueError("Python same-symbol aggregate identity is invalid")
            group_allocations = (
                group.initiator_allocations
                if role == "initiator"
                else group.opposite_allocations
            )
            all_allocations = (
                *group.initiator_allocations,
                *group.opposite_allocations,
            )
            if not group_allocations or any(
                type(item.allocation_id) is not int or item.allocation_id <= 0
                for item in all_allocations
            ):
                raise ValueError("Python same-symbol allocations are incomplete")
            aggregate_version = group.version
            conflict_identity = f"aggregate:same_symbol:{group.id}"
            layer_no = group.opposite_layer_count
            leg_identity = _aggregate_leg_identity(
                "same_symbol",
                group.id,
                role,
                contract,
                order_side,
                None,
            )
            target_identity = f"{contract}:{side_name}:cycle:{cycle_id}"
            allocations = tuple(
                DecisionAllocation(
                    allocation_id=item.allocation_id,
                    installed_at_candidate=True,
                    batch_id=item.batch_id,
                    planned_quantity=item.planned_quantity,
                    applied_quantity=item.applied_quantity,
                )
                for item in group_allocations
                if item.applied_quantity < item.planned_quantity
            )
            if not allocations:
                raise ValueError("Python same-symbol aggregate is already applied")
            interval_peak = group.peak_profit_rate
            callback_price = (
                bid if group.initiator_side is Side.LONG else ask
            )
            target_reference_price = group.opposite_reference_price
            batch_ids = tuple(
                sorted(
                    str(item.batch_id)
                    for item in all_allocations
                    if item.applied_quantity < item.planned_quantity
                )
            )
        elif action.purpose == "replenishment":
            interval_peak = getattr(side_state, "replenishment_extremum", None)
        elif action.purpose == "take_profit":
            active_batches = tuple(side_state.active_batches())
            take_profit_tracker = getattr(side_state, "take_profit_tracker", None)
            if not active_batches or take_profit_tracker is None:
                raise ValueError("Python take-profit batches are missing")
            interval_peak = getattr(take_profit_tracker, "peak_rate", None)
            if len(active_batches) == 1:
                target_reference_price = active_batches[0].average_price
                batch_ids = (str(active_batches[0].id),)
            else:
                # Multi-batch and same-symbol traces require their frozen
                # allocation proof, supplied by the durable runtime adapter.
                raise ValueError("Python aggregate trace requires durable proof")
        identity = rust_trigger_identity(
            engine_generation=context.engine_generation,
            strategy_group_id=context.strategy_group_id,
            config_version=context.config_version,
            state_version=context.state_version,
            conflict_position_versions=((run_id, run_version),),
            aggregate_version=aggregate_version,
            receive_sequence=receive_sequence,
            conflict_identity=conflict_identity,
            purpose=action.purpose,
            layer_no=layer_no,
        )
        traces.append(
            DecisionTrace(
                source="python",
                trigger_identity=identity,
                config_version=context.config_version,
                position_version=run_version,
                aggregate_group_version=aggregate_version,
                leg_identity=leg_identity,
                purpose=action.purpose,
                contract=contract,
                side=order_side,
                quantity=action.quantity,
                reduce_only=action.reduce_only,
                layer_no=layer_no,
                target_identity=target_identity,
                allocations=allocations,
                evidence=DecisionEvidence(
                    trigger_price=trigger_price,
                    bid=bid,
                    ask=ask,
                    interval_peak=interval_peak,
                    callback_price=callback_price,
                    actual_layer=layer_no,
                    share=(
                        group.selection_share
                        if action.purpose == "cross_take_profit"
                        else None
                    ),
                    target_reference_price=target_reference_price,
                    quantity_before_rounding=action.quantity,
                    quantity_after_rounding=action.quantity,
                    batch_ids=tuple(sorted(batch_ids)),
                ),
            )
        )
    return tuple(traces)


def decision_trace_from_rust_candidate(candidate: OrderCandidate) -> DecisionTrace:
    """Map the typed Rust wire candidate without weakening any evidence field."""

    if not isinstance(candidate, OrderCandidate):
        raise ValueError("Rust decision candidate is invalid")
    plan = candidate.aggregate_plan
    if plan is None:
        leg_identity = _direct_leg_identity(candidate.contract, candidate.side)
        target_identity = None
        allocations: tuple[DecisionAllocation, ...] = ()
    else:
        leg_identity = _aggregate_leg_identity(
            plan.kind,
            plan.aggregate_group_id,
            plan.role,
            candidate.contract,
            candidate.side,
            plan.leg_id,
        )
        target_identity = ":".join(
            (candidate.contract, plan.side, "cycle", str(plan.cycle_id))
        )
        allocations = tuple(
            DecisionAllocation(
                allocation_id=item.allocation_id,
                installed_at_candidate=item.installed_at_candidate,
                batch_id=item.batch_id,
                planned_quantity=item.planned_quantity,
                applied_quantity=item.applied_quantity,
            )
            for item in plan.allocations
        )
    evidence = candidate.calculation_evidence
    return DecisionTrace(
        source="rust",
        trigger_identity=candidate.trigger_identity,
        config_version=candidate.config_version,
        position_version=candidate.position_version,
        aggregate_group_version=candidate.aggregate_group_version,
        leg_identity=leg_identity,
        purpose=candidate.purpose,
        contract=candidate.contract,
        side=candidate.side,
        quantity=candidate.quantity,
        reduce_only=candidate.reduce_only,
        layer_no=candidate.layer_no,
        target_identity=target_identity,
        allocations=allocations,
        evidence=DecisionEvidence(
            trigger_price=evidence.trigger_price,
            bid=evidence.bid,
            ask=evidence.ask,
            interval_peak=evidence.interval_peak,
            callback_price=evidence.callback_price,
            actual_layer=evidence.actual_layer,
            share=evidence.share,
            source_value=evidence.source_value,
            target_reference_price=evidence.target_reference_price,
            quantity_before_rounding=evidence.quantity_before_rounding,
            quantity_after_rounding=evidence.quantity_after_rounding,
            batch_ids=tuple(sorted(evidence.batch_ids)),
        ),
    )


def decision_traces_from_cross_symbol_observation(
    observation: CrossSymbolDecisionObservation,
    context: PythonShadowContext,
    database: Database,
) -> tuple[DecisionTrace, ...]:
    """Project both source-owned Python legs exactly as Rust candidates them."""

    if not isinstance(observation, CrossSymbolDecisionObservation):
        raise ValueError("cross-symbol shadow observation is invalid")
    if not isinstance(context, PythonShadowContext) or not isinstance(
        database, Database
    ):
        raise ValueError("cross-symbol shadow context is invalid")
    group = observation.group
    metric = observation.metric
    if (
        getattr(group, "strategy_group_id", None) != context.strategy_group_id
        or getattr(group, "id", None) != metric.group_id
        or getattr(group, "version", None) != metric.group_version
        or metric.trigger_profit_rate is None
        or metric.active_tier is None
    ):
        raise ValueError("cross-symbol shadow state is inconsistent")

    with database.session() as session:
        legs = tuple(
            session.scalars(
                select(CrossSymbolAggregateLeg)
                .where(CrossSymbolAggregateLeg.aggregate_group_id == group.id)
                .order_by(CrossSymbolAggregateLeg.role.asc())
            ).all()
        )
        if {item.role for item in legs} != {"source", "target"}:
            raise ValueError("cross-symbol shadow legs are incomplete")
        cycles = {
            item.id: item
            for item in (
                session.get(SideCycle, group.source_cycle_id),
                session.get(SideCycle, group.target_cycle_id),
            )
            if item is not None
        }
        if set(cycles) != {group.source_cycle_id, group.target_cycle_id}:
            raise ValueError("cross-symbol shadow cycles are incomplete")
        runs = {
            cycle.run_id: session.get(StrategyRun, cycle.run_id)
            for cycle in cycles.values()
        }
        if any(item is None for item in runs.values()):
            raise ValueError("cross-symbol shadow positions are incomplete")
        target_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == group.target_cycle_id
            )
        )
        target_batches = tuple(
            session.scalars(
                select(VirtualBatch)
                .where(
                    VirtualBatch.side_cycle_id == group.target_cycle_id,
                    VirtualBatch.remaining_quantity > Decimal("0"),
                )
                .order_by(VirtualBatch.sequence_no.asc(), VirtualBatch.id.asc())
            ).all()
        )
        all_batches = tuple(
            session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.id.in_(
                        tuple(
                            {
                                group.source_batch_id,
                                *(item.id for item in target_batches),
                            }
                        )
                    )
                )
            ).all()
        )
        batch_sequence = {item.id: item.sequence_no for item in all_batches}
        persisted_allocations = tuple(
            session.scalars(
                select(CrossSymbolBatchAllocation)
                .where(
                    CrossSymbolBatchAllocation.aggregate_group_id == group.id
                )
                .order_by(CrossSymbolBatchAllocation.id.asc())
            ).all()
        )

    if (
        target_runtime is None
        or target_runtime.rolling_base_batch_id is None
        or not target_batches
        or target_batches[0].id != target_runtime.rolling_base_batch_id
    ):
        raise ValueError("cross-symbol target allocation base is invalid")

    def allocate_target(quantity: Decimal) -> tuple[tuple[int, Decimal], ...]:
        remaining = quantity
        result: list[tuple[int, Decimal]] = []
        for batch in target_batches:
            if remaining == 0:
                break
            applied = min(batch.remaining_quantity, remaining)
            if applied > 0:
                result.append((batch.id, applied))
                remaining -= applied
        if remaining != 0:
            raise ValueError("cross-symbol target allocation is insufficient")
        return tuple(result)

    full_target_plan = allocate_target(group.target_quantity)
    batch_ids = tuple(
        sorted(
            {
                str(group.source_batch_id),
                *(str(batch_id) for batch_id, _quantity in full_target_plan),
            }
        )
    )
    source_cycle = cycles[group.source_cycle_id]
    target_cycle = cycles[group.target_cycle_id]
    conflict_versions = tuple(
        sorted(
            (
                (source_cycle.run_id, runs[source_cycle.run_id].version),
                (target_cycle.run_id, runs[target_cycle.run_id].version),
            )
        )
    )
    trigger_identity = rust_trigger_identity(
        engine_generation=context.engine_generation,
        strategy_group_id=context.strategy_group_id,
        config_version=context.config_version,
        state_version=context.state_version,
        conflict_position_versions=conflict_versions,
        aggregate_version=group.version,
        receive_sequence=observation.receive_sequence,
        conflict_identity=f"aggregate:cross_symbol:{group.id}",
        purpose="cross_take_profit",
        layer_no=group.target_loss_layers,
    )

    traces: list[DecisionTrace] = []
    for role in ("source", "target"):
        leg = next(item for item in legs if item.role == role)
        remaining_quantity = leg.planned_quantity - leg.filled_quantity
        if remaining_quantity <= 0:
            continue
        pending = (
            ((group.source_batch_id, remaining_quantity),)
            if role == "source"
            else allocate_target(remaining_quantity)
        )
        bindings: dict[int, DecisionAllocation] = {
            item.batch_id: DecisionAllocation(
                allocation_id=item.id,
                installed_at_candidate=True,
                batch_id=item.batch_id,
                planned_quantity=item.planned_quantity,
                applied_quantity=item.applied_quantity,
            )
            for item in persisted_allocations
            if item.leg_id == leg.id
        }
        for batch_id, quantity in pending:
            prior = bindings.get(batch_id)
            bindings[batch_id] = DecisionAllocation(
                allocation_id=(None if prior is None else prior.allocation_id),
                installed_at_candidate=(
                    False if prior is None else prior.installed_at_candidate
                ),
                batch_id=batch_id,
                planned_quantity=(
                    quantity
                    if prior is None
                    else Decimal(prior.planned_quantity) + quantity
                ),
                applied_quantity=(
                    Decimal("0")
                    if prior is None
                    else Decimal(prior.applied_quantity)
                ),
            )
        allocations = tuple(
            bindings[batch_id]
            for batch_id in sorted(
                bindings,
                key=lambda item: (batch_sequence.get(item, 2**63 - 1), item),
            )
        )
        side_name = leg.side
        order_side = _order_side(Side(side_name), True)
        quote = (
            observation.source_quote if role == "source" else observation.target_quote
        )
        run_id = cycles[leg.cycle_id].run_id
        traces.append(
            DecisionTrace(
                source="python",
                trigger_identity=trigger_identity,
                config_version=context.config_version,
                position_version=runs[run_id].version,
                aggregate_group_version=group.version,
                leg_identity=_aggregate_leg_identity(
                    "cross_symbol",
                    group.id,
                    role,
                    leg.contract,
                    order_side,
                    leg.id,
                ),
                purpose="cross_take_profit",
                contract=leg.contract,
                side=order_side,
                quantity=remaining_quantity,
                reduce_only=True,
                layer_no=group.target_loss_layers,
                target_identity=(
                    f"{leg.contract}:{side_name}:cycle:{leg.cycle_id}"
                ),
                allocations=allocations,
                evidence=DecisionEvidence(
                    trigger_price=metric.trigger_profit_rate,
                    bid=getattr(quote, "bid", None),
                    ask=getattr(quote, "ask", None),
                    interval_peak=metric.peak_profit_rate,
                    callback_price=metric.rate,
                    actual_layer=group.target_loss_layers,
                    share=group.selection_share,
                    source_value=group.source_notional_usdt,
                    target_reference_price=group.target_reference_price,
                    quantity_before_rounding=group.raw_target_quantity,
                    quantity_after_rounding=group.target_quantity,
                    batch_ids=batch_ids,
                ),
            )
        )
    return tuple(traces)


class MarketEngineShadowRuntime:
    """Fail-open adapter wired to both live Python and Rust decision streams."""

    def __init__(
        self,
        *,
        strategy_group_id: int,
        database: Database | None = None,
        sink: ShadowSink | None = None,
        clock_ms=None,
    ) -> None:
        if type(strategy_group_id) is not int or strategy_group_id <= 0:
            raise ValueError("shadow runtime strategy group is invalid")
        queued_sink = None
        if sink is None:
            if not isinstance(database, Database):
                raise ValueError("shadow runtime database is invalid")
            queued_sink = QueuedShadowSink(
                DatabaseShadowSink(
                    database=database,
                    strategy_group_id=strategy_group_id,
                )
            )
            sink = queued_sink
        elif database is not None:
            raise ValueError("shadow runtime sink is ambiguous")
        elif isinstance(sink, QueuedShadowSink):
            queued_sink = sink
        if clock_ms is not None and not callable(clock_ms):
            raise ValueError("shadow runtime clock is invalid")
        self._strategy_group_id = strategy_group_id
        self._database = database
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._context: PythonShadowContext | None = None
        self.comparator = ShadowComparator(sink=sink)
        self._queued_sink = queued_sink
        if queued_sink is not None:
            queued_sink.set_failure_callback(
                self.comparator.mark_persistence_failure
            )

    def _now(self) -> int:
        value = self._clock_ms()
        if type(value) is not int or value < 0:
            raise ValueError("shadow runtime clock is invalid")
        return value

    def install_snapshot(self, snapshot: object) -> None:
        now = self._now()
        try:
            if getattr(snapshot, "strategy_group_id", None) != self._strategy_group_id:
                raise ValueError("shadow snapshot group is invalid")
            engine_generation = getattr(snapshot, "engine_generation", None)
            self.comparator.start_generation(engine_generation)
            self._context = PythonShadowContext(
                engine_generation=engine_generation,
                strategy_group_id=self._strategy_group_id,
                config_version=getattr(snapshot, "config_version", None),
                state_version=getattr(snapshot, "state_version", None),
            )
        except Exception:
            self.comparator.disqualify("snapshot_transform", observed_at_ms=now)

    def observe_rust_frame(self, frame: object) -> None:
        now = self._now()
        try:
            message_type = getattr(frame, "message_type", None)
            if message_type == "order_candidate":
                trace = decision_trace_from_rust_candidate(
                    getattr(frame, "order_candidate", None)
                )
                self.comparator.observe(trace, observed_at_ms=now)
            elif message_type == "engine_health":
                payload = getattr(frame, "payload", None)
                if not isinstance(payload, dict):
                    raise ValueError("shadow health payload is invalid")
                self.comparator.checkpoint(
                    observed_at_ms=now,
                    event_count=payload.get("batch_events"),
                    buffer_high_water=payload.get("buffer_high_water"),
                )
        except Exception:
            self.comparator.disqualify("rust_transform", observed_at_ms=now)

    def python_trigger_identities(
        self, batch: PythonDecisionBatch
    ) -> tuple[str, ...]:
        if self._context is None:
            raise ValueError("shadow Python context is unavailable")
        return tuple(
            trace.trigger_identity
            for trace in decision_traces_from_python_batch(batch, self._context)
        )

    def cross_symbol_trigger_identities(
        self, observation: CrossSymbolDecisionObservation
    ) -> tuple[str, ...]:
        if self._context is None or not isinstance(self._database, Database):
            raise ValueError("shadow cross-symbol context is unavailable")
        return tuple(
            trace.trigger_identity
            for trace in decision_traces_from_cross_symbol_observation(
                observation,
                self._context,
                self._database,
            )
        )

    def observe_python_batch(self, batch: PythonDecisionBatch) -> None:
        now = self._now()
        try:
            identities = set(self.python_trigger_identities(batch))
            if self._context is None:
                raise ValueError("shadow Python context is unavailable")
            for trace in decision_traces_from_python_batch(batch, self._context):
                if trace.trigger_identity not in identities:
                    raise ValueError("shadow Python identity changed during conversion")
                self.comparator.observe(trace, observed_at_ms=now)
        except Exception:
            self.comparator.disqualify("python_transform", observed_at_ms=now)

    def observe_cross_symbol(
        self, observation: CrossSymbolDecisionObservation
    ) -> tuple[str, ...]:
        now = self._now()
        try:
            if self._context is None or not isinstance(self._database, Database):
                raise ValueError("shadow cross-symbol context is unavailable")
            traces = decision_traces_from_cross_symbol_observation(
                observation,
                self._context,
                self._database,
            )
            identities = tuple(trace.trigger_identity for trace in traces)
            if not identities:
                raise ValueError("shadow cross-symbol decision has no identities")
            for trace in traces:
                self.comparator.observe(trace, observed_at_ms=now)
            return identities
        except Exception:
            self.comparator.disqualify("cross_symbol_transform", observed_at_ms=now)
            return ()

    def resolve_lifecycle_failure(
        self,
        reason: str,
        *,
        python_identities: tuple[str, ...],
        rust_identities: tuple[str, ...],
    ) -> None:
        now = self._now()
        try:
            if reason == "shadow_lifecycle_identity_mismatch":
                self.comparator.resolve_identity_mismatch(
                    python_identities=python_identities,
                    rust_identities=rust_identities,
                    observed_at_ms=now,
                )
            elif reason == "shadow_lifecycle_pair_timeout":
                self.comparator.resolve_pair_timeout(
                    python_identities=python_identities,
                    rust_identities=rust_identities,
                    observed_at_ms=now,
                )
            else:
                raise ValueError("shadow lifecycle failure reason is invalid")
        except Exception:
            self.comparator.disqualify(
                "shadow_lifecycle_evidence", observed_at_ms=now
            )

    def disqualify(self, reason: str) -> None:
        try:
            self.comparator.disqualify(reason, observed_at_ms=self._now())
        except Exception:
            self.comparator.promotion_eligible = False

    def finalize(self) -> bool:
        try:
            eligible = self.comparator.finalize(observed_at_ms=self._now())
            if self._queued_sink is not None:
                if not self._queued_sink.flush(0.25):
                    self.comparator.mark_persistence_failure()
                    eligible = False
                if not self._queued_sink.close(0.25):
                    self.comparator.mark_persistence_failure()
                    eligible = False
            return eligible and self.comparator.promotion_eligible
        except Exception:
            self.comparator.promotion_eligible = False
            if self._queued_sink is not None:
                self._queued_sink.close(0.25)
            return False


__all__ = [
    "DecisionAllocation",
    "DecisionEvidence",
    "DecisionTrace",
    "DatabaseShadowSink",
    "MarketEngineShadowRuntime",
    "QueuedShadowSink",
    "PythonDecisionBatch",
    "PythonShadowContext",
    "ShadowComparator",
    "ShadowMismatch",
    "ShadowSink",
    "ShadowSummary",
    "decision_trace_from_rust_candidate",
    "decision_traces_from_cross_symbol_observation",
    "decision_traces_from_python_batch",
    "rust_trigger_identity",
]
