"""Fail-closed Python control client for one Rust market-engine generation."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
import math
import re
import time
from typing import Any
from uuid import uuid4

from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.market_engine_protocol import (
    CandidatePrepared,
    CandidatePreparedAccepted,
    MAX_CONTROL_FRAME_BYTES,
    PROTOCOL_VERSION,
    ClientFrame,
    EngineFrame,
    FillAccepted,
    FrameHeader,
    FrameTracker,
    RecoveryRequired,
    ResnapshotRequest,
    StateSnapshot,
    candidate_prepared,
    decode_engine_frame,
    encode_frame,
    recovery_required,
    state_snapshot_frame,
)


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_FIXED18_RE = re.compile(r"-?(?:0|[1-9][0-9]*)\.[0-9]{18}\Z")
_IDENTIFIER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_DISPATCH_OUTCOMES = frozenset(
    {"prepared", "definitive_failure", "submitted", "unknown", "reconciled_no_fill"}
)
_HEALTH_V1_FIELDS = frozenset(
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
        "candidate_count",
        "ready",
        "resnapshot_reason",
        "faults",
        "symbol_quotes",
        "strategy_audits",
        "aggregate_audits",
    }
)
_HEALTH_V2_FIELDS = frozenset(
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
_READY_FIELDS = frozenset(
    {"config_version", "state_version", "ws_generation", "desired_contracts"}
)
_FILL_FIELDS = frozenset(
    {
        "candidate_id",
        "intent_id",
        "position_id",
        "position_version",
        "state_version",
        "terminal",
        "position",
        "cycles",
        "cycle_trackers",
        "virtual_batches",
        "same_symbol_aggregate_groups",
        "same_symbol_allocations",
        "cross_symbol_aggregate_groups",
        "cross_symbol_legs",
        "cross_symbol_allocations",
        "quantity_locks",
        "aggregate_dependencies",
        "aggregate_transition",
    }
)
_INCREMENTAL_FILL_FIELDS = _FILL_FIELDS | {"outcome_identity"}


class MarketEngineClientFailure(RuntimeError):
    """One control generation is unusable and must not reconnect in place."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        message = code if detail is None else f"{code}: {detail}"
        super().__init__(message)


class _Closed:
    pass


_CLOSED = _Closed()
_EventItem = EngineFrame | MarketEngineClientFailure | _Closed
_Connector = Callable[[str], Awaitable[tuple[Any, Any]]]


@dataclass(slots=True)
class _WriteRequest:
    frame: ClientFrame
    encoded: bytes
    authorization_token: object | None
    pending_resnapshot_authorized: bool
    completion: asyncio.Future[None]


@dataclass(frozen=True, slots=True)
class _CandidateClaim:
    frame: EngineFrame
    control_epoch: int


@dataclass(slots=True)
class _PreparedAckWaiter:
    expected: CandidatePreparedAccepted
    completion: asyncio.Future[None]


@dataclass(slots=True)
class _FillAckWaiter:
    expected: FillAccepted
    completion: asyncio.Future[FillAccepted]


@dataclass(slots=True)
class _AggregateResnapshotWaiter:
    kind: str
    aggregate_group_id: int
    completion: asyncio.Future[ResnapshotRequest]


@dataclass(slots=True)
class _PrivateRecoveryWaiter:
    expected: RecoveryRequired
    completion: asyncio.Future[ResnapshotRequest]


async def _open_unix_connection(path: str) -> tuple[Any, Any]:
    opener = getattr(asyncio, "open_unix_connection", None)
    if opener is None:
        raise OSError("Unix sockets are unavailable on this platform")
    return await opener(path)


def _seconds(name: str, value: object, *, maximum: float) -> float:
    if (
        type(value) not in {int, float}
        or not math.isfinite(float(value))
        or not 0.01 <= float(value) <= maximum
    ):
        raise ValueError(f"{name} is outside bounds")
    return float(value)


def _positive_int(value: object) -> bool:
    return type(value) is int and value > 0


def _nonnegative_int(value: object) -> bool:
    return type(value) is int and value >= 0


def _normalize_legacy_health(payload: Mapping[str, object]) -> dict[str, object]:
    """Normalize the exact pre-event-driven health shape during the rollback window."""
    normalized = dict(payload)
    depth = payload["buffer_depth"]
    high_water = payload["buffer_high_water"]
    if not _nonnegative_int(depth) or not _nonnegative_int(high_water):
        raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
    normalized.update(
        {
            "evaluation_mode": "micro_batch",
            "market_event_count": payload["batch_events"],
            "evaluation_count": payload["batch_count"],
            "market_queue_depth": depth,
            "market_queue_high_water": high_water,
            "market_queue_capacity": max(1, depth, high_water),
            "queue_latency_us_p50": 0,
            "queue_latency_us_p99": 0,
            "queue_latency_us_max": 0,
            "evaluation_duration_us_p50": payload["batch_duration_us_p50"],
            "evaluation_duration_us_p99": payload["batch_duration_us_p99"],
            "evaluation_duration_us_max": payload["batch_duration_us_max"],
            "last_evaluation_at": payload["last_batch_at"],
            "last_evaluated_sequence": None,
            "execution_fence_open": payload["ready"],
        }
    )
    return normalized


def _valid_symbol_quote(value: object, subscriptions: list[str]) -> bool:
    if (
        not isinstance(value, dict)
        or set(value) != {"contract", "bid", "ask", "received_at"}
        or not isinstance(value.get("contract"), str)
        or _CONTRACT_RE.fullmatch(value["contract"]) is None
        or value["contract"] not in subscriptions
        or not isinstance(value.get("bid"), str)
        or _FIXED18_RE.fullmatch(value["bid"]) is None
        or not isinstance(value.get("ask"), str)
        or _FIXED18_RE.fullmatch(value["ask"]) is None
        or not _positive_int(value.get("received_at"))
    ):
        return False
    try:
        bid = Decimal(value["bid"])
        ask = Decimal(value["ask"])
    except (InvalidOperation, ValueError):
        return False
    return bid.is_finite() and ask.is_finite() and bid > 0 and ask > 0 and bid <= ask


def _valid_strategy_audit(value: object, subscriptions: list[str]) -> bool:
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
    if (
        not isinstance(value, dict)
        or set(value) not in (fields, fields | {"take_profit_basis_layer"})
        or not isinstance(value.get("contract"), str)
        or value["contract"] not in subscriptions
        or value.get("side") not in {"long", "short"}
        or (
            value.get("dynamic_layer") is not None
            and (
                type(value["dynamic_layer"]) is not int
                or not 0 <= value["dynamic_layer"] <= 31
            )
        )
        or (
            value.get("take_profit_basis_layer") is not None
            and (
                type(value["take_profit_basis_layer"]) is not int
                or not 1 <= value["take_profit_basis_layer"] <= 31
            )
        )
        or type(value.get("replenishment_armed")) is not bool
        or (
            value.get("take_profit_tier") is not None
            and (
                type(value["take_profit_tier"]) is not int
                or not 1 <= value["take_profit_tier"] <= 4
            )
        )
    ):
        return False
    decimals: dict[str, Decimal | None] = {}
    for field in (
        "replenishment_peak",
        "replenishment_callback_price",
        "take_profit_peak_rate",
        "take_profit_callback_price",
    ):
        raw = value.get(field)
        if raw is None:
            decimals[field] = None
            continue
        if not isinstance(raw, str) or _FIXED18_RE.fullmatch(raw) is None:
            return False
        try:
            parsed = Decimal(raw)
        except (InvalidOperation, ValueError):
            return False
        if not parsed.is_finite() or parsed < 0:
            return False
        decimals[field] = parsed
    if decimals["take_profit_peak_rate"] is None:
        return False
    if value["replenishment_armed"]:
        if any(
            decimals[field] is None or decimals[field] <= 0
            for field in ("replenishment_peak", "replenishment_callback_price")
        ):
            return False
    elif any(
        decimals[field] is not None
        for field in ("replenishment_peak", "replenishment_callback_price")
    ):
        return False
    if value["take_profit_tier"] is None:
        return decimals["take_profit_callback_price"] is None
    return (
        decimals["take_profit_peak_rate"] > 0
        and decimals["take_profit_callback_price"] is not None
        and decimals["take_profit_callback_price"] > 0
    )


def _valid_aggregate_audit(value: object, subscriptions: list[str]) -> bool:
    fields = {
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
    if (
        not isinstance(value, dict)
        or set(value) != fields
        or value.get("kind") not in {"same_symbol", "cross_symbol"}
        or not _positive_int(value.get("aggregate_group_id"))
        or value.get("source_contract") not in subscriptions
        or value.get("target_contract") not in subscriptions
        or value.get("source_side") not in {"long", "short"}
        or value.get("target_side") not in {"long", "short"}
        or not _positive_int(value.get("dynamic_layer"))
        or value["dynamic_layer"] > 31
        or (
            value.get("active_tier") is not None
            and (
                type(value["active_tier"]) is not int
                or not 1 <= value["active_tier"] <= 4
            )
        )
        or (
            value["kind"] == "same_symbol"
            and value["source_contract"] != value["target_contract"]
        )
        or (
            value["kind"] == "cross_symbol"
            and value["source_contract"] == value["target_contract"]
        )
    ):
        return False
    decimals: dict[str, Decimal | None] = {}
    for field in (
        "current_rate",
        "selection_share",
        "peak_rate",
        "trigger_rate",
        "callback_price",
    ):
        raw = value.get(field)
        if raw is None:
            decimals[field] = None
            continue
        if not isinstance(raw, str) or _FIXED18_RE.fullmatch(raw) is None:
            return False
        try:
            parsed = Decimal(raw)
        except (InvalidOperation, ValueError):
            return False
        if not parsed.is_finite():
            return False
        decimals[field] = parsed
    if (
        decimals["selection_share"] is None
        or decimals["selection_share"] <= 0
        or decimals["peak_rate"] is None
        or decimals["peak_rate"] < 0
    ):
        return False
    if value["active_tier"] is None:
        return (
            decimals["trigger_rate"] is None
            and decimals["callback_price"] is None
        )
    if (
        decimals["peak_rate"] <= 0
        or decimals["trigger_rate"] is None
        or decimals["trigger_rate"] <= 0
    ):
        return False
    if value["kind"] == "same_symbol":
        return (
            decimals["callback_price"] is not None
            and decimals["callback_price"] > 0
        )
    return decimals["callback_price"] is None


def _consume_future_error(future: asyncio.Future[object]) -> None:
    if not future.cancelled():
        future.exception()


class MarketEngineClient:
    """Own exactly one reader and serialized writes for one engine generation."""

    def __init__(
        self,
        *,
        strategy_group_id: int,
        engine_generation: str,
        execution_fence: ExecutionFence,
        socket_path: str,
        handshake_timeout_seconds: float,
        candidate_freshness_seconds: float,
        health_timeout_seconds: float,
        connector: _Connector = _open_unix_connection,
        wall_clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        event_queue_capacity: int = 1_024,
        write_queue_capacity: int = 128,
    ) -> None:
        if type(strategy_group_id) is not int or strategy_group_id <= 0:
            raise ValueError("market engine strategy group identity is invalid")
        if (
            not isinstance(engine_generation, str)
            or not engine_generation
            or len(engine_generation) > 128
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", engine_generation)
            is None
        ):
            raise ValueError("market engine generation is invalid")
        if not isinstance(execution_fence, ExecutionFence):
            raise ValueError("market engine execution fence is invalid")
        if (
            not isinstance(socket_path, str)
            or not socket_path.startswith("/")
            or "\x00" in socket_path
            or len(socket_path.encode()) > 100
        ):
            raise ValueError("market engine socket path is invalid")
        if not callable(connector) or not callable(wall_clock_ms):
            raise ValueError("market engine client dependencies are invalid")
        if (
            type(event_queue_capacity) is not int
            or not 1 <= event_queue_capacity <= 100_000
        ):
            raise ValueError("market engine event queue capacity is invalid")
        if (
            type(write_queue_capacity) is not int
            or not 1 <= write_queue_capacity <= 100_000
        ):
            raise ValueError("market engine write queue capacity is invalid")
        self.strategy_group_id = strategy_group_id
        self.engine_generation = engine_generation
        self._fence = execution_fence
        self._socket_path = socket_path
        self._handshake_timeout = _seconds(
            "market engine handshake timeout",
            handshake_timeout_seconds,
            maximum=60.0,
        )
        self._candidate_freshness_ms = int(
            _seconds(
                "market engine candidate freshness",
                candidate_freshness_seconds,
                maximum=5.0,
            )
            * 1_000
        )
        self._health_timeout = _seconds(
            "market engine health timeout", health_timeout_seconds, maximum=60.0
        )
        self._connector = connector
        self._wall_clock_ms = wall_clock_ms
        self._events: asyncio.Queue[_EventItem] = asyncio.Queue(
            maxsize=event_queue_capacity
        )
        self._write_queue: asyncio.Queue[_WriteRequest] = asyncio.Queue(
            maxsize=write_queue_capacity
        )
        self._active_write: _WriteRequest | None = None
        self._send_tracker = FrameTracker()
        self._receive_tracker = FrameTracker()
        self._fill_trackers: dict[str, FrameTracker] = {}
        self._reader: Any | None = None
        self._writer: Any | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None
        self._health_task: asyncio.Task[None] | None = None
        self._ready_waiter: asyncio.Future[None] | None = None
        self._config_resnapshot_waiter: asyncio.Future[ResnapshotRequest] | None = None
        self._snapshot_expected: tuple[int, int] | None = None
        self._desired_contracts_expected: tuple[str, ...] | None = None
        self._pending_resnapshot: ResnapshotRequest | None = None
        self._pending_snapshot_floor: tuple[int, int] | None = None
        self._resnapshot_install_started = False
        self._availability_token: object | None = None
        self._connected = False
        self._snapshot_sent = False
        self._ready = False
        self._closed = False
        self._terminal_error: MarketEngineClientFailure | None = None
        self._events_claimed = False
        self._seen_message_ids: set[str] = set()
        self._last_received_sent_at: int | None = None
        self._last_sent_at = 0
        self._last_health_at: float | None = None
        self._last_candidate_quote_sequence = 0
        self._candidate_claim_capacity = event_queue_capacity
        self._candidate_control_epoch = 0
        self._candidate_claims: dict[str, _CandidateClaim] = {}
        self._prepared_ack_waiters: dict[str, _PreparedAckWaiter] = {}
        self._consumed_prepared_ack_ids: set[str] = set()
        self._fill_ack_waiters: dict[str, _FillAckWaiter] = {}
        self._consumed_fill_ack_ids: set[str] = set()
        self._aggregate_resnapshot_waiter: _AggregateResnapshotWaiter | None = None
        self._private_recovery_waiter: _PrivateRecoveryWaiter | None = None
        self._ready_ws_generation: int | None = None
        self._last_ws_generation = 0
        self._last_plan_epoch = 0
        self._last_gate_plan_epoch = 0

    @property
    def ready(self) -> bool:
        return self._ready and self._terminal_error is None and not self._closed

    @property
    def snapshot_floor(self) -> tuple[int, int]:
        """Return the exact authoritative floor of the ready Rust generation."""

        if not self.ready or self._snapshot_expected is None:
            raise MarketEngineClientFailure("MARKET_ENGINE_NOT_READY")
        return self._snapshot_expected

    async def connect(self) -> None:
        if self._terminal_error is not None:
            raise MarketEngineClientFailure(
                self._terminal_error.code,
                "failed generation cannot reconnect; create a new client generation",
            )
        if self._connected:
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_ALREADY_CONNECTED", "already connected"
            )
        if self._closed:
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_CLOSED", "closed generation cannot reconnect"
            )
        try:
            reader, writer = await asyncio.wait_for(
                self._connector(self._socket_path), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure("MARKET_ENGINE_CONNECT_TIMEOUT")
            await self._fail(failure)
            raise failure from None
        except Exception:
            failure = MarketEngineClientFailure("MARKET_ENGINE_CONNECT_FAILED")
            await self._fail(failure)
            raise failure from None
        self._reader = reader
        self._writer = writer
        self._connected = True
        self._reader_task = asyncio.create_task(self._reader_loop())
        self._writer_task = asyncio.create_task(self._writer_loop())
        await self._send("hello", {})

    async def install_snapshot(self, snapshot: StateSnapshot) -> None:
        self._require_connected()
        self._validate_snapshot_identity(snapshot)
        if self._snapshot_sent and self._pending_resnapshot is None:
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_SNAPSHOT_ALREADY_SENT",
                "a full snapshot requires a typed Rust resnapshot request",
            )
        request = self._pending_resnapshot
        floor = self._pending_snapshot_floor
        if floor is not None and (
            snapshot.config_version < floor[0]
            or snapshot.state_version < floor[1]
        ):
            raise ValueError("market engine snapshot is behind requested versions")
        self._snapshot_expected = (snapshot.config_version, snapshot.state_version)
        self._desired_contracts_expected = snapshot.desired_contracts
        self._snapshot_sent = True
        self._ready = False
        if (
            request is None
            or self._ready_waiter is None
            or self._ready_waiter.done()
        ):
            self._ready_waiter = asyncio.get_running_loop().create_future()
        if request is not None:
            # The Rust server clears its published resnapshot reason as soon as
            # it accepts the full snapshot, then waits for fresh BBO evidence
            # before emitting EngineReady.  Health frames from that legitimate
            # pre-ready window must remain fail-closed without being mistaken
            # for an unsolicited loss of readiness.
            self._resnapshot_install_started = True
        await self._send_frame(
            state_snapshot_frame(self._header(), snapshot)
        )
        try:
            await asyncio.wait_for(
                asyncio.shield(self._ready_waiter),
                timeout=self._handshake_timeout,
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure("MARKET_ENGINE_HANDSHAKE_TIMEOUT")
            if self._ready_waiter is not None:
                self._ready_waiter.cancel()
            await self._fail(failure)
            raise failure from None

    async def replace_config(
        self, snapshot: StateSnapshot
    ) -> ResnapshotRequest | None:
        self._require_ready()
        self._validate_snapshot_identity(snapshot)
        self._invalidate_candidate_claims()
        self._availability_token = self._fence.suspend(
            "MARKET_ENGINE_CONFIG_RELOAD"
        )
        self._snapshot_expected = (snapshot.config_version, snapshot.state_version)
        self._desired_contracts_expected = snapshot.desired_contracts
        self._ready = False
        ready_waiter = asyncio.get_running_loop().create_future()
        config_resnapshot_waiter = asyncio.get_running_loop().create_future()
        self._ready_waiter = ready_waiter
        self._config_resnapshot_waiter = config_resnapshot_waiter
        await self._send("replace_config", snapshot.to_payload())
        done, _pending = await asyncio.wait(
            (ready_waiter, config_resnapshot_waiter),
            timeout=self._handshake_timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done:
            failure = MarketEngineClientFailure("MARKET_ENGINE_HANDSHAKE_TIMEOUT")
            if self._ready_waiter is not None:
                self._ready_waiter.cancel()
            if self._config_resnapshot_waiter is not None:
                self._config_resnapshot_waiter.cancel()
            await self._fail(failure)
            raise failure from None
        if ready_waiter in done and not ready_waiter.cancelled():
            await ready_waiter
            return None
        if config_resnapshot_waiter in done:
            return config_resnapshot_waiter.result()
        await ready_waiter
        return None

    async def apply_fill(
        self, payload: Mapping[str, object]
    ) -> ResnapshotRequest | None:
        self._require_ready()
        if not isinstance(payload, Mapping) or set(payload) != _FILL_FIELDS:
            raise ValueError("market engine fill payload schema is invalid")
        transition = payload.get("aggregate_transition")
        if transition is None:
            if self._aggregate_resnapshot_waiter is not None:
                raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
            await self._send("apply_fill", dict(payload))
            return None
        if not isinstance(transition, Mapping):
            raise ValueError("market engine aggregate fill transition is invalid")
        kind = transition.get("kind")
        aggregate_group_id = transition.get("aggregate_group_id")
        if (
            kind not in {"same_symbol", "cross_symbol"}
            or type(aggregate_group_id) is not int
            or aggregate_group_id < 1
            or self._aggregate_resnapshot_waiter is not None
        ):
            raise ValueError("market engine aggregate fill transition is invalid")
        completion = asyncio.get_running_loop().create_future()
        completion.add_done_callback(_consume_future_error)
        waiter = _AggregateResnapshotWaiter(
            kind=kind,
            aggregate_group_id=aggregate_group_id,
            completion=completion,
        )
        self._aggregate_resnapshot_waiter = waiter
        try:
            await self._send("apply_fill", dict(payload))
            return await asyncio.wait_for(
                asyncio.shield(completion), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure(
                "MARKET_ENGINE_AGGREGATE_RESNAPSHOT_TIMEOUT"
            )
            await self._fail(failure)
            raise failure from None
        finally:
            if self._aggregate_resnapshot_waiter is waiter:
                self._aggregate_resnapshot_waiter = None

    async def apply_fill_accepted(
        self,
        payload: Mapping[str, object],
        *,
        request_message_id: str,
    ) -> FillAccepted:
        """Apply one singleton direct fill and await Rust's exact success ACK."""

        self._require_ready()
        if (
            not isinstance(payload, Mapping)
            or set(payload) != _INCREMENTAL_FILL_FIELDS
            or payload.get("terminal") is not True
            or payload.get("aggregate_transition") is not None
            or not isinstance(request_message_id, str)
            or _UUID_RE.fullmatch(request_message_id) is None
        ):
            raise ValueError("market engine incremental fill payload is invalid")
        candidate_id = payload.get("candidate_id")
        intent_id = payload.get("intent_id")
        outcome_identity = payload.get("outcome_identity")
        position_version = payload.get("position_version")
        state_version = payload.get("state_version")
        if (
            not isinstance(candidate_id, str)
            or _IDENTIFIER_RE.fullmatch(candidate_id) is None
            or not isinstance(intent_id, str)
            or _IDENTIFIER_RE.fullmatch(intent_id) is None
            or not isinstance(outcome_identity, str)
            or _IDENTIFIER_RE.fullmatch(outcome_identity) is None
            or not _positive_int(position_version)
            or not _positive_int(state_version)
            or request_message_id in self._fill_ack_waiters
            or request_message_id in self._consumed_fill_ack_ids
        ):
            raise ValueError("market engine incremental fill payload is invalid")
        expected = FillAccepted(
            request_message_id=request_message_id,
            candidate_id=candidate_id,
            intent_id=intent_id,
            outcome_identity=outcome_identity,
            post_position_version=position_version,
            post_state_version=state_version,
        )
        completion = asyncio.get_running_loop().create_future()
        completion.add_done_callback(_consume_future_error)
        waiter = _FillAckWaiter(expected=expected, completion=completion)
        self._fill_ack_waiters[request_message_id] = waiter
        generated = self._header()
        frame = ClientFrame(
            header=FrameHeader(
                protocol_version=generated.protocol_version,
                engine_generation=generated.engine_generation,
                strategy_group_id=generated.strategy_group_id,
                message_id=request_message_id,
                sent_at=generated.sent_at,
            ),
            message_type="apply_fill",
            payload=dict(payload),
        )
        try:
            await self._send_frame(frame)
            return await asyncio.wait_for(
                asyncio.shield(completion), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure(
                "MARKET_ENGINE_FILL_ACK_TIMEOUT"
            )
            await self._fail(failure)
            raise failure from None
        except asyncio.CancelledError:
            await self._fail(
                MarketEngineClientFailure(
                    "MARKET_ENGINE_FILL_ACK_CANCELLED"
                )
            )
            raise
        finally:
            self._fill_ack_waiters.pop(request_message_id, None)

    async def prepare_candidate(self, prepared: CandidatePrepared) -> None:
        """Send one frozen binding and wait for Rust to process that exact frame."""

        self._require_ready()
        if not isinstance(prepared, CandidatePrepared):
            raise ValueError("market engine candidate prepared payload is invalid")
        header = self._header()
        frame = candidate_prepared(header, prepared)
        completion = asyncio.get_running_loop().create_future()
        completion.add_done_callback(_consume_future_error)
        expected = CandidatePreparedAccepted(
            request_message_id=header.message_id,
            candidate_id=prepared.candidate_id,
            trigger_identity=prepared.trigger_identity,
            intent_id=prepared.intent_id,
            aggregate_allocations=prepared.aggregate_allocations,
        )
        if header.message_id in self._prepared_ack_waiters:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        self._prepared_ack_waiters[header.message_id] = _PreparedAckWaiter(
            expected=expected,
            completion=completion,
        )
        try:
            await self._send_frame(frame)
            await asyncio.wait_for(
                asyncio.shield(completion), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ACK_TIMEOUT")
            await self._fail(failure)
            raise failure from None
        except asyncio.CancelledError:
            await self._fail(
                MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ACK_CANCELLED")
            )
            raise
        finally:
            self._prepared_ack_waiters.pop(header.message_id, None)

    async def reject_candidate(
        self, candidate_id: str, intent_id: str | None = None
    ) -> None:
        """Release one hard-rejected Rust candidate without exchange effects."""

        self._require_ready()
        if (
            not isinstance(candidate_id, str)
            or _IDENTIFIER_RE.fullmatch(candidate_id) is None
            or (
                intent_id is not None
                and (
                    not isinstance(intent_id, str)
                    or _IDENTIFIER_RE.fullmatch(intent_id) is None
                )
            )
        ):
            raise ValueError("market engine candidate rejection identity is invalid")
        await self._send(
            "candidate_rejected",
            {"candidate_id": candidate_id, "intent_id": intent_id},
        )

    async def report_dispatch_result(
        self,
        candidate_id: str,
        intent_id: str | None,
        outcome: str,
    ) -> None:
        """Send one typed durable dispatch outcome after its database transition."""

        self._require_ready()
        if (
            not isinstance(candidate_id, str)
            or _IDENTIFIER_RE.fullmatch(candidate_id) is None
            or (
                intent_id is not None
                and (
                    not isinstance(intent_id, str)
                    or _IDENTIFIER_RE.fullmatch(intent_id) is None
                )
            )
            or outcome not in _DISPATCH_OUTCOMES
        ):
            raise ValueError("market engine dispatch result is invalid")
        await self._send(
            "order_dispatch_result",
            {
                "candidate_id": candidate_id,
                "intent_id": intent_id,
                "outcome": outcome,
            },
        )

    async def reconcile_candidate_no_fill(
        self,
        candidate_id: str,
        intent_id: str,
        *,
        aggregate_kind: str,
        aggregate_group_id: int,
    ) -> ResnapshotRequest:
        """Report one submitted aggregate IOC no-fill and await exact recovery."""

        self._require_ready()
        if (
            aggregate_kind not in {"same_symbol", "cross_symbol"}
            or type(aggregate_group_id) is not int
            or aggregate_group_id < 1
            or self._aggregate_resnapshot_waiter is not None
        ):
            raise ValueError("market engine aggregate no-fill identity is invalid")
        completion = asyncio.get_running_loop().create_future()
        completion.add_done_callback(_consume_future_error)
        waiter = _AggregateResnapshotWaiter(
            kind=aggregate_kind,
            aggregate_group_id=aggregate_group_id,
            completion=completion,
        )
        self._aggregate_resnapshot_waiter = waiter
        try:
            await self.report_dispatch_result(
                candidate_id, intent_id, "reconciled_no_fill"
            )
            return await asyncio.wait_for(
                asyncio.shield(completion), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure(
                "MARKET_ENGINE_AGGREGATE_RESNAPSHOT_TIMEOUT"
            )
            await self._fail(failure)
            raise failure from None
        finally:
            if self._aggregate_resnapshot_waiter is waiter:
                self._aggregate_resnapshot_waiter = None

    async def request_private_event_recovery(
        self,
        *,
        request_id: str,
        expected_config_version: int,
        expected_state_version: int,
    ) -> ResnapshotRequest:
        """Request and await one exact Rust private-event recovery echo."""

        self._require_ready()
        expected_floor = self._snapshot_expected
        if (
            not isinstance(request_id, str)
            or _IDENTIFIER_RE.fullmatch(request_id) is None
            or not _positive_int(expected_config_version)
            or not _positive_int(expected_state_version)
            or expected_floor
            != (expected_config_version, expected_state_version)
            or self._aggregate_resnapshot_waiter is not None
            or self._private_recovery_waiter is not None
        ):
            raise ValueError("market engine private recovery identity is invalid")
        expected = RecoveryRequired(
            request_id=request_id,
            reason="private_event_recovery",
            engine_generation=self.engine_generation,
            strategy_group_id=self.strategy_group_id,
            expected_config_version=expected_config_version,
            expected_state_version=expected_state_version,
        )
        completion = asyncio.get_running_loop().create_future()
        completion.add_done_callback(_consume_future_error)
        waiter = _PrivateRecoveryWaiter(
            expected=expected,
            completion=completion,
        )
        self._private_recovery_waiter = waiter
        try:
            await self._send_frame(recovery_required(self._header(), expected))
            return await asyncio.wait_for(
                asyncio.shield(completion), timeout=self._handshake_timeout
            )
        except asyncio.TimeoutError:
            failure = MarketEngineClientFailure(
                "MARKET_ENGINE_PRIVATE_RECOVERY_TIMEOUT"
            )
            await self._fail(failure)
            raise failure from None
        finally:
            if self._private_recovery_waiter is waiter:
                self._private_recovery_waiter = None

    def consume_candidate_claim(self, frame: EngineFrame) -> bool:
        """Consume one exact, current candidate immediately before dispatch."""

        if not isinstance(frame, EngineFrame) or frame.order_candidate is None:
            return False
        candidate_id = frame.order_candidate.candidate_id
        claim = self._candidate_claims.get(candidate_id)
        if claim is None or claim.frame != frame:
            return False
        del self._candidate_claims[candidate_id]
        expected = self._snapshot_expected
        if (
            claim.control_epoch != self._candidate_control_epoch
            or expected is None
            or not self.ready
            or frame.order_candidate.config_version != expected[0]
        ):
            return False
        try:
            self._fence.assert_open()
        except ExecutionFenceClosed:
            return False
        age = self._now_ms() - frame.order_candidate.quote_received_at
        return 0 <= age <= self._candidate_freshness_ms

    async def events(self) -> AsyncIterator[EngineFrame]:
        if self._events_claimed:
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_EVENT_READER_EXISTS",
                "events may only be consumed once",
            )
        self._events_claimed = True
        while True:
            item = await self._events.get()
            if isinstance(item, MarketEngineClientFailure):
                raise item
            if item is _CLOSED:
                return
            yield item

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._ready = False
        self._invalidate_candidate_claims()
        self._fence.poison("MARKET_ENGINE_CLIENT_CLOSED")
        tasks = tuple(
            task
            for task in (self._reader_task, self._writer_task, self._health_task)
            if task is not None and task is not asyncio.current_task()
        )
        self._fail_pending_writes(
            MarketEngineClientFailure("MARKET_ENGINE_CLIENT_CLOSED")
        )
        self._fail_prepared_ack_waiters(
            MarketEngineClientFailure("MARKET_ENGINE_CLIENT_CLOSED")
        )
        self._fail_fill_ack_waiters(
            MarketEngineClientFailure("MARKET_ENGINE_CLIENT_CLOSED")
        )
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._close_writer()
        self._put_event(_CLOSED)

    def _validate_snapshot_identity(self, snapshot: StateSnapshot) -> None:
        if not isinstance(snapshot, StateSnapshot):
            raise ValueError("market engine state snapshot is invalid")
        if (
            snapshot.engine_generation != self.engine_generation
            or snapshot.strategy_group_id != self.strategy_group_id
        ):
            raise ValueError("market engine state snapshot identity conflicts")

    def _require_connected(self) -> None:
        if self._terminal_error is not None:
            raise self._terminal_error
        if not self._connected or self._writer is None or self._closed:
            raise MarketEngineClientFailure("MARKET_ENGINE_NOT_CONNECTED")

    def _require_ready(self) -> None:
        self._require_connected()
        if not self.ready:
            raise MarketEngineClientFailure("MARKET_ENGINE_NOT_READY")
        self._fence.assert_open()

    def _now_ms(self) -> int:
        value = self._wall_clock_ms()
        if type(value) is not int or value <= 0:
            raise MarketEngineClientFailure("MARKET_ENGINE_CLOCK")
        return value

    def _header(self) -> FrameHeader:
        sent_at = max(self._last_sent_at, self._now_ms())
        self._last_sent_at = sent_at
        return FrameHeader(
            protocol_version=PROTOCOL_VERSION,
            engine_generation=self.engine_generation,
            strategy_group_id=self.strategy_group_id,
            message_id=str(uuid4()),
            sent_at=sent_at,
        )

    async def _send(self, message_type: str, payload: Mapping[str, object]) -> None:
        await self._send_frame(
            ClientFrame(
                header=self._header(),
                message_type=message_type,
                payload=dict(payload),
            )
        )

    async def _send_frame(self, frame: ClientFrame) -> None:
        self._require_connected()
        try:
            encoded = encode_frame(frame)
            authorization_token = (
                self._availability_token
                if frame.message_type in {"state_snapshot", "replace_config"}
                else None
            )
            completion = asyncio.get_running_loop().create_future()
            completion.add_done_callback(_consume_future_error)
            request = _WriteRequest(
                frame=frame,
                encoded=encoded,
                authorization_token=authorization_token,
                pending_resnapshot_authorized=(
                    frame.message_type == "replace_config"
                    and self._pending_resnapshot is None
                ),
                completion=completion,
            )
            try:
                self._write_queue.put_nowait(request)
            except asyncio.QueueFull:
                failure = MarketEngineClientFailure(
                    "MARKET_ENGINE_WRITE_BACKPRESSURE"
                )
                await self._fail(failure)
                raise failure from None
            try:
                await asyncio.wait_for(
                    asyncio.shield(completion), timeout=self._handshake_timeout
                )
            except asyncio.TimeoutError:
                failure = MarketEngineClientFailure("MARKET_ENGINE_WRITE_TIMEOUT")
                await self._fail(failure)
                raise failure from None
            except asyncio.CancelledError:
                await self._fail(
                    MarketEngineClientFailure("MARKET_ENGINE_WRITE_CANCELLED")
                )
                raise
        except asyncio.CancelledError:
            raise
        except MarketEngineClientFailure:
            raise
        except Exception:
            failure = MarketEngineClientFailure("MARKET_ENGINE_WRITE_FAILED")
            await self._fail(failure)
            raise failure from None

    async def _writer_loop(self) -> None:
        try:
            while True:
                request = await self._write_queue.get()
                self._active_write = request
                try:
                    self._assert_write_authorized(request)
                    self._track_sent_frame(request.frame)
                    writer = self._writer
                    if writer is None:
                        raise MarketEngineClientFailure(
                            "MARKET_ENGINE_NOT_CONNECTED"
                        )
                    writer.write(request.encoded)
                    try:
                        await asyncio.wait_for(
                            writer.drain(), timeout=self._handshake_timeout
                        )
                    except asyncio.TimeoutError:
                        raise MarketEngineClientFailure(
                            "MARKET_ENGINE_WRITE_TIMEOUT"
                        ) from None
                    if not request.completion.done():
                        request.completion.set_result(None)
                except asyncio.CancelledError:
                    failure = self._terminal_error or MarketEngineClientFailure(
                        "MARKET_ENGINE_CLIENT_CLOSED"
                    )
                    self._fail_write(request, failure)
                    raise
                except MarketEngineClientFailure as failure:
                    self._fail_write(request, failure)
                    await self._fail(failure)
                    return
                except Exception:
                    failure = MarketEngineClientFailure(
                        "MARKET_ENGINE_WRITE_FAILED"
                    )
                    self._fail_write(request, failure)
                    await self._fail(failure)
                    return
                finally:
                    self._active_write = None
                    self._write_queue.task_done()
        except asyncio.CancelledError:
            return

    def _track_sent_frame(self, frame: ClientFrame) -> None:
        if frame.message_type == "replace_config":
            self._send_tracker.observe_payload(
                {"type": "state_snapshot", "payload": dict(frame.payload)}
            )
        elif frame.message_type == "apply_fill":
            candidate_id = frame.payload.get("candidate_id")
            if not isinstance(candidate_id, str):
                raise ValueError("market engine fill candidate is invalid")
            self._fill_trackers.setdefault(candidate_id, FrameTracker()).observe(
                frame
            )
        else:
            self._send_tracker.observe(frame)

    def _assert_write_authorized(self, request: _WriteRequest) -> None:
        frame = request.frame
        token = request.authorization_token
        if (
            frame.message_type == "state_snapshot"
            and self._pending_resnapshot is not None
        ):
            if token is None or token is not self._availability_token:
                raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
            self._fence.assert_suspended_by(token)
            return
        if frame.message_type == "replace_config":
            if (
                token is None
                or token is not self._availability_token
                or (
                    self._pending_resnapshot is not None
                    and not request.pending_resnapshot_authorized
                )
            ):
                raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
            self._fence.assert_suspended_by(token)
            return
        if token is not None:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        self._fence.assert_open()

    async def _reader_loop(self) -> None:
        try:
            while True:
                frame = await self._read_frame()
                self._validate_received(frame)
                if frame.message_type == "engine_ready":
                    self._accept_ready(frame)
                    continue
                if frame.message_type == "engine_health":
                    self._put_event(self._accept_health(frame))
                    continue
                if frame.message_type == "resnapshot_required":
                    if self._accept_resnapshot(frame):
                        self._put_event(frame)
                    continue
                if frame.message_type == "candidate_prepared_accepted":
                    self._accept_prepared_ack(frame)
                    continue
                if frame.message_type == "fill_accepted":
                    self._accept_fill_ack(frame)
                    continue
                if frame.message_type == "order_candidate":
                    self._accept_candidate(frame)
                    self._put_event(frame)
                    continue
                raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        except asyncio.CancelledError:
            return
        except MarketEngineClientFailure as error:
            await self._fail(error)
        except asyncio.IncompleteReadError as error:
            code = (
                "MARKET_ENGINE_EOF"
                if not error.partial
                else "MARKET_ENGINE_PROTOCOL"
            )
            await self._fail(MarketEngineClientFailure(code))
        except (ValueError, UnicodeError):
            await self._fail(MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL"))
        except Exception:
            await self._fail(MarketEngineClientFailure("MARKET_ENGINE_READ_FAILED"))

    async def _read_frame(self) -> EngineFrame:
        prefix = await self._reader.readexactly(4)
        size = int.from_bytes(prefix, "big")
        if size <= 0 or size > MAX_CONTROL_FRAME_BYTES:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        return decode_engine_frame(await self._reader.readexactly(size))

    def _validate_received(self, frame: EngineFrame) -> None:
        header = frame.header
        if (
            header.engine_generation != self.engine_generation
            or header.strategy_group_id != self.strategy_group_id
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_GENERATION")
        if header.message_id in self._seen_message_ids:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        if len(self._seen_message_ids) >= 1_000_000:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        if (
            self._last_received_sent_at is not None
            and header.sent_at < self._last_received_sent_at
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        if frame.message_type != "order_candidate":
            self._receive_tracker.observe(frame)
        self._seen_message_ids.add(header.message_id)
        self._last_received_sent_at = header.sent_at

    def _accept_ready(self, frame: EngineFrame) -> None:
        payload = frame.payload
        expected = self._snapshot_expected
        desired = payload.get("desired_contracts")
        ws_generation = payload.get("ws_generation")
        waiter = self._ready_waiter
        if (
            not self._snapshot_sent
            or expected is None
            or waiter is None
            or waiter.done()
            or set(payload) != _READY_FIELDS
            or payload.get("config_version") != expected[0]
            or payload.get("state_version") != expected[1]
            or not _positive_int(ws_generation)
            or not isinstance(desired, list)
            or desired != sorted(set(desired))
            or tuple(desired) != self._desired_contracts_expected
            or any(
                not isinstance(contract, str)
                or _CONTRACT_RE.fullmatch(contract) is None
                for contract in desired
            )
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        if ws_generation < self._last_ws_generation:
            raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        if (
            self._ready_ws_generation is None
            or ws_generation > self._ready_ws_generation
        ):
            # Gate receive sequences are scoped to one public WebSocket
            # generation and restart from one after a reconnect.
            self._last_candidate_quote_sequence = 0
        self._invalidate_candidate_claims()
        self._ready_ws_generation = ws_generation
        self._last_ws_generation = ws_generation
        self._ready = True
        self._resnapshot_install_started = False
        self._last_health_at = asyncio.get_running_loop().time()
        if self._health_task is None:
            self._health_task = asyncio.create_task(self._health_watchdog())
        waiter.set_result(None)
        config_resnapshot_waiter = self._config_resnapshot_waiter
        if (
            config_resnapshot_waiter is not None
            and not config_resnapshot_waiter.done()
        ):
            config_resnapshot_waiter.cancel()
        self._config_resnapshot_waiter = None
        self._pending_resnapshot = None
        self._pending_snapshot_floor = None
        self._resume_availability()

    def _accept_resnapshot(self, frame: EngineFrame) -> bool:
        request = frame.resnapshot_request
        if request is not None and (
            request.engine_generation != self.engine_generation
            or request.strategy_group_id != self.strategy_group_id
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        if request is not None:
            self._invalidate_candidate_claims()
            self._resnapshot_install_started = False
        private_waiter = self._private_recovery_waiter
        if private_waiter is not None:
            expected = private_waiter.expected
            if (
                not self.ready
                or request is None
                or self._pending_resnapshot is not None
                or self._availability_token is not None
                or private_waiter.completion.done()
                or request.request_id != expected.request_id
                or request.reason != expected.reason
                or request.engine_generation != expected.engine_generation
                or request.strategy_group_id != expected.strategy_group_id
                or request.expected_config_version
                != expected.expected_config_version
                or request.expected_state_version != expected.expected_state_version
                or request.aggregate is not None
                or request.transition is not None
            ):
                raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
            self._ready = False
            self._pending_resnapshot = request
            self._pending_snapshot_floor = (
                request.expected_config_version,
                request.expected_state_version,
            )
            self._availability_token = self._fence.suspend(
                "MARKET_ENGINE_RESNAPSHOT_REQUIRED"
            )
            private_waiter.completion.set_result(request)
            return False
        config_waiter = self._config_resnapshot_waiter
        ready_waiter = self._ready_waiter
        if (
            not self._ready
            and request is not None
            and self._pending_resnapshot is None
            and self._availability_token is not None
            and config_waiter is not None
            and not config_waiter.done()
            and ready_waiter is not None
            and not ready_waiter.done()
        ):
            self._pending_resnapshot = request
            expected = self._snapshot_expected
            self._pending_snapshot_floor = (
                max(
                    request.expected_config_version,
                    0 if expected is None else expected[0],
                ),
                max(
                    request.expected_state_version,
                    0 if expected is None else expected[1],
                ),
            )
            ready_waiter.add_done_callback(_consume_future_error)
            config_waiter.set_result(request)
            return False
        if (
            not self.ready
            or request is None
            or self._pending_resnapshot is not None
            or self._availability_token is not None
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        self._ready = False
        self._pending_resnapshot = request
        expected = self._snapshot_expected
        self._pending_snapshot_floor = (
            max(
                request.expected_config_version,
                0 if expected is None else expected[0],
            ),
            max(
                request.expected_state_version,
                0 if expected is None else expected[1],
            ),
        )
        self._availability_token = self._fence.suspend(
            "MARKET_ENGINE_RESNAPSHOT_REQUIRED"
        )
        aggregate_waiter = self._aggregate_resnapshot_waiter
        if aggregate_waiter is None:
            return True
        aggregate = request.aggregate
        if (
            request.reason != "aggregate_recovery"
            or aggregate is None
            or aggregate.kind != aggregate_waiter.kind
            or aggregate.id != aggregate_waiter.aggregate_group_id
            or aggregate_waiter.completion.done()
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        aggregate_waiter.completion.set_result(request)
        return False

    def _resume_availability(self) -> None:
        token = self._availability_token
        if token is None:
            return
        self._fence.resume(token)
        self._availability_token = None

    def _accept_health(self, frame: EngineFrame) -> EngineFrame:
        original_payload = frame.payload
        legacy_health = set(original_payload) == _HEALTH_V1_FIELDS
        if not legacy_health and set(original_payload) != _HEALTH_V2_FIELDS:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        payload: Mapping[str, object]
        if legacy_health:
            payload = _normalize_legacy_health(original_payload)
            frame = replace(frame, payload=payload)
        else:
            payload = original_payload
        subscriptions = payload.get("subscriptions")
        faults = payload.get("faults")
        symbol_quotes = payload.get("symbol_quotes")
        strategy_audits = payload.get("strategy_audits")
        aggregate_audits = payload.get("aggregate_audits")
        ws_generation = payload.get("ws_generation")
        plan_epoch = payload.get("plan_epoch")
        gate_plan_epoch = payload.get("gate_plan_epoch")
        timestamps = (
            payload.get("last_control_frame_at"),
            payload.get("last_public_frame_at"),
            payload.get("last_public_receipt_at"),
            payload.get("last_batch_at"),
            payload.get("last_evaluation_at"),
        )
        counters = (
            payload.get("plan_epoch"),
            payload.get("gate_plan_epoch"),
            payload.get("subscription_count"),
            payload.get("batch_count"),
            payload.get("batch_events"),
            payload.get("last_batch_events"),
            payload.get("last_batch_duration_us"),
            payload.get("batch_duration_us_p50"),
            payload.get("batch_duration_us_p99"),
            payload.get("batch_duration_us_max"),
            payload.get("buffer_depth"),
            payload.get("buffer_high_water"),
            payload.get("market_event_count"),
            payload.get("evaluation_count"),
            payload.get("market_queue_depth"),
            payload.get("market_queue_high_water"),
            payload.get("market_queue_capacity"),
            payload.get("queue_latency_us_p50"),
            payload.get("queue_latency_us_p99"),
            payload.get("queue_latency_us_max"),
            payload.get("evaluation_duration_us_p50"),
            payload.get("evaluation_duration_us_p99"),
            payload.get("evaluation_duration_us_max"),
            payload.get("candidate_count"),
        )
        if (
            set(payload) != _HEALTH_V2_FIELDS
            or not _nonnegative_int(payload.get("ws_generation"))
            or any(not _nonnegative_int(value) for value in counters)
            or any(value is not None and not _positive_int(value) for value in timestamps)
            or payload.get("evaluation_mode") not in {"micro_batch", "event_driven"}
            or type(payload.get("execution_fence_open")) is not bool
            or payload.get("market_queue_capacity") <= 0
            or payload.get("market_queue_depth") > payload.get("market_queue_capacity")
            or payload.get("market_queue_high_water") > payload.get("market_queue_capacity")
            or payload.get("market_queue_depth") != payload.get("buffer_depth")
            or payload.get("market_queue_high_water") != payload.get("buffer_high_water")
            or payload.get("market_event_count") != payload.get("batch_events")
            or payload.get("evaluation_count") != payload.get("batch_count")
            or (
                payload.get("last_evaluated_sequence") is not None
                and not _positive_int(payload.get("last_evaluated_sequence"))
            )
            or (
                payload.get("evaluation_count") == 0
                and (
                    payload.get("last_evaluation_at") is not None
                    or payload.get("last_evaluated_sequence") is not None
                )
            )
            or (
                payload.get("evaluation_count") > 0
                and (
                    not _positive_int(payload.get("last_evaluation_at"))
                    or (
                        not legacy_health
                        and not _positive_int(payload.get("last_evaluated_sequence"))
                    )
                )
            )
            or (
                payload.get("evaluation_mode") == "event_driven"
                and payload.get("market_event_count") != payload.get("evaluation_count")
            )
            or not isinstance(subscriptions, list)
            or subscriptions != sorted(set(subscriptions))
            or any(
                not isinstance(contract, str)
                or _CONTRACT_RE.fullmatch(contract) is None
                for contract in subscriptions
            )
            or payload.get("subscription_count") != len(subscriptions)
            or (
                payload.get("batch_count") == 0
                and (
                    payload.get("last_batch_at") is not None
                    or payload.get("last_batch_events") != 0
                    or payload.get("last_batch_duration_us") != 0
                )
            )
            or (
                payload.get("batch_count") > 0
                and (
                    not _positive_int(payload.get("last_batch_at"))
                    or not _positive_int(payload.get("last_batch_events"))
                )
            )
            or type(payload.get("ready")) is not bool
            or (
                payload.get("resnapshot_reason") is not None
                and not isinstance(payload.get("resnapshot_reason"), str)
            )
            or not isinstance(faults, list)
            or any(not isinstance(item, str) or not item for item in faults)
            or not isinstance(symbol_quotes, list)
            or any(not _valid_symbol_quote(item, subscriptions) for item in symbol_quotes)
            or [item["contract"] for item in symbol_quotes]
            != sorted({item["contract"] for item in symbol_quotes})
            or (
                payload.get("ready") is True
                and [item["contract"] for item in symbol_quotes] != subscriptions
            )
            or not isinstance(strategy_audits, list)
            or any(
                not _valid_strategy_audit(item, subscriptions)
                for item in strategy_audits
            )
            or [
                (item["contract"], item["side"])
                for item in strategy_audits
            ]
            != sorted(
                {
                    (item["contract"], item["side"])
                    for item in strategy_audits
                }
            )
            or not isinstance(aggregate_audits, list)
            or any(
                not _valid_aggregate_audit(item, subscriptions)
                for item in aggregate_audits
            )
            or [
                (item["kind"], item["aggregate_group_id"])
                for item in aggregate_audits
            ]
            != sorted(
                {
                    (item["kind"], item["aggregate_group_id"])
                    for item in aggregate_audits
                }
            )
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        resnapshot_reason = payload.get("resnapshot_reason")
        if (
            ws_generation < self._last_ws_generation
            or plan_epoch < self._last_plan_epoch
            or gate_plan_epoch < self._last_gate_plan_epoch
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        if self._pending_resnapshot is not None:
            allowed_reasons = {self._pending_resnapshot.reason}
            if self._resnapshot_install_started:
                allowed_reasons.add(None)
            if (
                resnapshot_reason not in allowed_reasons
                or payload.get("ready") is not False
                or payload.get("execution_fence_open") is not False
            ):
                raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        elif resnapshot_reason is not None:
            raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        if self._ready and payload.get("ready") is not True:
            raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        if self._ready and (
            not _positive_int(ws_generation)
            or ws_generation != self._ready_ws_generation
            or tuple(subscriptions) != self._desired_contracts_expected
            or not _positive_int(plan_epoch)
            or not _positive_int(gate_plan_epoch)
            or plan_epoch != gate_plan_epoch
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_RUST_FAULT")
        self._last_ws_generation = ws_generation
        self._last_plan_epoch = plan_epoch
        self._last_gate_plan_epoch = gate_plan_epoch
        self._last_health_at = asyncio.get_running_loop().time()
        return frame

    def _accept_candidate(self, frame: EngineFrame) -> None:
        if not self.ready or frame.order_candidate is None:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        candidate = frame.order_candidate
        expected = self._snapshot_expected
        if (
            expected is None
            or candidate.config_version != expected[0]
            or candidate.quote_sequence < self._last_candidate_quote_sequence
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        self._last_candidate_quote_sequence = candidate.quote_sequence
        age = self._now_ms() - candidate.quote_received_at
        if age < 0 or age > self._candidate_freshness_ms:
            raise MarketEngineClientFailure("MARKET_ENGINE_STALE_CANDIDATE")
        if (
            candidate.candidate_id in self._candidate_claims
            or len(self._candidate_claims) >= self._candidate_claim_capacity
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_EVENT_BACKPRESSURE")
        self._candidate_claims[candidate.candidate_id] = _CandidateClaim(
            frame=frame,
            control_epoch=self._candidate_control_epoch,
        )

    def _accept_prepared_ack(self, frame: EngineFrame) -> None:
        accepted = frame.candidate_prepared_accepted
        if accepted is None:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        request_id = accepted.request_message_id
        waiter = self._prepared_ack_waiters.get(request_id)
        if waiter is None:
            code = (
                "MARKET_ENGINE_CANDIDATE_ACK_DUPLICATE"
                if request_id in self._consumed_prepared_ack_ids
                else "MARKET_ENGINE_CANDIDATE_ACK_UNSOLICITED"
            )
            raise MarketEngineClientFailure(code)
        if waiter.expected != accepted:
            raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ACK_MISMATCH")
        if waiter.completion.done():
            raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ACK_DUPLICATE")
        self._consumed_prepared_ack_ids.add(request_id)
        waiter.completion.set_result(None)

    def _accept_fill_ack(self, frame: EngineFrame) -> None:
        accepted = frame.fill_accepted
        if accepted is None:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        request_id = accepted.request_message_id
        waiter = self._fill_ack_waiters.get(request_id)
        if waiter is None:
            code = (
                "MARKET_ENGINE_FILL_ACK_DUPLICATE"
                if request_id in self._consumed_fill_ack_ids
                else "MARKET_ENGINE_FILL_ACK_UNSOLICITED"
            )
            raise MarketEngineClientFailure(code)
        if waiter.expected != accepted:
            raise MarketEngineClientFailure("MARKET_ENGINE_FILL_ACK_MISMATCH")
        if waiter.completion.done():
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_FILL_ACK_DUPLICATE"
            )
        self._consumed_fill_ack_ids.add(request_id)
        waiter.completion.set_result(accepted)

    def _invalidate_candidate_claims(self) -> None:
        self._candidate_control_epoch += 1
        self._candidate_claims.clear()

    async def _health_watchdog(self) -> None:
        try:
            while self._terminal_error is None and not self._closed:
                await asyncio.sleep(self._health_timeout / 2)
                last = self._last_health_at
                if (
                    last is None
                    or asyncio.get_running_loop().time() - last
                    > self._health_timeout
                ):
                    await self._fail(
                        MarketEngineClientFailure(
                            "MARKET_ENGINE_HEALTH_TIMEOUT"
                        )
                    )
                    return
        except asyncio.CancelledError:
            return

    async def _fail(self, failure: MarketEngineClientFailure) -> None:
        if self._terminal_error is not None or self._closed:
            return
        # This synchronous poison is deliberately the first observable effect.
        self._fence.poison(failure.code)
        self._terminal_error = failure
        self._ready = False
        self._invalidate_candidate_claims()
        waiter = self._ready_waiter
        if waiter is not None and not waiter.done():
            waiter.set_exception(failure)
        self._fail_pending_writes(failure)
        self._fail_prepared_ack_waiters(failure)
        self._fail_fill_ack_waiters(failure)
        current = asyncio.current_task()
        tasks = tuple(
            task
            for task in (self._reader_task, self._writer_task, self._health_task)
            if task is not None and task is not current and not task.done()
        )
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._close_writer()
        self._put_event(failure)

    @staticmethod
    def _fail_write(
        request: _WriteRequest, failure: MarketEngineClientFailure
    ) -> None:
        if not request.completion.done():
            request.completion.set_exception(failure)

    def _fail_pending_writes(self, failure: MarketEngineClientFailure) -> None:
        aggregate_waiter = self._aggregate_resnapshot_waiter
        if (
            aggregate_waiter is not None
            and not aggregate_waiter.completion.done()
        ):
            aggregate_waiter.completion.set_exception(failure)
        private_waiter = self._private_recovery_waiter
        if (
            private_waiter is not None
            and not private_waiter.completion.done()
        ):
            private_waiter.completion.set_exception(failure)
        active = self._active_write
        if active is not None:
            self._fail_write(active, failure)
        while True:
            try:
                request = self._write_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            self._fail_write(request, failure)
            self._write_queue.task_done()

    def _fail_prepared_ack_waiters(
        self, failure: MarketEngineClientFailure
    ) -> None:
        waiters = tuple(self._prepared_ack_waiters.values())
        self._prepared_ack_waiters.clear()
        for waiter in waiters:
            if not waiter.completion.done():
                waiter.completion.set_exception(failure)

    def _fail_fill_ack_waiters(
        self, failure: MarketEngineClientFailure
    ) -> None:
        waiters = tuple(self._fill_ack_waiters.values())
        self._fill_ack_waiters.clear()
        for waiter in waiters:
            if not waiter.completion.done():
                waiter.completion.set_exception(failure)

    def _put_event(self, item: _EventItem) -> None:
        try:
            self._events.put_nowait(item)
        except asyncio.QueueFull:
            if isinstance(item, MarketEngineClientFailure) or item is _CLOSED:
                # Preserve the terminal signal by removing only an observational
                # event; candidate execution is already fenced off synchronously.
                try:
                    self._events.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                self._events.put_nowait(item)
                return
            raise MarketEngineClientFailure("MARKET_ENGINE_EVENT_BACKPRESSURE")

    async def _close_writer(self) -> None:
        writer = self._writer
        if writer is None:
            return
        self._writer = None
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


__all__ = ["MarketEngineClient", "MarketEngineClientFailure"]
