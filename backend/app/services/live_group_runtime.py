"""Production owner for one account-scoped WebSocket strategy group."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import json
import logging
import re
import time
from typing import Callable, Mapping, Protocol
from uuid import uuid4

from sqlalchemy import select

from app.core.config import Settings
from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    ApiConnection,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
)
from app.services.connections import (
    gate_account_identity_hash,
    parse_allowed_contracts,
)
from app.services.cross_symbol_executor import CrossSymbolExecutor
from app.services.cross_symbol_price_index import CrossSymbolPriceIndex
from app.services.execution_authority import ExecutionAuthority
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.execution_repository import ExecutionRepository
from app.services.gate_client import GateApiError, GateReadOnlyClient
from app.services.gate_stream_client import (
    LIVE_WS_URL,
    GateStreamClient,
    GateStreamFailure,
    exception_diagnostic_code,
    reconnect_delay,
)
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.gate_stream_protocol import MarketSnapshotStore
from app.services.group_aggregation_repository import GroupAggregationRepository
from app.services.group_cross_symbol_coordinator import GroupCrossSymbolCoordinator
from app.services.group_market_frame import GroupMarketFrameCache
from app.services.live_execution_worker import (
    LiveExecutionError,
    LiveStrategyWorker,
    MarketEnginePrivateLaneStage,
)
from app.services.live_group_worker import LiveGroupWorker
from app.services.live_market_hub import LiveMarketHub
from app.services.live_symbol_executor import LiveSymbolExecutor
from app.services.market_engine_client import (
    MarketEngineClient,
    MarketEngineClientFailure,
)
from app.services.market_engine_dispatcher import MarketEngineDispatcher
from app.services.market_engine_snapshot import MarketEngineSnapshotBuilder
from app.services.market_engine_shadow import MarketEngineShadowRuntime
from app.services.notifications import NotificationEvent, enqueue_notification
from app.services.position_audit import (
    MarketEngineAuditCheckpointService,
    QueuedMarketEngineAuditCheckpointService,
)
from app.services.strategy_groups import strategy_group_state_signature
from app.services.trigger_candidate import (
    StaleTriggerCandidate,
    TriggerCandidate,
    TriggerCandidateState,
    validate_candidate,
)
from app.services.worker_runtime import WorkerRuntimeRepository


_GLOBAL_LEASE = "execution-observer"
_LOGGER = logging.getLogger(__name__)
_USER_ID_RE = re.compile(r"[1-9][0-9]{0,18}\Z")
_STREAM_ERROR_RE = re.compile(r"[A-Z0-9_]{1,80}\Z")
_SERVICE_STREAM_FAILURES = frozenset(
    {
        "STREAM_CALLBACK",
        "PRIVATE_EVENT_BACKPRESSURE",
        "PUBLIC_EVENT_BACKPRESSURE",
        "PRIVATE_EVENT_CONSUMER",
        "PUBLIC_EVENT_CONSUMER",
        "PRIVATE_INGRESS_CONSUMER",
        "GROUP_EVENT_CONSUMER",
    }
)
_DEBOUNCED_NETWORK_STREAM_FAILURES = frozenset(
    {
        "ACCOUNT_REST_FAILED",
        "STREAM_DISCONNECTED", "STREAM_STALE",
        "MARKET_ENGINE_CONNECT_FAILED", "MARKET_ENGINE_CONNECT_TIMEOUT",
        "MARKET_ENGINE_HANDSHAKE_TIMEOUT", "MARKET_ENGINE_EOF",
        "MARKET_ENGINE_READ_FAILED", "MARKET_ENGINE_WRITE_FAILED",
        "MARKET_ENGINE_WRITE_TIMEOUT", "MARKET_ENGINE_HEALTH_TIMEOUT",
    }
)
# Quietly retry transport interruptions; protocol, callbacks and uncertain fill
# acknowledgements deliberately remain outside this notification-only grace period.
_STREAM_INCIDENT_ALERT_SECONDS = 60.0
_STREAM_STABLE_RECOVERY_SECONDS = 15.0
_ACTIVE_SYMBOL_STATES = frozenset(
    {
        "start_requested",
        "running",
        "exit_only_requested",
        "exit_only",
        "close_requested",
    }
)
_MARKET_ENGINE_CANDIDATE_STATES = frozenset(
    {"running", "exit_only_requested", "exit_only", "close_requested"}
)
_MARKET_ENGINE_REDUCE_ONLY_PURPOSES = frozenset(
    {"take_profit", "cross_take_profit", "emergency_close"}
)


@dataclass(frozen=True, slots=True)
class _MarketEngineTrackerCheckpoint:
    config_version: int
    state_version: int
    strategy_audits: tuple[Mapping[str, object], ...]
    aggregate_audits: tuple[Mapping[str, object], ...]


def _resume_market_engine_tracking(snapshot, checkpoint):
    """Overlay one compatible in-process Rust tracker checkpoint on a snapshot."""

    if (
        checkpoint is None
        or checkpoint.config_version != snapshot.config_version
        or checkpoint.state_version != snapshot.state_version
    ):
        return snapshot
    run_contracts = {item.id: item.contract for item in snapshot.runs}
    strategy_audits = {
        (item.get("contract"), item.get("side")): item
        for item in checkpoint.strategy_audits
    }
    # Restore the exact basis of the peak, which may differ from the current
    # dynamic layer after a zero-layer fallback. Older audits omit this field.
    target_selections = tuple(
        replace(item, max_loss_layers=audit["take_profit_basis_layer"])
        if (audit := strategy_audits.get((item.contract, item.side))) is not None
        and type(audit.get("take_profit_basis_layer")) is int
        and 1 <= audit["take_profit_basis_layer"] <= 31
        else item
        for item in snapshot.target_selections
    )
    cycle_audits = {
        item.id: strategy_audits.get((run_contracts.get(item.run_id), item.side))
        for item in snapshot.cycles
    }
    cycles = tuple(
        replace(
            item,
            armed=bool(audit["replenishment_armed"]),
            extremum_price=audit["replenishment_peak"],
            peak_profit_rate=audit["take_profit_peak_rate"],
            active_tier=audit["take_profit_tier"],
        )
        if (audit := cycle_audits[item.id]) is not None
        else item
        for item in snapshot.cycles
    )
    cycle_trackers = tuple(
        replace(
            item,
            replenishment_armed=bool(audit["replenishment_armed"]),
            replenishment_target_price=audit["replenishment_callback_price"],
            active_tier_snapshot=audit["take_profit_tier"],
            take_profit_target_price=audit["take_profit_callback_price"],
        )
        if (audit := cycle_audits.get(item.cycle_id)) is not None
        else item
        for item in snapshot.cycle_trackers
    )
    aggregate_audits = {
        (item.get("kind"), item.get("aggregate_group_id")): item
        for item in checkpoint.aggregate_audits
    }

    def matching_same_symbol_audit(item):
        audit = aggregate_audits.get(("same_symbol", item.id))
        if audit is None:
            return None
        contract = run_contracts.get(item.run_id)
        opposite_side = "short" if item.initiator_side == "long" else "long"
        if (
            audit.get("source_contract") != contract
            or audit.get("target_contract") != contract
            or audit.get("source_side") != item.initiator_side
            or audit.get("target_side") != opposite_side
        ):
            return None
        return audit

    same_symbol_groups = tuple(
        replace(
            item,
            active_tier=audit["active_tier"],
            peak_profit_rate=audit["peak_rate"],
            trigger_price=audit["callback_price"],
        )
        if (audit := matching_same_symbol_audit(item)) is not None
        else item
        for item in snapshot.same_symbol_aggregate_groups
    )

    def matching_cross_symbol_audit(item):
        audit = aggregate_audits.get(("cross_symbol", item.id))
        if audit is None:
            return None
        if (
            audit.get("source_contract") != item.source_contract
            or audit.get("target_contract") != item.target_contract
            or audit.get("source_side") != item.source_side
            or audit.get("target_side") != item.target_side
        ):
            return None
        return audit

    cross_symbol_groups = tuple(
        replace(
            item,
            current_profit_rate=audit["current_rate"],
            active_tier=audit["active_tier"],
            peak_profit_rate=audit["peak_rate"],
            trigger_profit_rate=audit["trigger_rate"],
        )
        if (audit := matching_cross_symbol_audit(item)) is not None
        else item
        for item in snapshot.cross_symbol_aggregate_groups
    )
    return replace(
        snapshot,
        cycles=cycles,
        cycle_trackers=cycle_trackers,
        same_symbol_aggregate_groups=same_symbol_groups,
        cross_symbol_aggregate_groups=cross_symbol_groups,
        target_selections=target_selections,
    )


class _ShadowLifecycleCoordinator:
    """Pair Rust pending candidates with completed authoritative Python actions."""

    def __init__(
        self,
        *,
        pair_timeout_seconds: float = 8.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if (
            not isinstance(pair_timeout_seconds, (int, float))
            or isinstance(pair_timeout_seconds, bool)
            or not 0 < pair_timeout_seconds <= 120
            or not callable(clock)
        ):
            raise ValueError("shadow lifecycle timeout is invalid")
        self._rust: Counter[str] = Counter()
        self._completed: list[tuple[str, ...]] = []
        self._ready_index: int | None = None
        self._ready = asyncio.Event()
        self._pair_timeout_seconds = float(pair_timeout_seconds)
        self._clock = clock
        self._pending_since: float | None = None
        self._failure_reason: str | None = None
        self._failure_python_identities: tuple[str, ...] = ()
        self._failure_rust_identities: tuple[str, ...] = ()

    @staticmethod
    def _identities(values: tuple[str, ...]) -> tuple[str, ...]:
        if (
            not isinstance(values, tuple)
            or not values
            or any(not isinstance(item, str) or not item for item in values)
        ):
            raise ValueError("shadow lifecycle identities are invalid")
        return values

    @property
    def ready(self) -> bool:
        return self._ready.is_set()

    @property
    def failure_reason(self) -> str | None:
        return self._failure_reason

    @property
    def pair_timeout_seconds(self) -> float:
        return self._pair_timeout_seconds

    @property
    def failure_identities(self) -> tuple[tuple[str, ...], tuple[str, ...]]:
        return (
            self._failure_python_identities,
            self._failure_rust_identities,
        )

    @property
    def remaining_seconds(self) -> float | None:
        if self.ready or self._pending_since is None:
            return None
        return max(
            0.0,
            self._pending_since + self._pair_timeout_seconds - self._clock(),
        )

    async def wait(self) -> None:
        await self._ready.wait()

    def rust_candidate(self, trigger_identity: str) -> None:
        if not isinstance(trigger_identity, str) or not trigger_identity:
            raise ValueError("shadow Rust trigger identity is invalid")
        self._rust[trigger_identity] += 1
        self._start_timeout()
        self._refresh()

    def authoritative_completed(self, identities: tuple[str, ...]) -> None:
        self._completed.append(self._identities(identities))
        self._start_timeout()
        self._refresh()

    def _start_timeout(self) -> None:
        if self._pending_since is None:
            current = self._clock()
            if not isinstance(current, (int, float)) or isinstance(current, bool):
                raise ValueError("shadow lifecycle clock is invalid")
            self._pending_since = float(current)

    def _refresh(self) -> None:
        if self._ready_index is not None:
            return
        python = Counter(
            identity for batch in self._completed for identity in batch
        )
        if python and python == self._rust:
            self._ready_index = 0
            self._ready.set()

    def expire(self) -> None:
        remaining = self.remaining_seconds
        if remaining is not None and remaining <= 0:
            python_identities = tuple(
                identity for batch in self._completed for identity in batch
            )
            rust_identities = tuple(sorted(self._rust.elements()))
            self._failure_python_identities = python_identities
            self._failure_rust_identities = rust_identities
            self._failure_reason = (
                "shadow_lifecycle_identity_mismatch"
                if python_identities
                and rust_identities
                and len(python_identities) == len(rust_identities)
                else "shadow_lifecycle_pair_timeout"
            )
            self._ready.set()

    def acknowledge(self) -> None:
        if self._failure_reason is not None:
            self._rust.clear()
            self._completed.clear()
            self._failure_reason = None
            self._failure_python_identities = ()
            self._failure_rust_identities = ()
            self._pending_since = None
            self._ready.clear()
            return
        if self._ready_index is None:
            return
        self._completed.clear()
        self._rust.clear()
        self._ready_index = None
        self._ready.clear()
        self._pending_since = None

    def reset(self) -> None:
        self._rust.clear()
        self._completed.clear()
        self._ready_index = None
        self._failure_reason = None
        self._failure_python_identities = ()
        self._failure_rust_identities = ()
        self._pending_since = None
        self._ready.clear()


@dataclass(slots=True)
class _Lane:
    symbol_id: int
    contract: str
    lifecycle_state: str
    worker: LiveStrategyWorker
    run: object
    executor: LiveSymbolExecutor
    cross_executor: CrossSymbolExecutor


class _NotificationSink(Protocol):
    def emit_failure(
        self, error_code: str, diagnostic_code: str | None = None
    ) -> None: ...

    def emit_recovered(self) -> None: ...


class LiveGroupNotificationSink:
    def __init__(self, database: Database) -> None:
        if not isinstance(database, Database):
            raise ValueError("live group notification database is invalid")
        self._database = database

    def emit_failure(
        self, error_code: str, diagnostic_code: str | None = None
    ) -> None:
        safe_code = (
            error_code
            if isinstance(error_code, str)
            and _STREAM_ERROR_RE.fullmatch(error_code) is not None
            else "STREAM_FAILURE"
        )
        safe_diagnostic = (
            diagnostic_code
            if isinstance(diagnostic_code, str)
            and _STREAM_ERROR_RE.fullmatch(diagnostic_code) is not None
            else None
        )
        diagnostic_label = (
            safe_diagnostic.replace("_", " ")
            if safe_diagnostic is not None
            else None
        )
        diagnostic_suffix = (
            f"；诊断：{diagnostic_label}" if diagnostic_label is not None else ""
        )
        callback_failure = safe_code in _SERVICE_STREAM_FAILURES
        recovery_overdue = safe_code in _DEBOUNCED_NETWORK_STREAM_FAILURES
        with self._database.session() as session:
            enqueue_notification(
                session,
                NotificationEvent(
                    category="service" if callback_failure else "network",
                    notification_type="service" if callback_failure else "network",
                    environment="live",
                    event_code=(
                        "live_group_stream_callback_failed"
                        if callback_failure
                        else "live_group_stream_disconnected"
                    ),
                    headline=(
                        "行情处理回调暂停"
                        if callback_failure
                        else "实盘连接持续未恢复" if recovery_overdue
                        else "实盘连接异常"
                    ),
                    summary=(
                        f"本地行情处理回调异常：{safe_code}{diagnostic_suffix}"
                        if callback_failure
                        else f"连接已持续{int(_STREAM_INCIDENT_ALERT_SECONDS)}秒未稳定恢复：{safe_code}{diagnostic_suffix}"
                        if recovery_overdue
                        else f"Gate 实盘行情连接异常：{safe_code}{diagnostic_suffix}"
                    ),
                    action=(
                        "执行器已安全停写并等待进程恢复，请检查服务错误日志"
                        if callback_failure
                        else "自动恢复仍在继续；未恢复前暂停发送交易指令，请检查连接与服务"
                        if recovery_overdue
                        else "执行器已暂停开平仓并自动重新连接，请关注恢复状态"
                    ),
                    evictable=True,
                ),
            )
            session.commit()

    def emit_recovered(self) -> None:
        with self._database.session() as session:
            enqueue_notification(
                session,
                NotificationEvent(
                    category="network",
                    notification_type="network",
                    environment="live",
                    event_code="live_group_stream_recovered",
                    headline="Gate 实盘行情已恢复",
                    summary="Gate 实盘行情连接和全部订阅已稳定恢复",
                    action="执行器已重新对账并恢复实时监测",
                    evictable=True,
                ),
            )
            session.commit()


class LiveGroupExecutionWorker:
    """Acquire the account lease, recover lanes, then fan one WS into them."""

    def __init__(
        self,
        *,
        settings: Settings,
        database: Database,
        authority: ExecutionAuthority,
        holder_id: str | None = None,
        stream_factory: Callable[[], GateStreamClient] | None = None,
        lane_factory: Callable[..., LiveStrategyWorker] | None = None,
        notification_sink: _NotificationSink | None = None,
        market_engine_client_factory: Callable[..., MarketEngineClient] | None = None,
        market_engine_snapshot_builder: MarketEngineSnapshotBuilder | None = None,
        market_engine_shadow_observer: Callable[[object], object] | None = None,
        market_engine_candidate_handler: Callable[[object], object] | None = None,
        market_engine_resnapshot_provider: Callable[[object], object] | None = None,
    ) -> None:
        if (
            settings.execution_mode != "live"
            or not settings.execution_worker_enabled
            or settings.execution_runtime_mode
            not in {"group_websocket", "group_shadow"}
        ):
            raise ValueError("live group execution worker is not enabled")
        if not isinstance(database, Database):
            raise ValueError("live group database is invalid")
        self._settings = settings
        self._database = database
        self._authority = authority
        self._group_id = settings.live_group_id
        self._holder = holder_id or f"live-group-{self._group_id}-{uuid4().hex}"
        self._repository = ExecutionRepository(
            database, execution_authority=authority
        )
        self._aggregation = GroupAggregationRepository(database)
        self._runtime = WorkerRuntimeRepository(database)
        self._box = SecretBox(settings.app_master_key)
        self._stream_factory = stream_factory or (
            lambda: GateStreamClient(
                acknowledgement_timeout_seconds=(
                    settings.execution_worker_ack_timeout_seconds
                ),
                stale_after_seconds=settings.execution_worker_stale_seconds,
                application_ping_interval_seconds=(
                    settings.execution_worker_ping_interval_seconds
                ),
            )
        )
        self._lane_factory = lane_factory or (
            lambda **kwargs: LiveStrategyWorker(**kwargs)
        )
        self._notifications = notification_sink or LiveGroupNotificationSink(database)
        self._market_engine_client_factory = (
            market_engine_client_factory or MarketEngineClient
        )
        self._market_engine_snapshot_builder = (
            market_engine_snapshot_builder or MarketEngineSnapshotBuilder(database)
        )
        if market_engine_shadow_observer is not None and not callable(
            market_engine_shadow_observer
        ):
            raise ValueError("market engine shadow observer is invalid")
        if market_engine_candidate_handler is not None and not callable(
            market_engine_candidate_handler
        ):
            raise ValueError("market engine candidate handler is invalid")
        if market_engine_resnapshot_provider is not None and not callable(
            market_engine_resnapshot_provider
        ):
            raise ValueError("market engine resnapshot provider is invalid")
        self._market_engine_shadow_observer = market_engine_shadow_observer
        self._market_engine_candidate_handler = market_engine_candidate_handler
        self._market_engine_resnapshot_provider = market_engine_resnapshot_provider
        self._market_engine_shadow_runtime = (
            MarketEngineShadowRuntime(
                strategy_group_id=self._group_id,
                database=self._database,
            )
            if settings.market_engine_mode == "shadow"
            else None
        )
        self._market_engine_shadow_lifecycle = (
            _ShadowLifecycleCoordinator(
                pair_timeout_seconds=(
                    settings.execution_worker_ack_timeout_seconds
                    + settings.market_engine_health_timeout_seconds
                )
            )
            if self._market_engine_shadow_runtime is not None
            else None
        )
        self._market_engine_cross_shadow_identities: dict[
            int, tuple[object, tuple[str, ...]]
        ] = {}
        self._market_engine_audit = (
            QueuedMarketEngineAuditCheckpointService(
                MarketEngineAuditCheckpointService(
                    database,
                    strategy_group_id=self._group_id,
                    mode=settings.market_engine_mode,
                    interval_seconds=1.0,
                ),
                capacity=64,
            )
            if settings.market_engine_mode in {"shadow", "rust"}
            else None
        )
        self._market_engine_tracker_checkpoint: (
            _MarketEngineTrackerCheckpoint | None
        ) = None

    async def aclose(self) -> None:
        """Lanes and stream clients are scoped and closed inside ``run``."""

        audit = getattr(self, "_market_engine_audit", None)
        if audit is not None:
            await asyncio.to_thread(audit.close)

    async def _invoke_market_engine_callback(
        self, callback: Callable[[object], object], event: object
    ) -> None:
        value = callback(event)
        if inspect.isawaitable(value):
            value = await value
        if value is not None:
            raise RuntimeError("market engine callback returned a value")

    def _disqualify_market_engine_shadow(self, reason: str) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        if runtime is None:
            return
        try:
            runtime.disqualify(reason)
        except Exception:
            # A shadow durability failure must never enter the Python execution
            # path. The concrete runtime permanently closes its own promotion
            # gate before returning or raising.
            comparator = getattr(runtime, "comparator", None)
            if comparator is not None:
                comparator.promotion_eligible = False

    def _install_market_engine_shadow_snapshot(self, snapshot: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        if runtime is None:
            return
        try:
            runtime.install_snapshot(snapshot)
        except Exception:
            self._disqualify_market_engine_shadow("snapshot_observer")

    def _observe_python_shadow_decision(self, decision: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        if runtime is None:
            return
        try:
            runtime.observe_python_batch(decision)
        except Exception:
            self._disqualify_market_engine_shadow("python_observer")

    def _complete_python_shadow_decision(self, decision: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        lifecycle = getattr(self, "_market_engine_shadow_lifecycle", None)
        if runtime is None or lifecycle is None:
            return
        try:
            lifecycle.authoritative_completed(
                runtime.python_trigger_identities(decision)
            )
        except Exception:
            self._disqualify_market_engine_shadow("python_completion_observer")

    def _observe_cross_symbol_shadow_decision(self, decision: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        if runtime is None:
            return
        try:
            identities = runtime.observe_cross_symbol(decision)
            if (
                not isinstance(identities, tuple)
                or not identities
                or any(not isinstance(item, str) or not item for item in identities)
            ):
                raise ValueError("cross-symbol shadow identities are unavailable")
            key = id(decision)
            cache = self._market_engine_cross_shadow_identities
            if key in cache:
                raise ValueError("cross-symbol shadow observation is duplicated")
            cache[key] = (decision, identities)
        except Exception:
            self._disqualify_market_engine_shadow("cross_symbol_observer")

    def _complete_cross_symbol_shadow_decision(self, decision: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        lifecycle = getattr(self, "_market_engine_shadow_lifecycle", None)
        if runtime is None or lifecycle is None:
            return
        try:
            frozen = self._market_engine_cross_shadow_identities.pop(
                id(decision), None
            )
            if frozen is None or frozen[0] is not decision:
                raise ValueError("cross-symbol shadow completion is unpaired")
            lifecycle.authoritative_completed(frozen[1])
        except Exception:
            self._disqualify_market_engine_shadow(
                "cross_symbol_completion_observer"
            )

    def _observe_rust_shadow_frame(self, event: object) -> None:
        runtime = getattr(self, "_market_engine_shadow_runtime", None)
        if runtime is None:
            return
        try:
            runtime.observe_rust_frame(event)
            if getattr(event, "message_type", None) == "order_candidate":
                candidate = getattr(event, "order_candidate", None)
                identity = getattr(candidate, "trigger_identity", None)
                lifecycle = getattr(self, "_market_engine_shadow_lifecycle", None)
                if lifecycle is not None:
                    lifecycle.rust_candidate(identity)
        except Exception:
            self._disqualify_market_engine_shadow("rust_observer")

    def _observe_market_engine_audit(
        self, event: object, client: object | None = None
    ) -> None:
        audit = getattr(self, "_market_engine_audit", None)
        if audit is None or getattr(event, "message_type", None) not in {
            "engine_health",
            "order_candidate",
        }:
            return
        try:
            audit.observe_frame(event)
            payload = getattr(event, "payload", None)
            if (
                getattr(event, "message_type", None) == "engine_health"
                and isinstance(payload, Mapping)
                and payload.get("ready") is True
                and payload.get("faults") == []
                and client is not None
            ):
                config_version, state_version = client.snapshot_floor
                self._market_engine_tracker_checkpoint = (
                    _MarketEngineTrackerCheckpoint(
                        config_version=config_version,
                        state_version=state_version,
                        strategy_audits=tuple(
                            dict(item) for item in payload["strategy_audits"]
                        ),
                        aggregate_audits=tuple(
                            dict(item) for item in payload["aggregate_audits"]
                        ),
                    )
                )
        except Exception:
            if self._settings.market_engine_mode == "shadow":
                self._disqualify_market_engine_shadow("audit_checkpoint")

    def _record_market_engine_audit_failure(self, code: str, client: object) -> None:
        audit = getattr(self, "_market_engine_audit", None)
        generation = getattr(client, "engine_generation", None)
        if audit is None or not isinstance(generation, str) or not generation:
            return
        try:
            audit.record_failure(code, engine_generation=generation)
        except Exception:
            if self._settings.market_engine_mode == "shadow":
                self._disqualify_market_engine_shadow("audit_failure_checkpoint")

    async def _connect_market_engine(
        self,
        *,
        execution_fence: ExecutionFence,
        generation: str,
        tracker_checkpoint: _MarketEngineTrackerCheckpoint | None = None,
    ):
        client = self._market_engine_client_factory(
            strategy_group_id=self._group_id,
            engine_generation=generation,
            execution_fence=execution_fence,
            socket_path=self._settings.market_engine_socket_path,
            handshake_timeout_seconds=(
                self._settings.market_engine_handshake_timeout_seconds
            ),
            candidate_freshness_seconds=(
                self._settings.market_engine_candidate_freshness_seconds
            ),
            health_timeout_seconds=(
                self._settings.market_engine_health_timeout_seconds
            ),
            write_queue_capacity=(
                self._settings.market_engine_write_queue_capacity
            ),
        )
        try:
            await client.connect()
            self._repository.expire_prepared_market_engine_candidates(
                self._group_id, generation
            )
            self._aggregation.repair_legacy_target_selection(self._group_id)
            snapshot = self._market_engine_snapshot_builder.build(
                self._group_id, generation
            )
            snapshot = _resume_market_engine_tracking(snapshot, tracker_checkpoint)
            await client.install_snapshot(snapshot)
            self._install_market_engine_shadow_snapshot(snapshot)
            lifecycle = getattr(self, "_market_engine_shadow_lifecycle", None)
            if lifecycle is not None:
                lifecycle.reset()
            pending_cross = getattr(
                self, "_market_engine_cross_shadow_identities", None
            )
            if pending_cross:
                self._disqualify_market_engine_shadow(
                    "cross_symbol_completion_missing"
                )
                pending_cross.clear()
            unbatched = self._repository.pending_market_engine_recovery_outcomes(
                self._group_id, None
            )
            if unbatched:
                startup_material = "|".join(
                    item.outcome_identity for item in unbatched
                )
                startup_identity = "event:startup:" + hashlib.sha256(
                    startup_material.encode("utf-8")
                ).hexdigest()
                self._repository.prepare_market_engine_recovery_batch(
                    self._group_id,
                    generation,
                    startup_identity,
                    expected_config_version=snapshot.config_version,
                    expected_state_version=snapshot.state_version,
                )
            stale_batches = self._repository.pending_market_engine_recovery_batches(
                self._group_id, None
            )
            position_versions = tuple(
                sorted(
                    (item.id, item.position_version)
                    for item in snapshot.positions
                )
            )
            for batch in stale_batches:
                if (
                    snapshot.config_version < batch.expected_config_version
                    or snapshot.state_version < batch.expected_state_version
                ):
                    raise MarketEngineClientFailure(
                        "MARKET_ENGINE_PRIVATE_RECOVERY_SNAPSHOT"
                    )
                self._repository.mark_market_engine_recovery_absorbed(
                    batch.id,
                    engine_generation=batch.engine_generation,
                    snapshot_engine_generation=generation,
                    snapshot_config_version=snapshot.config_version,
                    snapshot_state_version=snapshot.state_version,
                    snapshot_position_versions=position_versions,
                )
            return client
        except asyncio.CancelledError:
            execution_fence.poison("MARKET_ENGINE_START_CANCELLED")
            await client.aclose()
            raise
        except MarketEngineClientFailure as error:
            await client.aclose()
            raise GateStreamFailure(error.code) from None
        except Exception:
            execution_fence.poison("MARKET_ENGINE_SNAPSHOT_FAILED")
            await client.aclose()
            raise GateStreamFailure("MARKET_ENGINE_SNAPSHOT_FAILED") from None

    async def _consume_market_engine(
        self,
        *,
        client,
        mode: str,
        local_stop: asyncio.Event,
        execution_fence: ExecutionFence,
        resnapshot_guard: Callable[[Callable[[], object]], object] | None = None,
        candidate_guard: Callable[[Callable[[], object]], object] | None = None,
        private_execution_ready: asyncio.Event | None = None,
        candidate_handler: Callable[[object], object] | None = None,
        stop_events: tuple[asyncio.Event, ...] = (),
    ) -> None:
        stops = (local_stop, *tuple(item for item in stop_events if item is not local_stop))

        def stopping() -> bool:
            return any(item.is_set() for item in stops)

        async def cancel_and_reap(tasks: tuple[asyncio.Task[object], ...]) -> None:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        async def wait_private_ready() -> bool:
            if private_execution_ready is None:
                return not stopping()
            if private_execution_ready.is_set():
                return not stopping()
            ready_task = asyncio.create_task(private_execution_ready.wait())
            stop_tasks = tuple(asyncio.create_task(item.wait()) for item in stops)
            tasks = (ready_task, *stop_tasks)
            try:
                done, _pending = await asyncio.wait(
                    tasks,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                await cancel_and_reap(tasks)
            return ready_task in done and private_execution_ready.is_set() and not stopping()

        iterator = client.events().__aiter__()
        try:
            while not stopping():
                event_task = asyncio.create_task(iterator.__anext__())
                stop_tasks = tuple(asyncio.create_task(item.wait()) for item in stops)
                tasks = (event_task, *stop_tasks)
                try:
                    done, _pending = await asyncio.wait(
                        tasks,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    await cancel_and_reap(tasks)
                if stopping() or event_task not in done:
                    return
                try:
                    event = await event_task
                except StopAsyncIteration:
                    if stopping():
                        return
                    raise MarketEngineClientFailure(
                        "MARKET_ENGINE_EVENT_STREAM_STOPPED"
                    ) from None
                if getattr(event, "message_type", None) == "resnapshot_required":
                    request = getattr(event, "resnapshot_request", None)
                    if request is None:
                        raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")

                    async def recover() -> None:
                        snapshot = await self._authoritative_resnapshot(request)
                        await client.install_snapshot(snapshot)
                        self._install_market_engine_shadow_snapshot(snapshot)

                    if resnapshot_guard is None:
                        await recover()
                    else:
                        guarded = resnapshot_guard(recover)
                        if inspect.isawaitable(guarded):
                            guarded = await guarded
                        if guarded is not None:
                            raise RuntimeError(
                                "market engine resnapshot guard returned a value"
                            )
                    continue
                self._observe_market_engine_audit(event, client)
                if mode == "shadow":
                    if (
                        getattr(event, "message_type", None) == "order_candidate"
                        and not client.consume_candidate_claim(event)
                    ):
                        continue
                    self._observe_rust_shadow_frame(event)
                    if self._market_engine_shadow_observer is not None:
                        try:
                            await self._invoke_market_engine_callback(
                                self._market_engine_shadow_observer, event
                            )
                        except Exception:
                            self._disqualify_market_engine_shadow(
                                "external_rust_observer"
                            )
                elif (
                    mode == "rust"
                    and getattr(event, "message_type", None) == "order_candidate"
                ):
                    if not await wait_private_ready() or stopping():
                        return

                    async def dispatch_candidate() -> None:
                        if stopping() or (
                            private_execution_ready is not None
                            and not private_execution_ready.is_set()
                        ):
                            return
                        try:
                            execution_fence.assert_open()
                        except ExecutionFenceClosed:
                            return
                        if stopping() or (
                            private_execution_ready is not None
                            and not private_execution_ready.is_set()
                        ):
                            return
                        selected_handler = (
                            candidate_handler or self._market_engine_candidate_handler
                        )
                        if selected_handler is None:
                            raise MarketEngineClientFailure(
                                "MARKET_ENGINE_DISPATCH_UNAVAILABLE"
                            )
                        if not client.consume_candidate_claim(event):
                            return
                        await self._invoke_market_engine_callback(
                            selected_handler, event
                        )

                    if candidate_guard is None:
                        await dispatch_candidate()
                    else:
                        guarded = candidate_guard(dispatch_candidate)
                        if inspect.isawaitable(guarded):
                            guarded = await guarded
                        if guarded is not None:
                            raise RuntimeError(
                                "market engine candidate guard returned a value"
                            )
        except asyncio.CancelledError:
            raise
        except MarketEngineClientFailure as error:
            self._record_market_engine_audit_failure(error.code, client)
            execution_fence.poison(error.code)
            raise GateStreamFailure(error.code) from None
        except Exception as error:
            self._record_market_engine_audit_failure(
                "MARKET_ENGINE_EVENT_CONSUMER", client
            )
            execution_fence.poison("MARKET_ENGINE_EVENT_CONSUMER")
            raise GateStreamFailure(
                "MARKET_ENGINE_EVENT_CONSUMER",
                diagnostic_code=exception_diagnostic_code(error),
            ) from None

    async def _authoritative_resnapshot(self, request):
        provider = self._market_engine_resnapshot_provider
        transition = getattr(request, "transition", None)
        if transition is not None and provider is None:
            raise MarketEngineClientFailure(
                "MARKET_ENGINE_RESNAPSHOT_COORDINATION_UNAVAILABLE"
            )
        supplied = None
        if provider is not None:
            supplied = provider(request)
            if inspect.isawaitable(supplied):
                supplied = await supplied
        if supplied is not None:
            return supplied
        generation = getattr(request, "engine_generation", None)
        if not isinstance(generation, str) or not generation:
            raise MarketEngineClientFailure("MARKET_ENGINE_PROTOCOL")
        return self._market_engine_snapshot_builder.build(
            self._group_id, generation
        )

    @staticmethod
    def _market_engine_private_stages(
        stages: tuple[object, ...],
    ) -> tuple[MarketEnginePrivateLaneStage, ...]:
        if (
            not isinstance(stages, tuple)
            or not stages
            or any(
                not isinstance(item, MarketEnginePrivateLaneStage)
                for item in stages
            )
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PRIVATE_STAGE")
        typed = tuple(stages)
        if (
            len({item.run_id for item in typed}) != len(typed)
            or len({item.contract for item in typed}) != len(typed)
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PRIVATE_STAGE")
        return typed

    async def _audit_market_engine_private_stages(
        self, stages: tuple[object, ...]
    ) -> None:
        """Audit only after every lane committed its private-event stage."""

        for stage in self._market_engine_private_stages(stages):
            await stage.worker.audit_group_private_stage(stage)

    async def _finalize_market_engine_private_stages(
        self,
        event: GateStreamEvent,
        stages: tuple[object, ...],
        *,
        client: MarketEngineClient,
        generation: str,
    ) -> None:
        """Recover all committed lane facts through one authoritative snapshot."""

        typed = self._market_engine_private_stages(stages)
        if (
            not isinstance(event, GateStreamEvent)
            or event.kind != "private"
            or not isinstance(generation, str)
            or not generation
        ):
            raise MarketEngineClientFailure("MARKET_ENGINE_PRIVATE_STAGE")
        outcomes = self._repository.pending_market_engine_recovery_outcomes(
            self._group_id, None
        )
        if outcomes:
            request_message_id = str(uuid4())
            incremental = (
                self._repository.claim_singleton_market_engine_incremental_fill(
                    self._group_id,
                    generation,
                    request_message_id=request_message_id,
                )
            )
            if incremental is not None:
                try:
                    payload = json.loads(incremental.receipt_payload_json)
                except (TypeError, ValueError):
                    raise MarketEngineClientFailure(
                        "MARKET_ENGINE_PRIVATE_RECOVERY_RECEIPT"
                    ) from None
                accepted = await client.apply_fill_accepted(
                    payload,
                    request_message_id=request_message_id,
                )
                self._repository.mark_market_engine_incremental_fill_applied(
                    incremental.id,
                    request_message_id=accepted.request_message_id,
                    candidate_id=accepted.candidate_id,
                    intent_id=accepted.intent_id,
                    outcome_identity=accepted.outcome_identity,
                    post_position_version=accepted.post_position_version,
                    post_state_version=accepted.post_state_version,
                )
                for stage in typed:
                    stage.worker.invalidate_group_market_state()
                return
        if outcomes:
            floor = client.snapshot_floor
            event_material = json.dumps(
                {
                    "channel": event.channel,
                    "contract": event.contract,
                    "event": event.event,
                    "identifier": event.identifier,
                    "occurred_at": event.occurred_at.isoformat(),
                    "outcomes": [item.outcome_identity for item in outcomes],
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            event_identity = (
                "event:"
                + hashlib.sha256(event_material.encode("utf-8")).hexdigest()
            )
            self._repository.prepare_market_engine_recovery_batch(
                self._group_id,
                generation,
                event_identity,
                expected_config_version=floor[0],
                expected_state_version=floor[1],
            )
        pending = self._repository.pending_market_engine_recovery_batches(
            self._group_id,
            generation,
        )
        if pending:
            selected = pending[0]
            request = await client.request_private_event_recovery(
                request_id=selected.request_id,
                expected_config_version=selected.expected_config_version,
                expected_state_version=selected.expected_state_version,
            )
            snapshot = await self._authoritative_resnapshot(request)
            if (
                snapshot.strategy_group_id != self._group_id
                or snapshot.engine_generation != generation
                or any(
                    snapshot.config_version < item.expected_config_version
                    or snapshot.state_version < item.expected_state_version
                    for item in pending
                )
            ):
                raise MarketEngineClientFailure(
                    "MARKET_ENGINE_PRIVATE_RECOVERY_SNAPSHOT"
                )
            await client.install_snapshot(snapshot)
            position_versions = tuple(
                sorted(
                    (item.id, item.position_version)
                    for item in snapshot.positions
                )
            )
            for item in pending:
                self._repository.mark_market_engine_recovery_absorbed(
                    item.id,
                    engine_generation=generation,
                    snapshot_config_version=snapshot.config_version,
                    snapshot_state_version=snapshot.state_version,
                    snapshot_position_versions=position_versions,
                )
        elif outcomes:
            raise MarketEngineClientFailure("MARKET_ENGINE_PRIVATE_RECOVERY_LOST")
        for stage in typed:
            receipts = getattr(
                stage.worker, "_market_engine_cross_fill_receipts", None
            )
            if receipts:
                if not pending:
                    raise MarketEngineClientFailure(
                        "MARKET_ENGINE_PRIVATE_RECOVERY_LOST"
                    )
                receipts.clear()
            stage.worker.invalidate_group_market_state()

    def _build_market_engine_candidate_handler(
        self,
        *,
        lanes: tuple[_Lane, ...],
        client,
        generation: str,
        execution_fence: ExecutionFence,
        private_execution_ready: asyncio.Event,
    ) -> Callable[[object], object]:
        """Bind one current active contract to exactly one lane dispatcher."""

        if not isinstance(generation, str) or not generation:
            raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ROUTE")

        async def coordinate_aggregate_resnapshot(request) -> None:
            snapshot = await self._authoritative_resnapshot(request)
            await client.install_snapshot(snapshot)

        routes: dict[str, tuple[MarketEngineDispatcher, str]] = {}
        for lane in lanes:
            lifecycle_state = lane.lifecycle_state
            if lifecycle_state not in _MARKET_ENGINE_CANDIDATE_STATES:
                continue
            contract = lane.contract
            if (
                not isinstance(contract, str)
                or not contract
                or contract in routes
            ):
                raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ROUTE")
            dependencies = lane.worker.market_engine_dispatch_dependencies()
            if not isinstance(dependencies, tuple) or len(dependencies) != 5:
                raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ROUTE")
            (
                repository,
                coordinator,
                price_coordinator,
                holder_id,
                post_cancel_recovery,
            ) = dependencies
            dispatcher = MarketEngineDispatcher(
                strategy_group_id=self._group_id,
                engine_generation=generation,
                holder_id=holder_id,
                repository=repository,
                market_engine_client=client,
                ordinary_coordinator=coordinator,
                price_order_coordinator=price_coordinator,
                execution_fence=execution_fence,
                private_execution_ready=private_execution_ready.is_set,
                wall_clock_ms=lambda: int(
                    datetime.now(timezone.utc).timestamp() * 1000
                ),
                resnapshot_coordinator=coordinate_aggregate_resnapshot,
                post_cancel_recovery=post_cancel_recovery,
            )
            lane.worker.bind_market_engine_dispatcher(
                dispatcher,
                strategy_group_id=self._group_id,
                engine_generation=generation,
            )
            routes[contract] = dispatcher, lifecycle_state
        if not routes:
            raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ROUTE")

        async def handle(frame) -> None:
            header = getattr(frame, "header", None)
            candidate = getattr(frame, "order_candidate", None)
            contract = getattr(candidate, "contract", None)
            if (
                getattr(header, "strategy_group_id", None) != self._group_id
                or getattr(header, "engine_generation", None) != generation
                or not isinstance(contract, str)
                or contract not in routes
            ):
                raise MarketEngineClientFailure("MARKET_ENGINE_CANDIDATE_ROUTE")
            dispatcher, lifecycle_state = routes[contract]
            if lifecycle_state != "running" and (
                getattr(candidate, "purpose", None) != "base_refill_cancel"
                and (
                    getattr(candidate, "reduce_only", None) is not True
                    or getattr(candidate, "purpose", None)
                    not in _MARKET_ENGINE_REDUCE_ONLY_PURPOSES
                )
            ):
                candidate_id = getattr(candidate, "candidate_id", None)
                if not isinstance(candidate_id, str) or not candidate_id:
                    raise MarketEngineClientFailure(
                        "MARKET_ENGINE_CANDIDATE_ROUTE"
                    )
                await client.reject_candidate(candidate_id)
                return
            await dispatcher.handle(frame)

        return handle

    async def _run_group_with_market_engine(
        self,
        *,
        worker: LiveGroupWorker,
        client,
        mode: str,
        local_stop: asyncio.Event,
        execution_fence: ExecutionFence,
        private_execution_ready: asyncio.Event,
        stop_events: tuple[asyncio.Event, ...],
        candidate_handler: Callable[[object], object] | None = None,
    ) -> None:
        lifecycle_task = None
        if (
            mode == "shadow"
            and getattr(self, "_market_engine_shadow_lifecycle", None) is not None
        ):
            lifecycle_task = asyncio.create_task(
                self._supervise_shadow_lifecycle_resnapshots(
                    worker=worker,
                    client=client,
                    local_stop=local_stop,
                    stop_events=stop_events,
                )
            )
        group_task = asyncio.create_task(worker.run(local_stop))
        engine_task = asyncio.create_task(
            self._consume_market_engine(
                client=client,
                mode=mode,
                local_stop=local_stop,
                execution_fence=execution_fence,
                resnapshot_guard=worker.synchronize_market_engine,
                candidate_guard=worker.synchronize_market_engine,
                private_execution_ready=private_execution_ready,
                candidate_handler=candidate_handler,
                stop_events=stop_events,
            )
        )
        try:
            done, _pending = await asyncio.wait(
                (group_task, engine_task), return_when=asyncio.FIRST_COMPLETED
            )
            if engine_task in done:
                await engine_task
                if not local_stop.is_set():
                    execution_fence.poison("MARKET_ENGINE_EVENT_STREAM_STOPPED")
                    raise GateStreamFailure("MARKET_ENGINE_EVENT_STREAM_STOPPED")
            if group_task in done:
                try:
                    await group_task
                except ExecutionFenceClosed as error:
                    planned_restart = (
                        local_stop.is_set()
                        and execution_fence.reason
                        == "GROUP_CONFIG_RESTART_REQUIRED"
                        and str(error) == "GROUP_CONFIG_RESTART_REQUIRED"
                    )
                    if not planned_restart:
                        raise
        finally:
            local_stop.set()
            tasks = (
                group_task,
                engine_task,
                *((lifecycle_task,) if lifecycle_task is not None else ()),
            )
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if mode == "shadow":
                runtime = getattr(self, "_market_engine_shadow_runtime", None)
                if runtime is not None:
                    pending_cross = getattr(
                        self, "_market_engine_cross_shadow_identities", None
                    )
                    if pending_cross:
                        self._disqualify_market_engine_shadow(
                            "cross_symbol_completion_missing"
                        )
                        pending_cross.clear()
                    try:
                        runtime.finalize()
                    except Exception:
                        self._disqualify_market_engine_shadow("finalize")

    async def _run_shadow_lifecycle_resnapshots(
        self,
        *,
        worker: LiveGroupWorker,
        client,
        local_stop: asyncio.Event,
        stop_events: tuple[asyncio.Event, ...],
    ) -> None:
        lifecycle = getattr(self, "_market_engine_shadow_lifecycle", None)
        if lifecycle is None:
            return
        stops = (local_stop, *tuple(item for item in stop_events if item is not local_stop))
        while not any(item.is_set() for item in stops):
            ready_task = asyncio.create_task(lifecycle.wait())
            stop_tasks = tuple(asyncio.create_task(item.wait()) for item in stops)
            done, pending = await asyncio.wait(
                (ready_task, *stop_tasks),
                timeout=lifecycle.remaining_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if any(item.is_set() for item in stops):
                return
            if not done:
                lifecycle.expire()
                continue
            if not lifecycle.ready:
                continue
            failure_reason = lifecycle.failure_reason
            if failure_reason is not None:
                runtime = getattr(self, "_market_engine_shadow_runtime", None)
                python_identities, rust_identities = lifecycle.failure_identities
                try:
                    runtime.resolve_lifecycle_failure(
                        failure_reason,
                        python_identities=python_identities,
                        rust_identities=rust_identities,
                    )
                except Exception:
                    self._disqualify_market_engine_shadow(
                        "shadow_lifecycle_evidence"
                    )

            async def authoritative_resnapshot() -> None:
                generation = getattr(client, "engine_generation", None)
                if not isinstance(generation, str) or not generation:
                    raise ValueError("shadow engine generation is unavailable")
                snapshot = self._market_engine_snapshot_builder.build(
                    self._group_id, generation
                )
                if (
                    getattr(snapshot, "strategy_group_id", None) != self._group_id
                    or getattr(snapshot, "engine_generation", None) != generation
                ):
                    raise ValueError("shadow authoritative snapshot drifted")
                await client.install_snapshot(snapshot)
                self._install_market_engine_shadow_snapshot(snapshot)

            synchronized_ok = False
            try:
                synchronized = worker.synchronize_market_engine(
                    authoritative_resnapshot
                )
                if inspect.isawaitable(synchronized):
                    synchronized = await synchronized
                if synchronized is not None:
                    raise RuntimeError("shadow synchronization returned a value")
                synchronized_ok = True
            except asyncio.CancelledError:
                raise
            except Exception:
                self._disqualify_market_engine_shadow(
                    "shadow_authoritative_resnapshot"
                )
                retry_stops = tuple(
                    asyncio.create_task(item.wait()) for item in stops
                )
                _done, pending = await asyncio.wait(
                    retry_stops,
                    timeout=0.05,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            if synchronized_ok:
                lifecycle.acknowledge()

    async def _supervise_shadow_lifecycle_resnapshots(self, **kwargs) -> None:
        local_stop = kwargs["local_stop"]
        stop_events = kwargs["stop_events"]
        try:
            await self._run_shadow_lifecycle_resnapshots(**kwargs)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._disqualify_market_engine_shadow("shadow_lifecycle_task")
            stops = (
                local_stop,
                *tuple(item for item in stop_events if item is not local_stop),
            )
            waits = tuple(asyncio.create_task(item.wait()) for item in stops)
            try:
                await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for task in waits:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*waits, return_exceptions=True)

    def _records(self) -> tuple[StrategyGroup, ApiConnection, tuple[StrategyGroupSymbol, ...]]:
        with self._database.session() as session:
            group = session.get(StrategyGroup, self._group_id)
            connection = (
                None
                if group is None
                else session.get(ApiConnection, group.api_connection_id)
            )
            symbols = (
                []
                if group is None
                else list(
                    session.scalars(
                        select(StrategyGroupSymbol)
                        .where(StrategyGroupSymbol.group_id == group.id)
                        .order_by(StrategyGroupSymbol.id)
                    ).all()
                )
            )
            if (
                group is None
                or connection is None
                or connection.environment != "live"
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity is None
                or not symbols
            ):
                raise LiveExecutionError("group_configuration_conflicts")
            for symbol in symbols:
                strategy = session.get(StrategyConfig, symbol.strategy_id)
                if (
                    strategy is None
                    or strategy.api_connection_id != group.api_connection_id
                    or strategy.symbol != symbol.contract
                    or strategy.settle != "usdt"
                ):
                    raise LiveExecutionError("group_configuration_conflicts")
            for item in (group, connection, *symbols):
                session.expunge(item)
        allowed = set(self._settings.live_allowed_contracts.split(","))
        if any(
            item.lifecycle_state in _ACTIVE_SYMBOL_STATES
            and item.contract not in allowed
            for item in symbols
        ):
            raise LiveExecutionError("group_contract_outside_live_authority")
        return group, connection, tuple(symbols)

    async def _account(
        self, connection: ApiConnection, contracts: tuple[str, ...]
    ) -> tuple[str, str, str]:
        try:
            api_key = self._box.decrypt(connection.api_key_encrypted)
            api_secret = self._box.decrypt(connection.api_secret_encrypted)
        except Exception:
            raise LiveExecutionError("group_credential_decrypt_failed") from None
        client = GateReadOnlyClient(
            api_key,
            api_secret,
            "live",
            timeout_seconds=self._settings.gate_timeout_seconds,
        )
        try:
            account = await client.get_account("usdt")
        finally:
            await client.aclose()
        raw_user_id = account.get("user") if isinstance(account, dict) else None
        if type(raw_user_id) is int:
            user_id = str(raw_user_id)
        elif isinstance(raw_user_id, str):
            user_id = raw_user_id.lstrip("0")
        else:
            user_id = ""
        try:
            persisted_contracts = set(
                parse_allowed_contracts(connection.allowed_contracts_json)
            )
        except Exception:
            raise LiveExecutionError("group_account_identity_conflicts") from None
        if (
            _USER_ID_RE.fullmatch(user_id) is None
            or gate_account_identity_hash(self._box, user_id)
            != connection.account_identity
            or account.get("margin_mode") != 0
            or account.get("enable_credit") is not False
            or account.get("position_mode") != "dual"
            or any(item not in persisted_contracts for item in contracts)
        ):
            raise LiveExecutionError("group_account_identity_conflicts")
        return user_id, api_key, api_secret

    def _signature(self) -> tuple[tuple[object, ...], ...]:
        group, _connection, symbols = self._records()
        return strategy_group_state_signature(group, symbols)

    def _set_symbol_state(self, symbol_id: int, state: str) -> None:
        with self._database.immediate_session() as session:
            symbol = session.get(StrategyGroupSymbol, symbol_id)
            group = session.get(StrategyGroup, self._group_id)
            if symbol is None or symbol.group_id != self._group_id or group is None:
                raise LiveExecutionError("group_symbol_state_missing")
            strategy = session.get(StrategyConfig, symbol.strategy_id)
            if strategy is None:
                raise LiveExecutionError("group_strategy_state_missing")
            symbol.lifecycle_state = state
            symbol.version += 1
            if state == "running":
                strategy.status = "running"
            elif state == "stopped":
                strategy.status = "validated"
            session.flush()
            has_active_symbol = session.scalar(
                select(StrategyGroupSymbol.id)
                .where(
                    StrategyGroupSymbol.group_id == group.id,
                    StrategyGroupSymbol.lifecycle_state.in_(
                        tuple(_ACTIVE_SYMBOL_STATES)
                    ),
                )
                .limit(1)
            )
            group.status = "running" if has_active_symbol is not None else "validated"
            group.version += 1

    def _trigger_candidate_state(
        self, run_id: int, quote_sequence: int
    ) -> TriggerCandidateState:
        with self._database.session() as session:
            group = session.get(StrategyGroup, self._group_id)
            run = session.get(StrategyRun, run_id)
            if group is None or run is None:
                raise StaleTriggerCandidate("trigger candidate state is unavailable")
            return TriggerCandidateState(
                quote_sequence=quote_sequence,
                config_version=group.config_version,
                position_version=run.version,
                identity=f"group:{group.id}:run:{run.id}",
            )

    async def _build_lanes(
        self,
        symbols: tuple[StrategyGroupSymbol, ...],
        hub: LiveMarketHub,
        execution_fence: ExecutionFence | None = None,
    ) -> tuple[_Lane, ...]:
        fence = execution_fence or ExecutionFence()
        coordinator = GroupCrossSymbolCoordinator(
            database=self._database,
            repository=self._aggregation,
            market_hub=hub,
            strategy_group_id=self._group_id,
        )
        price_index = CrossSymbolPriceIndex()
        frame_cache = GroupMarketFrameCache(
            coordinator,
            price_index=price_index,
            refresh_interval=timedelta(milliseconds=100),
        )
        rows: list[_Lane] = []
        active_symbols = tuple(
            symbol
            for symbol in symbols
            if symbol.lifecycle_state in _ACTIVE_SYMBOL_STATES
        )
        with self._database.session() as session:
            protected_strategy_ids = frozenset(
                session.scalars(
                    select(StrategyRun.strategy_id).where(
                        StrategyRun.strategy_id.in_(
                            tuple(item.strategy_id for item in active_symbols)
                        ),
                        StrategyRun.status.in_(
                            ("starting", "running", "paused", "reconciling", "error")
                        ),
                    )
                ).all()
            )
        prepare_order = sorted(
            active_symbols,
            key=lambda item: (
                item.strategy_id not in protected_strategy_ids,
                item.id,
            ),
        )
        for symbol in prepare_order:
            lane = self._lane_factory(
                settings=self._settings,
                database=self._database,
                authority=self._authority,
                # Preserve the legacy single-strategy holder identity so an
                # already-running protected run can transfer to group mode
                # without mutating or bypassing its execution lease.
                holder_id=f"live-strategy-{symbol.strategy_id}",
                strategy_id=symbol.strategy_id,
                runtime_mode="group_websocket",
                execution_guard=fence.assert_open,
            )
            run = await lane.prepare_group_lane(
                managed_position_contracts=frozenset(
                    item.run.contract for item in rows
                )
            )
            if symbol.lifecycle_state == "close_requested":
                await lane.close_group_lane(run)
                self._set_symbol_state(symbol.id, "stopped")
                await lane.aclose()
                continue
            cross = CrossSymbolExecutor(
                database=self._database,
                repository=self._aggregation,
                market_hub=hub,
                owner_symbol_id=symbol.id,
                owner_contract=symbol.contract,
                dispatcher=lane.group_cross_symbol_dispatcher(),
                decision_observer=(
                    self._observe_cross_symbol_shadow_decision
                    if self._market_engine_shadow_runtime is not None
                    else None
                ),
                decision_completed_observer=(
                    self._complete_cross_symbol_shadow_decision
                    if self._market_engine_shadow_runtime is not None
                    else None
                ),
            )

            exit_state = {"settled": False}

            async def decide(
                quote,
                *,
                current=symbol,
                worker=lane,
                active_run=run,
                settlement=exit_state,
            ):
                candidate_state = self._trigger_candidate_state(
                    active_run.id, hub.latest_sequence
                )
                candidate = TriggerCandidate(
                    kind="safety_review",
                    contract=quote.contract,
                    quote_sequence=quote.sequence,
                    received_at=quote.received_at,
                    config_version=candidate_state.config_version,
                    position_version=candidate_state.position_version,
                    identity=candidate_state.identity,
                )

                def candidate_guard(contract=current.contract):
                    fence.assert_open()
                    hub.assert_fresh((contract,))
                    validate_candidate(
                        candidate,
                        self._trigger_candidate_state(
                            active_run.id, hub.latest_sequence
                        ),
                        datetime.now(timezone.utc),
                    )
                    fence.assert_open()

                frame = frame_cache.for_quote(quote)
                try:
                    await worker.step_group_quote(
                        active_run,
                        quote,
                        blocked_source_batch_ids=(
                            frame.blocked_before | frame.blocked_after
                        ),
                        blocked_cycle_sides=coordinator.locked_cycle_sides(
                            active_run.id
                        ),
                        allow_new_positions=(
                            current.lifecycle_state
                            not in {"exit_only_requested", "exit_only"}
                        ),
                        allow_replenishment=current.replenishment_enabled,
                        freshness_guard=candidate_guard,
                        decision_observer=(
                            self._observe_python_shadow_decision
                            if self._market_engine_shadow_runtime is not None
                            else None
                        ),
                        decision_completed_observer=(
                            self._complete_python_shadow_decision
                            if self._market_engine_shadow_runtime is not None
                            else None
                        ),
                    )
                except StaleTriggerCandidate:
                    worker.invalidate_group_market_state()
                    return ()
                if (
                    current.lifecycle_state
                    in {"exit_only_requested", "exit_only"}
                    and not settlement["settled"]
                    and worker.group_lane_is_locally_flat(active_run.id)
                ):
                    settlement["settled"] = True
                    await worker.close_group_lane(active_run)
                    self._set_symbol_state(current.id, "stopped")
                return ()

            async def private(event, *, worker=lane, active_run=run):
                if self._settings.market_engine_mode == "rust":
                    return await worker.stage_group_private_event(
                        active_run, event
                    )
                await worker.apply_group_private_event(active_run, event)
                frame_cache.invalidate()

            async def cross_change(quote, *, current=symbol, executor=cross):
                fence.assert_open()
                frame_cache.for_quote(quote)
                for aggregate in price_index.affected(quote.contract):
                    fence.assert_open()
                    if aggregate.owner_symbol_id == current.id:
                        outcome = await executor.on_market_change(
                            aggregate.id,
                            aggregate.source_run_id,
                            group_snapshot=aggregate,
                            quote_sequence=quote.sequence,
                            decision_receive_sequence=quote.bbo_sequence,
                            observed_at=quote.received_at,
                        )
                        if outcome != "tracking":
                            frame_cache.invalidate()

            executor = LiveSymbolExecutor(
                contract=symbol.contract,
                decide=decide,
                submit_market=lambda _signal: None,
                apply_private=private,
                cross_market_change=cross_change,
                close_all=lambda worker=lane, active_run=run: worker.close_group_lane(
                    active_run
                ),
                is_settled=lambda settlement=exit_state: settlement["settled"],
                should_review=lane.group_quote_requires_review,
                safety_review_seconds=0.1,
            )
            await executor.start()
            lifecycle = symbol.lifecycle_state
            if lifecycle == "start_requested":
                self._set_symbol_state(symbol.id, "running")
                lifecycle = "running"
            elif lifecycle == "exit_only_requested":
                await executor.request_exit_only()
                self._set_symbol_state(symbol.id, "exit_only")
                lifecycle = "exit_only"
            elif lifecycle == "exit_only":
                await executor.request_exit_only()
            rows.append(
                _Lane(
                    symbol_id=symbol.id,
                    contract=symbol.contract,
                    lifecycle_state=lifecycle,
                    worker=lane,
                    run=run,
                    executor=executor,
                    cross_executor=cross,
                )
            )
        return tuple(rows)

    async def _close_lanes(self, lanes: tuple[_Lane, ...]) -> None:
        flush_error: Exception | None = None
        for item in lanes:
            flush = getattr(item.cross_executor, "flush_metrics", None)
            if callable(flush):
                try:
                    flush()
                except Exception as error:
                    if flush_error is None:
                        flush_error = error
        await asyncio.gather(
            *(item.worker.aclose() for item in lanes), return_exceptions=True
        )
        if flush_error is not None:
            raise flush_error

    @staticmethod
    def _classify_market_engine_change(
        previous: tuple[tuple[object, ...], ...],
        current: tuple[tuple[object, ...], ...],
    ) -> str:
        """Classify the deliberately narrow same-generation config delta."""

        if not previous or not current or len(previous) != len(current):
            return "restart"
        old_group, new_group = previous[0], current[0]
        if (
            len(old_group) != 4
            or len(new_group) != 4
            or old_group[:2] != new_group[:2]
            or previous[1:] != current[1:]
        ):
            return "restart"
        old_config, old_state = old_group[2:]
        new_config, new_state = new_group[2:]
        if any(
            type(item) is not int
            for item in (old_config, old_state, new_config, new_state)
        ):
            return "restart"
        if new_config <= old_config or new_state <= old_state:
            return "restart"
        return "replace_config"

    async def _reload_market_engine_config(
        self,
        *,
        worker: LiveGroupWorker,
        client,
        generation: str,
    ) -> None:
        async def reload() -> None:
            snapshot = self._market_engine_snapshot_builder.build(
                self._group_id, generation
            )
            request = await client.replace_config(snapshot)
            if request is not None:
                authoritative = await self._authoritative_resnapshot(request)
                await client.install_snapshot(authoritative)

        await worker.synchronize_market_engine(reload)

    async def _handle_market_engine_signature_change(
        self,
        previous: tuple[tuple[object, ...], ...],
        current: tuple[tuple[object, ...], ...],
        *,
        worker: LiveGroupWorker,
        client,
        generation: str,
    ) -> bool:
        if self._classify_market_engine_change(previous, current) != "replace_config":
            return False
        await self._reload_market_engine_config(
            worker=worker,
            client=client,
            generation=generation,
        )
        return True

    async def _watch_control(
        self,
        initial: tuple[tuple[object, ...], ...],
        local_stop: asyncio.Event,
        global_stop: asyncio.Event,
        lease_lost: asyncio.Event,
        *,
        execution_fence: ExecutionFence,
        on_signature_change: Callable[[object, object], object] | None = None,
        poll_interval_seconds: float = 1.0,
    ) -> None:
        while not local_stop.is_set():
            if global_stop.is_set() or lease_lost.is_set():
                execution_fence.poison(
                    "GROUP_GLOBAL_STOP" if global_stop.is_set() else "GROUP_LEASE_LOST"
                )
                local_stop.set()
                return
            try:
                current = self._signature()
            except Exception:
                current = ()
            if current != initial:
                handled = False
                if on_signature_change is not None:
                    try:
                        handled = on_signature_change(initial, current)
                        if inspect.isawaitable(handled):
                            change_task = asyncio.ensure_future(handled)
                            stop_tasks = (
                                asyncio.create_task(local_stop.wait()),
                                asyncio.create_task(global_stop.wait()),
                                asyncio.create_task(lease_lost.wait()),
                            )
                            _done, pending = await asyncio.wait(
                                (change_task, *stop_tasks),
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if global_stop.is_set() or lease_lost.is_set():
                                execution_fence.poison(
                                    "GROUP_GLOBAL_STOP"
                                    if global_stop.is_set()
                                    else "GROUP_LEASE_LOST"
                                )
                                local_stop.set()
                                if not change_task.done():
                                    change_task.cancel()
                                for task in stop_tasks:
                                    if not task.done():
                                        task.cancel()
                                await asyncio.gather(
                                    change_task,
                                    *stop_tasks,
                                    return_exceptions=True,
                                )
                                return
                            if local_stop.is_set() and not change_task.done():
                                change_task.cancel()
                                for task in stop_tasks:
                                    if not task.done():
                                        task.cancel()
                                await asyncio.gather(
                                    change_task,
                                    *stop_tasks,
                                    return_exceptions=True,
                                )
                                return
                            for task in pending:
                                task.cancel()
                            await asyncio.gather(*pending, return_exceptions=True)
                            handled = await change_task
                    except Exception:
                        execution_fence.poison("GROUP_CONFIG_RELOAD_FAILED")
                        local_stop.set()
                        return
                if handled is True:
                    initial = current
                    continue
                execution_fence.poison("GROUP_CONFIG_RESTART_REQUIRED")
                local_stop.set()
                return
            waits = (
                asyncio.create_task(global_stop.wait()),
                asyncio.create_task(lease_lost.wait()),
            )
            _done, pending = await asyncio.wait(
                waits,
                timeout=poll_interval_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if global_stop.is_set() or lease_lost.is_set():
                execution_fence.poison(
                    "GROUP_GLOBAL_STOP" if global_stop.is_set() else "GROUP_LEASE_LOST"
                )
                local_stop.set()
                return

    async def _observe(
        self,
        *,
        contracts: tuple[str, ...],
        account: tuple[str, str, str],
        hub: LiveMarketHub,
        on_event,
        local_stop: asyncio.Event,
        ready: asyncio.Event | None = None,
        acknowledged: asyncio.Event | None = None,
        stream_ready_callback: Callable[[], None] | None = None,
        include_public_channels: bool = True,
        execution_fence: ExecutionFence | None = None,
    ) -> None:
        user_id, api_key, api_secret = account
        client = self._stream_factory()
        store = MarketSnapshotStore(frozenset(contracts))

        def on_ready() -> None:
            self._runtime.transition(
                self._holder,
                "observing",
                active_runs=len(contracts),
                active_contracts=len(contracts),
                rest_failures=0,
            )
            if ready is not None:
                ready.set()
            if acknowledged is not None:
                acknowledged.set()
            if stream_ready_callback is not None:
                stream_ready_callback()

        def on_message(_at) -> None:
            # Runtime health is about local receipt freshness. Gate channel
            # clocks can be slightly ahead of this host and messages can be
            # interleaved across channels, so exchange timestamps are not a
            # valid persistence clock for the singleton runtime row.
            self._runtime.heartbeat(
                self._holder,
                last_ws_message_at=datetime.now(timezone.utc),
            )

        try:
            await client.observe(
                user_id=user_id,
                api_key=api_key,
                api_secret=api_secret,
                contracts=contracts,
                store=store,
                on_ready=on_ready,
                on_message=on_message,
                on_event=on_event,
                endpoint=LIVE_WS_URL,
                include_public_channels=include_public_channels,
                stop=local_stop,
            )
        finally:
            if ready is not None:
                ready.clear()
            if execution_fence is not None:
                execution_fence.poison("PRIVATE_STREAM_STOPPED")

    async def _renew(self, stop: asyncio.Event, lost: asyncio.Event) -> None:
        while not stop.is_set() and not lost.is_set():
            try:
                await asyncio.wait_for(
                    stop.wait(),
                    timeout=self._settings.execution_worker_renew_interval_seconds,
                )
            except asyncio.TimeoutError:
                pass
            if stop.is_set():
                return
            try:
                renewed = self._repository.renew_lease(
                    _GLOBAL_LEASE,
                    self._holder,
                    self._settings.execution_worker_lease_ttl_seconds,
                )
                if renewed:
                    self._runtime.heartbeat(self._holder)
            except Exception:
                renewed = False
            if not renewed:
                lost.set()
                return

    async def _renew_lane_leases(
        self,
        lanes: tuple[_Lane, ...],
        local_stop: asyncio.Event,
        failed: asyncio.Event,
        *,
        execution_fence: ExecutionFence,
    ) -> None:
        while not local_stop.is_set() and not failed.is_set():
            try:
                await asyncio.wait_for(
                    local_stop.wait(),
                    timeout=(
                        self._settings.execution_worker_renew_interval_seconds
                    ),
                )
            except asyncio.TimeoutError:
                pass
            if local_stop.is_set():
                return
            try:
                for lane in lanes:
                    lane.worker.renew_group_lane(lane.run)
            except Exception:
                execution_fence.poison("GROUP_LANE_LEASE_LOST")
                failed.set()
                local_stop.set()
                return

    async def run(self, stop: asyncio.Event) -> None:
        if not isinstance(stop, asyncio.Event):
            raise ValueError("live group stop event is invalid")
        self._market_engine_tracker_checkpoint = None
        if not self._repository.acquire_lease(
            _GLOBAL_LEASE,
            self._holder,
            self._settings.execution_worker_lease_ttl_seconds,
        ):
            raise LiveExecutionError("global_worker_lease_unavailable")
        try:
            self._runtime.claim_holder_for_lease(
                self._holder,
                lease_name=_GLOBAL_LEASE,
                allow_error_takeover=True,
            )
        except Exception:
            self._repository.release_lease(_GLOBAL_LEASE, self._holder)
            raise
        lost = asyncio.Event()
        renewal = asyncio.create_task(self._renew(stop, lost))
        attempt = 0
        failed = False
        incident_active = False
        incident_notified = False
        incident_started_at: float | None = None
        incident_error_code = "STREAM_DISCONNECTED"
        incident_diagnostic_code: str | None = None
        incident_alert_task: asyncio.Task[None] | None = None
        stable_recovery_task: asyncio.Task[None] | None = None
        tracking_reset_complete = False

        def emit_incident_failure() -> None:
            nonlocal incident_notified
            if not incident_active or incident_notified:
                return
            try:
                self._notifications.emit_failure(
                    incident_error_code, incident_diagnostic_code
                )
            except Exception:
                pass
            incident_notified = True

        async def emit_incident_failure_after_delay(delay: float) -> None:
            await asyncio.sleep(delay)
            if stable_recovery_task is not None and not stable_recovery_task.done():
                return
            emit_incident_failure()

        def schedule_incident_alert() -> None:
            nonlocal incident_alert_task
            if (
                not incident_active
                or incident_notified
                or incident_started_at is None
                or (
                    incident_alert_task is not None
                    and not incident_alert_task.done()
                )
            ):
                return
            remaining = max(
                0.0,
                _STREAM_INCIDENT_ALERT_SECONDS
                - (time.monotonic() - incident_started_at),
            )
            if remaining == 0:
                emit_incident_failure()
                return
            incident_alert_task = asyncio.create_task(
                emit_incident_failure_after_delay(remaining)
            )

        async def confirm_stable_recovery() -> None:
            nonlocal incident_active, incident_notified
            nonlocal incident_started_at, incident_alert_task
            await asyncio.sleep(_STREAM_STABLE_RECOVERY_SECONDS)
            if not incident_active:
                return
            alert_task = incident_alert_task
            incident_alert_task = None
            if alert_task is not None:
                alert_task.cancel()
                await asyncio.gather(alert_task, return_exceptions=True)
            if incident_notified:
                try:
                    self._notifications.emit_recovered()
                except Exception:
                    pass
            incident_active = False
            incident_notified = False
            incident_started_at = None

        def stream_became_ready() -> None:
            nonlocal stable_recovery_task
            if not incident_active:
                return
            if stable_recovery_task is not None:
                stable_recovery_task.cancel()
            stable_recovery_task = asyncio.create_task(confirm_stable_recovery())

        try:
            while not stop.is_set() and not lost.is_set():
                self._runtime.transition(self._holder, "reconciling")
                group, connection, all_symbols = self._records()
                active_symbols = tuple(
                    item
                    for item in all_symbols
                    if item.lifecycle_state in _ACTIVE_SYMBOL_STATES
                )
                if not active_symbols:
                    self._runtime.transition(
                        self._holder,
                        "paused",
                        active_runs=0,
                        active_contracts=0,
                    )
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    break
                contracts = tuple(sorted(item.contract for item in active_symbols))
                hub = LiveMarketHub(
                    set(contracts),
                    stale_after=timedelta(
                        seconds=self._settings.execution_worker_quote_stale_seconds
                    ),
                    private_queue_size=(
                        self._settings.execution_worker_private_queue_size
                    ),
                    bbo_decision_source=(
                        self._settings.market_engine_mode == "shadow"
                    ),
                )
                lanes: tuple[_Lane, ...] = ()
                local_stop = asyncio.Event()
                execution_fence = ExecutionFence()
                signature = self._signature()
                market_engine_control: dict[str, object | None] = {
                    "worker": None,
                    "client": None,
                    "generation": None,
                }

                async def handle_signature_change(previous, current):
                    controlled_worker = market_engine_control["worker"]
                    controlled_client = market_engine_control["client"]
                    controlled_generation = market_engine_control["generation"]
                    if (
                        not isinstance(controlled_worker, LiveGroupWorker)
                        or controlled_client is None
                        or not isinstance(controlled_generation, str)
                    ):
                        return False
                    return await self._handle_market_engine_signature_change(
                        previous,
                        current,
                        worker=controlled_worker,
                        client=controlled_client,
                        generation=controlled_generation,
                    )

                watcher = asyncio.create_task(
                    self._watch_control(
                        signature,
                        local_stop,
                        stop,
                        lost,
                        execution_fence=execution_fence,
                        on_signature_change=handle_signature_change,
                    )
                )
                lane_renewal: asyncio.Task[None] | None = None
                lane_lease_failed = asyncio.Event()
                stream_ready = asyncio.Event()
                stream_acknowledged = asyncio.Event()
                market_engine_client = None
                try:
                    try:
                        account = await self._account(connection, contracts)
                    except GateApiError as error:
                        # Retry only transient read failures in this same run.
                        # INVALID_RESPONSE also uses HTTP 502 locally, but is a
                        # protocol failure and must retain the fatal path.
                        if (
                            error.status_code not in {408, 429, 500, 502, 503, 504}
                            or error.label == "INVALID_RESPONSE"
                        ):
                            raise
                        execution_fence.poison("ACCOUNT_REST_FAILED")
                        raise GateStreamFailure("ACCOUNT_REST_FAILED") from None
                    if stop.is_set() or lost.is_set() or local_stop.is_set():
                        continue
                    if self._settings.execution_runtime_mode == "group_shadow":
                        coordinator = GroupCrossSymbolCoordinator(
                            database=self._database,
                            repository=self._aggregation,
                            market_hub=hub,
                            strategy_group_id=self._group_id,
                        )

                        async def shadow_event(event):
                            if event.kind == "private":
                                return
                            quote = await hub.publish(event)
                            if quote is not None:
                                coordinator.refresh()

                        await self._observe(
                            contracts=contracts,
                            account=account,
                            hub=hub,
                            on_event=shadow_event,
                            local_stop=local_stop,
                            ready=stream_ready,
                            acknowledged=stream_acknowledged,
                            stream_ready_callback=stream_became_ready,
                        )
                    else:
                        lanes = await self._build_lanes(
                            active_symbols,
                            hub,
                            execution_fence,
                        )
                        if not lanes:
                            local_stop.set()
                            continue
                        # The cold-start reset belongs to this complete worker
                        # run, not to its internal stream reconnect attempts.
                        # Reconnects restore the latest compatible Rust audit.
                        if not tracking_reset_complete:
                            self._repository.reset_group_trailing_trackers(
                                self._group_id
                            )
                            tracking_reset_complete = True
                        lane_renewal = asyncio.create_task(
                            self._renew_lane_leases(
                                lanes,
                                local_stop,
                                lane_lease_failed,
                                execution_fence=execution_fence,
                            )
                        )

                        async def observe(handler, observed_stop):
                            await self._observe(
                                contracts=contracts,
                                account=account,
                                hub=hub,
                                on_event=handler,
                                local_stop=observed_stop,
                                ready=stream_ready,
                                acknowledged=stream_acknowledged,
                                stream_ready_callback=stream_became_ready,
                                include_public_channels=(
                                    self._settings.market_engine_mode != "rust"
                                ),
                                execution_fence=(
                                    execution_fence
                                    if self._settings.market_engine_mode == "rust"
                                    else None
                                ),
                            )

                        private_stage_audit = None
                        private_stage_finalize = None
                        if self._settings.market_engine_mode == "rust":
                            private_stage_audit = (
                                self._audit_market_engine_private_stages
                            )

                            async def finalize_private_stages(event, stages):
                                controlled_client = market_engine_control[
                                    "client"
                                ]
                                controlled_generation = market_engine_control[
                                    "generation"
                                ]
                                if (
                                    controlled_client is None
                                    or not isinstance(
                                        controlled_generation, str
                                    )
                                    or not controlled_generation
                                ):
                                    raise MarketEngineClientFailure(
                                        "MARKET_ENGINE_PRIVATE_STAGE"
                                    )
                                await self._finalize_market_engine_private_stages(
                                    event,
                                    stages,
                                    client=controlled_client,
                                    generation=controlled_generation,
                                )

                            private_stage_finalize = finalize_private_stages

                        worker = LiveGroupWorker(
                            group_id=group.id,
                            hub=hub,
                            executors=tuple(item.executor for item in lanes),
                            reconcile=lambda: None,
                            observe=observe,
                            execution_fence=execution_fence,
                            public_decisions_enabled=(
                                self._settings.market_engine_mode != "rust"
                            ),
                            bbo_decisions_only=(
                                self._settings.market_engine_mode == "shadow"
                            ),
                            private_stage_audit=private_stage_audit,
                            private_stage_finalize=private_stage_finalize,
                        )
                        market_engine_control["worker"] = worker
                        if self._settings.market_engine_mode == "python":
                            await worker.run(local_stop)
                        else:
                            generation = f"engine-{uuid4().hex}"
                            market_engine_control["generation"] = generation
                            market_engine_client = await self._connect_market_engine(
                                execution_fence=execution_fence,
                                generation=generation,
                                tracker_checkpoint=(
                                    self._market_engine_tracker_checkpoint
                                    if tracking_reset_complete
                                    else None
                                ),
                            )
                            market_engine_control["client"] = market_engine_client
                            candidate_handler = self._market_engine_candidate_handler
                            if (
                                self._settings.market_engine_mode == "rust"
                                and candidate_handler is None
                            ):
                                candidate_handler = (
                                    self._build_market_engine_candidate_handler(
                                        lanes=lanes,
                                        client=market_engine_client,
                                        generation=generation,
                                        execution_fence=execution_fence,
                                        private_execution_ready=stream_ready,
                                    )
                                )
                            await self._run_group_with_market_engine(
                                worker=worker,
                                client=market_engine_client,
                                mode=self._settings.market_engine_mode,
                                local_stop=local_stop,
                                execution_fence=execution_fence,
                                private_execution_ready=stream_ready,
                                candidate_handler=candidate_handler,
                                stop_events=(stop, lost, lane_lease_failed),
                            )
                        if lane_lease_failed.is_set():
                            raise LiveExecutionError("execution_lease_lost")
                    attempt = 0
                except GateStreamFailure as error:
                    if stop.is_set():
                        attempt = 0
                        continue
                    if stream_acknowledged.is_set():
                        attempt = 0
                    if stable_recovery_task is not None:
                        stable_recovery_task.cancel()
                    self._runtime.transition(
                        self._holder,
                        "paused",
                        active_runs=len(lanes),
                        active_contracts=len(contracts),
                        error_code=error.code,
                    )
                    if error.code in _DEBOUNCED_NETWORK_STREAM_FAILURES:
                        _LOGGER.warning(
                            "Live group connection interrupted; automatic recovery pending: %s",
                            error.code,
                        )
                        incident_error_code = error.code
                        incident_diagnostic_code = error.diagnostic_code
                        if not incident_active:
                            incident_active = True
                            incident_notified = False
                            incident_started_at = time.monotonic()
                        schedule_incident_alert()
                    else:
                        try:
                            self._notifications.emit_failure(
                                error.code, error.diagnostic_code
                            )
                        except Exception:
                            pass
                    attempt += 1
                finally:
                    local_stop.set()
                    if market_engine_client is not None:
                        await market_engine_client.aclose()
                    watcher.cancel()
                    if lane_renewal is not None:
                        lane_renewal.cancel()
                    cleanup_tasks = [watcher]
                    if lane_renewal is not None:
                        cleanup_tasks.append(lane_renewal)
                    if stable_recovery_task is not None:
                        stable_recovery_task.cancel()
                        cleanup_tasks.append(stable_recovery_task)
                        stable_recovery_task = None
                    await asyncio.gather(*cleanup_tasks, return_exceptions=True)
                    await self._close_lanes(lanes)
                if not stop.is_set() and not lost.is_set() and attempt:
                    try:
                        await asyncio.wait_for(
                            stop.wait(), timeout=reconnect_delay(attempt - 1)
                        )
                    except asyncio.TimeoutError:
                        pass
            if lost.is_set():
                raise LiveExecutionError("global_worker_lease_lost")
        except Exception:
            failed = True
            try:
                self._runtime.transition(
                    self._holder, "error", error_code="GROUP_RUNTIME_FAILED"
                )
            except Exception:
                pass
            raise
        finally:
            for incident_task in (incident_alert_task, stable_recovery_task):
                if incident_task is not None:
                    incident_task.cancel()
            await asyncio.gather(
                *(
                    task
                    for task in (incident_alert_task, stable_recovery_task)
                    if task is not None
                ),
                return_exceptions=True,
            )
            renewal.cancel()
            await asyncio.gather(renewal, return_exceptions=True)
            try:
                self._repository.release_lease(_GLOBAL_LEASE, self._holder)
            finally:
                if not failed:
                    self._runtime.release_holder(self._holder)


__all__ = ["LiveGroupExecutionWorker", "LiveGroupNotificationSink"]
