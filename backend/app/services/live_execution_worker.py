"""Single-owner live Gate strategy loop with durable recovery boundaries."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_EVEN, localcontext
from fractions import Fraction
import json
import hashlib
import inspect
import secrets
from typing import Callable

from sqlalchemy import and_, or_, select

from app.core.config import Settings
from app.core.database import Database
from app.core.security import SecretBox
from app.domain.execution.pricing import contracts_for_margin
from app.domain.execution.types import Side
from app.models import (
    ApiConnection,
    CrossAggregateGroup,
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
    ExecutionCycleRuntime,
    ExecutionRunRuntime,
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    ReplenishmentRuleModel,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    TakeProfitTierModel,
    VirtualBatch,
)
from app.services.dual_initial_open import DualInitialOpenCoordinator
from app.services.execution_actions import ExecutionActionExecutor
from app.services.execution_authority import ExecutionAuthority
from app.services.execution_engine import ExecutionEngine
from app.services.execution_engine import CreateOrdinaryAction, ExecutionDecision
from app.services.execution_projection import ExecutionProjectionLoader
from app.services.execution_repository import (
    FrozenSameSymbolAllocation,
    PRICE_PARENT_FAILED_UNTRIGGERED_ERROR,
    ExecutionRepository,
    StateConflict,
)
from app.services.gate_client import GateApiError, GateClockError, GateOutcomeUnknown
from app.services.gate_trading_client import (
    GateFillRecovery,
    GateOrdinaryOrderCoordinator,
    GatePriceOrderCoordinator,
    GatePreflightBlocked,
    GateTradingPreflight,
    GateLatestTrade,
    build_gate_trading_client,
)
from app.services.notifications import NotificationEvent, enqueue_notification
from app.services.order_reconciler import (
    CancelRequest,
    FillRecoveryRequest,
    OrderReconciler,
    OrdinaryCreateRequest,
    PriceCreateRequest,
)
from app.services.worker_runtime import WorkerRuntimeRepository
from app.services.position_audit import AuditedGateSide, PositionAuditService
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import LocalTriggerEngine
from app.services.cross_symbol_executor import ReconciledCrossSymbolDispatcher
from app.services.group_aggregation_repository import (
    FrozenCrossSymbolAllocation,
    GroupAggregationRepository,
)
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.market_engine_dispatcher import MarketEngineDispatcher
from app.services.market_engine_shadow import PythonDecisionBatch


_GLOBAL_LEASE = "execution-observer"
_PROTECTED = ("starting", "running", "paused", "reconciling", "error")


class LiveExecutionError(RuntimeError):
    @property
    def diagnostic_code(self) -> str | None:
        # Only fixed internal codes may cross the credential-safe error boundary.
        known = {
            "private_order_lifecycle_unknown", "private_order_lifecycle_conflicts",
            "private_order_identity_invalid", "private_order_identity_missing",
            "private_order_identity_conflict", "private_autoorder_conflict",
            "private_channel_unsupported", "private_fill_recovery_pause_required",
            "private_fill_recovery_manual_recovery", "market_engine_private_stage_reentered",
        }
        code = self.args[0] if len(self.args) == 1 else None
        return code.upper() if isinstance(code, str) and code in known else None


@dataclass(frozen=True, slots=True)
class MarketEnginePrivateLaneStage:
    worker: "LiveStrategyWorker"
    run_id: int
    contract: str
    position_events: tuple["_DeferredPositionEvent", ...] = ()
    notifications: tuple["_DeferredPositionNotification", ...] = ()


@dataclass(frozen=True, slots=True)
class _DeferredPositionEvent:
    run_id: int
    reason: str
    event_key: str


@dataclass(frozen=True, slots=True)
class _DeferredPositionNotification:
    managed_order_id: int
    event_code: str | None
    fill_quantity: Decimal | None
    fill_price: Decimal | None


class _GateQueryDeferred(RuntimeError):
    """Abort one write-capable iteration after an inconclusive Gate read."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _compact_decimal(value: Decimal) -> str:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("notification decimal is invalid")
    rendered = format(value, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered or "0"


def _bootstrap_action_prefix(strategy_id: int, nonce: str) -> str:
    """Return a fresh, bounded namespace for one startup attempt."""

    if (
        type(strategy_id) is not int
        or strategy_id < 1
        or not isinstance(nonce, str)
        or len(nonce) != 24
        or any(character not in "0123456789abcdef" for character in nonce)
    ):
        raise ValueError("bootstrap action identity is invalid")
    return f"live:{strategy_id}:bootstrap:{nonce}"


def _maximum_planned_order_contracts(
    base_quantity: Decimal,
    maximum_multiple: Decimal,
    base_share: Decimal,
) -> Decimal:
    """Bound the largest tail plus executable rolling-base close order."""

    if any(
        not isinstance(value, Decimal) or not value.is_finite() or value <= 0
        for value in (base_quantity, maximum_multiple, base_share)
    ):
        raise ValueError("planned order inputs must be positive finite Decimals")
    tail = base_quantity * maximum_multiple
    if tail != tail.to_integral_value():
        raise ValueError("planned tail quantity must be integral")
    base_part = (tail * base_share).to_integral_value(rounding=ROUND_CEILING)
    return tail + base_part


def _opening_contract_quantity(
    base_quantity: Decimal, opening_double_enabled: bool
) -> Decimal:
    if (
        not isinstance(base_quantity, Decimal)
        or not base_quantity.is_finite()
        or base_quantity <= 0
        or base_quantity != base_quantity.to_integral_value()
        or type(opening_double_enabled) is not bool
    ):
        raise ValueError("opening quantity inputs are invalid")
    return base_quantity * (2 if opening_double_enabled else 1)


def _initial_fill_recovery_request(contract: str) -> FillRecoveryRequest:
    return FillRecoveryRequest(
        "usdt",
        contract,
        max_lookback_seconds=2_592_000,
    )


def _positive_terminal_cap(order: ManagedOrder) -> bool:
    """Prove Gate's positive terminal cap before exact fills are recovered."""

    filled = order.filled_quantity
    terminal = order.terminal_fill_quantity
    requested = order.requested_quantity
    return (
        isinstance(filled, Decimal)
        and isinstance(terminal, Decimal)
        and isinstance(requested, Decimal)
        and Decimal("0") <= filled <= terminal <= requested
        and Decimal("0") < terminal
        and (
            (order.status == "filled" and terminal == requested)
            or (order.status == "canceled" and terminal < requested)
        )
    )


def _positive_terminal_fill(order: ManagedOrder) -> bool:
    """Prove exact recovered fills match Gate's positive terminal cap."""

    return (
        _positive_terminal_cap(order)
        and order.filled_quantity == order.terminal_fill_quantity
    )


def _positive_market_engine_fill(order: ManagedOrder) -> bool:
    """Prove a positive cumulative Rust IOC fill, terminal or still partial."""

    if _positive_terminal_fill(order):
        return True
    return (
        order.status == "partially_filled"
        and order.terminal_fill_quantity is None
        and isinstance(order.filled_quantity, Decimal)
        and isinstance(order.requested_quantity, Decimal)
        and Decimal("0") < order.filled_quantity < order.requested_quantity
    )


def _incremental_fill_average(
    fills: list[ExecutionFill],
    *,
    applied_quantity: Decimal,
    cumulative_quantity: Decimal,
) -> Decimal:
    """Derive the exact price of only the newly ledgered cumulative slice."""

    if not Decimal("0") <= applied_quantity < cumulative_quantity:
        raise LiveExecutionError("market_engine_fill_delta_conflicts")
    skipped = applied_quantity
    remaining = cumulative_quantity - applied_quantity
    value = Fraction(0)
    consumed = Decimal("0")
    for fill in fills:
        quantity = fill.quantity
        if skipped >= quantity:
            skipped -= quantity
            continue
        available = quantity - skipped
        skipped = Decimal("0")
        take = min(available, remaining)
        value += Fraction(take) * Fraction(fill.price)
        consumed += take
        remaining -= take
        if remaining == Decimal("0"):
            break
    if skipped != Decimal("0") or remaining != Decimal("0") or consumed <= 0:
        raise LiveExecutionError("market_engine_fill_delta_conflicts")
    exact = value / Fraction(consumed)
    with localcontext() as context:
        context.prec = 80
        return (Decimal(exact.numerator) / Decimal(exact.denominator)).quantize(
            Decimal("0.000000000000000001"), rounding=ROUND_HALF_EVEN
        )


def _runtime_error_code(value: object) -> str:
    rendered = "".join(
        character if character.isalnum() or character in "_.:-" else "_"
        for character in str(value).upper()
    )[:120]
    if not rendered or not rendered[0].isalpha():
        rendered = f"E_{rendered}"[:120]
    return rendered


class LiveExecutionNotificationSink:
    def __init__(self, database: Database) -> None:
        self._database = database

    def error(
        self,
        code: str,
        *,
        strategy_id: int,
        run_id: int | None,
    ) -> None:
        if type(strategy_id) is not int or strategy_id < 1:
            raise ValueError("notification strategy identity is invalid")
        if run_id is not None and (type(run_id) is not int or run_id < 1):
            raise ValueError("notification run identity is invalid")
        safe_code = "".join(
            character if character.isalnum() or character in "_.-" else "_"
            for character in str(code).lower()
        )[:100] or "unknown"
        with self._database.session() as session:
            strategy = session.get(StrategyConfig, strategy_id)
            if strategy is None:
                raise LiveExecutionError("notification_strategy_missing")
            if run_id is not None:
                run = session.get(StrategyRun, run_id)
                if run is None or run.strategy_id != strategy.id:
                    raise LiveExecutionError("notification_run_identity_mismatch")
                environment = run.environment
                symbol = run.contract
                incident_scope = f"run-{run.id}"
                run_context = f"运行编号：{run.id}"
            else:
                environment = "live"
                symbol = strategy.symbol
                incident_scope = "startup"
                run_context = "运行阶段：启动阶段"
            enqueue_notification(
                session,
                NotificationEvent(
                    category="transaction",
                    notification_type="execution_error",
                    environment=environment,
                    event_code=f"live_execution_{safe_code}",
                    headline="执行器已停写",
                    incident_scope=incident_scope,
                    summary=f"错误码：{safe_code}；Gate 实盘量化执行器已停写",
                    action=(
                        f"{run_context}；请检查网页运行状态、Gate 持仓和委托；"
                        "系统不会盲目重发未知订单"
                    ),
                    strategy_id=strategy.id,
                    strategy_name=strategy.name,
                    symbol=symbol,
                    evictable=False,
                ),
                now=_utc_now(),
            )
            session.commit()


class LiveStrategyWorker:
    def __init__(
        self,
        *,
        settings: Settings,
        database: Database,
        authority: ExecutionAuthority,
        holder_id: str | None = None,
        strategy_id: int | None = None,
        runtime_mode: str = "legacy_polling",
        sleep: Callable[[float], object] = asyncio.sleep,
        execution_guard: Callable[[], None] | None = None,
    ) -> None:
        if settings.execution_mode != "live" or not settings.execution_worker_enabled:
            raise ValueError("live execution worker is not enabled")
        self._settings = settings
        resolved_strategy_id = settings.live_strategy_id if strategy_id is None else strategy_id
        if type(resolved_strategy_id) is not int or resolved_strategy_id < 1:
            raise ValueError("live strategy identity is invalid")
        if runtime_mode not in {"legacy_polling", "group_websocket"}:
            raise ValueError("live strategy runtime mode is invalid")
        if execution_guard is not None and not callable(execution_guard):
            raise ValueError("live strategy execution guard is invalid")
        self._strategy_id = resolved_strategy_id
        self._database = database
        self._authority = authority
        self._holder = holder_id or f"live-strategy-{self._strategy_id}"
        self._sleep = sleep
        self._repository = ExecutionRepository(
            database, execution_authority=authority
        )
        self._runtime = WorkerRuntimeRepository(database)
        self._notifications = LiveExecutionNotificationSink(database)
        self._box = SecretBox(settings.app_master_key)
        self._client = build_gate_trading_client(
            self._repository,
            self._box,
            self._connection_id(),
            execution_authority=authority,
        )
        self._price = GatePriceOrderCoordinator(
            self._client,
            self._repository,
            execution_guard=execution_guard,
        )
        self._ordinary = GateOrdinaryOrderCoordinator(
            self._client,
            self._repository,
            execution_guard=execution_guard,
        )
        self._preflight = GateTradingPreflight(self._client, self._repository)
        self._fill_recovery = GateFillRecovery(self._client, self._repository)
        self._reconciler = OrderReconciler(
            repository=self._repository,
            ordinary=self._ordinary,
            price=self._price,
            preflight=self._preflight,
            fill_recovery=self._fill_recovery,
            execution_guard=execution_guard,
        )
        self._engine = ExecutionEngine(
            max_market_age=timedelta(seconds=300), runtime_mode=runtime_mode
        )
        self._runtime_mode = runtime_mode
        self._side_aware_bbo = (
            runtime_mode == "group_websocket"
            and settings.market_engine_mode == "shadow"
        )
        self._local_trigger = LocalTriggerEngine(
            side_aware_open_prices=self._side_aware_bbo
        )
        self._group_contract = None
        self._group_restore_next_quote = True
        self._group_local_trigger_states = {}
        self._projection = ExecutionProjectionLoader(database)
        self._audit = PositionAuditService(database)
        self._actions = ExecutionActionExecutor(
            database,
            self._repository,
            self._reconciler,
            execution_authority=authority,
            audit_event=self._record_position_event,
            completed_fill_recovery=self._recover_completed_order_fill,
        )
        self._market_engine_dispatcher: MarketEngineDispatcher | None = None
        self._market_engine_group_id: int | None = None
        self._market_engine_generation: str | None = None
        self._group_aggregation = GroupAggregationRepository(database)
        self._market_engine_cross_fill_receipts: list[tuple[int, object]] = []

    def _connection_id(self) -> int:
        with self._database.session() as session:
            strategy = session.get(StrategyConfig, self._strategy_id)
            if strategy is None:
                raise LiveExecutionError("strategy_not_found")
            return strategy.api_connection_id

    async def aclose(self) -> None:
        await self._client.aclose()

    def market_engine_dispatch_dependencies(self):
        """Expose one-shot ordinary and price-order authority to group Rust mode."""

        if self._runtime_mode != "group_websocket":
            raise LiveExecutionError("market_engine_lane_runtime_conflicts")
        return (
            self._repository,
            self._ordinary,
            self._price,
            self._holder,
            self.recover_market_engine_base_refill_cancel,
        )

    async def recover_market_engine_base_refill_cancel(
        self, managed_order_id: int
    ) -> None:
        """Apply any cancel-race fills and release one terminal GTC binding."""

        if type(managed_order_id) is not int or managed_order_id < 1:
            raise LiveExecutionError("market_engine_refill_cancel_identity_invalid")
        with self._database.session() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise LiveExecutionError("market_engine_refill_cancel_order_missing")
            if (
                order.purpose != "base_refill"
                or order.kind != "price_triggered"
                or order.reduce_only
                or order.status not in {"filled", "canceled"}
                or order.terminal_fill_quantity is None
            ):
                raise LiveExecutionError("market_engine_refill_cancel_unproven")
            run_id = order.run_id
        await self._process_completed_orders(run_id)
        self._repository.clear_terminal_base_refill_binding(managed_order_id)

    def bind_market_engine_dispatcher(
        self,
        dispatcher: MarketEngineDispatcher,
        *,
        strategy_group_id: int,
        engine_generation: str,
    ) -> None:
        if (
            self._runtime_mode != "group_websocket"
            or not isinstance(dispatcher, MarketEngineDispatcher)
            or type(strategy_group_id) is not int
            or strategy_group_id < 1
            or not isinstance(engine_generation, str)
            or not engine_generation
            or self._market_engine_dispatcher is not None
        ):
            raise LiveExecutionError("market_engine_dispatch_binding_conflicts")
        self._market_engine_dispatcher = dispatcher
        self._market_engine_group_id = strategy_group_id
        self._market_engine_generation = engine_generation

    async def run(self, stop: asyncio.Event) -> None:
        if not self._repository.acquire_lease(
            _GLOBAL_LEASE,
            self._holder,
            self._settings.execution_worker_lease_ttl_seconds,
        ):
            raise LiveExecutionError("global_worker_lease_unavailable")
        self._runtime.claim_holder(self._holder)
        phase = "starting"
        failed = False
        run = None
        gate_query_failures = 0
        lease_lost = asyncio.Event()
        renewal_task = asyncio.create_task(
            self._renew_global_lease_in_background(stop, lease_lost)
        )
        try:
            while not stop.is_set():
                if lease_lost.is_set():
                    raise LiveExecutionError("global_worker_lease_lost")
                strategy_status = self._strategy_status()
                if strategy_status in {"draft", "validated", "disabled", "error"}:
                    self._renew_global_lease()
                    if phase != "paused":
                        self._runtime.transition(self._holder, "paused")
                        phase = "paused"
                    self._runtime.heartbeat(self._holder)
                else:
                    if strategy_status not in {
                        "start_requested",
                        "running",
                        "close_requested",
                    }:
                        raise LiveExecutionError("strategy_control_state_invalid")
                    if run is None:
                        self._runtime.transition(self._holder, "reconciling")
                        phase = "reconciling"
                        run = await self._load_or_bootstrap_run()
                        startup_at = _utc_now()
                        await self._record_position_event(
                            run.id,
                            reason="startup_reconcile",
                            event_key=(
                                f"startup:run-{run.id}:"
                                f"{int(startup_at.timestamp() * 1_000_000)}"
                            ),
                        )
                        if strategy_status == "start_requested":
                            self._set_strategy_status("running")
                            strategy_status = "running"
                    self._renew_leases(run)
                    if strategy_status == "close_requested":
                        try:
                            await self._close_run(run)
                        except _GateQueryDeferred:
                            gate_query_failures = self._defer_gate_query(
                                phase, gate_query_failures
                            )
                        else:
                            gate_query_failures = self._clear_gate_query_defer(
                                phase, gate_query_failures
                            )
                            self._set_strategy_status("validated")
                            run = None
                            self._runtime.transition(self._holder, "paused")
                            phase = "paused"
                    else:
                        if phase != "observing":
                            self._runtime.transition(
                                self._holder,
                                "observing",
                                active_runs=1,
                                active_contracts=1,
                                rest_failures=0,
                                last_rest_success_at=_utc_now(),
                            )
                            phase = "observing"
                        try:
                            await self._step(run)
                        except _GateQueryDeferred:
                            gate_query_failures = self._defer_gate_query(
                                phase, gate_query_failures
                            )
                        else:
                            gate_query_failures = self._clear_gate_query_defer(
                                phase, gate_query_failures
                            )
                if lease_lost.is_set():
                    raise LiveExecutionError("global_worker_lease_lost")
                self._runtime.heartbeat(self._holder)
                await self._wait_for_poll(stop, lease_lost)
        except Exception as error:
            failed = True
            code = error.args[0] if error.args else type(error).__name__
            safe_code = _runtime_error_code(code)
            if run is not None:
                try:
                    error_at = _utc_now()
                    await self._record_position_event_before_error(
                        run.id,
                        event_key=(
                            f"error:run-{run.id}:"
                            f"{int(error_at.timestamp() * 1_000_000)}"
                        ),
                        safe_error_code=safe_code,
                    )
                except Exception:
                    pass
            try:
                self._runtime.transition(
                    self._holder, "error", error_code=safe_code
                )
            except Exception:
                pass
            try:
                self._notifications.error(
                    str(code),
                    strategy_id=self._strategy_id,
                    run_id=None if run is None else run.id,
                )
            except Exception:
                pass
            try:
                self._set_strategy_status("error")
            except Exception:
                pass
            raise
        finally:
            try:
                renewal_task.cancel()
                try:
                    await renewal_task
                except asyncio.CancelledError:
                    pass
            finally:
                try:
                    self._repository.release_lease(_GLOBAL_LEASE, self._holder)
                finally:
                    if not failed:
                        try:
                            self._runtime.release_holder(self._holder)
                        except Exception:
                            pass

    def _defer_gate_query(self, phase: str, failures: int) -> int:
        failures += 1
        if failures >= 3:
            raise LiveExecutionError("price_reconcile_gate_query_unconfirmed")
        self._runtime.transition(
            self._holder,
            phase,
            active_runs=1,
            active_contracts=1,
            rest_failures=failures,
            error_code="GATE_QUERY_UNCONFIRMED",
        )
        return failures

    def _clear_gate_query_defer(self, phase: str, failures: int) -> int:
        if failures:
            self._runtime.transition(
                self._holder,
                phase,
                active_runs=1,
                active_contracts=1,
                rest_failures=0,
                last_rest_success_at=_utc_now(),
                error_code=None,
            )
        return 0

    async def _renew_global_lease_in_background(
        self,
        stop: asyncio.Event,
        lease_lost: asyncio.Event,
    ) -> None:
        while not stop.is_set() and not lease_lost.is_set():
            try:
                await asyncio.wait_for(
                    stop.wait(),
                    timeout=(
                        self._settings.execution_worker_renew_interval_seconds
                    ),
                )
            except asyncio.TimeoutError:
                pass
            if stop.is_set() or lease_lost.is_set():
                return
            try:
                self._renew_global_lease()
            except Exception:
                lease_lost.set()
                return

    async def _wait_for_poll(
        self,
        stop: asyncio.Event,
        lease_lost: asyncio.Event,
    ) -> None:
        stop_task = asyncio.create_task(stop.wait())
        lease_task = asyncio.create_task(lease_lost.wait())
        _done, pending = await asyncio.wait(
            {stop_task, lease_task},
            timeout=self._settings.live_poll_interval_seconds,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    def _strategy_records(self):
        with self._database.session() as session:
            strategy = session.get(StrategyConfig, self._strategy_id)
            if strategy is None:
                raise LiveExecutionError("strategy_not_found")
            connection = session.get(ApiConnection, strategy.api_connection_id)
            rules = list(
                session.scalars(
                    select(ReplenishmentRuleModel)
                    .where(ReplenishmentRuleModel.strategy_id == strategy.id)
                    .order_by(ReplenishmentRuleModel.layer_no)
                ).all()
            )
            tiers = list(
                session.scalars(
                    select(TakeProfitTierModel)
                    .where(TakeProfitTierModel.strategy_id == strategy.id)
                    .order_by(TakeProfitTierModel.tier_no)
                ).all()
            )
            session.expunge(strategy)
            if connection is not None:
                session.expunge(connection)
            for item in (*rules, *tiers):
                session.expunge(item)
        if connection is None:
            raise LiveExecutionError("strategy_connection_missing")
        if (
            connection.environment != "live"
            or connection.purpose != "trading"
            or connection.status != "valid"
            or strategy.status
            not in {"validated", "start_requested", "running", "close_requested"}
            or strategy.settle != "usdt"
            or strategy.direction != "both"
            or strategy.first_order_share != Decimal("0.10")
            or strategy.cycle_mode not in {"single", "cycle"}
            or len(rules) != 30
            or len(tiers) != 4
            or any(item.quantity_multiple != Decimal("1") for item in rules)
        ):
            raise LiveExecutionError("strategy_configuration_conflicts")
        return strategy, connection, rules, tiers

    def _strategy_status(self) -> str:
        with self._database.session() as session:
            strategy = session.get(StrategyConfig, self._strategy_id)
            if strategy is None:
                raise LiveExecutionError("strategy_not_found")
            return strategy.status

    def _set_strategy_status(self, status: str) -> None:
        if status not in {"validated", "running", "error"}:
            raise ValueError("strategy status transition is invalid")
        with self._database.immediate_session() as session:
            strategy = session.get(StrategyConfig, self._strategy_id)
            if strategy is None:
                raise LiveExecutionError("strategy_not_found")
            strategy.status = status

    def _renew_global_lease(self) -> None:
        if not self._repository.renew_lease(
            _GLOBAL_LEASE,
            self._holder,
            self._settings.execution_worker_lease_ttl_seconds,
        ):
            raise LiveExecutionError("global_worker_lease_lost")

    @staticmethod
    def _snapshot(strategy, rules, tiers) -> dict[str, object]:
        return {
            "symbol": strategy.symbol,
            "settle": strategy.settle,
            "leverage": str(strategy.leverage),
            "base_margin_usdt": str(strategy.base_margin_usdt),
            "opening_double_enabled": strategy.opening_double_enabled,
            "cross_first_order_aggregate_enabled": (
                strategy.cross_first_order_aggregate_enabled
            ),
            "cycle_mode": strategy.cycle_mode,
            "first_order_share": str(strategy.first_order_share),
            "max_layers": strategy.max_layers,
            "replenishment_rules": [
                {
                    "layer_no": item.layer_no,
                    "quantity_multiple": str(item.quantity_multiple),
                    "price_gap_rate": str(item.price_gap_rate),
                    "callback_rate": str(item.callback_rate),
                }
                for item in rules[: strategy.max_layers]
            ],
            "take_profit_tiers": [
                {
                    "tier_no": item.tier_no,
                    "activation_profit_rate": str(item.activation_profit_rate),
                    "peak_drawdown_rate": str(item.peak_drawdown_rate),
                }
                for item in tiers
            ],
        }

    async def _load_or_bootstrap_run(
        self,
        *,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> StrategyRun:
        managed_position_contracts = (
            GateTradingPreflight._managed_position_contracts(
                managed_position_contracts
            )
        )
        strategy, connection, rules, tiers = self._strategy_records()
        if strategy.symbol in managed_position_contracts:
            raise ValueError("current strategy cannot be a managed prior position")
        self._authority.assert_strategy(
            environment="live",
            contract=strategy.symbol,
            leverage=strategy.leverage,
            base_margin_usdt=strategy.base_margin_usdt,
        )
        with self._database.session() as session:
            runs = list(
                session.scalars(
                    select(StrategyRun)
                    .where(
                        StrategyRun.strategy_id == strategy.id,
                        StrategyRun.status.in_(_PROTECTED),
                    )
                    .order_by(StrategyRun.id.desc())
                    .limit(2)
                ).all()
            )
            for item in runs:
                session.expunge(item)
        if len(runs) > 1:
            raise LiveExecutionError("multiple_protected_runs")
        if runs:
            run = runs[0]
            if run.status not in {"starting", "running"}:
                raise LiveExecutionError(f"run_not_resumable_{run.status}")
            if not self._repository.renew_execution_lease(
                connection.environment,
                connection.account_identity,
                "usdt",
                strategy.symbol,
                self._holder,
                60,
            ):
                raise LiveExecutionError("execution_lease_resume_failed")
            if run.status == "starting":
                return await self._bootstrap_initial_pair(
                    run, strategy, connection
                )
            return run

        if not self._repository.acquire_execution_lease(
            connection.environment,
            connection.account_identity,
            "usdt",
            strategy.symbol,
            self._holder,
            60,
        ):
            raise LiveExecutionError("execution_lease_unavailable")
        snapshot = await self._client.snapshot("usdt", strategy.symbol)
        GateTradingPreflight._assert_empty_supported_snapshot(
            snapshot,
            require_dual=False,
            managed_position_contracts=managed_position_contracts,
        )
        prefix = _bootstrap_action_prefix(strategy.id, secrets.token_hex(12))
        if snapshot.account.position_mode == "single":
            snapshot = await self._account_action(
                connection.id,
                strategy.symbol,
                "set_position_mode",
                {"position_mode": "dual"},
                f"{prefix}:mode",
            )
        try:
            GateTradingPreflight.validate_startup_snapshot(
                snapshot,
                target_leverage=strategy.leverage,
                managed_position_contracts=managed_position_contracts,
            )
        except GatePreflightBlocked:
            snapshot = await self._account_action(
                connection.id,
                strategy.symbol,
                "set_leverage",
                {
                    "leverage": "0",
                    "cross_leverage_limit": str(int(strategy.leverage)),
                },
                f"{prefix}:leverage",
                leverage=strategy.leverage,
                managed_position_contracts=managed_position_contracts,
            )
        preflight_payload = {"target_leverage": str(int(strategy.leverage))}
        if managed_position_contracts:
            preflight_payload["managed_position_contracts"] = ",".join(
                sorted(managed_position_contracts)
            )
        action = self._repository.prepare_account_action(
            connection.id,
            "usdt",
            strategy.symbol,
            "preflight",
            f"{prefix}:preflight",
            preflight_payload,
        )
        permit = self._repository.begin_account_action_dispatch(
            action.id,
            self._holder,
            expected_version=action.version,
        )
        proof = await self._preflight.inspect_startup(
            permit,
            target_leverage=strategy.leverage,
            managed_position_contracts=managed_position_contracts,
        )
        run = self._repository.create_run_after_preflight(
            strategy.id,
            connection.id,
            action.id,
            self._holder,
            self._snapshot(strategy, rules, tiers),
            proof=proof,
        )
        return await self._bootstrap_initial_pair(run, strategy, connection)

    async def _account_action(
        self,
        connection_id,
        contract,
        kind,
        payload,
        key,
        leverage=None,
        managed_position_contracts: frozenset[str] = frozenset(),
    ):
        if kind == "set_leverage":
            payload = GateTradingPreflight._leverage_action_payload(
                leverage, managed_position_contracts
            )
        action = self._repository.prepare_account_action(
            connection_id, "usdt", contract, kind, key, payload
        )
        permit = self._repository.begin_account_action_dispatch(
            action.id, self._holder, expected_version=action.version
        )
        if kind == "set_position_mode":
            return await self._preflight.ensure_dual_mode(permit)
        return await self._preflight.ensure_dual_cross_leverage(
            permit,
            target_leverage=leverage,
            managed_position_contracts=managed_position_contracts,
        )

    async def _bootstrap_initial_pair(self, run, strategy, connection):
        with self._database.session() as session:
            cycles = list(
                session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            )
        if not cycles:
            cycles = [
                self._repository.create_side_cycle(run.id, "long", 1),
                self._repository.create_side_cycle(run.id, "short", 1),
            ]
        if len(cycles) != 2 or {item.side for item in cycles} != {"long", "short"}:
            raise LiveExecutionError("initial_cycle_pair_conflicts")
        by_side = {item.side: item for item in cycles}
        self._repository.ensure_run_runtime(run.id)
        for cycle in cycles:
            self._repository.ensure_cycle_runtime(cycle.id)
        contract = await self._client.get_contract("usdt", strategy.symbol)
        latest = await self._client.get_latest_trade("usdt", strategy.symbol)
        if (
            contract.quanto_multiplier is None
            or contract.order_size_min is None
            or contract.order_price_round is None
            or contract.enable_decimal
        ):
            raise LiveExecutionError("contract_rules_incomplete")
        quantity = contracts_for_margin(
            strategy.base_margin_usdt,
            strategy.leverage,
            latest.price,
            contract.quanto_multiplier,
            Decimal("1"),
            contract.order_size_min,
            None,
        )
        quantity = _opening_contract_quantity(
            quantity, strategy.opening_double_enabled
        )
        maximum_margin = self._maximum_margin(strategy.id)
        maximum_order = _maximum_planned_order_contracts(
            quantity,
            max(item.quantity_multiple for item in self._strategy_records()[2]),
            Decimal("0.50"),
        )
        self._authority.assert_order(
            environment="live",
            contract=strategy.symbol,
            order_contracts=maximum_order,
            projected_margin_usdt=maximum_margin,
        )
        request = lambda side: OrdinaryCreateRequest(
            run_id=run.id,
            side_cycle_id=by_side[side].id,
            expected_run_version=run.version,
            operation=f"{side}_open",
            purpose="initial",
            client_tag=f"t-r{run.id}-{side[0]}-initial",
            requested_quantity=quantity,
            reduce_only=False,
            idempotency_key=f"run:{run.id}:{side}:initial",
            holder_id=self._holder,
            layer_no=0,
            market_order_slip_ratio=Decimal("0.01"),
        )
        coordinator = DualInitialOpenCoordinator(
            self._reconciler, self._positions
        )
        result = await coordinator.open(
            request("long"),
            request("short"),
            _initial_fill_recovery_request(strategy.symbol),
        )
        if result.status != "running":
            raise LiveExecutionError(result.code)
        with self._database.session() as session:
            initial_orders = list(
                session.scalars(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run.id,
                        ManagedOrder.purpose == "initial",
                    )
                ).all()
            )
        if len(initial_orders) != 2:
            raise LiveExecutionError("initial_order_pair_conflicts")
        for order in initial_orders:
            self._repository.apply_entry_order_completion(
                order.side_cycle_id, order.id
            )
            recorded = await self._record_position_event(
                run.id,
                reason="initial_fill",
                event_key=f"order:{order.id}:ledger:initial",
            )
            if recorded:
                self._notify_position_change(order.id)
        with self._database.session() as session:
            current_run = session.get(StrategyRun, run.id)
            current_cycles = {
                item.side: item
                for item in session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            }
        activated, _cycles = self._repository.activate_strategy_run(
            run.id,
            current_cycles["long"].id,
            current_cycles["short"].id,
            expected_run_version=current_run.version,
            expected_cycle_versions={
                side: current_cycles[side].version for side in ("long", "short")
            },
        )
        return activated

    def _maximum_margin(self, strategy_id: int) -> Decimal:
        strategy, _connection, rules, _tiers = self._strategy_records()
        if strategy.id != strategy_id:
            raise LiveExecutionError("strategy_identity_changed")
        initial = Decimal("2") if strategy.opening_double_enabled else Decimal("1")
        units = initial + sum(
            (item.quantity_multiple for item in rules[: strategy.max_layers]),
            Decimal("0"),
        )
        return strategy.base_margin_usdt * Decimal("2") * units

    async def _positions(self):
        strategy, _connection, _rules, _tiers = self._strategy_records()
        positions = await self._client.list_positions("usdt")
        result = {Side.LONG: Decimal("0"), Side.SHORT: Decimal("0")}
        for item in positions:
            if item.contract != strategy.symbol:
                continue
            if item.mode == "dual_long":
                result[Side.LONG] = abs(item.size)
            elif item.mode == "dual_short":
                result[Side.SHORT] = abs(item.size)
            elif item.size != 0:
                raise LiveExecutionError("unexpected_position_mode")
        return result

    async def _audited_gate_sides(
        self, run_id: int
    ) -> tuple[AuditedGateSide, AuditedGateSide]:
        with self._database.session() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise LiveExecutionError("audit_run_missing")
            contract = run.contract
        positions = await self._client.list_positions("usdt")
        selected = {
            item.mode: item
            for item in positions
            if item.contract == contract and item.mode in {"dual_long", "dual_short"}
        }
        if set(selected) != {"dual_long", "dual_short"}:
            raise LiveExecutionError("audit_position_pair_unproven")

        def side(mode: str, name: str) -> AuditedGateSide:
            item = selected[mode]
            return AuditedGateSide(
                side=name,
                size=abs(item.size),
                entry_price=item.entry_price,
                mark_price=item.mark_price,
                margin=item.margin,
                unrealized_pnl=item.unrealized_pnl,
                liquidation_price=item.liquidation_price,
                leverage=item.lever,
            )

        return side("dual_long", "long"), side("dual_short", "short")

    async def _record_position_event(
        self, run_id: int, reason: str, event_key: str
    ) -> bool:
        if self._audit.event_exists(run_id, reason=reason, event_key=event_key):
            return False
        deferred = getattr(self, "_private_stage_position_events", None)
        if deferred is not None:
            event = _DeferredPositionEvent(run_id, reason, event_key)
            if event in deferred:
                return False
            deferred.append(event)
            return True
        gate_sides = await self._audited_gate_sides(run_id)
        self._audit.record_event(
            run_id,
            reason=reason,
            event_key=event_key,
            gate_sides=gate_sides,
        )
        return True

    def _notify_position_change(
        self,
        managed_order_id: int,
        *,
        event_code: str | None = None,
        fill_quantity: Decimal | None = None,
        fill_price: Decimal | None = None,
    ) -> None:
        deferred = getattr(self, "_private_stage_notifications", None)
        if deferred is not None:
            deferred.append(
                _DeferredPositionNotification(
                    managed_order_id,
                    event_code,
                    fill_quantity,
                    fill_price,
                )
            )
            return
        with self._database.session() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise LiveExecutionError("position_notification_order_missing")
            run = session.get(StrategyRun, order.run_id)
            strategy = session.get(StrategyConfig, run.strategy_id) if run else None
            if run is None or strategy is None:
                raise LiveExecutionError("position_notification_identity_missing")
            purpose = {
                "initial": "首单",
                "replenishment": "补仓",
                "base_refill": "首仓回补",
                "take_profit": "聚合止盈",
                "cross_take_profit": "跨方向首仓聚合止盈",
                "emergency_close": "一键平仓",
            }.get(order.purpose)
            if purpose is None:
                return
            if order.purpose == "take_profit" and order.layer_no == 0:
                purpose = "首仓止盈"
            direction = "多仓" if order.side == "long" else "空仓"
            if (fill_quantity is None) != (fill_price is None):
                raise LiveExecutionError("position_notification_fill_is_incomplete")
            quantity = _compact_decimal(
                order.filled_quantity if fill_quantity is None else fill_quantity
            )
            average_fill_price = _compact_decimal(
                order.average_fill_price if fill_price is None else fill_price
            )
            enqueue_notification(
                session,
                NotificationEvent(
                    category="transaction",
                    notification_type="position_change",
                    environment=run.environment,
                    event_code=(
                        event_code
                        if event_code is not None
                        else f"position_change_order_{order.id}"
                    ),
                    headline=f"{direction}{purpose}",
                    summary=f"{purpose}成交：{quantity} 张，均价 {average_fill_price}",
                    action=(
                        f"运行编号 {run.id}；托管订单 {order.id}；"
                        "仓位账本已更新，可在仓位记录与逐层审计中核对"
                    ),
                    strategy_id=strategy.id,
                    strategy_name=strategy.name,
                    symbol=run.contract,
                    side=order.side,
                    evictable=False,
                ),
                now=_utc_now(),
            )
            session.commit()

    async def _record_position_event_before_error(
        self,
        run_id: int,
        *,
        event_key: str,
        safe_error_code: str,
    ) -> None:
        if self._audit.event_exists(
            run_id, reason="execution_error", event_key=event_key
        ):
            return
        try:
            gate_sides = await self._audited_gate_sides(run_id)
        except Exception:
            self._audit.record_event(
                run_id,
                reason="execution_error",
                event_key=event_key,
                gate_sides=None,
                safe_error_code=safe_error_code,
            )
            return
        self._audit.record_event(
            run_id,
            reason="execution_error",
            event_key=event_key,
            gate_sides=gate_sides,
        )

    def _renew_leases(self, run: StrategyRun) -> None:
        with self._database.session() as session:
            connection = session.get(ApiConnection, run.api_connection_id)
        if not self._repository.renew_lease(
            _GLOBAL_LEASE,
            self._holder,
            self._settings.execution_worker_lease_ttl_seconds,
        ):
            raise LiveExecutionError("global_worker_lease_lost")
        if not self._repository.renew_execution_lease(
            run.environment,
            connection.account_identity,
            "usdt",
            run.contract,
            self._holder,
            60,
        ):
            raise LiveExecutionError("execution_lease_lost")

    def renew_group_lane(self, run: StrategyRun) -> None:
        """Renew only this symbol lease; the group owner holds the global lease."""

        if self._runtime_mode != "group_websocket" or not isinstance(
            run, StrategyRun
        ):
            raise LiveExecutionError("group_runtime_mode_required")
        with self._database.session() as session:
            connection = session.get(ApiConnection, run.api_connection_id)
        if connection is None or connection.account_identity is None:
            raise LiveExecutionError("group_connection_identity_missing")
        if not self._repository.renew_execution_lease(
            run.environment,
            connection.account_identity,
            "usdt",
            run.contract,
            self._holder,
            60,
        ):
            raise LiveExecutionError("execution_lease_lost")

    def _disable_legacy_cross_for_group_run(self, run_id: int) -> None:
        with self._database.immediate_session() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise LiveExecutionError("group_run_missing")
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise LiveExecutionError("group_run_snapshot_invalid") from None
            if not isinstance(snapshot, dict):
                raise LiveExecutionError("group_run_snapshot_invalid")
            if snapshot.get("cross_first_order_aggregate_enabled") is not False:
                snapshot["cross_first_order_aggregate_enabled"] = False
                run.config_snapshot_json = json.dumps(
                    snapshot, sort_keys=True, separators=(",", ":")
                )
            runtime = session.scalar(
                select(ExecutionRunRuntime).where(
                    ExecutionRunRuntime.run_id == run.id
                )
            )
            if runtime is not None:
                runtime.cross_first_order_aggregate_status = "disabled"

    @staticmethod
    def _is_group_owned_base_refill(
        session, order: ManagedOrder, *, require_active_binding: bool = True
    ) -> bool:
        if (
            order.purpose != "base_refill"
            or order.kind != "price_triggered"
            or order.reduce_only
            or order.cross_aggregate_group_id is not None
            or order.cross_aggregate_leg is not None
        ):
            return False
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == order.side_cycle_id
            )
        )
        intents = list(
            session.scalars(
                select(ExecutionIntent)
                .where(
                    ExecutionIntent.managed_order_id == order.id,
                    ExecutionIntent.kind == "create_price_triggered",
                )
                .order_by(ExecutionIntent.id)
                .limit(2)
            )
        )
        if (
            runtime is None
            or (
                require_active_binding
                and runtime.rolling_base_refill_order_id != order.id
            )
            or len(intents) != 1
            or not intents[0].idempotency_key.startswith("market-engine:")
            or intents[0].gate_order_id != order.gate_price_order_id
        ):
            return False
        try:
            payload = json.loads(intents[0].payload_json)
        except (TypeError, ValueError):
            return False
        binding = (
            payload.get("market_engine_binding")
            if isinstance(payload, dict)
            else None
        )
        return (
            isinstance(binding, dict)
            and type(binding.get("strategy_group_id")) is int
            and binding["strategy_group_id"] > 0
            and isinstance(binding.get("engine_generation"), str)
            and bool(binding["engine_generation"])
        )

    def _assert_group_has_no_live_price_orders(self, run_id: int) -> None:
        with self._database.session() as session:
            active = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.status.in_(
                            (
                                "prepared",
                                "submitted",
                                "open",
                                "partially_filled",
                                "cancel_pending",
                                "unknown",
                            )
                        ),
                    )
                    .order_by(ManagedOrder.id)
                )
            )
            conflict = next(
                (
                    order.id
                    for order in active
                    if not self._is_group_owned_base_refill(session, order)
                ),
                None,
            )
        if conflict is not None:
            raise LiveExecutionError("legacy_price_order_present")

    def _assert_group_private_autoorder_identity(
        self, run_id: int, event: GateStreamEvent
    ) -> None:
        if event.channel != "futures.autoorders":
            return
        if not isinstance(event.identifier, str) or not event.identifier:
            raise LiveExecutionError("private_autoorder_identity_missing")
        with self._database.session() as session:
            orders = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.gate_price_order_id == event.identifier,
                    )
                    .limit(2)
                )
            )
            owned = (
                len(orders) == 1
                and self._is_group_owned_base_refill(
                    session, orders[0], require_active_binding=False
                )
            )
        if not owned:
            raise LiveExecutionError("private_autoorder_conflict")

    async def prepare_group_lane(
        self,
        *,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> StrategyRun:
        """Recover one compatibility run before the account WS starts writing."""

        if self._runtime_mode != "group_websocket":
            raise LiveExecutionError("group_runtime_mode_required")
        status = self._strategy_status()
        if status not in {"start_requested", "running", "close_requested"}:
            raise LiveExecutionError("group_symbol_not_requested")
        run = await self._load_or_bootstrap_run(
            managed_position_contracts=managed_position_contracts
        )
        self._disable_legacy_cross_for_group_run(run.id)
        self._assert_group_has_no_live_price_orders(run.id)
        await self._resume_prepared_orders(run.id)
        await self._reconcile_price_orders(run)
        await self._process_completed_orders(run.id)
        self._assert_group_has_no_live_price_orders(run.id)
        await self._assert_position_ledger_match(run.id)
        self._group_contract = await self._client.get_contract("usdt", run.contract)
        self._group_restore_next_quote = True
        self._group_local_trigger_states = {}
        if status == "start_requested":
            self._set_strategy_status("running")
        with self._database.session() as session:
            refreshed = session.get(StrategyRun, run.id)
            if refreshed is None:
                raise LiveExecutionError("group_run_missing")
            session.expunge(refreshed)
        return refreshed

    async def step_group_quote(
        self,
        run: StrategyRun,
        quote: ExecutableQuote,
        *,
        blocked_source_batch_ids: frozenset[int] = frozenset(),
        blocked_cycle_sides: frozenset[str] = frozenset(),
        allow_new_positions: bool = True,
        allow_replenishment: bool = True,
        freshness_guard=None,
        decision_observer=None,
        decision_completed_observer=None,
    ) -> None:
        """Advance one symbol solely from a fresh WS quote and market IOC actions."""

        if (
            self._runtime_mode != "group_websocket"
            or not isinstance(run, StrategyRun)
            or not isinstance(quote, ExecutableQuote)
            or quote.contract != run.contract
            or not isinstance(blocked_source_batch_ids, frozenset)
            or not isinstance(blocked_cycle_sides, frozenset)
            or not blocked_cycle_sides <= {"long", "short"}
            or type(allow_new_positions) is not bool
            or type(allow_replenishment) is not bool
            or (freshness_guard is not None and not callable(freshness_guard))
            or (decision_observer is not None and not callable(decision_observer))
            or (
                decision_completed_observer is not None
                and not callable(decision_completed_observer)
            )
        ):
            raise ValueError("group symbol quote context is invalid")
        if freshness_guard is not None:
            freshness_guard()
        if self._group_contract is None:
            raise LiveExecutionError("group_contract_rules_missing")
        self._assert_group_has_no_live_price_orders(run.id)
        await self._resume_prepared_orders(run.id)
        await self._process_completed_orders(run.id)

        loaded = self._projection.load(
            run.id,
            latest=GateLatestTrade(
                trade_id=f"ws-{quote.sequence}",
                contract=quote.contract,
                price=quote.last,
                occurred_at=quote.exchange_at,
                observed_at=quote.received_at,
            ),
            contract=self._group_contract,
            now=_utc_now(),
            **(
                {"bid_price": quote.bid, "ask_price": quote.ask}
                if getattr(self, "_side_aware_bbo", False)
                else {}
            ),
        )
        decision = self._engine.decide(loaded.state)
        actions = []
        action_triggers = []
        for action in decision.actions:
            if (
                isinstance(action, CreateOrdinaryAction)
                and action.reduce_only
                and action.side.value in blocked_cycle_sides
            ):
                continue
            if (
                isinstance(action, CreateOrdinaryAction)
                and not allow_new_positions
                and not action.reduce_only
            ):
                continue
            if (
                isinstance(action, CreateOrdinaryAction)
                and not allow_replenishment
                and action.purpose in {"replenishment", "base_refill"}
            ):
                continue
            actions.append(action)
            action_triggers.append(None)
        retained_trigger_states = {}
        for trigger in decision.local_triggers:
            signal = trigger.signal
            side_state = next(
                item for item in loaded.state.sides if item.side is signal.side
            )
            active_batches = side_state.active_batches()
            source_batch_id = None if not active_batches else active_batches[-1].id
            if (
                signal.purpose == "take_profit"
                and source_batch_id in blocked_source_batch_ids
            ):
                continue
            if signal.reduce_only and signal.side.value in blocked_cycle_sides:
                continue
            if not allow_new_positions and not signal.reduce_only:
                continue
            if (
                not allow_replenishment
                and signal.purpose in {"replenishment", "base_refill"}
            ):
                continue
            trigger_key = (
                signal.side.value,
                signal.purpose,
                signal.layer_no,
                signal.cross_aggregate_group_id,
                signal.cross_aggregate_leg,
            )
            prior = self._group_local_trigger_states.get(trigger_key)
            trigger_state = (
                prior
                if prior is not None
                and prior.trigger_price == trigger.trigger_price
                and prior.trigger_rule == trigger.trigger_rule
                and prior.signal == trigger.signal
                else trigger
            )
            local = (
                self._local_trigger.restore(trigger_state, quote)
                if self._group_restore_next_quote
                else self._local_trigger.advance(trigger_state, quote)
            )
            if local.market_signal is None:
                retained_trigger_states[trigger_key] = local.state
                continue
            fired = local.market_signal
            actions.append(
                CreateOrdinaryAction(
                    side=fired.side,
                    quantity=fired.quantity,
                    purpose=fired.purpose,
                    reduce_only=fired.reduce_only,
                    layer_no=fired.layer_no,
                    entitlement_carry_after_fill=(
                        fired.entitlement_carry_after_fill
                    ),
                    allocation_mode=fired.allocation_mode,
                    base_allocation_quantity=fired.base_allocation_quantity,
                    reference_version=fired.reference_version,
                    cross_aggregate_group_id=fired.cross_aggregate_group_id,
                    cross_aggregate_leg=fired.cross_aggregate_leg,
                    cross_aggregate_group_version=(
                        fired.cross_aggregate_group_version
                    ),
                )
            )
            action_triggers.append(trigger_state)
        self._group_local_trigger_states = retained_trigger_states
        self._group_restore_next_quote = False
        if freshness_guard is not None:
            freshness_guard()
        final_decision = ExecutionDecision(
            actions=tuple(actions),
            projections=decision.projections,
            pause_reason=decision.pause_reason,
        )
        decision_batch = (
            PythonDecisionBatch(
                loaded=loaded,
                quote=quote,
                decision=final_decision,
                trigger_states=tuple(action_triggers),
            )
            if final_decision.actions
            else None
        )
        if decision_observer is not None and decision_batch is not None:
            try:
                observed = decision_observer(decision_batch)
                if inspect.isawaitable(observed):
                    await observed
            except Exception:
                # Shadow parity can disqualify promotion but cannot become an
                # execution dependency for the authoritative Python worker.
                pass
        try:
            await self._actions.execute(
                loaded,
                final_decision,
                holder_id=self._holder,
            )
            await self._process_completed_orders(run.id)
        finally:
            if decision_completed_observer is not None and decision_batch is not None:
                try:
                    completed = decision_completed_observer(decision_batch)
                    if inspect.isawaitable(completed):
                        await completed
                except Exception:
                    # Authoritative execution and recovery remain independent
                    # from all shadow lifecycle bookkeeping.
                    pass

    def group_quote_requires_review(self, quote: ExecutableQuote) -> bool:
        """Advance cached local triggers and flag only crossings for full review."""

        if not isinstance(quote, ExecutableQuote):
            raise ValueError("group review quote is invalid")
        if self._group_restore_next_quote:
            return True
        retained = {}
        should_review = False
        for key, state in self._group_local_trigger_states.items():
            local = self._local_trigger.advance(state, quote)
            if local.market_signal is None:
                retained[key] = local.state
            else:
                # The full repository-backed decision must observe and fire
                # from the original, unconsumed trigger state.
                retained[key] = state
                should_review = True
        self._group_local_trigger_states = retained
        return should_review

    def invalidate_group_market_state(self) -> None:
        self._group_restore_next_quote = True
        self._group_local_trigger_states = {}

    async def close_group_lane(self, run: StrategyRun) -> None:
        if self._runtime_mode != "group_websocket":
            raise LiveExecutionError("group_runtime_mode_required")
        await self._close_run(run)
        self._set_strategy_status("validated")

    def group_lane_is_locally_flat(self, run_id: int) -> bool:
        if type(run_id) is not int or run_id < 1:
            raise ValueError("group run identity is invalid")
        with self._database.session() as session:
            inventory = session.scalar(
                select(VirtualBatch.id)
                .join(SideCycle, SideCycle.id == VirtualBatch.side_cycle_id)
                .where(
                    SideCycle.run_id == run_id,
                    VirtualBatch.remaining_quantity > 0,
                )
                .limit(1)
            )
            active_order = session.scalar(
                select(ManagedOrder.id)
                .where(
                    ManagedOrder.run_id == run_id,
                    ManagedOrder.status.in_(
                        (
                            "prepared",
                            "submitted",
                            "open",
                            "partially_filled",
                            "cancel_pending",
                            "unknown",
                        )
                    ),
                )
                .limit(1)
            )
        return inventory is None and active_order is None

    def group_cross_symbol_dispatcher(self) -> ReconciledCrossSymbolDispatcher:
        if self._runtime_mode != "group_websocket":
            raise LiveExecutionError("group_runtime_mode_required")
        return ReconciledCrossSymbolDispatcher(
            database=self._database,
            execution_repository=self._repository,
            reconciler=self._reconciler,
            holder_id=self._holder,
        )

    def _assert_group_private_order_identity(
        self, run_id: int, event: GateStreamEvent
    ) -> None:
        if event.channel not in {"futures.orders", "futures.usertrades"}:
            return
        order_id = event.payload.get("order_id")
        client_tag = event.payload.get("text")
        if order_id is not None and not isinstance(order_id, str):
            raise LiveExecutionError("private_order_identity_invalid")
        if client_tag is not None and not isinstance(client_tag, str):
            raise LiveExecutionError("private_order_identity_invalid")
        if order_id is None and client_tag is None:
            raise LiveExecutionError("private_order_identity_missing")
        with self._database.session() as session:
            by_order_id = (
                None
                if order_id is None
                else session.scalar(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.gate_order_id == order_id,
                    )
                )
            )
            by_client_tag = (
                None
                if client_tag is None
                else session.scalar(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.client_tag == client_tag,
                    )
                )
            )
        # A WebSocket update may race the REST response that persists the Gate
        # order id, but its client tag was durably prepared before submission.
        if client_tag is not None and by_client_tag is None:
            raise LiveExecutionError("private_order_identity_conflict")
        if client_tag is None and by_order_id is None:
            raise LiveExecutionError("private_order_identity_conflict")
        if (
            by_order_id is not None
            and by_client_tag is not None
            and by_order_id.id != by_client_tag.id
        ):
            raise LiveExecutionError("private_order_identity_conflict")

    async def apply_group_private_event(
        self, run: StrategyRun, event: GateStreamEvent
    ) -> None:
        stage = await self.stage_group_private_event(run, event)
        await self.audit_group_private_stage(stage)
        await self.finalize_group_private_stage(stage)
        self.invalidate_group_market_state()

    def _apply_group_ordinary_lifecycle_event(
        self, run: StrategyRun, event: GateStreamEvent
    ) -> None:
        if event.channel != "futures.orders":
            return
        payload = event.payload
        size = payload.get("size")
        left = payload.get("left")
        exchange_status = payload.get("status")
        finish_as = payload.get("finish_as")
        if not (
            isinstance(size, Decimal)
            and isinstance(left, Decimal)
            and isinstance(exchange_status, str)
        ):
            return
        if (
            size == 0
            or size != size.to_integral_value()
            or left != left.to_integral_value()
            or abs(left) > abs(size)
            or (left != 0 and (left > 0) != (size > 0))
        ):
            raise LiveExecutionError("private_order_lifecycle_conflicts")
        gate_order_id = payload.get("order_id", event.identifier)
        client_tag = payload.get("text")
        with self._database.session() as session:
            by_gate = (
                None
                if not isinstance(gate_order_id, str)
                else session.scalar(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run.id,
                        ManagedOrder.gate_order_id == gate_order_id,
                    )
                )
            )
            by_tag = (
                None
                if not isinstance(client_tag, str)
                else session.scalar(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run.id,
                        ManagedOrder.client_tag == client_tag,
                    )
                )
            )
            if by_gate is not None and by_tag is not None and by_gate.id != by_tag.id:
                raise LiveExecutionError("private_order_lifecycle_conflicts")
            order = by_gate or by_tag
            if order is None:
                raise LiveExecutionError("private_order_lifecycle_conflicts")
            session.expunge(order)
        if (
            order.kind != "ordinary"
            or abs(size) != order.requested_quantity
            or (
                payload.get("reduce_only") is not None
                and payload.get("reduce_only") is not order.reduce_only
            )
        ):
            raise LiveExecutionError("private_order_lifecycle_conflicts")
        cumulative = abs(size) - abs(left)
        if exchange_status == "open" and finish_as in {None, "", "_new", "_update"}:
            lifecycle = "open" if cumulative == 0 else "partially_filled"
        elif exchange_status == "finished" and finish_as in {"filled", "_update"} and left == 0:
            lifecycle = "filled"
        elif exchange_status == "finished" and finish_as in {"cancelled", "ioc"}:
            lifecycle = "filled" if left == 0 else "canceled"
        else:
            raise LiveExecutionError("private_order_lifecycle_unknown")
        if (
            lifecycle in {"open", "partially_filled"}
            and order.status in {"filled", "canceled"}
            and gate_order_id == order.gate_order_id
            and order.terminal_fill_quantity == order.filled_quantity
            and cumulative <= order.filled_quantity
        ):
            # REST fill recovery may finish an IOC before its queued _new/_update
            # message is handled. Preserve the exact terminal state; the caller
            # still performs fill recovery and position reconciliation afterward.
            return
        self._repository.apply_ordinary_order_lifecycle_snapshot(
            order.id,
            expected_version=order.version,
            gate_order_id=order.gate_order_id,
            order_status=lifecycle,
            cumulative_filled_quantity=cumulative,
        )

    async def stage_group_private_event(
        self, run: StrategyRun, event: GateStreamEvent
    ) -> MarketEnginePrivateLaneStage:
        if (
            self._runtime_mode != "group_websocket"
            or not isinstance(event, GateStreamEvent)
            or event.kind != "private"
            or event.contract not in {None, run.contract}
        ):
            raise ValueError("group private event context is invalid")
        if event.channel not in {
            "futures.orders",
            "futures.usertrades",
            "futures.positions",
            "futures.autoorders",
            "futures.balances",
        }:
            raise LiveExecutionError("private_channel_unsupported")
        if event.channel == "futures.autoorders":
            self._assert_group_private_autoorder_identity(run.id, event)
            await self._reconcile_price_orders(run)
        self._assert_group_private_order_identity(run.id, event)
        self._apply_group_ordinary_lifecycle_event(run, event)
        if (
            getattr(self, "_private_stage_position_events", None) is not None
            or getattr(self, "_private_stage_notifications", None) is not None
        ):
            raise LiveExecutionError("market_engine_private_stage_reentered")
        position_events: list[_DeferredPositionEvent] = []
        notifications: list[_DeferredPositionNotification] = []
        self._private_stage_position_events = position_events
        self._private_stage_notifications = notifications
        try:
            recovery_delays = iter((0.25, 0.5, 1.0))
            while True:
                recovery = await self._reconciler.recover_fills(
                    # Like bootstrap, an idle/recovered account may have a
                    # watermark older than one day. Still require a complete
                    # bounded snapshot; never jump the watermark past fills.
                    FillRecoveryRequest(
                        "usdt", run.contract, max_lookback_seconds=2_592_000
                    )
                )
                if recovery.status == "completed":
                    break
                if recovery.code != "fill_snapshot_discrepancy":
                    break
                delay = next(recovery_delays, None)
                if delay is None:
                    break
                # A just-filled IOC can briefly appear in only one of Gate's
                # account-wide and contract-scoped order views.  Re-read that
                # bounded, read-only snapshot before treating it as corruption.
                await self._sleep(delay)
            if recovery.status != "completed":
                raise LiveExecutionError(
                    f"private_fill_recovery_{recovery.status}"
                )
            await self._process_completed_orders(run.id)
        finally:
            self._private_stage_position_events = None
            self._private_stage_notifications = None
        return MarketEnginePrivateLaneStage(
            worker=self,
            run_id=run.id,
            contract=run.contract,
            position_events=tuple(position_events),
            notifications=tuple(notifications),
        )

    async def audit_group_private_stage(
        self, stage: MarketEnginePrivateLaneStage
    ) -> None:
        if not isinstance(stage, MarketEnginePrivateLaneStage) or stage.worker is not self:
            raise LiveExecutionError("market_engine_private_stage_conflicts")
        for event in stage.position_events:
            await self._record_position_event(
                event.run_id,
                reason=event.reason,
                event_key=event.event_key,
            )
        await self._assert_position_ledger_match(stage.run_id)
        for notification in stage.notifications:
            self._notify_position_change(
                notification.managed_order_id,
                event_code=notification.event_code,
                fill_quantity=notification.fill_quantity,
                fill_price=notification.fill_price,
            )

    async def finalize_group_private_stage(
        self, stage: MarketEnginePrivateLaneStage
    ) -> None:
        if not isinstance(stage, MarketEnginePrivateLaneStage) or stage.worker is not self:
            raise LiveExecutionError("market_engine_private_stage_conflicts")
        if getattr(self, "_market_engine_dispatcher", None) is not None:
            # A bound group-rust lane must be finalized only by the group-wide
            # recovery barrier.  Per-lane handoff can otherwise race a second
            # lane after Rust installs a recovery snapshot and clears pending
            # candidate state, bypassing the strict FillAccepted ACK protocol.
            raise LiveExecutionError("market_engine_group_recovery_barrier_required")

    async def _step(self, run: StrategyRun) -> None:
        await self._resume_prepared_orders(run.id)
        await self._reconcile_price_orders(run)
        await self._process_completed_orders(run.id)
        self._repository.settle_cross_aggregate_runtime_status(run.id)
        await self._assert_position_ledger_match(run.id, reconcile_run=run)
        latest = await self._client.get_latest_trade("usdt", run.contract)
        contract = await self._client.get_contract("usdt", run.contract)
        loaded = self._projection.load(
            run.id, latest=latest, contract=contract, now=_utc_now()
        )
        decision = self._engine.decide(loaded.state)
        await self._actions.execute(loaded, decision, holder_id=self._holder)

    async def _cancel_active_price_orders(
        self,
        run_id: int,
        *,
        side: str | None = None,
        purpose: str | None = None,
    ) -> None:
        with self._database.session() as session:
            query = select(ManagedOrder).where(
                ManagedOrder.run_id == run_id,
                ManagedOrder.kind == "price_triggered",
                ManagedOrder.status.in_(
                    ("prepared", "submitted", "open", "partially_filled", "unknown")
                ),
            )
            if side is not None:
                query = query.where(ManagedOrder.side == side)
            if purpose is not None:
                query = query.where(ManagedOrder.purpose == purpose)
            orders = list(session.scalars(query.order_by(ManagedOrder.id)).all())
        for order in orders:
            if order.gate_price_order_id is None:
                raise LiveExecutionError("unsubmitted_price_order_blocks_close")
            result = await self._reconciler.submit_cancel(
                CancelRequest(
                    run_id=run_id,
                    managed_order_id=order.id,
                    order_kind="price_triggered",
                    idempotency_key=f"run:{run_id}:close-cancel:{order.id}",
                    holder_id=self._holder,
                )
            )
            if result.status != "completed":
                raise LiveExecutionError(f"close_cancel_{result.code}")

    async def _close_run(self, run: StrategyRun) -> None:
        await self._reconcile_price_orders(run)
        await self._process_completed_orders(run.id)
        await self._cancel_active_price_orders(run.id)
        await self._reconcile_price_orders(run)
        await self._process_completed_orders(run.id)
        await self._assert_position_ledger_match(run.id, reconcile_run=run)
        positions = await self._positions()
        with self._database.session() as session:
            cycles = {
                item.side: item
                for item in session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            }
        requests = []
        for side in ("long", "short"):
            quantity = positions[Side(side)]
            if quantity == 0:
                continue
            if quantity != quantity.to_integral_value():
                raise LiveExecutionError("close_quantity_not_integral")
            requests.append(
                OrdinaryCreateRequest(
                    run_id=run.id,
                    side_cycle_id=cycles[side].id,
                    expected_run_version=run.version,
                    operation=f"{side}_close",
                    purpose="emergency_close",
                    client_tag=f"t-r{run.id}-{side[0]}-close",
                    requested_quantity=quantity,
                    reduce_only=True,
                    idempotency_key=f"run:{run.id}:{side}:one-click-close",
                    holder_id=self._holder,
                    layer_no=None,
                    attempt_no=1,
                    market_order_slip_ratio=Decimal("0.01"),
                )
            )
        if requests:
            results = await asyncio.gather(
                *(self._reconciler.submit_ordinary_create(item) for item in requests)
            )
            if any(item.status != "completed" for item in results):
                raise LiveExecutionError("one_click_close_order_unconfirmed")
            for result in results:
                if result.managed_order_id is None:
                    raise LiveExecutionError("one_click_close_order_identity_missing")
                await self._recover_completed_order_fill(result.managed_order_id)
            await self._process_completed_orders(run.id)
        for attempt in range(20):
            final = await self._positions()
            if final[Side.LONG] == 0 and final[Side.SHORT] == 0:
                break
            if attempt == 19:
                raise LiveExecutionError("one_click_close_position_remains")
            await self._sleep(0.25)
        self._repository.complete_flat_strategy_run(run.id)
        with self._database.session() as session:
            connection = session.get(ApiConnection, run.api_connection_id)
            if connection is None:
                raise LiveExecutionError("strategy_connection_missing")
            account_identity = connection.account_identity
        if not self._repository.release_execution_lease(
            run.environment,
            account_identity,
            "usdt",
            run.contract,
            self._holder,
        ):
            raise LiveExecutionError("execution_lease_release_failed")
        await self._record_position_event(
            run.id,
            reason="cycle_stopped",
            event_key=f"run:{run.id}:one-click-close:complete",
        )

    async def _resume_prepared_orders(self, run_id: int) -> None:
        with self._database.session() as session:
            failed_refill_ids = list(
                session.scalars(
                    select(ManagedOrder.id)
                    .join(
                        ExecutionCycleRuntime,
                        ExecutionCycleRuntime.rolling_base_refill_order_id
                        == ManagedOrder.id,
                    )
                    .join(
                        ExecutionIntent,
                        ExecutionIntent.managed_order_id == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.status == "failed",
                        ExecutionIntent.kind == "create_price_triggered",
                        ExecutionIntent.status == "failed",
                    )
                )
            )
            terminal_refill_ids = list(
                session.scalars(
                    select(ManagedOrder.id)
                    .join(
                        ExecutionCycleRuntime,
                        ExecutionCycleRuntime.rolling_base_refill_order_id
                        == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                        ManagedOrder.status == "canceled",
                        ManagedOrder.filled_quantity == 0,
                        ManagedOrder.terminal_fill_quantity == 0,
                    )
                )
            )
            rejected_refill_ids = list(
                session.scalars(
                    select(ManagedOrder.id)
                    .join(
                        ExecutionIntent,
                        ExecutionIntent.managed_order_id == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.status == "failed",
                        ManagedOrder.gate_price_order_id.is_(None),
                        ManagedOrder.gate_order_id.is_(None),
                        ExecutionIntent.kind == "create_price_triggered",
                        ExecutionIntent.status == "failed",
                        ExecutionIntent.error_code
                        == "gate_price_create_rejected",
                    )
                )
            )
            rejected_cross_ids = list(
                session.scalars(
                    select(ManagedOrder.id)
                    .join(
                        ExecutionIntent,
                        ExecutionIntent.managed_order_id == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "cross_take_profit",
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.status == "failed",
                        ExecutionIntent.kind == "create_price_triggered",
                        ExecutionIntent.status == "failed",
                        ExecutionIntent.error_code
                        == "gate_price_create_rejected",
                    )
                )
            )
        for order_id in failed_refill_ids:
            self._repository.release_failed_untriggered_base_refill(order_id)
        for order_id in terminal_refill_ids:
            self._repository.clear_terminal_base_refill_binding(order_id)
        for order_id in rejected_refill_ids:
            self._repository.release_rejected_base_refill_price_order(
                order_id
            )
        for order_id in rejected_cross_ids:
            self._repository.release_rejected_cross_price_order(order_id)
        with self._database.session() as session:
            released_refill_intents = list(
                session.scalars(
                    select(ExecutionIntent.id)
                    .join(
                        ManagedOrder,
                        ExecutionIntent.managed_order_id == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                        ManagedOrder.status == "canceled",
                        ManagedOrder.terminal_fill_quantity == 0,
                        ExecutionIntent.kind == "create_price_triggered",
                        ExecutionIntent.status == "failed",
                        ExecutionIntent.error_code
                        == PRICE_PARENT_FAILED_UNTRIGGERED_ERROR,
                    )
                )
            )
        for intent_id in released_refill_intents:
            await self._record_position_event(
                run_id,
                reason="order_reconciled",
                event_key=(
                    f"intent:{intent_id}:create_price_triggered:"
                    "durable_execution_failed"
                ),
            )
        with self._database.session() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise LiveExecutionError("strategy_run_missing")
            run_version = run.version
            rows = list(
                session.execute(
                    select(ExecutionIntent, ManagedOrder)
                    .join(ManagedOrder, ExecutionIntent.managed_order_id == ManagedOrder.id)
                    .where(
                        ExecutionIntent.run_id == run_id,
                        ExecutionIntent.status == "prepared",
                        ExecutionIntent.kind.in_(
                            ("create_price_triggered", "cancel_price_triggered")
                        ),
                    )
                    .order_by(ExecutionIntent.id)
                ).all()
            )
        for intent, order in rows:
            if intent.kind == "cancel_price_triggered":
                result = await self._reconciler.submit_cancel(
                    CancelRequest(
                        run_id=run_id,
                        managed_order_id=order.id,
                        order_kind="price_triggered",
                        idempotency_key=intent.idempotency_key,
                        holder_id=self._holder,
                    )
                )
            else:
                cross_group_version = None
                if order.purpose == "cross_take_profit":
                    if not self._repository.cross_price_order_dispatch_ready(
                        order.id
                    ):
                        continue
                    with self._database.session() as session:
                        group = session.get(
                            CrossAggregateGroup,
                            order.cross_aggregate_group_id,
                        )
                        if group is None:
                            raise LiveExecutionError(
                                "resume_cross_take_profit_group_missing"
                            )
                        cross_group_version = group.version
                payload = json.loads(intent.payload_json)
                result = await self._reconciler.submit_price_create(
                    PriceCreateRequest(
                        run_id=run_id,
                        side_cycle_id=order.side_cycle_id,
                        expected_run_version=run_version,
                        operation=payload["operation"],
                        purpose=order.purpose,
                        client_tag=order.client_tag,
                        requested_quantity=order.requested_quantity,
                        trigger_price=order.trigger_price,
                        expiration=payload["expiration"],
                        max_trade_age_seconds=payload["max_trade_age_seconds"],
                        full_close=False,
                        idempotency_key=intent.idempotency_key,
                        holder_id=self._holder,
                        layer_no=order.layer_no,
                        attempt_no=order.attempt_no,
                        cross_aggregate_group_id=(
                            order.cross_aggregate_group_id
                        ),
                        cross_aggregate_leg=order.cross_aggregate_leg,
                        cross_aggregate_group_version=(
                            None
                            if order.cross_aggregate_group_id is None
                            else cross_group_version
                        ),
                        allocation_mode=payload.get("allocation_mode"),
                        base_allocation_quantity=(
                            None
                            if payload.get("base_allocation_quantity") is None
                            else Decimal(payload["base_allocation_quantity"])
                        ),
                    )
                )
            if result.status != "completed":
                raise LiveExecutionError(f"resume_{result.code}")
            if intent.kind == "cancel_price_triggered" and order.purpose == "base_refill":
                self._repository.clear_terminal_base_refill_binding(order.id)
            if (
                order.purpose == "cross_take_profit"
                and order.cross_aggregate_group_id is not None
            ):
                self._repository.activate_cross_aggregate_group_if_dispatched(
                    order.cross_aggregate_group_id
                )
            if result.intent_id is None:
                raise LiveExecutionError("resume_intent_missing")
            await self._record_position_event(
                run_id,
                reason="order_reconciled",
                event_key=f"intent:{result.intent_id}:{result.operation}:{result.code}",
            )

    async def _reconcile_price_orders(self, run: StrategyRun) -> None:
        with self._database.session() as session:
            cancel_rows = list(
                session.execute(
                    select(ExecutionIntent, ManagedOrder)
                    .join(ManagedOrder, ExecutionIntent.managed_order_id == ManagedOrder.id)
                    .where(
                        ExecutionIntent.run_id == run.id,
                        ExecutionIntent.kind == "cancel_price_triggered",
                        ExecutionIntent.status.in_(("dispatching", "submitted", "unknown")),
                    )
                ).all()
            )
        for intent, order in cancel_rows:
            result = await self._reconciler.reconcile_order(intent.id, order.id)
            if result.status != "completed":
                if (
                    result.status == "pause_required"
                    and result.code == "gate_query_unconfirmed"
                ):
                    raise _GateQueryDeferred()
                raise LiveExecutionError(f"cancel_reconcile_{result.code}")
            if order.purpose == "base_refill":
                self._repository.clear_terminal_base_refill_binding(order.id)
            await self._record_position_event(
                run.id,
                reason="order_reconciled",
                event_key=f"intent:{intent.id}:{result.operation}:{result.code}",
            )

        with self._database.session() as session:
            create_rows = list(
                session.execute(
                    select(ExecutionIntent, ManagedOrder)
                    .join(ManagedOrder, ExecutionIntent.managed_order_id == ManagedOrder.id)
                    .where(
                        ExecutionIntent.run_id == run.id,
                        ExecutionIntent.kind == "create_price_triggered",
                        ManagedOrder.gate_price_order_id.is_not(None),
                        ManagedOrder.gate_order_id.is_(None),
                        ManagedOrder.status.in_(("submitted", "open", "unknown")),
                    )
                ).all()
            )
        for intent, order in create_rows:
            result = await self._reconciler.reconcile_order(intent.id, order.id)
            if result.status != "completed":
                if (
                    result.status == "pause_required"
                    and result.code == "gate_query_unconfirmed"
                ):
                    raise _GateQueryDeferred()
                if (
                    result.status == "manual_recovery"
                    and result.code == "durable_execution_failed"
                    and order.purpose == "base_refill"
                ):
                    self._repository.release_failed_untriggered_base_refill(
                        order.id
                    )
                else:
                    raise LiveExecutionError(
                        f"price_reconcile_{result.code}"
                    )
            await self._record_position_event(
                run.id,
                reason="order_reconciled",
                event_key=f"intent:{intent.id}:{result.operation}:{result.code}",
            )

        with self._database.session() as session:
            triggered = list(
                session.scalars(
                    select(ManagedOrder).where(
                        ManagedOrder.run_id == run.id,
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.gate_order_id.is_not(None),
                        or_(
                            ManagedOrder.status.in_(
                                ("submitted", "open", "partially_filled")
                            ),
                            and_(
                                ManagedOrder.status == "canceled",
                                ManagedOrder.terminal_fill_quantity
                                > ManagedOrder.filled_quantity,
                            ),
                        ),
                    )
                ).all()
            )
        for order in triggered:
            quantity = int(order.requested_quantity)
            if Decimal(quantity) != order.requested_quantity or quantity <= 0:
                raise LiveExecutionError("price_child_quantity_invalid")
            positive_size = (order.side == "long") != order.reduce_only
            try:
                child = await self._client.get_price_triggered_child_order(
                    "usdt",
                    run.contract,
                    order.gate_order_id,
                    parent_order_id=order.gate_price_order_id,
                    expected_signed_size=quantity if positive_size else -quantity,
                    expected_reduce_only=order.reduce_only,
                )
            except (GateOutcomeUnknown, GateApiError, GateClockError):
                raise _GateQueryDeferred() from None
            filled = Decimal(abs(child.signed_size) - abs(child.left))
            status = child.lifecycle_state
            if status not in {"open", "partially_filled", "filled", "canceled"}:
                raise LiveExecutionError("price_child_status_unknown")
            terminal = filled if status in {"filled", "canceled"} else None
            updated = self._repository.apply_price_child_snapshot(
                order.id,
                expected_order_version=order.version,
                gate_order_id=child.gate_id,
                order_status=status,
                terminal_fill_quantity=terminal,
            )
            await self._record_position_event(
                run.id,
                reason="order_reconciled",
                event_key=(
                    f"order:{order.id}:child:{status}:"
                    f"{child.gate_id}:{abs(child.left)}"
                ),
            )
            if filled > 0 and status in {
                "partially_filled", "filled", "canceled"
            }:
                await self._ingest_exact_fills(
                    run.api_connection_id,
                    run.contract,
                    child.gate_id,
                    filled,
                )
                await self._process_completed_orders(run.id)
            if terminal is not None:
                if order.purpose == "base_refill" and status == "canceled":
                    self._repository.clear_terminal_base_refill_binding(
                        order.id
                    )
                if (
                    terminal != updated.requested_quantity
                    and order.purpose
                    not in {"base_refill", "cross_take_profit"}
                ):
                    raise LiveExecutionError("price_child_partial_fill")

    async def _ingest_exact_fills(
        self,
        connection_id: int,
        contract: str,
        gate_order_id: str,
        expected_quantity: Decimal,
    ) -> None:
        bindings = self._repository.resolve_fill_order_bindings(
            connection_id, "usdt", [gate_order_id]
        )
        if len(bindings) != 1:
            raise LiveExecutionError("fill_binding_unproven")
        binding = bindings[0]
        validated = []
        for attempt in range(20):
            try:
                fills = await self._client.list_order_fills(
                    "usdt", contract, gate_order_id
                )
            except (GateOutcomeUnknown, GateApiError, GateClockError):
                raise _GateQueryDeferred() from None
            validated = [
                self._client.validate_fill_for_order(item, binding) for item in fills
            ]
            quantity = sum((item["quantity"] for item in validated), Decimal("0"))
            if quantity == expected_quantity:
                break
            if quantity > expected_quantity or attempt == 19:
                raise LiveExecutionError("fill_quantity_unproven")
            await asyncio.sleep(0.25)
        for item in validated:
            self._repository.record_fill(**item)

    async def _recover_completed_order_fill(self, managed_order_id: int) -> None:
        if type(managed_order_id) is not int or managed_order_id < 1:
            raise LiveExecutionError("completed_fill_order_identity_invalid")
        with self._database.session() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise LiveExecutionError("completed_fill_order_missing")
            run = session.get(StrategyRun, order.run_id)
            if run is None:
                raise LiveExecutionError("completed_fill_run_missing")
            expected_reduce_only = order.purpose in {
                "take_profit",
                "cross_take_profit",
                "emergency_close",
            }
            if (
                order.purpose
                not in {
                    "initial",
                    "replenishment",
                    "base_refill",
                    "take_profit",
                    "cross_take_profit",
                    "emergency_close",
                }
                or order.kind not in {"ordinary", "price_triggered"}
                or not _positive_terminal_cap(order)
                or order.reduce_only != expected_reduce_only
                or order.gate_order_id is None
            ):
                raise LiveExecutionError("completed_fill_order_unproven")
            if order.filled_quantity == order.terminal_fill_quantity:
                return
            if order.filled_quantity > order.requested_quantity:
                raise LiveExecutionError("completed_fill_quantity_conflicts")
            connection_id = run.api_connection_id
            contract = run.contract
            gate_order_id = order.gate_order_id
            expected_quantity = order.terminal_fill_quantity
        await self._ingest_exact_fills(
            connection_id,
            contract,
            gate_order_id,
            expected_quantity,
        )

    async def _apply_market_engine_cross_symbol_order(
        self,
        run_id: int,
        order: ManagedOrder,
        intent: ExecutionIntent,
        binding: dict[str, object],
    ) -> bool:
        plan = binding.get("aggregate_plan")
        if not isinstance(plan, dict) or plan.get("kind") != "cross_symbol":
            return False
        if (
            order.purpose != "take_profit"
            or not order.reduce_only
            or not _positive_market_engine_fill(order)
            or order.average_fill_price is None
            or intent.status
            != ("submitted" if order.status == "partially_filled" else "confirmed")
            or intent.managed_order_id != order.id
        ):
            raise LiveExecutionError("market_engine_cross_fill_evidence_conflicts")
        raw_demands = plan.get("allocations")
        resolved = binding.get("resolved_allocations")
        leg_id = plan.get("leg_id")
        expected_group_version = binding.get("aggregate_group_version")
        if (
            not isinstance(raw_demands, list)
            or not isinstance(resolved, list)
            or len(raw_demands) != len(resolved)
            or type(leg_id) is not int
            or leg_id < 1
            or type(expected_group_version) is not int
            or expected_group_version < 1
        ):
            raise LiveExecutionError("market_engine_cross_fill_binding_conflicts")
        allocations = []
        for demand, row in zip(raw_demands, resolved, strict=True):
            if (
                not isinstance(demand, dict)
                or not isinstance(row, dict)
                or row.get("kind") != "cross_symbol"
                or row.get("aggregate_group_id") != plan.get("aggregate_group_id")
                or row.get("role") != plan.get("role")
                or row.get("batch_id") != demand.get("batch_id")
                or type(row.get("allocation_id")) is not int
            ):
                raise LiveExecutionError(
                    "market_engine_cross_fill_binding_conflicts"
                )
            try:
                allocations.append(
                    FrozenCrossSymbolAllocation(
                        allocation_id=row["allocation_id"],
                        batch_id=row["batch_id"],
                        planned_quantity=Decimal(demand["planned_quantity"]),
                        applied_quantity=Decimal(demand["applied_quantity"]),
                    )
                )
            except (KeyError, TypeError, ValueError):
                raise LiveExecutionError(
                    "market_engine_cross_fill_binding_conflicts"
                ) from None
        with self._database.session() as session:
            confirmed = list(
                session.scalars(
                    select(ExecutionFill)
                    .where(ExecutionFill.managed_order_id == order.id)
                    .order_by(ExecutionFill.id)
                )
            )
        if (
            not confirmed
            or sum((item.quantity for item in confirmed), Decimal("0"))
            != order.filled_quantity
        ):
            raise LiveExecutionError("market_engine_cross_fill_quantity_conflicts")
        candidate_namespace = (
            "me:"
            + hashlib.sha256(
                (
                    f"{binding['engine_generation']}:"
                    f"{plan['aggregate_group_id']}:"
                    f"{expected_group_version}"
                ).encode("ascii")
            ).hexdigest()
        )
        already_applied = self._group_aggregation.prepared_leg_fill_quantity(
            leg_id, source_namespace=candidate_namespace
        )
        if already_applied > order.filled_quantity:
            raise LiveExecutionError(
                "market_engine_cross_fill_quantity_conflicts"
            )
        exact_delta = order.filled_quantity - already_applied
        terminal_without_delta = (
            exact_delta == Decimal("0") and _positive_terminal_fill(order)
        )
        if exact_delta == Decimal("0") and not terminal_without_delta:
            return True
        delta_price = (
            order.average_fill_price
            if terminal_without_delta
            else _incremental_fill_average(
                confirmed,
                applied_quantity=already_applied,
                cumulative_quantity=order.filled_quantity,
            )
        )
        receipt = self._group_aggregation.apply_prepared_leg_fill(
            leg_id,
            fill_id=(
                f"order:{order.id}:cumulative:"
                f"{_compact_decimal(order.filled_quantity)}"
                f"{':terminal' if terminal_without_delta else ''}"
            ),
            quantity=exact_delta,
            price=delta_price,
            allocations=tuple(allocations),
            expected_group_version=expected_group_version,
            source_namespace=candidate_namespace,
            candidate_intent_id=intent.id,
            managed_order_id=order.id,
        )
        if receipt is not None:
            self._market_engine_cross_fill_receipts.append(
                (intent.id, receipt)
            )
        recorded = await self._record_position_event(
            run_id,
            reason="cross_take_profit_fill",
            event_key=f"order:{order.id}:ledger:cross_symbol_market_engine",
        )
        if recorded:
            self._notify_position_change(order.id)
        return True

    async def _process_completed_orders(self, run_id: int) -> None:
        # The child snapshot is committed before exact fills are fetched.  A
        # crash in that gap leaves a terminal child outside the active-price
        # recovery query, so recover its fills before applying either ledger.
        with self._database.session() as session:
            unrecovered_terminal_orders = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose.in_(
                            ("base_refill", "cross_take_profit")
                        ),
                        ManagedOrder.status.in_(("filled", "canceled")),
                        ManagedOrder.gate_order_id.is_not(None),
                        ManagedOrder.terminal_fill_quantity.is_not(None),
                        ManagedOrder.filled_quantity
                        < ManagedOrder.terminal_fill_quantity,
                    )
                    .order_by(ManagedOrder.id)
                ).all()
            )
        for order in unrecovered_terminal_orders:
            await self._recover_completed_order_fill(order.id)

        with self._database.session() as session:
            refill_fills = list(
                session.execute(
                    select(ExecutionFill, ManagedOrder)
                    .join(
                        ManagedOrder,
                        ManagedOrder.id == ExecutionFill.managed_order_id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                    )
                    .order_by(ExecutionFill.id)
                ).all()
            )
        applied_refill_quantity_by_order: dict[int, Decimal] = {}
        for fill, order in refill_fills:
            self._repository.apply_confirmed_base_refill(
                order.id,
                fill.quantity,
                fill.price,
                f"execution-fill:{fill.id}",
            )
            applied_refill_quantity_by_order[order.id] = (
                applied_refill_quantity_by_order.get(order.id, Decimal("0"))
                + fill.quantity
            )
            recorded = await self._record_position_event(
                run_id,
                reason="base_refill_fill",
                event_key=(
                    f"fill:{fill.source_namespace}:{fill.gate_trade_id}:"
                    "ledger:base_refill"
                ),
            )
            if recorded:
                self._notify_position_change(
                    order.id,
                    event_code=f"position_change_fill_{fill.id}",
                    fill_quantity=fill.quantity,
                    fill_price=fill.price,
                )
        with self._database.session() as session:
            terminal_refills = list(
                session.scalars(
                    select(ManagedOrder)
                    .join(
                        ExecutionCycleRuntime,
                        ExecutionCycleRuntime.rolling_base_refill_order_id
                        == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "base_refill",
                        ManagedOrder.status.in_(("canceled", "filled")),
                        ManagedOrder.terminal_fill_quantity > 0,
                    )
                )
            )
        for order in terminal_refills:
            if (
                applied_refill_quantity_by_order.get(order.id, Decimal("0"))
                == order.terminal_fill_quantity
            ):
                self._repository.clear_terminal_base_refill_binding(order.id)
        with self._database.session() as session:
            cross_fills = list(
                session.execute(
                    select(ExecutionFill, ManagedOrder)
                    .join(
                        ManagedOrder,
                        ManagedOrder.id == ExecutionFill.managed_order_id,
                    )
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.purpose == "cross_take_profit",
                    )
                    .order_by(ExecutionFill.id)
                ).all()
            )
        cross_by_order: dict[int, tuple[ManagedOrder, list[ExecutionFill]]] = {}
        for fill, order in cross_fills:
            cross_by_order.setdefault(order.id, (order, []))[1].append(fill)
        for order, fills in cross_by_order.values():
            with self._database.session() as session:
                create_intent = session.scalar(
                    select(ExecutionIntent).where(
                        ExecutionIntent.managed_order_id == order.id,
                        ExecutionIntent.kind == "create_ordinary",
                    )
                )
            binding = None
            if create_intent is not None:
                try:
                    binding = json.loads(create_intent.payload_json).get(
                        "market_engine_binding"
                    )
                except (AttributeError, TypeError, ValueError):
                    binding = None
            plan = (
                binding.get("aggregate_plan")
                if isinstance(binding, dict)
                else None
            )
            if isinstance(plan, dict) and plan.get("kind") == "same_symbol":
                if not _positive_market_engine_fill(order):
                    continue
                raw_demands = plan.get("allocations")
                resolved = binding.get("resolved_allocations")
                if (
                    not isinstance(raw_demands, list)
                    or not isinstance(resolved, list)
                    or len(raw_demands) != len(resolved)
                ):
                    raise LiveExecutionError(
                        "market_engine_same_fill_binding_conflicts"
                    )
                frozen = []
                for demand, row in zip(raw_demands, resolved, strict=True):
                    if (
                        not isinstance(demand, dict)
                        or not isinstance(row, dict)
                        or row.get("kind") != "same_symbol"
                        or row.get("aggregate_group_id")
                        != plan.get("aggregate_group_id")
                        or row.get("role") != plan.get("role")
                        or row.get("batch_id") != demand.get("batch_id")
                    ):
                        raise LiveExecutionError(
                            "market_engine_same_fill_binding_conflicts"
                        )
                    frozen.append(
                        FrozenSameSymbolAllocation(
                            allocation_id=row["allocation_id"],
                            batch_id=row["batch_id"],
                            planned_quantity=Decimal(
                                demand["planned_quantity"]
                            ),
                            applied_quantity=Decimal(
                                demand["applied_quantity"]
                            ),
                        )
                    )
                namespace = "me:" + hashlib.sha256(
                    (
                        f"{binding['engine_generation']}:"
                        f"{plan['aggregate_group_id']}:"
                        f"{binding['aggregate_group_version']}"
                    ).encode("ascii")
                ).hexdigest()
                already_applied = (
                    self._repository.prepared_same_symbol_fill_quantity(
                        order.id, candidate_namespace=namespace
                    )
                )
                if already_applied > order.filled_quantity:
                    raise LiveExecutionError(
                        "market_engine_same_fill_quantity_conflicts"
                    )
                exact_delta = order.filled_quantity - already_applied
                terminal_without_delta = (
                    exact_delta == Decimal("0")
                    and _positive_terminal_fill(order)
                )
                if exact_delta == Decimal("0") and not terminal_without_delta:
                    continue
                group = self._repository.apply_prepared_same_symbol_fill(
                    order.id,
                    exact_delta,
                    (
                        f"order-{order.id}-cumulative-"
                        f"{_compact_decimal(order.filled_quantity)}"
                        f"{'-terminal' if terminal_without_delta else ''}"
                    ),
                    expected_group_version=binding["aggregate_group_version"],
                    frozen_allocations=tuple(frozen),
                    candidate_namespace=namespace,
                )
                if group is not None:
                    self._market_engine_cross_fill_receipts.append(
                        (create_intent.id, group)
                    )
            else:
                group = None
                for fill in fills:
                    group = self._repository.apply_confirmed_cross_aggregate_fill(
                        order.id,
                        fill.quantity,
                        f"execution-fill:{fill.id}",
                    )
            recorded = await self._record_position_event(
                run_id,
                reason="cross_take_profit_fill",
                event_key=(
                    f"order:{order.id}:ledger:cross_take_profit"
                ),
            )
            if recorded:
                self._notify_position_change(
                    order.id,
                    event_code=f"position_change_order_{order.id}",
                    fill_quantity=order.filled_quantity,
                    fill_price=order.average_fill_price,
                )
            if getattr(group, "status", None) == "completed" or getattr(
                group, "terminal", False
            ):
                aggregate_group_id = getattr(
                    group, "aggregate_group_id", getattr(group, "id", None)
                )
                if type(aggregate_group_id) is not int or aggregate_group_id < 1:
                    raise LiveExecutionError(
                        "completed_cross_aggregate_identity_conflicts"
                    )
                await self._record_position_event(
                    run_id,
                    reason="cross_aggregate_completed",
                    event_key=f"cross-group:{aggregate_group_id}:completed",
                )
        with self._database.session() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise LiveExecutionError("completed_order_run_missing")
            orders = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.run_id == run_id,
                        ManagedOrder.status.in_(
                            ("partially_filled", "filled", "canceled")
                        ),
                        or_(
                            and_(
                                ManagedOrder.status == "partially_filled",
                                ManagedOrder.terminal_fill_quantity.is_(None),
                                ManagedOrder.filled_quantity > 0,
                                ManagedOrder.filled_quantity
                                < ManagedOrder.requested_quantity,
                            ),
                            and_(
                                ManagedOrder.status.in_(("filled", "canceled")),
                                ManagedOrder.terminal_fill_quantity.is_not(None),
                                ManagedOrder.terminal_fill_quantity > 0,
                                ManagedOrder.filled_quantity
                                <= ManagedOrder.terminal_fill_quantity,
                            ),
                        ),
                    )
                    .order_by(ManagedOrder.id)
                ).all()
            )
            market_engine_intents = {
                item.managed_order_id: item
                for item in session.scalars(
                    select(ExecutionIntent).where(
                        ExecutionIntent.managed_order_id.in_(
                            tuple(order.id for order in orders)
                        ),
                        ExecutionIntent.kind == "create_ordinary",
                    )
                )
                if item.managed_order_id is not None
                and isinstance(
                    (payload := json.loads(item.payload_json)), dict
                )
                and payload.get("market_engine_binding") is not None
            }
            market_engine_bindings = {
                order_id: json.loads(intent.payload_json)[
                    "market_engine_binding"
                ]
                for order_id, intent in market_engine_intents.items()
            }
            cross_symbol_tag_prefixes = tuple(
                session.scalars(
                    select(CrossSymbolAggregateLeg.client_tag)
                    .join(
                        CrossSymbolAggregateGroup,
                        CrossSymbolAggregateGroup.id
                        == CrossSymbolAggregateLeg.aggregate_group_id,
                    )
                    .where(
                        CrossSymbolAggregateGroup.source_run_id == run_id
                    )
                ).all()
            )
            # Target-leg orders belong to another run but share the same
            # account namespace.  Include every known cross-symbol leg prefix;
            # client tags are globally unique and bounded by schema.
            cross_symbol_tag_prefixes += tuple(
                session.scalars(
                    select(CrossSymbolAggregateLeg.client_tag).where(
                        CrossSymbolAggregateLeg.cycle_id.in_(
                            select(SideCycle.id).where(
                                SideCycle.run_id == run_id
                            )
                        )
                    )
                ).all()
            )
        emergency_orders: list[ManagedOrder] = []
        for order in orders:
            if any(
                order.client_tag.startswith(prefix)
                for prefix in cross_symbol_tag_prefixes
            ):
                continue
            reason = {
                "initial": "initial_fill",
                "replenishment": "replenishment_fill",
                "base_refill": "base_refill_fill",
                "take_profit": "take_profit_fill",
                "cross_take_profit": "cross_take_profit_fill",
                "emergency_close": "cycle_stopped",
            }.get(order.purpose)
            if reason is None:
                continue
            if order.purpose in {"base_refill", "cross_take_profit"}:
                continue
            market_engine_intent = market_engine_intents.get(order.id)
            if (
                order.status == "partially_filled"
                and market_engine_intent is None
            ):
                continue
            if market_engine_intent is not None and await self._apply_market_engine_cross_symbol_order(
                run_id,
                order,
                market_engine_intent,
                market_engine_bindings[order.id],
            ):
                continue
            event_key = (
                f"order:{order.id}:cumulative:"
                f"{_compact_decimal(order.filled_quantity)}:ledger:{order.purpose}"
                if market_engine_intent is not None
                else f"order:{order.id}:ledger:{order.purpose}"
            )
            if self._audit.event_exists(
                run_id,
                reason=reason,
                event_key=event_key,
            ):
                continue
            if (
                order.status != "partially_filled"
                and order.filled_quantity != order.terminal_fill_quantity
            ):
                await self._recover_completed_order_fill(order.id)
                with self._database.session() as session:
                    refreshed = session.get(ManagedOrder, order.id)
                    if refreshed is None:
                        raise LiveExecutionError("completed_fill_order_missing")
                    session.expunge(refreshed)
                order = refreshed
            if order.purpose in {"initial", "replenishment"}:
                if order.status != "partially_filled":
                    self._repository.apply_entry_order_completion(
                        order.side_cycle_id, order.id
                    )
            elif order.purpose == "take_profit":
                self._repository.allocate_executable_batch_exit(
                    order.side_cycle_id,
                    order.id,
                    order.filled_quantity,
                    size_step=Decimal("1"),
                    allow_partial_market_engine=(market_engine_intent is not None),
                )
                await self._cancel_active_price_orders(
                    run_id, side=order.side, purpose="replenishment"
                )
            elif order.purpose == "cross_take_profit":
                with self._database.session() as session:
                    confirmed = list(
                        session.scalars(
                            select(ExecutionFill)
                            .where(ExecutionFill.managed_order_id == order.id)
                            .order_by(ExecutionFill.id)
                        ).all()
                    )
                for fill in confirmed:
                    self._repository.apply_confirmed_cross_aggregate_fill(
                        order.id,
                        fill.quantity,
                        (
                            f"gate-trade:{fill.source_namespace}:"
                            f"{fill.gate_trade_id}"
                        ),
                    )
            elif order.purpose == "base_refill":
                with self._database.session() as session:
                    confirmed = list(
                        session.scalars(
                            select(ExecutionFill)
                            .where(ExecutionFill.managed_order_id == order.id)
                            .order_by(ExecutionFill.id)
                        ).all()
                    )
                for fill in confirmed:
                    self._repository.apply_confirmed_base_refill(
                        order.id,
                        fill.quantity,
                        fill.price,
                        (
                            f"gate-trade:{fill.source_namespace}:"
                            f"{fill.gate_trade_id}"
                        ),
                    )
            elif order.purpose == "emergency_close":
                self._repository.allocate_emergency_close(
                    order.side_cycle_id, order.id
                )
                emergency_orders.append(order)
                continue
            else:
                continue
            recorded = await self._record_position_event(
                run_id,
                reason=reason,
                event_key=event_key,
            )
            if recorded:
                self._notify_position_change(order.id)
        for order in emergency_orders:
            recorded = await self._record_position_event(
                run_id,
                reason="cycle_stopped",
                event_key=f"order:{order.id}:ledger:{order.purpose}",
            )
            if recorded:
                self._notify_position_change(order.id)

    async def _assert_position_ledger_match(
        self,
        run_id: int,
        *,
        reconcile_run: StrategyRun | None = None,
    ) -> None:
        if reconcile_run is not None and reconcile_run.id != run_id:
            raise ValueError("reconcile run identity differs from ledger run")
        for attempt in range(20):
            with self._database.session() as session:
                cycles = {
                    item.side: item.id
                    for item in session.scalars(
                        select(SideCycle).where(SideCycle.run_id == run_id)
                    ).all()
                }
                ledger = {}
                for side in ("long", "short"):
                    ledger[side] = sum(
                        session.scalars(
                            select(VirtualBatch.remaining_quantity).where(
                                VirtualBatch.side_cycle_id == cycles[side]
                            )
                        ).all(),
                        Decimal("0"),
                    )
            positions = await self._positions()
            if (
                positions[Side.LONG] == ledger["long"]
                and positions[Side.SHORT] == ledger["short"]
            ):
                return
            # A Gate price-triggered order can fill immediately after the step's
            # first reconciliation.  Refresh durable orders and fills during the
            # existing bounded visibility window before declaring a mismatch.
            if reconcile_run is not None and attempt % 4 == 0:
                await self._reconcile_price_orders(reconcile_run)
                await self._process_completed_orders(run_id)
            if attempt < 19:
                await self._sleep(0.25)
        await self._record_position_event(
            run_id,
            reason="position_mismatch",
            event_key=(
                f"mismatch:run-{run_id}:local-long-{ledger['long']}:"
                f"local-short-{ledger['short']}:gate-long-{positions[Side.LONG]}:"
                f"gate-short-{positions[Side.SHORT]}"
            ),
        )
        raise LiveExecutionError("position_ledger_mismatch")


__all__ = [
    "LiveExecutionError",
    "LiveExecutionNotificationSink",
    "LiveStrategyWorker",
]
