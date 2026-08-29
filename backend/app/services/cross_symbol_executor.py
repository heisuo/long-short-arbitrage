"""Source-owned execution of frozen cross-symbol aggregate exits."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
import inspect
from typing import Literal, Protocol

from sqlalchemy import select

from app.core.database import Database
from app.domain.execution.group_aggregation import (
    combined_profit_rate,
    minimum_target_contract_is_safe,
)
from app.domain.execution.pricing import validated_execution_decimal
from app.domain.execution.types import PnlLeg, Side
from app.models import (
    CrossSymbolAggregateLeg,
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyGroupTakeProfitTier,
    StrategyRun,
)
from app.services.aggregate_metric_checkpoint import AggregateMetricCheckpoint
from app.services.cross_symbol_price_index import (
    AggregateMetric,
    LinearAggregateFormula,
)
from app.services.group_aggregation_repository import (
    GroupAggregationConflict,
    GroupAggregationRepository,
)
from app.services.live_market_hub import LiveMarketHub
from app.services.order_reconciler import FillRecoveryRequest, OrdinaryCreateRequest


class CrossSymbolExecutionError(RuntimeError):
    """A frozen two-leg exit cannot safely progress."""


class CrossSymbolOwnershipError(CrossSymbolExecutionError):
    """Only the profitable source symbol executor may submit both legs."""


@dataclass(frozen=True, slots=True)
class CrossSymbolFill:
    fill_id: str
    quantity: Decimal
    price: Decimal
    source_namespace: str = "cross-symbol"

    def __post_init__(self) -> None:
        if not isinstance(self.fill_id, str) or not 1 <= len(self.fill_id) <= 80:
            raise ValueError("cross-symbol fill id is invalid")
        validated_execution_decimal("fill quantity", self.quantity)
        validated_execution_decimal("fill price", self.price)
        if (
            not isinstance(self.source_namespace, str)
            or not 1 <= len(self.source_namespace) <= 80
            or not self.source_namespace.isascii()
        ):
            raise ValueError("cross-symbol fill namespace is invalid")


@dataclass(frozen=True, slots=True)
class CrossSymbolMarketOrder:
    aggregate_group_id: int
    leg_id: int
    role: Literal["source", "target"]
    run_id: int
    cycle_id: int
    contract: str
    side: Literal["long", "short"]
    quantity: Decimal
    client_tag: str
    owner_symbol: str
    reduce_only: bool = True
    tif: Literal["ioc"] = "ioc"
    price: Decimal = Decimal("0")


@dataclass(frozen=True, slots=True)
class CrossSymbolDispatchResult:
    status: Literal["terminal", "unknown", "rejected"]
    gate_order_id: str | None
    fills: tuple[CrossSymbolFill, ...] = ()

    def __post_init__(self) -> None:
        if self.status not in {"terminal", "unknown", "rejected"}:
            raise ValueError("cross-symbol dispatch status is invalid")
        if not isinstance(self.fills, tuple) or any(
            not isinstance(item, CrossSymbolFill) for item in self.fills
        ):
            raise ValueError("cross-symbol dispatch fills are invalid")
        if self.status == "unknown" and self.fills:
            raise ValueError("unknown dispatch cannot claim fills")


@dataclass(frozen=True, slots=True)
class CrossSymbolDecisionObservation:
    """Frozen Python cross-symbol evidence captured before any durable mutation."""

    group: object
    metric: AggregateMetric
    source_quote: object
    target_quote: object
    receive_sequence: int
    observed_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.metric, AggregateMetric):
            raise ValueError("cross-symbol decision metric is invalid")
        if type(self.receive_sequence) is not int or self.receive_sequence < 1:
            raise ValueError("cross-symbol decision sequence is invalid")
        if not isinstance(self.observed_at, datetime) or self.observed_at.tzinfo is None:
            raise ValueError("cross-symbol decision time is invalid")


@dataclass(slots=True)
class _AggregateTracker:
    formula: LinearAggregateFormula
    source_run_id: int
    tiers: tuple[tuple[int, Decimal, Decimal], ...]
    peak_profit_rate: Decimal
    active_tier: int | None
    trigger_profit_rate: Decimal | None

    @staticmethod
    def _quantize(value: Decimal) -> Decimal:
        with localcontext(Context(prec=80, rounding=ROUND_HALF_EVEN)):
            quantized = value.quantize(Decimal("0.000000000000000001"))
        return Decimal("0") if quantized == 0 else quantized

    def advance(self, metric: AggregateMetric) -> tuple[AggregateMetric, bool]:
        if metric.rate > self.peak_profit_rate:
            self.peak_profit_rate = metric.rate
        reached = [
            tier
            for tier in self.tiers
            if self.peak_profit_rate >= tier[1]
        ]
        if reached:
            tier_no, _activation, drawdown = reached[-1]
            self.active_tier = tier_no
            self.trigger_profit_rate = self._quantize(
                self.peak_profit_rate
                * (Decimal("100") - drawdown)
                / Decimal("100")
            )
        else:
            self.active_tier = None
            self.trigger_profit_rate = None
        tracked = replace(
            metric,
            active_tier=self.active_tier,
            peak_profit_rate=self.peak_profit_rate,
            trigger_profit_rate=self.trigger_profit_rate,
        )
        should_fire = (
            self.active_tier is not None
            and self.trigger_profit_rate is not None
            and metric.rate <= self.trigger_profit_rate
        )
        return tracked, should_fire


class CrossSymbolDispatcher(Protocol):
    async def submit(self, order: CrossSymbolMarketOrder) -> CrossSymbolDispatchResult: ...


class ReconciledCrossSymbolDispatcher:
    """Adapter from frozen legs to the existing repository-first Gate writer."""

    def __init__(
        self,
        *,
        database: Database,
        execution_repository,
        reconciler,
        holder_id: str,
    ) -> None:
        if not isinstance(database, Database):
            raise ValueError("cross-symbol dispatcher database is invalid")
        if not callable(getattr(execution_repository, "prepare_ordinary_order_create", None)):
            raise ValueError("cross-symbol execution repository is invalid")
        if not callable(getattr(reconciler, "submit_ordinary_create", None)):
            raise ValueError("cross-symbol reconciler is invalid")
        if not isinstance(holder_id, str) or not holder_id:
            raise ValueError("cross-symbol holder is invalid")
        self._database = database
        self._execution_repository = execution_repository
        self._reconciler = reconciler
        self._holder_id = holder_id

    @staticmethod
    def _terminal_dispatch_result(
        managed_orders,
        execution_fills,
        *,
        fallback_gate_order_id: str | None,
    ) -> CrossSymbolDispatchResult:
        orders = tuple(managed_orders)
        raw_fills = tuple(execution_fills)
        gate_order_id = next(
            (
                item.gate_order_id
                for item in reversed(orders)
                if item.gate_order_id is not None
            ),
            fallback_gate_order_id,
        )
        if not orders or any(
            item.status not in {"filled", "canceled"}
            or item.terminal_fill_quantity is None
            or item.filled_quantity != item.terminal_fill_quantity
            for item in orders
        ):
            return CrossSymbolDispatchResult("unknown", gate_order_id)
        expected = sum(
            (item.terminal_fill_quantity for item in orders), Decimal("0")
        )
        actual = sum((item.quantity for item in raw_fills), Decimal("0"))
        if actual != expected:
            return CrossSymbolDispatchResult("unknown", gate_order_id)
        fills = tuple(
            CrossSymbolFill(
                fill_id=item.gate_trade_id,
                quantity=item.quantity,
                price=item.price,
                source_namespace=getattr(
                    item, "source_namespace", "cross-symbol"
                ),
            )
            for item in raw_fills
        )
        return CrossSymbolDispatchResult("terminal", gate_order_id, fills)

    def _request(self, order: CrossSymbolMarketOrder) -> OrdinaryCreateRequest:
        with self._database.session() as session:
            run = session.get(StrategyRun, order.run_id)
            cycle = session.get(SideCycle, order.cycle_id)
            if run is None or cycle is None or cycle.run_id != run.id:
                raise CrossSymbolExecutionError("aggregate order run is invalid")
            run_version = run.version
        return OrdinaryCreateRequest(
            run_id=order.run_id,
            side_cycle_id=order.cycle_id,
            expected_run_version=run_version,
            operation=f"{order.side}_close",
            purpose="take_profit",
            client_tag=order.client_tag,
            requested_quantity=order.quantity,
            reduce_only=True,
            idempotency_key=(
                f"cross-symbol:{order.aggregate_group_id}:{order.role}:"
                f"{order.client_tag}"
            ),
            holder_id=self._holder_id,
            layer_no=0,
            market_order_slip_ratio=Decimal("0.01"),
        )

    async def prepare_pair(self, orders: tuple[CrossSymbolMarketOrder, ...]) -> None:
        """Persist every currently required child intent before the first POST."""

        requests = tuple(self._request(order) for order in orders)
        for request in requests:
            self._execution_repository.prepare_ordinary_order_create(
                request.run_id,
                request.side_cycle_id,
                expected_run_version=request.expected_run_version,
                operation=request.operation,
                purpose=request.purpose,
                client_tag=request.client_tag,
                requested_quantity=request.requested_quantity,
                reduce_only=request.reduce_only,
                market_order_slip_ratio=request.market_order_slip_ratio,
                idempotency_key=request.idempotency_key,
                layer_no=request.layer_no,
                attempt_no=request.attempt_no,
            )

    async def submit(self, order: CrossSymbolMarketOrder) -> CrossSymbolDispatchResult:
        request = self._request(order)
        result = await self._reconciler.submit_ordinary_create(request)
        if result.status != "completed":
            return CrossSymbolDispatchResult(
                status="unknown" if result.status == "pause_required" else "rejected",
                gate_order_id=result.gate_order_id,
            )
        recovery = await self._reconciler.recover_fills(
            FillRecoveryRequest(settle="usdt", contract=order.contract)
        )
        if recovery.status != "completed":
            return CrossSymbolDispatchResult(
                status="unknown", gate_order_id=result.gate_order_id
            )
        with self._database.session() as session:
            managed = session.scalar(
                select(ManagedOrder).where(ManagedOrder.client_tag == order.client_tag)
            )
            if managed is None:
                return CrossSymbolDispatchResult(
                    status="unknown", gate_order_id=result.gate_order_id
                )
            fills = tuple(
                session.scalars(
                    select(ExecutionFill)
                    .where(ExecutionFill.managed_order_id == managed.id)
                    .order_by(ExecutionFill.id.asc())
                )
            )
            gate_order_id = managed.gate_order_id or result.gate_order_id
        return self._terminal_dispatch_result(
            (managed,), fills, fallback_gate_order_id=gate_order_id
        )

    async def recover(
        self, aggregate_group_id: int, leg_id: int
    ) -> CrossSymbolDispatchResult:
        """Resolve prior attempts by durable client ID without sending a new POST."""

        with self._database.session() as session:
            leg = session.get(CrossSymbolAggregateLeg, leg_id)
            if leg is None or leg.aggregate_group_id != aggregate_group_id:
                raise CrossSymbolExecutionError("aggregate recovery leg is invalid")
            cycle = session.get(SideCycle, leg.cycle_id)
            run = session.get(StrategyRun, cycle.run_id) if cycle is not None else None
            if run is None:
                raise CrossSymbolExecutionError("aggregate recovery run is invalid")
            orders = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.source_namespace == run.source_namespace,
                        ManagedOrder.client_tag.startswith(leg.client_tag),
                    )
                    .order_by(ManagedOrder.id)
                ).all()
            )
            pairs = []
            for order in orders:
                intent = session.scalar(
                    select(ExecutionIntent)
                    .where(
                        ExecutionIntent.managed_order_id == order.id,
                        ExecutionIntent.kind == "create_ordinary",
                    )
                    .order_by(ExecutionIntent.id.desc())
                    .limit(1)
                )
                if intent is None:
                    raise CrossSymbolExecutionError(
                        "aggregate recovery intent is missing"
                    )
                pairs.append((intent.id, order.id))
            contract = leg.contract
        if not pairs:
            return CrossSymbolDispatchResult(status="unknown", gate_order_id=None)
        for intent_id, order_id in pairs:
            result = await self._reconciler.reconcile_order(intent_id, order_id)
            if result.status != "completed":
                return CrossSymbolDispatchResult(
                    status="unknown", gate_order_id=result.gate_order_id
                )
        recovery = await self._reconciler.recover_fills(
            FillRecoveryRequest(settle="usdt", contract=contract)
        )
        if recovery.status != "completed":
            return CrossSymbolDispatchResult(status="unknown", gate_order_id=None)
        with self._database.session() as session:
            refreshed = list(
                session.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.id.in_(tuple(order_id for _intent_id, order_id in pairs))
                    )
                    .order_by(ManagedOrder.id)
                ).all()
            )
            fills = tuple(
                session.scalars(
                    select(ExecutionFill)
                    .where(
                        ExecutionFill.managed_order_id.in_(
                            tuple(item.id for item in refreshed)
                        )
                    )
                    .order_by(ExecutionFill.id)
                ).all()
            )
            gate_order_id = next(
                (item.gate_order_id for item in reversed(refreshed) if item.gate_order_id),
                None,
            )
        return self._terminal_dispatch_result(
            refreshed, fills, fallback_gate_order_id=gate_order_id
        )


class CrossSymbolExecutor:
    """Submit source first, target second, and never release unproven locks."""

    def __init__(
        self,
        *,
        database: Database,
        repository: GroupAggregationRepository,
        market_hub: LiveMarketHub,
        owner_symbol_id: int,
        owner_contract: str,
        dispatcher: CrossSymbolDispatcher,
        clock: Callable[[], datetime] | None = None,
        decision_observer: Callable[[CrossSymbolDecisionObservation], object]
        | None = None,
        decision_completed_observer: Callable[
            [CrossSymbolDecisionObservation], object
        ]
        | None = None,
    ) -> None:
        if not isinstance(database, Database) or not isinstance(
            repository, GroupAggregationRepository
        ):
            raise ValueError("cross-symbol persistence dependencies are invalid")
        if type(owner_symbol_id) is not int or owner_symbol_id < 1:
            raise ValueError("cross-symbol owner id is invalid")
        if not isinstance(owner_contract, str) or not owner_contract:
            raise ValueError("cross-symbol owner contract is invalid")
        if not callable(getattr(dispatcher, "submit", None)):
            raise ValueError("cross-symbol dispatcher is invalid")
        if clock is not None and not callable(clock):
            raise ValueError("cross-symbol clock is invalid")
        if decision_observer is not None and not callable(decision_observer):
            raise ValueError("cross-symbol decision observer is invalid")
        if decision_completed_observer is not None and not callable(
            decision_completed_observer
        ):
            raise ValueError("cross-symbol completion observer is invalid")
        self._database = database
        self._repository = repository
        self._market_hub = market_hub
        self._owner_symbol_id = owner_symbol_id
        self._owner_contract = owner_contract
        self._dispatcher = dispatcher
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._decision_observer = decision_observer
        self._decision_completed_observer = decision_completed_observer
        self._checkpoint = AggregateMetricCheckpoint(
            sink=repository,
            interval=timedelta(seconds=1),
        )
        self._trackers: dict[int, _AggregateTracker] = {}
        self._invalid_snapshot_versions: dict[int, int] = {}
        self._tier_cache: dict[
            tuple[int, int], tuple[tuple[int, Decimal, Decimal], ...]
        ] = {}

    def _discard_snapshot_state(
        self, group_id: int, *, snapshot_version: int | None = None
    ) -> None:
        self._checkpoint.discard(group_id)
        self._trackers.pop(group_id, None)
        if snapshot_version is not None:
            self._invalid_snapshot_versions[group_id] = snapshot_version

    def _snapshot_candidate_is_current(
        self,
        group,
        *,
        quote_sequence: int,
        observed_at: datetime,
        source_quote,
        target_quote,
    ) -> bool:
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise CrossSymbolExecutionError(
                "aggregate validation clock must be timezone-aware"
            )
        now = now.astimezone(timezone.utc)
        received = [observed_at.astimezone(timezone.utc)]
        for quote in (source_quote, target_quote):
            quote_received = getattr(quote, "received_at", None)
            if isinstance(quote_received, datetime) and quote_received.tzinfo is not None:
                received.append(quote_received.astimezone(timezone.utc))
        age = now - min(received)
        if age < timedelta(0) or age > timedelta(milliseconds=200):
            return False

        independent_sequences = tuple(
            value
            for value in (
                getattr(source_quote, "sequence", None),
                getattr(target_quote, "sequence", None),
            )
            if type(value) is int and value >= 1
        )
        if independent_sequences and quote_sequence != max(independent_sequences):
            return False

        current = self._repository.group(group.id)
        if current.status != "tracking":
            return False
        snapshot_matches = all(
            getattr(current, field) == getattr(group, field)
            for field in (
                "version",
                "config_version",
                "selection_version",
                "target_reference_version",
                "source_run_id",
                "source_batch_id",
                "target_cycle_id",
                "source_quantity",
                "target_quantity",
            )
        )
        return snapshot_matches and self._repository.tracking_plan_is_current(
            group.id, expected_version=group.version
        )

    def _tiers(self, strategy_group_id: int, config_version: int):
        key = (strategy_group_id, config_version)
        cached = self._tier_cache.get(key)
        if cached is not None:
            return cached
        with self._database.session() as session:
            rows = tuple(
                session.scalars(
                    select(StrategyGroupTakeProfitTier)
                    .where(StrategyGroupTakeProfitTier.group_id == strategy_group_id)
                    .order_by(StrategyGroupTakeProfitTier.tier_no.asc())
                )
            )
        if len(rows) != 4 or [item.tier_no for item in rows] != [1, 2, 3, 4]:
            raise GroupAggregationConflict(
                "aggregate take-profit tiers are incomplete"
            )
        tiers = tuple(
            (
                item.tier_no,
                item.activation_profit_rate,
                item.peak_drawdown_rate,
            )
            for item in rows
        )
        self._tier_cache[key] = tiers
        return tiers

    @staticmethod
    async def _notify_shadow_observer(callback, observation) -> None:
        if callback is None:
            return
        try:
            result = callback(observation)
            if inspect.isawaitable(result):
                result = await result
            if result is not None:
                raise RuntimeError("cross-symbol shadow observer returned a value")
        except Exception:
            # Python remains authoritative; the production wrapper closes the
            # promotion gate before any callback failure returns here.
            pass

    def flush_metrics(self) -> int:
        return self._checkpoint.flush_all()

    def _tracker(self, group) -> _AggregateTracker:
        current = self._trackers.get(group.id)
        if (
            current is not None
            and current.formula.group_version == group.version
            and current.source_run_id == group.source_run_id
        ):
            return current
        tracker = _AggregateTracker(
            formula=LinearAggregateFormula.from_group(group),
            source_run_id=group.source_run_id,
            tiers=self._tiers(group.strategy_group_id, group.config_version),
            peak_profit_rate=group.peak_profit_rate,
            active_tier=group.active_tier,
            trigger_profit_rate=group.trigger_profit_rate,
        )
        self._trackers[group.id] = tracker
        return tracker

    def _run_id(self, cycle_id: int) -> int:
        with self._database.session() as session:
            cycle = session.get(SideCycle, cycle_id)
            if cycle is None or session.get(StrategyRun, cycle.run_id) is None:
                raise CrossSymbolExecutionError("aggregate run context is missing")
            return cycle.run_id

    @staticmethod
    def _close_price(side: str, quote) -> Decimal:
        value = quote.bid if side == "long" else quote.ask
        return validated_execution_decimal("executable close price", value)

    @staticmethod
    def _client_tag(base: str, version: int) -> str:
        suffix = f"-a{version}"
        return f"{base[: 30 - len(suffix)]}{suffix}"

    def _order(self, group, role: Literal["source", "target"]):
        leg = self._repository.leg(group.id, role)
        if leg.status == "filled":
            return None
        if leg.status in {"unknown", "error"}:
            return None
        if leg.status not in {"prepared", "partially_filled", "submitted", "canceled"}:
            raise CrossSymbolExecutionError("aggregate leg lifecycle is invalid")
        if leg.status != "prepared":
            return None
        remaining = leg.planned_quantity - leg.filled_quantity
        return CrossSymbolMarketOrder(
            aggregate_group_id=group.id,
            leg_id=leg.id,
            role=role,
            run_id=(group.source_run_id if role == "source" else self._run_id(leg.cycle_id)),
            cycle_id=leg.cycle_id,
            contract=leg.contract,
            side=leg.side,
            quantity=remaining,
            client_tag=self._client_tag(leg.client_tag, leg.version),
            owner_symbol=self._owner_contract,
        )

    async def _submit_leg(
        self,
        group,
        role: Literal["source", "target"],
        order: CrossSymbolMarketOrder | None,
    ) -> bool:
        leg = self._repository.leg(group.id, role)
        if leg.status == "filled":
            return True
        if order is None:
            return False
        self._market_hub.assert_fresh(
            (group.source_contract, group.target_contract)
        )
        submitted = self._repository.mark_leg_submission(
            leg.id, status="submitted"
        )
        try:
            result = self._dispatcher.submit(order)
            if inspect.isawaitable(result):
                result = await result
        except Exception:
            self._repository.mark_leg_submission(leg.id, status="unknown")
            return False
        if not isinstance(result, CrossSymbolDispatchResult):
            self._repository.mark_leg_submission(leg.id, status="unknown")
            return False
        if result.status == "unknown":
            self._repository.mark_leg_submission(leg.id, status="unknown")
            return False
        if result.status == "rejected":
            self._repository.mark_leg_submission(leg.id, status="error")
            return False
        if result.gate_order_id is not None:
            submitted = self._repository.mark_leg_submission(
                leg.id,
                status="submitted",
                gate_order_id=result.gate_order_id,
            )
        for fill in result.fills:
            submitted = self._repository.apply_leg_fill(
                leg.id,
                fill_id=fill.fill_id,
                quantity=fill.quantity,
                price=fill.price,
                source_namespace=fill.source_namespace,
            )
        current = self._repository.leg(group.id, role)
        if current.status == "filled":
            return True
        self._repository.prepare_leg_retry(
            current.id, expected_version=current.version
        )
        return False

    async def fire(self, group_id: int, *, expected_version: int | None = None) -> str:
        group = self._repository.group(group_id)
        if expected_version is not None and group.version != expected_version:
            raise GroupAggregationConflict("aggregate group version conflict")
        if (
            group.owner_symbol_id != self._owner_symbol_id
            or group.source_contract != self._owner_contract
        ):
            raise CrossSymbolOwnershipError(
                "aggregate can only be submitted by its source executor"
            )
        source_leg = self._repository.leg(group.id, "source")
        target_leg = self._repository.leg(group.id, "target")
        if source_leg.status == "filled" and target_leg.status == "filled":
            self._repository.complete_group(group.id)
            return "completed"
        contracts = (group.source_contract, group.target_contract)

        if group.status == "tracking":
            self._market_hub.assert_fresh(contracts)
            target_quote = self._market_hub.quote(group.target_contract)
            if target_quote is None:
                raise CrossSymbolExecutionError("target quote is unavailable")
            if not minimum_target_contract_is_safe(
                source_notional_usdt=group.source_notional_usdt,
                target_contract_multiplier=group.target_contract_multiplier,
                target_close_price=self._close_price(group.target_side, target_quote),
            ):
                self._repository.cancel_tracking_group(
                    group.id, expected_version=group.version
                )
                return "normal_take_profit"
            group = self._repository.freeze_and_lock(
                group.id, expected_version=group.version
            )
        if group.status == "completed":
            return "completed"
        if group.status not in {"prepared", "submitting", "draining"}:
            return "recovery_required"

        source_order = self._order(group, "source")
        target_order = self._order(group, "target")
        pending_orders = tuple(
            item for item in (source_order, target_order) if item is not None
        )
        prepare_pair = getattr(self._dispatcher, "prepare_pair", None)
        if pending_orders and callable(prepare_pair):
            prepared = prepare_pair(pending_orders)
            if inspect.isawaitable(prepared):
                await prepared

        source_complete = await self._submit_leg(group, "source", source_order)
        # A known rejection sends no target order. Unknown/partial source state
        # keeps the frozen hedge plan and may still submit its target leg once.
        source = self._repository.leg(group.id, "source")
        if source.status == "error":
            return "recovery_required"
        target_complete = await self._submit_leg(group, "target", target_order)
        if source_complete and target_complete:
            self._repository.complete_group(group.id)
            return "completed"
        return "recovery_required"

    async def recover(self, group_id: int) -> str:
        group = self._repository.group(group_id)
        if (
            group.owner_symbol_id != self._owner_symbol_id
            or group.source_contract != self._owner_contract
        ):
            raise CrossSymbolOwnershipError(
                "aggregate can only be recovered by its source executor"
            )
        recover = getattr(self._dispatcher, "recover", None)
        if not callable(recover):
            return await self.fire(group.id)
        for role in ("source", "target"):
            leg = self._repository.leg(group.id, role)
            if leg.status in {"filled", "prepared", "pending", "error"}:
                continue
            result = recover(group.id, leg.id)
            if inspect.isawaitable(result):
                result = await result
            if not isinstance(result, CrossSymbolDispatchResult):
                self._repository.mark_leg_submission(leg.id, status="unknown")
                return "recovery_required"
            if result.status != "terminal":
                if leg.status != "unknown":
                    self._repository.mark_leg_submission(leg.id, status="unknown")
                return "recovery_required"
            for fill in result.fills:
                self._repository.apply_leg_fill(
                    leg.id,
                    fill_id=fill.fill_id,
                    quantity=fill.quantity,
                    price=fill.price,
                    source_namespace=fill.source_namespace,
                )
            current = self._repository.leg(group.id, role)
            if current.status != "filled":
                self._repository.prepare_leg_retry(
                    current.id, expected_version=current.version
                )
        return await self.fire(group.id)

    async def on_market_change(
        self,
        group_id: int,
        source_run_id: int,
        *,
        group_snapshot=None,
        quote_sequence: int = 0,
        decision_receive_sequence: int | None = None,
        observed_at: datetime | None = None,
    ) -> str:
        group = group_snapshot or self._repository.group(group_id)
        if group.id != group_id:
            raise CrossSymbolOwnershipError("aggregate snapshot identity conflicts")
        if group.source_run_id != source_run_id:
            raise CrossSymbolOwnershipError("aggregate source run ownership conflicts")
        invalid_version = self._invalid_snapshot_versions.get(group.id)
        if invalid_version is not None:
            if group.version == invalid_version:
                return "stale"
            del self._invalid_snapshot_versions[group.id]
        if (
            group.owner_symbol_id != self._owner_symbol_id
            or group.source_contract != self._owner_contract
        ):
            raise CrossSymbolOwnershipError(
                "aggregate can only be tracked by its source executor"
            )
        if group.status != "tracking":
            return await self.recover(group.id)
        self._market_hub.assert_fresh(
            (group.source_contract, group.target_contract)
        )
        source_quote = self._market_hub.quote(group.source_contract)
        target_quote = self._market_hub.quote(group.target_contract)
        if source_quote is None or target_quote is None:
            raise CrossSymbolExecutionError("aggregate quote is unavailable")
        if group_snapshot is not None:
            if type(quote_sequence) is not int or quote_sequence < 0:
                raise CrossSymbolExecutionError("aggregate quote sequence is invalid")
            observed = observed_at or self._clock()
            if not isinstance(observed, datetime) or observed.tzinfo is None:
                raise CrossSymbolExecutionError(
                    "aggregate quote timestamp must be timezone-aware"
                )
            tracker = self._tracker(group)
            metric = replace(
                tracker.formula.evaluate(
                    self._close_price(group.source_side, source_quote),
                    self._close_price(group.target_side, target_quote),
                ),
                quote_sequence=quote_sequence,
                observed_at=observed,
            )
            metric, should_fire = tracker.advance(metric)
            self._checkpoint.offer(metric)
            if should_fire:
                if not self._snapshot_candidate_is_current(
                    group,
                    quote_sequence=quote_sequence,
                    observed_at=observed,
                    source_quote=source_quote,
                    target_quote=target_quote,
                ):
                    self._discard_snapshot_state(
                        group.id, snapshot_version=group.version
                    )
                    return "stale"
                observation = None
                if (
                    self._decision_observer is not None
                    or self._decision_completed_observer is not None
                ):
                    observation = CrossSymbolDecisionObservation(
                        group=group,
                        metric=metric,
                        source_quote=source_quote,
                        target_quote=target_quote,
                        receive_sequence=decision_receive_sequence,
                        observed_at=observed,
                    )
                try:
                    await self._notify_shadow_observer(
                        self._decision_observer, observation
                    )
                    if not self._snapshot_candidate_is_current(
                        group,
                        quote_sequence=quote_sequence,
                        observed_at=observed,
                        source_quote=source_quote,
                        target_quote=target_quote,
                    ):
                        self._discard_snapshot_state(
                            group.id, snapshot_version=group.version
                        )
                        return "stale"
                    if not self._repository.write_metric(metric):
                        self._discard_snapshot_state(
                            group.id, snapshot_version=group.version
                        )
                        return "stale"
                    self._checkpoint.discard(group.id)
                    try:
                        result = await self.fire(
                            group.id, expected_version=metric.group_version
                        )
                    except GroupAggregationConflict:
                        self._discard_snapshot_state(
                            group.id, snapshot_version=group.version
                        )
                        return "stale"
                    if result != "tracking":
                        self._discard_snapshot_state(
                            group.id, snapshot_version=group.version
                        )
                    return result
                finally:
                    await self._notify_shadow_observer(
                        self._decision_completed_observer, observation
                    )
            self._checkpoint.flush_due(self._clock())
            return "tracking"
        metrics = combined_profit_rate(
            source=PnlLeg(
                side=Side(group.source_side),
                quantity=group.source_quantity,
                contract_multiplier=group.source_contract_multiplier,
                entry_price=group.source_entry_price,
                close_price=self._close_price(group.source_side, source_quote),
            ),
            target=PnlLeg(
                side=Side(group.target_side),
                quantity=group.target_quantity,
                contract_multiplier=group.target_contract_multiplier,
                entry_price=group.target_reference_price,
                close_price=self._close_price(group.target_side, target_quote),
            ),
        )
        _updated, should_fire = self._repository.advance_tracking_metrics(
            group.id,
            expected_version=group.version,
            source_pnl_usdt=metrics.source_pnl_usdt,
            target_pnl_usdt=metrics.target_pnl_usdt,
            combined_pnl_usdt=metrics.combined_pnl_usdt,
            current_profit_rate=metrics.rate,
        )
        if should_fire:
            return await self.fire(group.id)
        return "tracking"


__all__ = [
    "CrossSymbolDispatchResult",
    "CrossSymbolDecisionObservation",
    "CrossSymbolExecutionError",
    "CrossSymbolExecutor",
    "CrossSymbolFill",
    "CrossSymbolMarketOrder",
    "CrossSymbolOwnershipError",
    "ReconciledCrossSymbolDispatcher",
]
