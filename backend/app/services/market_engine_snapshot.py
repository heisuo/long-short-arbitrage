"""Authoritative, secret-free state snapshots for the Rust market engine."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext

from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from app.core.database import Database
from app.models import (
    ApiConnection,
    ContractCache,
    CrossAggregateGroup,
    CrossSymbolAggregateGroup,
    CrossSymbolBatchAllocation,
    ExecutionCycleRuntime,
    ExecutionIntent,
    ExecutionQuantityLock,
    ExecutionRunRuntime,
    GroupTargetSelection,
    PositionAuditSnapshot,
    SideCycle,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
)
from app.services.market_engine_protocol import (
    AggregateDependencySnapshot,
    ContractMetadataSnapshot,
    CrossSymbolAggregateSnapshot,
    CrossSymbolAllocationSnapshot,
    CrossSymbolLegSnapshot,
    CycleTrackerSnapshot,
    PendingIntentSnapshot,
    PendingOrderLockSnapshot,
    PositionSnapshot,
    QuantityLockSnapshot,
    RunTrackerSnapshot,
    SameSymbolAggregateSnapshot,
    SameSymbolAllocationSnapshot,
    SideCycleSnapshot,
    StateSnapshot,
    StrategyRuleSnapshot,
    StrategyRunSnapshot,
    StrategySymbolSnapshot,
    TakeProfitTierSnapshot,
    TargetSelectionSnapshot,
    VirtualBatchSnapshot,
    canonical_decimal_text,
)
from app.services.strategy_groups import ACTIVE_GROUP_SYMBOL_STATES


_PROTECTED_RUN_STATUSES = frozenset(
    {"starting", "running", "paused", "reconciling", "error"}
)
_UNRESOLVED_ORDER_STATUSES = frozenset(
    {"prepared", "submitted", "open", "partially_filled", "cancel_pending", "unknown"}
)
_UNRESOLVED_INTENT_STATUSES = frozenset(
    {"prepared", "dispatching", "submitted", "unknown"}
)
_ACTIVE_SAME_SYMBOL_AGGREGATE_STATUSES = frozenset(
    {"planned", "prepared", "active", "draining"}
)
_ACTIVE_CROSS_SYMBOL_AGGREGATE_STATUSES = frozenset(
    {"tracking", "prepared", "submitting", "draining"}
)
_ACTIVE_QUANTITY_LOCK_STATUSES = frozenset({"active", "error"})
_QUANTIZER = Decimal("0.000000000000000001")


class MarketEngineSnapshotError(RuntimeError):
    """The durable state cannot be represented as one safe engine snapshot."""


def _decimal(value: Decimal | None, *, field: str) -> str | None:
    if value is None:
        return None
    try:
        return canonical_decimal_text(value)
    except ValueError as error:
        raise MarketEngineSnapshotError(
            f"{field} is not valid execution decimal metadata"
        ) from error


def _milliseconds(value: datetime | None) -> int | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise MarketEngineSnapshotError("tracker timestamp is not timezone-aware")
    return int(value.astimezone(timezone.utc).timestamp() * 1000)


def _weighted_position(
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
    return total, average


class MarketEngineSnapshotBuilder:
    """Build a complete immutable view in one database read transaction."""

    def __init__(self, database: Database) -> None:
        if not isinstance(database, Database):
            raise ValueError("market engine snapshot database is invalid")
        self._database = database

    def build(self, group_id: int, generation: str) -> StateSnapshot:
        if type(group_id) is not int or group_id < 1:
            raise ValueError("strategy group id is invalid")
        if not isinstance(generation, str) or not generation:
            raise ValueError("engine generation is invalid")
        with self._database.session() as session:
            with session.begin():
                return self._build_in_transaction(session, group_id, generation)

    def _build_in_transaction(
        self, session: Session, group_id: int, generation: str
    ) -> StateSnapshot:
        group = session.scalar(
            select(StrategyGroup)
            .options(
                selectinload(StrategyGroup.symbols).selectinload(
                    StrategyGroupSymbol.strategy
                ),
                selectinload(StrategyGroup.replenishment_rules),
                selectinload(StrategyGroup.take_profit_tiers),
            )
            .where(StrategyGroup.id == group_id)
        )
        if group is None:
            raise MarketEngineSnapshotError("strategy group does not exist")
        environment = session.scalar(
            select(ApiConnection.environment).where(
                ApiConnection.id == group.api_connection_id
            )
        )
        if environment not in {"live", "testnet"}:
            raise MarketEngineSnapshotError("strategy group execution environment is invalid")

        symbols = sorted(group.symbols, key=lambda item: item.id)
        if not symbols:
            raise MarketEngineSnapshotError("strategy group has no symbols")
        symbol_by_strategy = {item.strategy_id: item for item in symbols}
        if len(symbol_by_strategy) != len(symbols):
            raise MarketEngineSnapshotError("strategy group symbol identity is ambiguous")
        strategy_ids = tuple(symbol_by_strategy)

        runs = list(
            session.scalars(
                select(StrategyRun)
                .options(
                    selectinload(StrategyRun.side_cycles).selectinload(
                        SideCycle.batches
                    ),
                    selectinload(StrategyRun.orders),
                    selectinload(StrategyRun.intents),
                )
                .where(StrategyRun.strategy_id.in_(strategy_ids))
                .order_by(StrategyRun.id)
            ).all()
        )
        all_run_ids = tuple(item.id for item in runs)
        all_cycles = sorted(
            (cycle for run in runs for cycle in run.side_cycles),
            key=lambda item: item.id,
        )
        all_cycle_ids = tuple(item.id for item in all_cycles)

        run_tracker_rows = self._rows_by_id(
            session,
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id.in_(all_run_ids)
            )
            if all_run_ids
            else None,
        )
        cycle_tracker_rows = self._rows_by_id(
            session,
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id.in_(all_cycle_ids)
            )
            if all_cycle_ids
            else None,
        )
        run_trackers = {item.run_id: item for item in run_tracker_rows.values()}
        cycle_trackers = {
            item.side_cycle_id: item for item in cycle_tracker_rows.values()
        }
        latest_audit = self._latest_position_audits(session, all_run_ids)

        same_symbol_groups = (
            list(
                session.scalars(
                    select(CrossAggregateGroup)
                    .options(selectinload(CrossAggregateGroup.allocations))
                    .where(
                        CrossAggregateGroup.run_id.in_(all_run_ids),
                        CrossAggregateGroup.status.in_(
                            _ACTIVE_SAME_SYMBOL_AGGREGATE_STATUSES
                        ),
                    )
                    .order_by(CrossAggregateGroup.id)
                ).all()
            )
            if all_run_ids
            else []
        )
        cross_symbol_groups = list(
            session.scalars(
                select(CrossSymbolAggregateGroup)
                .options(selectinload(CrossSymbolAggregateGroup.legs))
                .where(
                    CrossSymbolAggregateGroup.strategy_group_id == group.id,
                    CrossSymbolAggregateGroup.status.in_(
                        _ACTIVE_CROSS_SYMBOL_AGGREGATE_STATUSES
                    ),
                )
                .order_by(CrossSymbolAggregateGroup.id)
            ).all()
        )
        cross_group_ids = tuple(item.id for item in cross_symbol_groups)
        cross_allocations = self._rows_by_id(
            session,
            select(CrossSymbolBatchAllocation).where(
                CrossSymbolBatchAllocation.aggregate_group_id.in_(cross_group_ids)
            )
            if cross_group_ids
            else None,
        )
        quantity_locks = list(
            session.scalars(
                select(ExecutionQuantityLock)
                .where(
                    ExecutionQuantityLock.strategy_group_id == group.id,
                    ExecutionQuantityLock.status.in_(_ACTIVE_QUANTITY_LOCK_STATUSES),
                )
                .order_by(ExecutionQuantityLock.id)
            ).all()
        )
        target_selections = list(
            session.scalars(
                select(GroupTargetSelection)
                .where(GroupTargetSelection.strategy_group_id == group.id)
                .order_by(GroupTargetSelection.id)
            ).all()
        )

        intents_by_order: dict[int, list[ExecutionIntent]] = defaultdict(list)
        pending_orders = []
        for run in runs:
            for intent in run.intents:
                if intent.managed_order_id is not None:
                    intents_by_order[intent.managed_order_id].append(intent)
            for order in run.orders:
                intents = intents_by_order.get(order.id, [])
                if order.status in _UNRESOLVED_ORDER_STATUSES or any(
                    item.status in _UNRESOLVED_INTENT_STATUSES for item in intents
                ):
                    pending_orders.append(order)
        pending_orders.sort(key=lambda item: item.id)

        local_positions: dict[int, dict[str, tuple[Decimal, Decimal | None]]] = {}
        nonzero_batch_run_ids: set[int] = set()
        for run in runs:
            grouped = {"long": [], "short": []}
            for cycle in run.side_cycles:
                for batch in cycle.batches:
                    if batch.remaining_quantity > 0:
                        grouped[cycle.side].append(
                            (batch.remaining_quantity, batch.average_price)
                        )
                        nonzero_batch_run_ids.add(run.id)
            local_positions[run.id] = {
                side: _weighted_position(grouped[side])
                for side in ("long", "short")
            }

        gate_position_run_ids = {
            run_id
            for run_id, audit in latest_audit.items()
            if audit.consistency_status != "unavailable"
            and any(
                value is not None and value != 0
                for value in (audit.gate_long_size, audit.gate_short_size)
            )
        }
        pending_run_ids = {item.run_id for item in pending_orders}
        cycle_run_id_by_id = {item.id: item.run_id for item in all_cycles}
        aggregate_run_ids = (
            {item.run_id for item in same_symbol_groups}
            | {item.source_run_id for item in cross_symbol_groups}
            | {
                cycle_run_id_by_id[item.target_cycle_id]
                for item in cross_symbol_groups
                if item.target_cycle_id in cycle_run_id_by_id
            }
            | {
                cycle_run_id_by_id[item.cycle_id]
                for item in quantity_locks
                if item.cycle_id in cycle_run_id_by_id
            }
        )
        protected_run_ids = {
            item.id for item in runs if item.status in _PROTECTED_RUN_STATUSES
        }
        relevant_run_ids = (
            protected_run_ids
            | nonzero_batch_run_ids
            | gate_position_run_ids
            | pending_run_ids
            | aggregate_run_ids
        )
        relevant_runs = [item for item in runs if item.id in relevant_run_ids]
        relevant_run_id_set = {item.id for item in relevant_runs}

        referenced_cycle_ids = {
            value
            for item in same_symbol_groups
            for value in (item.initiator_cycle_id, item.opposite_cycle_id)
        } | {
            value
            for item in cross_symbol_groups
            for value in (item.source_cycle_id, item.target_cycle_id)
        } | {item.cycle_id for item in quantity_locks}
        pending_cycle_ids = {item.side_cycle_id for item in pending_orders}
        nonzero_cycle_ids = {
            cycle.id
            for cycle in all_cycles
            if any(batch.remaining_quantity > 0 for batch in cycle.batches)
        }
        relevant_cycles = [
            cycle
            for cycle in all_cycles
            if cycle.run_id in relevant_run_id_set
            and (
                cycle.status != "complete"
                or cycle.id in referenced_cycle_ids
                or cycle.id in pending_cycle_ids
                or cycle.id in nonzero_cycle_ids
                or cycle.run_id in gate_position_run_ids
            )
        ]
        relevant_cycle_ids = {item.id for item in relevant_cycles}

        rolling_batch_ids = {
            tracker.rolling_base_batch_id
            for tracker in cycle_trackers.values()
            if tracker.side_cycle_id in relevant_cycle_ids
            and tracker.rolling_base_batch_id is not None
        }
        allocated_batch_ids = {
            allocation.batch_id
            for group_row in same_symbol_groups
            for allocation in group_row.allocations
        } | {item.batch_id for item in cross_allocations} | {
            item.source_batch_id for item in cross_symbol_groups
        }
        relevant_batches = sorted(
            (
                batch
                for cycle in relevant_cycles
                for batch in cycle.batches
                if batch.remaining_quantity > 0
                or batch.id in rolling_batch_ids
                or batch.id in allocated_batch_ids
            ),
            key=lambda item: item.id,
        )

        for run in relevant_runs:
            if run.id not in run_trackers:
                raise MarketEngineSnapshotError("run tracker state is incomplete")
        for cycle in relevant_cycles:
            if cycle.id not in cycle_trackers:
                raise MarketEngineSnapshotError("cycle tracker state is incomplete")

        desired_contracts = {
            item.contract
            for item in symbols
            if item.lifecycle_state in ACTIVE_GROUP_SYMBOL_STATES
        }
        desired_contracts.update(
            run.contract
            for run in relevant_runs
            if run.id
            in (nonzero_batch_run_ids | gate_position_run_ids | pending_run_ids)
        )
        for item in cross_symbol_groups:
            desired_contracts.update((item.source_contract, item.target_contract))
        desired_contracts.update(item.contract for item in quantity_locks)
        for item in same_symbol_groups:
            run = next((run for run in runs if run.id == item.run_id), None)
            if run is not None:
                desired_contracts.add(run.contract)
        desired = tuple(sorted(desired_contracts))
        metadata = self._contract_metadata(session, environment, desired)

        symbol_id_by_strategy = {
            item.strategy_id: item.id for item in symbols
        }
        run_by_id = {item.id: item for item in relevant_runs}

        snapshot = StateSnapshot(
            engine_generation=generation,
            strategy_group_id=group.id,
            config_version=group.config_version,
            state_version=group.version,
            group_status=group.status,
            cross_symbol_aggregate_enabled=group.cross_symbol_aggregate_enabled,
            desired_contracts=desired,
            replenishment_rules=tuple(
                StrategyRuleSnapshot(
                    id=item.id,
                    layer_no=item.layer_no,
                    quantity_multiple=self._required_decimal(
                        item.quantity_multiple, "replenishment quantity multiple"
                    ),
                    price_gap_rate=self._required_decimal(
                        item.price_gap_rate, "replenishment price gap"
                    ),
                    callback_rate=self._required_decimal(
                        item.callback_rate, "replenishment callback"
                    ),
                )
                for item in sorted(group.replenishment_rules, key=lambda row: row.id)
            ),
            take_profit_tiers=tuple(
                TakeProfitTierSnapshot(
                    id=item.id,
                    tier_no=item.tier_no,
                    activation_profit_rate=self._required_decimal(
                        item.activation_profit_rate, "take profit activation"
                    ),
                    peak_drawdown_rate=self._required_decimal(
                        item.peak_drawdown_rate, "take profit drawdown"
                    ),
                )
                for item in sorted(group.take_profit_tiers, key=lambda row: row.id)
            ),
            symbols=tuple(self._symbol_snapshot(item) for item in symbols),
            contracts=metadata,
            runs=tuple(
                StrategyRunSnapshot(
                    id=item.id,
                    symbol_id=symbol_id_by_strategy[item.strategy_id],
                    strategy_id=item.strategy_id,
                    contract=item.contract,
                    status=item.status,
                    desired_state=item.desired_state,
                    position_version=item.version,
                )
                for item in relevant_runs
            ),
            cycles=tuple(self._cycle_snapshot(item) for item in relevant_cycles),
            run_trackers=tuple(
                self._run_tracker_snapshot(item)
                for item in sorted(
                    (run_trackers[run.id] for run in relevant_runs),
                    key=lambda row: row.id,
                )
            ),
            cycle_trackers=tuple(
                self._cycle_tracker_snapshot(item)
                for item in sorted(
                    (cycle_trackers[cycle.id] for cycle in relevant_cycles),
                    key=lambda row: row.id,
                )
            ),
            positions=tuple(
                self._position_snapshot(item, local_positions[item.id], latest_audit.get(item.id))
                for item in relevant_runs
            ),
            virtual_batches=tuple(
                VirtualBatchSnapshot(
                    id=item.id,
                    cycle_id=item.side_cycle_id,
                    sequence_no=item.sequence_no,
                    layer_no=item.layer_no,
                    source_order_id=item.source_order_id,
                    original_quantity=self._required_decimal(
                        item.original_quantity, "batch original quantity"
                    ),
                    remaining_quantity=self._required_decimal(
                        item.remaining_quantity, "batch remaining quantity"
                    ),
                    average_price=self._required_decimal(
                        item.average_price, "batch average price"
                    ),
                )
                for item in relevant_batches
            ),
            pending_order_locks=tuple(
                self._pending_order_snapshot(
                    item, run_by_id[item.run_id].contract, intents_by_order[item.id]
                )
                for item in pending_orders
                if item.run_id in relevant_run_id_set
                and item.side_cycle_id in relevant_cycle_ids
            ),
            same_symbol_aggregate_groups=tuple(
                self._same_symbol_snapshot(item) for item in same_symbol_groups
            ),
            same_symbol_allocations=tuple(
                SameSymbolAllocationSnapshot(
                    id=item.id,
                    aggregate_group_id=item.group_id,
                    leg=item.leg,
                    batch_id=item.batch_id,
                    planned_quantity=self._required_decimal(
                        item.planned_quantity, "same-symbol planned quantity"
                    ),
                    applied_quantity=self._required_decimal(
                        item.applied_quantity, "same-symbol applied quantity"
                    ),
                )
                for item in sorted(
                    (
                        allocation
                        for aggregate in same_symbol_groups
                        for allocation in aggregate.allocations
                    ),
                    key=lambda row: row.id,
                )
            ),
            target_selections=tuple(
                TargetSelectionSnapshot(
                    id=item.id,
                    symbol_id=item.selected_symbol_id,
                    contract=item.selected_contract,
                    side=item.selected_side,
                    max_loss_layers=item.max_loss_layers,
                    target_active_layers=item.target_active_layers,
                    candidate_digest=item.candidate_digest,
                    target_reference_version=item.target_reference_version,
                    version=item.version,
                )
                for item in target_selections
            ),
            cross_symbol_aggregate_groups=tuple(
                self._cross_symbol_snapshot(item) for item in cross_symbol_groups
            ),
            cross_symbol_legs=tuple(
                self._cross_symbol_leg_snapshot(item)
                for item in sorted(
                    (leg for aggregate in cross_symbol_groups for leg in aggregate.legs),
                    key=lambda row: row.id,
                )
            ),
            cross_symbol_allocations=tuple(
                CrossSymbolAllocationSnapshot(
                    id=item.id,
                    aggregate_group_id=item.aggregate_group_id,
                    leg_id=item.leg_id,
                    batch_id=item.batch_id,
                    applied_quantity=self._required_decimal(
                        item.applied_quantity, "cross-symbol allocation quantity"
                    ),
                )
                for item in cross_allocations.values()
            ),
            quantity_locks=tuple(
                QuantityLockSnapshot(
                    id=item.id,
                    aggregate_group_id=item.aggregate_group_id,
                    cycle_id=item.cycle_id,
                    role=item.role,
                    contract=item.contract,
                    side=item.side,
                    quantity=self._required_decimal(
                        item.quantity, "quantity lock quantity"
                    ),
                    consumed_quantity=self._required_decimal(
                        item.consumed_quantity, "quantity lock consumed quantity"
                    ),
                    status=item.status,
                    version=item.version,
                )
                for item in quantity_locks
            ),
            aggregate_dependencies=self._aggregate_dependencies(
                same_symbol_groups, cross_symbol_groups, run_by_id
            ),
        )
        return snapshot

    @staticmethod
    def _rows_by_id(session: Session, statement) -> dict[int, object]:
        if statement is None:
            return {}
        rows = sorted(session.scalars(statement).all(), key=lambda item: item.id)
        return {item.id: item for item in rows}

    @staticmethod
    def _latest_position_audits(
        session: Session, run_ids: tuple[int, ...]
    ) -> dict[int, PositionAuditSnapshot]:
        if not run_ids:
            return {}
        latest_ids = (
            select(
                PositionAuditSnapshot.run_id.label("run_id"),
                func.max(PositionAuditSnapshot.id).label("snapshot_id"),
            )
            .where(PositionAuditSnapshot.run_id.in_(run_ids))
            .group_by(PositionAuditSnapshot.run_id)
            .subquery()
        )
        rows = session.scalars(
            select(PositionAuditSnapshot)
            .join(latest_ids, PositionAuditSnapshot.id == latest_ids.c.snapshot_id)
            .order_by(PositionAuditSnapshot.run_id)
        ).all()
        return {item.run_id: item for item in rows}

    def _contract_metadata(
        self, session: Session, environment: str, desired: tuple[str, ...]
    ) -> tuple[ContractMetadataSnapshot, ...]:
        if not desired:
            return ()
        rows = list(
            session.scalars(
                select(ContractCache)
                .where(
                    ContractCache.environment == environment,
                    ContractCache.settle == "usdt",
                    ContractCache.symbol.in_(desired),
                )
                .order_by(ContractCache.id)
            ).all()
        )
        if {item.symbol for item in rows} != set(desired):
            raise MarketEngineSnapshotError("contract execution metadata is missing")
        result = []
        for item in rows:
            if (
                item.quanto_multiplier is None
                or item.quanto_multiplier <= 0
                or item.order_size_min is None
                or item.order_size_min <= 0
                or item.order_size_step is None
                or item.order_size_step <= 0
                or item.leverage_max is None
                or item.leverage_max <= 0
                or type(item.price_precision) is not int
                or not 0 <= item.price_precision <= 18
                or (
                    item.order_size_max is not None
                    and item.order_size_max < item.order_size_min
                )
            ):
                raise MarketEngineSnapshotError("contract execution metadata is invalid")
            price_step = Decimal(1).scaleb(-item.price_precision)
            result.append(
                ContractMetadataSnapshot(
                    id=item.id,
                    contract=item.symbol,
                    status=item.status,
                    multiplier=self._required_decimal(
                        item.quanto_multiplier, "contract multiplier"
                    ),
                    quantity_min=self._required_decimal(
                        item.order_size_min, "minimum contract quantity"
                    ),
                    quantity_max=_decimal(
                        item.order_size_max, field="maximum contract quantity"
                    ),
                    quantity_step=self._required_decimal(
                        item.order_size_step, "contract quantity step"
                    ),
                    price_step=self._required_decimal(price_step, "contract price step"),
                    leverage_max=self._required_decimal(
                        item.leverage_max, "contract maximum leverage"
                    ),
                    contract_revision=item.raw_version,
                )
            )
        return tuple(result)

    @staticmethod
    def _required_decimal(value: Decimal | None, field: str) -> str:
        result = _decimal(value, field=field)
        if result is None:
            raise MarketEngineSnapshotError(f"{field} is missing")
        return result

    def _symbol_snapshot(self, item: StrategyGroupSymbol) -> StrategySymbolSnapshot:
        strategy = item.strategy
        if (
            strategy is None
            or strategy.id != item.strategy_id
            or strategy.symbol != item.contract
            or strategy.settle != "usdt"
        ):
            raise MarketEngineSnapshotError("symbol strategy configuration is incomplete")
        return StrategySymbolSnapshot(
            id=item.id,
            strategy_id=item.strategy_id,
            contract=item.contract,
            lifecycle_state=item.lifecycle_state,
            direction=strategy.direction,
            cycle_mode=strategy.cycle_mode,
            leverage=self._required_decimal(item.leverage, "symbol leverage"),
            base_margin_usdt=self._required_decimal(
                item.base_margin_usdt, "symbol base margin"
            ),
            opening_double_enabled=strategy.opening_double_enabled,
            cross_first_order_aggregate_enabled=(
                strategy.cross_first_order_aggregate_enabled
            ),
            first_order_share=self._required_decimal(
                strategy.first_order_share, "symbol first-order share"
            ),
            max_layers=strategy.max_layers,
            risk_warning_layer=strategy.risk_warning_layer,
            replenishment_enabled=item.replenishment_enabled,
            source_enabled=item.source_enabled,
            target_enabled=item.target_enabled,
            version=item.version,
        )

    def _cycle_snapshot(self, item: SideCycle) -> SideCycleSnapshot:
        return SideCycleSnapshot(
            id=item.id,
            run_id=item.run_id,
            side=item.side,
            cycle_no=item.cycle_no,
            status=item.status,
            next_layer=item.next_layer,
            last_fill_price=_decimal(item.last_fill_price, field="cycle last fill price"),
            armed=item.armed,
            extremum_price=_decimal(item.extremum_price, field="cycle extremum price"),
            peak_profit_rate=self._required_decimal(
                item.peak_profit_rate, "cycle peak profit rate"
            ),
            active_tier=item.active_tier,
            version=item.version,
        )

    @staticmethod
    def _run_tracker_snapshot(item: ExecutionRunRuntime) -> RunTrackerSnapshot:
        return RunTrackerSnapshot(
            id=item.id,
            run_id=item.run_id,
            command_kind=item.command_kind,
            command_sequence=item.command_seq,
            risk_action=item.risk_action,
            consecutive_rest_failures=item.consecutive_rest_failures,
            cross_first_order_aggregate_status=item.cross_first_order_aggregate_status,
            last_market_at_ms=_milliseconds(item.last_market_at),
            version=item.version,
        )

    def _cycle_tracker_snapshot(
        self, item: ExecutionCycleRuntime
    ) -> CycleTrackerSnapshot:
        return CycleTrackerSnapshot(
            id=item.id,
            cycle_id=item.side_cycle_id,
            replenishment_armed=item.replenishment_armed,
            replenishment_target_price=_decimal(
                item.replenishment_target_price,
                field="cycle replenishment target price",
            ),
            active_tier_snapshot=item.active_tier_snapshot,
            take_profit_target_price=_decimal(
                item.take_profit_target_price,
                field="cycle take-profit target price",
            ),
            base_exit_entitlement_carry=self._required_decimal(
                item.base_exit_entitlement_carry,
                "cycle base-exit entitlement carry",
            ),
            rolling_base_batch_id=item.rolling_base_batch_id,
            rolling_base_reference_quantity=_decimal(
                item.rolling_base_reference_quantity,
                field="rolling-base reference quantity",
            ),
            rolling_base_reference_average_price=_decimal(
                item.rolling_base_reference_average_price,
                field="rolling-base reference price",
            ),
            rolling_base_refill_order_id=item.rolling_base_refill_order_id,
            rolling_base_reference_version=item.rolling_base_reference_version,
            last_market_at_ms=_milliseconds(item.last_market_at),
            version=item.version,
        )

    def _position_snapshot(
        self,
        run: StrategyRun,
        local: dict[str, tuple[Decimal, Decimal | None]],
        audit: PositionAuditSnapshot | None,
    ) -> PositionSnapshot:
        gate_available = audit is not None and audit.consistency_status != "unavailable"
        return PositionSnapshot(
            id=run.id,
            run_id=run.id,
            contract=run.contract,
            position_version=run.version,
            local_long_size=self._required_decimal(local["long"][0], "local long size"),
            local_long_average_price=_decimal(
                local["long"][1], field="local long average price"
            ),
            local_short_size=self._required_decimal(local["short"][0], "local short size"),
            local_short_average_price=_decimal(
                local["short"][1], field="local short average price"
            ),
            gate_observation_id=audit.id if gate_available else None,
            gate_long_size=(
                _decimal(audit.gate_long_size, field="Gate long size")
                if gate_available
                else None
            ),
            gate_long_entry_price=(
                _decimal(audit.gate_long_entry_price, field="Gate long entry price")
                if gate_available
                else None
            ),
            gate_short_size=(
                _decimal(audit.gate_short_size, field="Gate short size")
                if gate_available
                else None
            ),
            gate_short_entry_price=(
                _decimal(audit.gate_short_entry_price, field="Gate short entry price")
                if gate_available
                else None
            ),
        )

    def _pending_order_snapshot(
        self, item, contract: str, intents: list[ExecutionIntent]
    ) -> PendingOrderLockSnapshot:
        pending_intents = sorted(
            (
                intent
                for intent in intents
                if intent.status in _UNRESOLVED_INTENT_STATUSES
            ),
            key=lambda row: row.id,
        )
        return PendingOrderLockSnapshot(
            id=item.id,
            run_id=item.run_id,
            cycle_id=item.side_cycle_id,
            contract=contract,
            side=item.side,
            purpose=item.purpose,
            kind=item.kind,
            client_tag=item.client_tag,
            status=item.status,
            requested_quantity=self._required_decimal(
                item.requested_quantity, "pending order requested quantity"
            ),
            filled_quantity=self._required_decimal(
                item.filled_quantity, "pending order filled quantity"
            ),
            reduce_only=item.reduce_only,
            layer_no=item.layer_no,
            version=item.version,
            intents=tuple(
                PendingIntentSnapshot(
                    id=intent.id,
                    kind=intent.kind,
                    status=intent.status,
                    attempt_no=intent.attempt_no,
                    version=intent.version,
                )
                for intent in pending_intents
            ),
        )

    def _same_symbol_snapshot(
        self, item: CrossAggregateGroup
    ) -> SameSymbolAggregateSnapshot:
        return SameSymbolAggregateSnapshot(
            id=item.id,
            run_id=item.run_id,
            initiator_cycle_id=item.initiator_cycle_id,
            opposite_cycle_id=item.opposite_cycle_id,
            initiator_side=item.initiator_side,
            status=item.status,
            opposite_layer_count=item.opposite_layer_count,
            total_layer_count=item.total_layer_count,
            replan_requested=item.replan_requested,
            selection_share=self._required_decimal(item.selection_share, "aggregate share"),
            initiator_quantity=self._required_decimal(
                item.initiator_quantity, "aggregate initiator quantity"
            ),
            aggregate_quantity=self._required_decimal(
                item.aggregate_quantity, "aggregate quantity"
            ),
            net_quantity=self._required_decimal(item.net_quantity, "aggregate net quantity"),
            initiator_reference_price=self._required_decimal(
                item.initiator_reference_price, "aggregate initiator price"
            ),
            opposite_reference_quantity=_decimal(
                item.opposite_reference_quantity,
                field="aggregate opposite reference quantity",
            ),
            opposite_reference_price=self._required_decimal(
                item.opposite_reference_price, "aggregate opposite price"
            ),
            virtual_price=self._required_decimal(item.virtual_price, "aggregate virtual price"),
            active_tier=item.active_tier,
            peak_profit_rate=self._required_decimal(
                item.peak_profit_rate, "aggregate peak profit rate"
            ),
            trigger_price=_decimal(item.trigger_price, field="aggregate trigger price"),
            version=item.version,
        )

    def _cross_symbol_snapshot(
        self, item: CrossSymbolAggregateGroup
    ) -> CrossSymbolAggregateSnapshot:
        values = {
            field: self._required_decimal(getattr(item, field), f"cross-symbol {field}")
            for field in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
                "source_projected_pnl_usdt",
                "target_projected_pnl_usdt",
                "combined_projected_pnl_usdt",
                "current_profit_rate",
                "peak_profit_rate",
            )
        }
        return CrossSymbolAggregateSnapshot(
            id=item.id,
            owner_symbol_id=item.owner_symbol_id,
            source_symbol_id=item.source_symbol_id,
            target_symbol_id=item.target_symbol_id,
            source_run_id=item.source_run_id,
            source_cycle_id=item.source_cycle_id,
            source_batch_id=item.source_batch_id,
            target_cycle_id=item.target_cycle_id,
            source_contract=item.source_contract,
            source_side=item.source_side,
            target_contract=item.target_contract,
            target_side=item.target_side,
            target_loss_layers=item.target_loss_layers,
            target_active_layers=item.target_active_layers,
            target_reference_version=item.target_reference_version,
            config_version=item.config_version,
            selection_version=item.selection_version,
            status=item.status,
            active_tier=item.active_tier,
            trigger_profit_rate=_decimal(
                item.trigger_profit_rate, field="cross-symbol trigger profit rate"
            ),
            version=item.version,
            **values,
        )

    def _cross_symbol_leg_snapshot(self, item) -> CrossSymbolLegSnapshot:
        return CrossSymbolLegSnapshot(
            id=item.id,
            aggregate_group_id=item.aggregate_group_id,
            role=item.role,
            contract=item.contract,
            side=item.side,
            cycle_id=item.cycle_id,
            planned_quantity=self._required_decimal(
                item.planned_quantity, "cross-symbol leg planned quantity"
            ),
            filled_quantity=self._required_decimal(
                item.filled_quantity, "cross-symbol leg filled quantity"
            ),
            average_fill_price=_decimal(
                item.average_fill_price, field="cross-symbol leg average fill price"
            ),
            client_tag=item.client_tag,
            status=item.status,
            version=item.version,
        )

    @staticmethod
    def _aggregate_dependencies(
        same_symbol_groups: list[CrossAggregateGroup],
        cross_symbol_groups: list[CrossSymbolAggregateGroup],
        run_by_id: dict[int, StrategyRun],
    ) -> tuple[AggregateDependencySnapshot, ...]:
        dependencies = []
        for item in same_symbol_groups:
            run = run_by_id.get(item.run_id)
            if run is not None:
                dependencies.append(
                    AggregateDependencySnapshot(
                        id=item.id,
                        kind="same_symbol",
                        contracts=(run.contract,),
                        version=item.version,
                    )
                )
        for item in cross_symbol_groups:
            dependencies.append(
                AggregateDependencySnapshot(
                    id=item.id,
                    kind="cross_symbol",
                    contracts=tuple(sorted({item.source_contract, item.target_contract})),
                    version=item.version,
                )
            )
        return tuple(sorted(dependencies, key=lambda item: (item.kind, item.id)))


__all__ = ["MarketEngineSnapshotBuilder", "MarketEngineSnapshotError"]
