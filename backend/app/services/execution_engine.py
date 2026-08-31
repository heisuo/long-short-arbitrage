"""Pure, fail-closed decisions for independent long and short side cycles."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import timedelta
from decimal import Decimal

from app.domain.execution.ledger import (
    ZERO,
    effective_aggregate_tail_layer,
    plan_rounded_aggregate_exit,
)
from app.domain.execution.base_refill import plan_base_refill
from app.domain.execution.cross_aggregate import plan_cross_aggregate
from app.domain.execution.pricing import (
    contracts_for_margin,
    round_half_up_to_step,
    round_trigger_price,
)
from app.domain.execution.replenishment import (
    advance_replenishment,
    restore_replenishment_tracker,
)
from app.domain.execution.take_profit import (
    advance_take_profit,
    profit_rate,
    trigger_price,
)
from app.domain.execution.types import (
    ReplenishmentTracker,
    Side,
    TakeProfitAllocationMode,
    TakeProfitTracker,
    VirtualBatchView,
)
from app.services.execution_state import (
    ActivePriceOrder,
    ExecutionState,
    ReplenishmentRule,
    SideExecutionState,
)
from app.services.local_trigger_engine import LocalTriggerState, MarketSignal


@dataclass(frozen=True)
class CreateOrdinaryAction:
    side: Side
    quantity: Decimal
    purpose: str
    reduce_only: bool
    layer_no: int
    entitlement_carry_after_fill: Decimal | None = None
    allocation_mode: TakeProfitAllocationMode | None = None
    base_allocation_quantity: Decimal | None = None
    reference_version: int | None = None
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    cross_aggregate_group_version: int | None = None
    limit_price: Decimal | None = None
    time_in_force: str = "ioc"


@dataclass(frozen=True)
class CreatePriceOrderAction:
    side: Side
    quantity: Decimal
    purpose: str
    trigger_price: Decimal
    trigger_rule: str
    reduce_only: bool
    layer_no: int
    entitlement_carry_after_fill: Decimal | None = None
    allocation_mode: TakeProfitAllocationMode | None = None
    base_allocation_quantity: Decimal | None = None
    reference_version: int | None = None
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    cross_aggregate_group_version: int | None = None


@dataclass(frozen=True)
class CreateCrossAggregateGroupAction:
    initiator_side: Side
    opposite_side: Side
    target_depth: int


@dataclass(frozen=True)
class CrossAggregateCandidate:
    source: SideExecutionState
    source_tail: VirtualBatchView
    target: SideExecutionState
    target_base: VirtualBatchView
    target_depth: int


@dataclass(frozen=True)
class RequestCrossAggregateReplanAction:
    group_id: int
    expected_version: int


@dataclass(frozen=True)
class ApplyCrossAggregateReplanAction:
    group_id: int
    expected_version: int


@dataclass(frozen=True)
class CancelPriceOrderAction:
    side: Side
    managed_order_id: int
    purpose: str


ExternalAction = (
    CreateOrdinaryAction
    | CreatePriceOrderAction
    | CancelPriceOrderAction
    | CreateCrossAggregateGroupAction
    | RequestCrossAggregateReplanAction
    | ApplyCrossAggregateReplanAction
)


INFEASIBLE_CROSS_AGGREGATE_ERRORS = frozenset(
    {
        "aggregate quantity must leave positive net quantity",
        "cross virtual price must be positive",
    }
)


@dataclass(frozen=True)
class SideProjection:
    side_state: SideExecutionState
    replenishment_tracker: ReplenishmentTracker
    take_profit_tracker: TakeProfitTracker | None
    desired_replenishment_trigger: Decimal | None = None
    desired_take_profit_trigger: Decimal | None = None
    cross_group_tracker: TakeProfitTracker | None = None
    desired_cross_take_profit_trigger: Decimal | None = None


@dataclass(frozen=True)
class ExecutionDecision:
    actions: tuple[ExternalAction, ...]
    projections: tuple[SideProjection, ...]
    pause_reason: str | None = None
    local_triggers: tuple[LocalTriggerState, ...] = ()

    def projection_for(self, side: Side) -> SideProjection:
        for projection in self.projections:
            if projection.side_state.side is side:
                return projection
        raise LookupError(f"projection for {side.value} was not produced")


class ExecutionEngine:
    """Advance already-reconciled state without performing any I/O."""

    def __init__(
        self,
        *,
        max_market_age: timedelta = timedelta(seconds=3),
        runtime_mode: str = "legacy_polling",
    ) -> None:
        if max_market_age <= timedelta(0):
            raise ValueError("max_market_age must be positive")
        if runtime_mode not in {"legacy_polling", "group_websocket"}:
            raise ValueError("execution runtime mode is invalid")
        self._max_market_age = max_market_age
        self._runtime_mode = runtime_mode

    def decide(self, state: ExecutionState) -> ExecutionDecision:
        decision = self._decide(state)
        if self._runtime_mode == "legacy_polling":
            return decision
        return self._localize(decision)

    @staticmethod
    def _localize(decision: ExecutionDecision) -> ExecutionDecision:
        actions: list[ExternalAction] = []
        triggers: list[LocalTriggerState] = []
        for action in decision.actions:
            if isinstance(action, CancelPriceOrderAction):
                if action.purpose == "base_refill":
                    actions.append(action)
                    continue
                return ExecutionDecision(
                    (),
                    decision.projections,
                    "legacy_price_order_present",
                )
            if (
                isinstance(action, CreateOrdinaryAction)
                and action.purpose == "base_refill"
                and action.time_in_force == "gtc"
            ):
                if action.limit_price is None or action.reference_version is None:
                    raise ValueError("base refill trigger evidence is incomplete")
                triggers.append(
                    LocalTriggerState(
                        trigger_price=action.limit_price,
                        trigger_rule=(
                            "gte" if action.side is Side.LONG else "lte"
                        ),
                        signal=MarketSignal(
                            purpose=action.purpose,
                            side=action.side,
                            quantity=action.quantity,
                            reduce_only=False,
                            layer_no=action.layer_no,
                            reference_version=action.reference_version,
                        ),
                    )
                )
                continue
            if not isinstance(action, CreatePriceOrderAction):
                actions.append(action)
                continue
            triggers.append(
                LocalTriggerState(
                    trigger_price=action.trigger_price,
                    trigger_rule=action.trigger_rule,
                    signal=MarketSignal(
                        purpose=action.purpose,
                        side=action.side,
                        quantity=action.quantity,
                        reduce_only=action.reduce_only,
                        layer_no=action.layer_no,
                        entitlement_carry_after_fill=(
                            action.entitlement_carry_after_fill
                        ),
                        allocation_mode=action.allocation_mode,
                        base_allocation_quantity=action.base_allocation_quantity,
                        reference_version=action.reference_version,
                        cross_aggregate_group_id=action.cross_aggregate_group_id,
                        cross_aggregate_leg=action.cross_aggregate_leg,
                        cross_aggregate_group_version=(
                            action.cross_aggregate_group_version
                        ),
                    ),
                )
            )
        return ExecutionDecision(
            tuple(actions),
            decision.projections,
            decision.pause_reason,
            tuple(triggers),
        )

    def _decide(self, state: ExecutionState) -> ExecutionDecision:
        market_age = state.now - state.market.occurred_at
        if market_age < timedelta(0) or market_age > self._max_market_age:
            return ExecutionDecision((), (), "stale_market_data")

        candidate = self._select_cross_aggregate_candidate(state)

        if candidate is not None:
            if self._eligible_cross_aggregate_plan(state, candidate) is not None:
                refill_barrier = self._base_refill_barrier(state)
                if refill_barrier is not None:
                    refill_side, refill_order = refill_barrier
                    target_refill_is_safe = (
                        refill_side.side is candidate.target.side
                        and not refill_order.is_triggered_child
                        and not refill_order.is_unknown
                    )
                    if not target_refill_is_safe:
                        if refill_order.is_triggered_child or refill_order.is_unknown:
                            return ExecutionDecision(
                                (), self._unchanged_projections(state)
                            )
                        return self._barrier_decision(
                            state,
                            CancelPriceOrderAction(
                                refill_side.side,
                                refill_order.managed_order_id,
                                "base_refill",
                            ),
                        )
                source_take_profit = next(
                    (
                        order
                        for order in candidate.source.active_price_orders
                        if order.purpose == "take_profit"
                    ),
                    None,
                )
                if source_take_profit is not None:
                    return self._barrier_decision(
                        state,
                        CancelPriceOrderAction(
                            candidate.source.side,
                            source_take_profit.managed_order_id,
                            "take_profit",
                        ),
                    )
                return ExecutionDecision(
                    (
                        CreateCrossAggregateGroupAction(
                            candidate.source.side,
                            candidate.target.side,
                            candidate.target_depth,
                        ),
                    ),
                    self._unchanged_projections(state),
                )

        actions: list[ExternalAction] = []
        projections: list[SideProjection] = []
        cross_group_evaluation = next(
            (
                (
                    item.side,
                    *self._decide_cross_group(state, item),
                )
                for item in state.sides
                if item.cross_aggregate_group is not None
            ),
            None,
        )
        cross_group_replan_pending = (
            cross_group_evaluation is not None
            and any(
                isinstance(
                    action,
                    (
                        RequestCrossAggregateReplanAction,
                        ApplyCrossAggregateReplanAction,
                    ),
                )
                for action in cross_group_evaluation[1]
            )
        )
        cross_group_exit_is_arming = (
            cross_group_evaluation is not None
            and any(
                isinstance(action, CreatePriceOrderAction)
                and action.purpose == "cross_take_profit"
                for action in cross_group_evaluation[1]
            )
        )
        if cross_group_exit_is_arming:
            refill_barrier = self._base_refill_barrier(state)
            if refill_barrier is not None:
                refill_side, refill_order = refill_barrier
                if refill_order.is_triggered_child or refill_order.is_unknown:
                    return ExecutionDecision(
                        (), self._unchanged_projections(state)
                    )
                group_side, _group_actions, group_projection = (
                    cross_group_evaluation
                )
                projections = tuple(
                    group_projection
                    if item.side is group_side
                    else SideProjection(
                        item,
                        ReplenishmentTracker(),
                        item.take_profit_tracker,
                    )
                    for item in state.sides
                )
                return ExecutionDecision(
                    (
                        CancelPriceOrderAction(
                            refill_side.side,
                            refill_order.managed_order_id,
                            "base_refill",
                        ),
                    ),
                    projections,
                )
        for side_state in state.sides:
            if side_state.cross_aggregate_group is not None:
                if (
                    cross_group_evaluation is None
                    or cross_group_evaluation[0] is not side_state.side
                ):
                    raise ValueError("cross aggregate group ownership is ambiguous")
                _group_side, group_actions, projection = cross_group_evaluation
                if group_actions:
                    actions.extend(group_actions)
                    projections.append(projection)
                    continue
                maintenance_action, maintenance = self._decide_side(
                    state,
                    side_state,
                    suppress_take_profit=True,
                    suppress_base_refill=True,
                )
                if maintenance_action is not None:
                    actions.append(maintenance_action)
                projections.append(
                    replace(
                        maintenance,
                        cross_group_tracker=projection.cross_group_tracker,
                        desired_cross_take_profit_trigger=(
                            projection.desired_cross_take_profit_trigger
                        ),
                    )
                )
                continue
            bound_as_opposite = any(
                item.cross_aggregate_group is not None
                and item.cross_aggregate_group.opposite_side is side_state.side
                for item in state.sides
            )
            if bound_as_opposite:
                maintenance_action, maintenance = self._decide_side(
                    state,
                    side_state,
                    suppress_base_refill=False,
                    allow_base_refill_creation=(
                        not cross_group_replan_pending
                    ),
                    require_target_take_profit_allocation=True,
                )
                if maintenance_action is not None:
                    actions.append(maintenance_action)
                projections.append(maintenance)
                continue
            active_batches = side_state.active_batches()
            if not active_batches:
                initial_quantity = contracts_for_margin(
                    state.base_margin_usdt,
                    state.leverage,
                    state.market.operation_price(
                        side_state.side, reduce_only=False
                    ),
                    state.contract_rules.quanto_multiplier,
                    state.contract_rules.size_step,
                    state.contract_rules.size_min,
                    state.contract_rules.size_max,
                )
                if state.opening_double_enabled:
                    initial_quantity = initial_quantity * 2
                tracker = ReplenishmentTracker()
                projections.append(
                    SideProjection(side_state, tracker, side_state.take_profit_tracker)
                )
                if not side_state.opening_pending and side_state.status not in {
                    "paused",
                    "complete",
                    "error",
                }:
                    actions.append(
                        CreateOrdinaryAction(
                            side_state.side,
                            initial_quantity,
                            "initial",
                            False,
                            0,
                        )
                    )
                continue

            selected_elsewhere = (
                state.group_target_contract is not None
                and (
                    state.group_target_contract != state.contract
                    or state.group_target_side is not side_state.side
                )
            )
            action, projection = self._decide_side(
                state,
                side_state,
                suppress_take_profit=selected_elsewhere,
            )
            projections.append(projection)
            if action is not None:
                actions.append(action)
        return ExecutionDecision(tuple(actions), tuple(projections))

    @staticmethod
    def _unchanged_projections(
        state: ExecutionState,
    ) -> tuple[SideProjection, ...]:
        return tuple(
            SideProjection(
                side_state,
                ReplenishmentTracker(),
                side_state.take_profit_tracker,
            )
            for side_state in state.sides
        )

    def _barrier_decision(
        self,
        state: ExecutionState,
        action: CancelPriceOrderAction,
    ) -> ExecutionDecision:
        return ExecutionDecision((action,), self._unchanged_projections(state))

    @staticmethod
    def _base_refill_barrier(
        state: ExecutionState,
    ) -> tuple[SideExecutionState, ActivePriceOrder] | None:
        triggered_refill: tuple[SideExecutionState, ActivePriceOrder] | None = None
        for side_state in state.sides:
            refill = next(
                (
                    order
                    for order in side_state.active_price_orders
                    if order.purpose == "base_refill"
                ),
                None,
            )
            if refill is not None:
                if not (refill.is_triggered_child or refill.is_unknown):
                    return side_state, refill
                triggered_refill = side_state, refill
        return triggered_refill

    @staticmethod
    def _candidate_for_sides(
        source: SideExecutionState,
        target: SideExecutionState,
        *,
        target_depth: int | None = None,
    ) -> CrossAggregateCandidate | None:
        source_batches = source.active_batches()
        target_batches = target.active_batches()
        depth = len(target_batches) if target_depth is None else target_depth
        if (
            not source_batches
            or not 1 <= depth <= 31
            or (target_depth is None and len(target_batches) <= len(source_batches))
            or target.rolling_base_reference_quantity is None
            or target.rolling_base_reference_average_price is None
        ):
            return None
        target_base = next(
            (
                batch
                for batch in target_batches
                if batch.id == target.rolling_base_batch_id
            ),
            None,
        )
        if target_base is None:
            return None
        return CrossAggregateCandidate(
            source=source,
            source_tail=source_batches[-1],
            target=target,
            target_base=target_base,
            target_depth=depth,
        )

    @staticmethod
    def _selected_group_target_enabled(
        state: ExecutionState,
        side: Side | None = None,
    ) -> bool:
        return (
            state.group_target_contract == state.contract
            and state.group_target_side is not None
            and state.group_target_depth is not None
            and (side is None or state.group_target_side is side)
        )

    @classmethod
    def _select_cross_aggregate_candidate(
        cls, state: ExecutionState
    ) -> CrossAggregateCandidate | None:
        if (
            not (
                (
                    state.cross_first_order_aggregate_enabled
                    and state.cross_first_order_aggregate_status == "enabled"
                )
                or cls._selected_group_target_enabled(state)
            )
            or any(
                side_state.cross_aggregate_group is not None
                for side_state in state.sides
            )
            or len(state.sides) != 2
        ):
            return None
        first, second = state.sides
        if state.group_target_contract is not None:
            if (
                state.group_target_contract != state.contract
                or state.group_target_side is None
                or state.group_target_depth is None
            ):
                return None
            target = next(
                (item for item in state.sides if item.side is state.group_target_side),
                None,
            )
            source = next(
                (item for item in state.sides if item.side is not state.group_target_side),
                None,
            )
            if source is None or target is None:
                return None
            return cls._candidate_for_sides(
                source,
                target,
                target_depth=state.group_target_depth,
            )
        if len(first.active_batches()) == len(second.active_batches()):
            return None
        source, target = (
            (first, second)
            if len(first.active_batches()) < len(second.active_batches())
            else (second, first)
        )
        return cls._candidate_for_sides(source, target)

    @staticmethod
    def _plan_cross_aggregate(
        state: ExecutionState,
        candidate: CrossAggregateCandidate,
    ):
        assert candidate.target.rolling_base_reference_quantity is not None
        assert candidate.target.rolling_base_reference_average_price is not None
        return plan_cross_aggregate(
            initiator_side=candidate.source.side,
            initiator_reference_quantity=candidate.source_tail.remaining_quantity,
            initiator_reference_price=candidate.source_tail.average_price,
            opposite_reference_quantity=(
                candidate.target.rolling_base_reference_quantity
            ),
            opposite_reference_price=(
                candidate.target.rolling_base_reference_average_price
            ),
            target_layer_count=candidate.target_depth,
            size_step=state.contract_rules.size_step,
        )

    @staticmethod
    def _is_known_cross_infeasibility(error: ValueError) -> bool:
        return str(error) in INFEASIBLE_CROSS_AGGREGATE_ERRORS

    @classmethod
    def _eligible_cross_aggregate_plan(
        cls,
        state: ExecutionState,
        candidate: CrossAggregateCandidate,
    ):
        """Return a plan only after every non-destructive creation check passes."""

        relevant_orders = tuple(
            order
            for side_state in (candidate.source, candidate.target)
            for order in side_state.active_price_orders
        )
        if any(
            order.is_triggered_child or order.is_unknown
            for order in relevant_orders
        ):
            return None
        target_take_profits = tuple(
            order
            for order in candidate.target.active_price_orders
            if order.purpose == "take_profit"
        )
        if (
            any(order.purpose == "cross_take_profit" for order in relevant_orders)
            or any(
                not order.allocation_metadata_valid
                or order.allocation_mode not in {"aggregate", "tail_only"}
                or order.base_allocation_quantity is None
                for order in target_take_profits
            )
        ):
            return None
        try:
            plan = cls._plan_cross_aggregate(state, candidate)
        except ValueError as error:
            if not cls._is_known_cross_infeasibility(error):
                raise
            return None
        target_base_reservation = sum(
            (
                order.base_allocation_quantity
                for order in target_take_profits
                if order.allocation_mode == "aggregate"
                and order.base_allocation_quantity is not None
            ),
            ZERO,
        )
        target_available = sum(
            (batch.remaining_quantity for batch in candidate.target.active_batches()),
            ZERO,
        ) - target_base_reservation
        if plan.aggregate_quantity > target_available:
            return None
        return plan

    @staticmethod
    def _group_allocation_matches_batch(
        allocations,
        batch_id: int | None,
    ) -> bool:
        return (
            batch_id is not None
            and len(allocations) == 1
            and allocations[0].batch_id == batch_id
        )

    @classmethod
    def _group_reference_identity_matches(
        cls,
        group,
        candidate: CrossAggregateCandidate,
    ) -> bool:
        active_target_ids = {
            batch.id for batch in candidate.target.active_batches()
        }
        return (
            group.opposite_reference_quantity is not None
            and group.opposite_reference_quantity
            == candidate.target.rolling_base_reference_quantity
            and cls._group_allocation_matches_batch(
                group.initiator_allocations,
                candidate.source_tail.id,
            )
            and bool(group.opposite_allocations)
            and group.opposite_allocations[0].batch_id
            == candidate.target.rolling_base_batch_id
            and all(
                allocation.batch_id in active_target_ids
                for allocation in group.opposite_allocations
            )
        )

    @staticmethod
    def _group_replan_is_safe(group) -> bool:
        return (
            group.status in {"planned", "prepared", "active"}
            and not group.has_nonzero_parent_fill
            and not any(
                allocation.applied_quantity > ZERO
                for allocation in (
                    *group.initiator_allocations,
                    *group.opposite_allocations,
                )
            )
        )

    def _decide_cross_group(
        self, state: ExecutionState, side_state: SideExecutionState
    ) -> tuple[tuple[ExternalAction, ...], SideProjection]:
        group = side_state.cross_aggregate_group
        assert group is not None
        if group.initiator_side is not side_state.side:
            raise ValueError("cross aggregate group is bound to the wrong side")
        if (
            not (
                (
                    state.cross_first_order_aggregate_enabled
                    and state.cross_first_order_aggregate_status == "enabled"
                )
                or self._selected_group_target_enabled(
                    state, group.opposite_side
                )
            )
        ):
            return (), SideProjection(
                side_state,
                ReplenishmentTracker(),
                side_state.take_profit_tracker or TakeProfitTracker(),
            )
        group_orders = tuple(
            order
            for item in state.sides
            for order in item.active_price_orders
            if order.purpose == "cross_take_profit"
            and order.cross_aggregate_group_id == group.id
        )
        has_bound_order = any(
            order.is_triggered_child or order.is_unknown for order in group_orders
        )
        replan_is_safe = self._group_replan_is_safe(group)
        if group.replan_requested and replan_is_safe and not has_bound_order:
            if group_orders:
                return tuple(
                    CancelPriceOrderAction(
                        next(
                            item.side
                            for item in state.sides
                            if order in item.active_price_orders
                        ),
                        order.managed_order_id,
                        "cross_take_profit",
                    )
                    for order in group_orders
                ), SideProjection(
                    side_state,
                    ReplenishmentTracker(),
                    side_state.take_profit_tracker or TakeProfitTracker(),
                )
            return (
                ApplyCrossAggregateReplanAction(group.id, group.version),
            ), SideProjection(
                side_state,
                ReplenishmentTracker(),
                side_state.take_profit_tracker or TakeProfitTracker(),
            )
        candidate = self._current_cross_candidate(state, group.initiator_side)
        desired_plan = self._current_cross_plan(state, group.initiator_side, candidate)
        plan_changed = desired_plan is None or (
            group.total_layer_count != desired_plan.total_layer_count
            or group.selection_share != desired_plan.selection_share
            or group.initiator_quantity != desired_plan.initiator_quantity
            or group.aggregate_quantity != desired_plan.aggregate_quantity
            or group.net_quantity != desired_plan.net_quantity
            or group.initiator_reference_price
            != desired_plan.initiator_reference_price
            or group.opposite_reference_price
            != desired_plan.opposite_reference_price
            or group.virtual_price != desired_plan.virtual_price
            or not self._group_reference_identity_matches(group, candidate)
        )
        if plan_changed and replan_is_safe and not has_bound_order:
            return (
                RequestCrossAggregateReplanAction(group.id, group.version),
            ), SideProjection(
                side_state,
                ReplenishmentTracker(),
                side_state.take_profit_tracker or TakeProfitTracker(),
            )
        restored = advance_take_profit(
            None, group.peak_profit_rate, state.take_profit_tiers
        )
        if restored.active_tier != group.active_tier:
            raise ValueError("cross aggregate tracker snapshot conflicts")
        current_rate = profit_rate(
            group.initiator_side,
            group.virtual_price,
            state.market.operation_price(group.initiator_side, reduce_only=True),
        )
        tracker = advance_take_profit(
            restored, current_rate, state.take_profit_tiers
        )
        desired: Decimal | None = None
        actions: list[ExternalAction] = []
        if tracker.active_tier is not None:
            assert tracker.trigger_rate is not None
            rule = "lte" if group.initiator_side is Side.LONG else "gte"
            desired = round_trigger_price(
                trigger_price(
                    group.initiator_side,
                    group.virtual_price,
                    tracker.trigger_rate,
                ),
                state.contract_rules.price_tick,
                rule=rule,
            )
            initiator_remaining = sum(
                (
                    item.planned_quantity - item.applied_quantity
                    for item in group.initiator_allocations
                ),
                ZERO,
            )
            opposite_remaining = sum(
                (
                    item.planned_quantity - item.applied_quantity
                    for item in group.opposite_allocations
                ),
                ZERO,
            )
            legs = (
                (
                    group.initiator_side,
                    initiator_remaining,
                    "initiator",
                ),
                (group.opposite_side, opposite_remaining, "opposite"),
            )
            for leg_side, quantity, leg in legs:
                if quantity == ZERO:
                    continue
                leg_state = next(
                    item for item in state.sides if item.side is leg_side
                )
                action = self._price_order_action(
                    leg_state,
                    purpose="cross_take_profit",
                    quantity=quantity,
                    trigger_price=desired,
                    trigger_rule=rule,
                    reduce_only=True,
                    layer_no=0,
                    cross_aggregate_group_id=group.id,
                    cross_aggregate_leg=leg,
                    cross_aggregate_group_version=group.version,
                )
                if action is not None:
                    actions.append(action)
        projection = SideProjection(
            side_state,
            ReplenishmentTracker(),
            side_state.take_profit_tracker or TakeProfitTracker(),
            cross_group_tracker=tracker,
            desired_cross_take_profit_trigger=desired,
        )
        return tuple(actions), projection

    @classmethod
    def _current_cross_candidate(
        cls, state: ExecutionState, initiator_side: Side
    ) -> CrossAggregateCandidate | None:
        initiator = next(
            (item for item in state.sides if item.side is initiator_side), None
        )
        opposite = next(
            (item for item in state.sides if item.side is not initiator_side),
            None,
        )
        if initiator is None or opposite is None:
            return None
        target_depth = (
            state.group_target_depth
            if state.group_target_contract == state.contract
            and state.group_target_side is opposite.side
            else None
        )
        return cls._candidate_for_sides(
            initiator,
            opposite,
            target_depth=target_depth,
        )

    @classmethod
    def _current_cross_plan(
        cls,
        state: ExecutionState,
        initiator_side: Side,
        candidate: CrossAggregateCandidate | None = None,
    ):
        if candidate is None:
            candidate = cls._current_cross_candidate(state, initiator_side)
        if candidate is None:
            return None
        try:
            return cls._plan_cross_aggregate(state, candidate)
        except ValueError as error:
            if not cls._is_known_cross_infeasibility(error):
                raise
            return None

    def _decide_side(
        self,
        state: ExecutionState,
        side_state: SideExecutionState,
        *,
        suppress_take_profit: bool = False,
        suppress_base_refill: bool = False,
        allow_base_refill_creation: bool = True,
        require_target_take_profit_allocation: bool = False,
    ) -> tuple[ExternalAction | None, SideProjection]:
        if side_state.replenishment_armed:
            replenishment = restore_replenishment_tracker(
                side_state.side,
                self._rule_for(side_state, state).callback_rate,
                True,
                side_state.replenishment_extremum,
            )
        else:
            replenishment = ReplenishmentTracker()

        refill_enabled = (
            (
                state.cross_first_order_aggregate_enabled
                and state.cross_first_order_aggregate_status
                in {"enabled_waiting_cycle", "enabled"}
            )
            or self._selected_group_target_enabled(state, side_state.side)
        )

        if suppress_base_refill and (refill_order := next(
            (
                item
                for item in side_state.active_price_orders
                if item.purpose == "base_refill"
            ),
            None,
        )) is not None:
            action: ExternalAction | None = (
                None
                if refill_order.is_triggered_child or refill_order.is_unknown
                else CancelPriceOrderAction(
                    side_state.side,
                    refill_order.managed_order_id,
                    "base_refill",
                )
            )
            return action, SideProjection(
                side_state,
                replenishment,
                side_state.take_profit_tracker,
            )

        if (
            not refill_enabled
            and (refill_order := next(
                (
                    item
                    for item in side_state.active_price_orders
                    if item.purpose == "base_refill"
                ),
                None,
            ))
            is not None
        ):
            if refill_order.is_triggered_child or refill_order.is_unknown:
                return None, SideProjection(
                    side_state,
                    replenishment,
                    side_state.take_profit_tracker,
                )
            return (
                CancelPriceOrderAction(
                    side_state.side,
                    refill_order.managed_order_id,
                    "base_refill",
                ),
                SideProjection(
                    side_state,
                    replenishment,
                    side_state.take_profit_tracker,
                ),
            )

        active_batches = side_state.active_batches()
        active_refill_order = next(
            (
                item
                for item in side_state.active_price_orders
                if item.purpose == "base_refill"
            ),
            None,
        )
        if active_refill_order is not None:
            rolling_base = next(
                (
                    batch
                    for batch in active_batches
                    if batch.id == side_state.rolling_base_batch_id
                ),
                None,
            )
            if (
                rolling_base is None
                or side_state.rolling_base_reference_quantity is None
                or side_state.rolling_base_reference_average_price is None
            ):
                raise ValueError("active base refill has no rolling base reference")
            refill = plan_base_refill(
                side_state.side,
                side_state.rolling_base_reference_quantity,
                rolling_base.remaining_quantity,
                side_state.rolling_base_reference_average_price,
                state.market.operation_price(side_state.side, reduce_only=False),
                state.contract_rules.size_step,
            )
            if refill is None:
                action: ExternalAction | None = (
                    None
                    if (
                        active_refill_order.is_triggered_child
                        or active_refill_order.is_unknown
                    )
                    else CancelPriceOrderAction(
                        side_state.side,
                        active_refill_order.managed_order_id,
                        "base_refill",
                    )
                )
            else:
                refill_rule = (
                    "gte" if side_state.side is Side.LONG else "lte"
                )
                refill_trigger = round_trigger_price(
                    refill.trigger_price,
                    state.contract_rules.price_tick,
                    rule=refill_rule,
                )
                action = self._price_order_action(
                    side_state,
                    purpose="base_refill",
                    quantity=refill.quantity,
                    trigger_price=refill_trigger,
                    trigger_rule=refill_rule,
                    reduce_only=False,
                    layer_no=0,
                    reference_version=(
                        side_state.rolling_base_reference_version
                    ),
                )
            if action is not None:
                return action, SideProjection(
                    side_state,
                    replenishment,
                    side_state.take_profit_tracker or TakeProfitTracker(),
                )

        desired_tp: Decimal | None = None
        updated_tp = side_state.take_profit_tracker
        aggregate = None
        if (
            active_batches
            and not suppress_take_profit
            and not (
                require_target_take_profit_allocation
                and len(active_batches) == 1
            )
        ):
            if len(active_batches) == 1:
                target_is_this_side = (
                    state.group_target_contract == state.contract
                    and state.group_target_side is side_state.side
                    and state.group_target_depth is not None
                )
                monitoring_price = (
                    side_state.rolling_base_reference_average_price
                    if target_is_this_side
                    and side_state.rolling_base_reference_average_price is not None
                    else active_batches[0].average_price
                )
                exit_quantity = active_batches[0].remaining_quantity
                next_carry = None
                exit_layer = state.group_target_depth if target_is_this_side else 0
            else:
                exit_layer = (
                    state.group_target_depth
                    if state.group_target_contract == state.contract
                    and state.group_target_side is side_state.side
                    and state.group_target_depth is not None
                    else effective_aggregate_tail_layer(active_batches)
                )
                aggregate = plan_rounded_aggregate_exit(
                    active_batches,
                    tail_layer=exit_layer,
                    rolling_base_batch_id=side_state.rolling_base_batch_id,
                    base_reference_quantity=(
                        side_state.rolling_base_reference_quantity
                    ),
                    size_step=state.contract_rules.size_step,
                )
                monitoring_price = aggregate.virtual_average_price
                exit_quantity = aggregate.actual_quantity
                next_carry = ZERO
            current_rate = profit_rate(
                side_state.side,
                monitoring_price,
                state.market.operation_price(side_state.side, reduce_only=True),
            )
            updated_tp = advance_take_profit(
                side_state.take_profit_tracker,
                current_rate,
                state.take_profit_tiers,
            )
            if updated_tp.active_tier is not None:
                assert updated_tp.trigger_rate is not None
                raw_trigger = trigger_price(
                    side_state.side,
                    monitoring_price,
                    updated_tp.trigger_rate,
                )
                tp_rule = "lte" if side_state.side is Side.LONG else "gte"
                desired_tp = round_trigger_price(
                    raw_trigger, state.contract_rules.price_tick, rule=tp_rule
                )
                allocation_mode: TakeProfitAllocationMode | None = None
                base_allocation_quantity: Decimal | None = None
                if (
                    aggregate is not None
                    and (
                        require_target_take_profit_allocation
                        or (
                            state.cross_first_order_aggregate_enabled
                            and state.cross_first_order_aggregate_status == "enabled"
                        )
                        or self._selected_group_target_enabled(
                            state, side_state.side
                        )
                    )
                ):
                    tail = active_batches[-1]
                    existing_take_profit = next(
                        (
                            order
                            for order in side_state.active_price_orders
                            if order.purpose == "take_profit"
                        ),
                        None,
                    )
                    keep_tail_only = (
                        existing_take_profit is not None
                        and existing_take_profit.quantity == tail.remaining_quantity
                    )
                    capacity_zone = (
                        side_state.rolling_base_reference_average_price
                        is not None
                        and (
                            desired_tp
                            >= side_state.rolling_base_reference_average_price
                            if side_state.side is Side.LONG
                            else desired_tp
                            <= side_state.rolling_base_reference_average_price
                        )
                    )
                    if keep_tail_only or capacity_zone:
                        allocation_mode = "tail_only"
                        base_allocation_quantity = ZERO
                        monitoring_price = tail.average_price
                        exit_quantity = tail.remaining_quantity
                        next_carry = None
                        tail_rate = profit_rate(
                            side_state.side,
                            monitoring_price,
                            state.market.operation_price(
                                side_state.side, reduce_only=True
                            ),
                        )
                        updated_tp = advance_take_profit(
                            updated_tp,
                            tail_rate,
                            state.take_profit_tiers,
                        )
                        assert updated_tp.trigger_rate is not None
                        raw_trigger = trigger_price(
                            side_state.side,
                            monitoring_price,
                            updated_tp.trigger_rate,
                        )
                        desired_tp = round_trigger_price(
                            raw_trigger,
                            state.contract_rules.price_tick,
                            rule=tp_rule,
                        )
                    else:
                        allocation_mode = "aggregate"
                        base_allocation_quantity = aggregate.actual_base_quantity
                tp_action = self._price_order_action(
                    side_state,
                    purpose="take_profit",
                    quantity=exit_quantity,
                    trigger_price=desired_tp,
                    trigger_rule=tp_rule,
                    reduce_only=True,
                    layer_no=exit_layer,
                    entitlement_carry_after_fill=next_carry,
                    allocation_mode=allocation_mode,
                    base_allocation_quantity=base_allocation_quantity,
                    require_target_take_profit_allocation=(
                        require_target_take_profit_allocation
                    ),
                )
                if tp_action is not None:
                    projected = replace(
                        side_state,
                        take_profit_tracker=updated_tp,
                    )
                    if active_refill_order is not None:
                        return CancelPriceOrderAction(
                            side_state.side,
                            active_refill_order.managed_order_id,
                            "base_refill",
                        ), SideProjection(
                            projected,
                            replenishment,
                            updated_tp,
                            desired_take_profit_trigger=desired_tp,
                        )
                    return tp_action, SideProjection(
                        projected,
                        replenishment,
                        updated_tp,
                        desired_take_profit_trigger=desired_tp,
                    )

        if (
            refill_enabled
            and allow_base_refill_creation
            and not suppress_base_refill
            and active_refill_order is None
            and side_state.rolling_base_batch_id is not None
            and side_state.rolling_base_reference_quantity is not None
            and side_state.rolling_base_reference_average_price is not None
        ):
            rolling_base = next(
                (
                    batch
                    for batch in active_batches
                    if batch.id == side_state.rolling_base_batch_id
                ),
                None,
            )
            if rolling_base is None:
                raise ValueError("rolling base reference has no active batch")
            refill = plan_base_refill(
                side_state.side,
                side_state.rolling_base_reference_quantity,
                rolling_base.remaining_quantity,
                side_state.rolling_base_reference_average_price,
                state.market.operation_price(side_state.side, reduce_only=False),
                state.contract_rules.size_step,
            )
            if refill is not None:
                refill_rule = (
                    "gte" if side_state.side is Side.LONG else "lte"
                )
                refill_trigger = round_trigger_price(
                    refill.trigger_price,
                    state.contract_rules.price_tick,
                    rule=refill_rule,
                )
                refill_action = CreateOrdinaryAction(
                    side=side_state.side,
                    quantity=refill.quantity,
                    purpose="base_refill",
                    reduce_only=False,
                    layer_no=0,
                    reference_version=side_state.rolling_base_reference_version,
                    limit_price=refill_trigger,
                    time_in_force="gtc",
                )
                if refill_action is not None:
                    projected = replace(
                        side_state, take_profit_tracker=updated_tp
                    )
                    return refill_action, SideProjection(
                        projected,
                        replenishment,
                        updated_tp,
                        desired_take_profit_trigger=desired_tp,
                    )

        if active_refill_order is not None:
            projected = replace(
                side_state, take_profit_tracker=updated_tp
            )
            return None, SideProjection(
                projected,
                replenishment,
                updated_tp,
                desired_take_profit_trigger=desired_tp,
            )

        desired_replenishment: Decimal | None = None
        rule = self._rule_for(side_state, state, required=False)
        if rule is not None and side_state.last_fill_price is not None:
            replenishment = advance_replenishment(
                side_state.side,
                side_state.last_fill_price,
                rule.gap_rate,
                rule.callback_rate,
                state.market.operation_price(side_state.side, reduce_only=False),
                replenishment,
            )
            if replenishment.armed:
                assert replenishment.target_price is not None
                replenishment_rule = (
                    "gte" if side_state.side is Side.LONG else "lte"
                )
                desired_replenishment = round_trigger_price(
                    replenishment.target_price,
                    state.contract_rules.price_tick,
                    rule=replenishment_rule,
                )
                base_quantity = contracts_for_margin(
                    state.base_margin_usdt,
                    state.leverage,
                    side_state.last_fill_price,
                    state.contract_rules.quanto_multiplier,
                    state.contract_rules.size_step,
                    state.contract_rules.size_min,
                    state.contract_rules.size_max,
                )
                quantity = round_half_up_to_step(
                    base_quantity * rule.quantity_multiple,
                    state.contract_rules.size_step,
                )
                replenishment_action = self._price_order_action(
                    side_state,
                    purpose="replenishment",
                    quantity=quantity,
                    trigger_price=desired_replenishment,
                    trigger_rule=replenishment_rule,
                    reduce_only=False,
                    layer_no=rule.layer_no,
                )
                if replenishment_action is not None:
                    projected = replace(
                        side_state,
                        replenishment_armed=True,
                        replenishment_extremum=replenishment.extremum_price,
                        take_profit_tracker=updated_tp,
                    )
                    return replenishment_action, SideProjection(
                        projected,
                        replenishment,
                        updated_tp,
                        desired_replenishment,
                        desired_tp,
                    )

        projected = replace(
            side_state,
            replenishment_armed=replenishment.armed,
            replenishment_extremum=replenishment.extremum_price,
            take_profit_tracker=updated_tp,
        )
        return None, SideProjection(
            projected,
            replenishment,
            updated_tp,
            desired_replenishment,
            desired_tp,
        )

    @staticmethod
    def _rule_for(
        side_state: SideExecutionState,
        state: ExecutionState,
        *,
        required: bool = True,
    ) -> ReplenishmentRule | None:
        for rule in state.replenishment_rules:
            if rule.layer_no == side_state.next_layer:
                return rule
        if required:
            raise ValueError("persisted replenishment state has no matching rule")
        return None

    @staticmethod
    def _price_order_action(
        side_state: SideExecutionState,
        *,
        purpose: str,
        quantity: Decimal,
        trigger_price: Decimal,
        trigger_rule: str,
        reduce_only: bool,
        layer_no: int,
        entitlement_carry_after_fill: Decimal | None = None,
        allocation_mode: TakeProfitAllocationMode | None = None,
        base_allocation_quantity: Decimal | None = None,
        reference_version: int | None = None,
        cross_aggregate_group_id: int | None = None,
        cross_aggregate_leg: str | None = None,
        cross_aggregate_group_version: int | None = None,
        require_target_take_profit_allocation: bool = False,
    ) -> ExternalAction | None:
        current: ActivePriceOrder | None = next(
            (
                order
                for order in side_state.active_price_orders
                if order.purpose == purpose
                and order.cross_aggregate_group_id == cross_aggregate_group_id
                and order.cross_aggregate_leg == cross_aggregate_leg
            ),
            None,
        )
        if current is not None:
            if current.is_triggered_child or current.is_unknown:
                return None
            if (
                current.trigger_price == trigger_price
                and current.quantity == quantity
                and (
                    not require_target_take_profit_allocation
                    or (
                        current.allocation_metadata_valid
                        and current.allocation_mode == allocation_mode
                        and current.base_allocation_quantity
                        == base_allocation_quantity
                    )
                )
            ):
                return None
            return CancelPriceOrderAction(
                side_state.side, current.managed_order_id, purpose
            )
        return CreatePriceOrderAction(
            side_state.side,
            quantity,
            purpose,
            trigger_price,
            trigger_rule,
            reduce_only,
            layer_no,
            entitlement_carry_after_fill,
            allocation_mode,
            base_allocation_quantity,
            reference_version,
            cross_aggregate_group_id,
            cross_aggregate_leg,
            cross_aggregate_group_version,
        )
