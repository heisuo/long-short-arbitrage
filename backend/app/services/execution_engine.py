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
)
from app.services.execution_state import (
    ActivePriceOrder,
    ExecutionState,
    ReplenishmentRule,
    SideExecutionState,
)


@dataclass(frozen=True)
class CreateOrdinaryAction:
    side: Side
    quantity: Decimal
    purpose: str
    reduce_only: bool
    layer_no: int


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

    def projection_for(self, side: Side) -> SideProjection:
        for projection in self.projections:
            if projection.side_state.side is side:
                return projection
        raise LookupError(f"projection for {side.value} was not produced")


class ExecutionEngine:
    """Advance already-reconciled state without performing any I/O."""

    def __init__(self, *, max_market_age: timedelta = timedelta(seconds=3)) -> None:
        if max_market_age <= timedelta(0):
            raise ValueError("max_market_age must be positive")
        self._max_market_age = max_market_age

    def decide(self, state: ExecutionState) -> ExecutionDecision:
        market_age = state.now - state.market.occurred_at
        if market_age < timedelta(0) or market_age > self._max_market_age:
            return ExecutionDecision((), (), "stale_market_data")

        initial_quantity = contracts_for_margin(
            state.base_margin_usdt,
            state.leverage,
            state.market.last_price,
            state.contract_rules.quanto_multiplier,
            state.contract_rules.size_step,
            state.contract_rules.size_min,
            state.contract_rules.size_max,
        )
        if state.opening_double_enabled:
            initial_quantity = initial_quantity * 2

        actions: list[ExternalAction] = []
        projections: list[SideProjection] = []
        group_creation_selected = False
        newly_reserved_opposite_sides: set[Side] = set()
        for side_state in state.sides:
            if side_state.cross_aggregate_group is not None:
                group_actions, projection = self._decide_cross_group(
                    state, side_state
                )
                if group_actions:
                    actions.extend(group_actions)
                    projections.append(projection)
                    continue
                maintenance_action, maintenance = self._decide_side(
                    state, side_state, suppress_take_profit=True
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
                    state, side_state, suppress_take_profit=True
                )
                if maintenance_action is not None:
                    actions.append(maintenance_action)
                projections.append(maintenance)
                continue
            active_batches = side_state.active_batches()
            if not active_batches:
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

            if side_state.side in newly_reserved_opposite_sides or any(
                item.cross_aggregate_group is not None
                and item.cross_aggregate_group.opposite_side is side_state.side
                for item in state.sides
            ):
                projections.append(
                    SideProjection(
                        side_state,
                        ReplenishmentTracker(),
                        side_state.take_profit_tracker,
                    )
                )
                continue

            opposite_state = next(
                (
                    item
                    for item in state.sides
                    if item.side is not side_state.side
                ),
                None,
            )
            if (
                state.cross_first_order_aggregate_enabled
                and state.cross_first_order_aggregate_status == "enabled"
                and not group_creation_selected
                and opposite_state is not None
                and not side_state.active_price_orders
                and not opposite_state.active_price_orders
                and len(active_batches) == 1
                and len(opposite_state.active_batches()) >= 2
                and side_state.rolling_base_batch_id == active_batches[0].id
                and side_state.rolling_base_reference_quantity
                == active_batches[0].remaining_quantity
                and side_state.rolling_base_reference_average_price is not None
                and opposite_state.rolling_base_reference_average_price is not None
            ):
                candidate = plan_cross_aggregate(
                    initiator_side=side_state.side,
                    initiator_reference_quantity=(
                        side_state.rolling_base_reference_quantity
                    ),
                    initiator_reference_price=(
                        side_state.rolling_base_reference_average_price
                    ),
                    opposite_reference_price=(
                        opposite_state.rolling_base_reference_average_price
                    ),
                    total_layer_count=(
                        max(len(active_batches) - 1, 0)
                        + max(len(opposite_state.active_batches()) - 1, 0)
                    ),
                    size_step=state.contract_rules.size_step,
                )
                if sum(
                    (
                        item.remaining_quantity
                        for item in opposite_state.active_batches()
                    ),
                    ZERO,
                ) >= candidate.aggregate_quantity:
                    actions.append(
                        CreateCrossAggregateGroupAction(
                            side_state.side, opposite_state.side
                        )
                    )
                    projections.append(
                        SideProjection(
                            side_state,
                            ReplenishmentTracker(),
                            side_state.take_profit_tracker,
                        )
                    )
                    group_creation_selected = True
                    newly_reserved_opposite_sides.add(opposite_state.side)
                    continue

            action, projection = self._decide_side(state, side_state)
            projections.append(projection)
            if action is not None:
                actions.append(action)
        return ExecutionDecision(tuple(actions), tuple(projections))

    def _decide_cross_group(
        self, state: ExecutionState, side_state: SideExecutionState
    ) -> tuple[tuple[ExternalAction, ...], SideProjection]:
        group = side_state.cross_aggregate_group
        assert group is not None
        if group.initiator_side is not side_state.side:
            raise ValueError("cross aggregate group is bound to the wrong side")
        if (
            not state.cross_first_order_aggregate_enabled
            or state.cross_first_order_aggregate_status != "enabled"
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
        has_triggered_child = any(
            order.is_triggered_child for order in group_orders
        )
        if group.replan_requested and not has_triggered_child:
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
        desired_plan = self._current_cross_plan(state, group.initiator_side)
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
        )
        if plan_changed and not has_triggered_child:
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
            state.market.last_price,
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

    @staticmethod
    def _current_cross_plan(
        state: ExecutionState, initiator_side: Side
    ):
        initiator = next(
            (item for item in state.sides if item.side is initiator_side), None
        )
        opposite = next(
            (item for item in state.sides if item.side is not initiator_side),
            None,
        )
        if (
            initiator is None
            or opposite is None
            or initiator.rolling_base_reference_quantity is None
            or initiator.rolling_base_reference_average_price is None
            or opposite.rolling_base_reference_average_price is None
        ):
            return None
        total_layer_count = sum(
            max(len(item.active_batches()) - 1, 0) for item in state.sides
        )
        if total_layer_count == 0:
            return None
        return plan_cross_aggregate(
            initiator_side=initiator_side,
            initiator_reference_quantity=(
                initiator.rolling_base_reference_quantity
            ),
            initiator_reference_price=(
                initiator.rolling_base_reference_average_price
            ),
            opposite_reference_price=(
                opposite.rolling_base_reference_average_price
            ),
            total_layer_count=total_layer_count,
            size_step=state.contract_rules.size_step,
        )

    def _decide_side(
        self,
        state: ExecutionState,
        side_state: SideExecutionState,
        *,
        suppress_take_profit: bool = False,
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
            state.cross_first_order_aggregate_enabled
            and state.cross_first_order_aggregate_status
            in {"enabled_waiting_cycle", "enabled"}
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
            if refill_order.is_triggered_child:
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
                state.market.last_price,
                state.contract_rules.size_step,
            )
            if refill is None:
                action: ExternalAction | None = (
                    None
                    if active_refill_order.is_triggered_child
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
        if active_batches and not suppress_take_profit:
            if len(active_batches) == 1:
                monitoring_price = active_batches[0].average_price
                exit_quantity = active_batches[0].remaining_quantity
                next_carry = None
                exit_layer = 0
            else:
                exit_layer = effective_aggregate_tail_layer(active_batches)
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
                state.market.last_price,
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
                    and state.cross_first_order_aggregate_enabled
                    and state.cross_first_order_aggregate_status == "enabled"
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
                            state.market.last_price,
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
                )
                if tp_action is not None:
                    projected = replace(
                        side_state,
                        take_profit_tracker=updated_tp,
                    )
                    return tp_action, SideProjection(
                        projected,
                        replenishment,
                        updated_tp,
                        desired_take_profit_trigger=desired_tp,
                    )

        if (
            refill_enabled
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
                state.market.last_price,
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
                refill_action = self._price_order_action(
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

        desired_replenishment: Decimal | None = None
        rule = self._rule_for(side_state, state, required=False)
        if rule is not None and side_state.last_fill_price is not None:
            replenishment = advance_replenishment(
                side_state.side,
                side_state.last_fill_price,
                rule.gap_rate,
                rule.callback_rate,
                state.market.last_price,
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
            if current.is_triggered_child:
                return None
            if current.trigger_price == trigger_price and current.quantity == quantity:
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
