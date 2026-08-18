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
from app.domain.execution.types import ReplenishmentTracker, Side, TakeProfitTracker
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


@dataclass(frozen=True)
class CancelPriceOrderAction:
    side: Side
    managed_order_id: int
    purpose: str


ExternalAction = CreateOrdinaryAction | CreatePriceOrderAction | CancelPriceOrderAction


@dataclass(frozen=True)
class SideProjection:
    side_state: SideExecutionState
    replenishment_tracker: ReplenishmentTracker
    take_profit_tracker: TakeProfitTracker | None
    desired_replenishment_trigger: Decimal | None = None
    desired_take_profit_trigger: Decimal | None = None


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
        for side_state in state.sides:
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

            action, projection = self._decide_side(state, side_state)
            projections.append(projection)
            if action is not None:
                actions.append(action)
        return ExecutionDecision(tuple(actions), tuple(projections))

    def _decide_side(
        self, state: ExecutionState, side_state: SideExecutionState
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

        desired_tp: Decimal | None = None
        updated_tp = side_state.take_profit_tracker
        active_batches = side_state.active_batches()
        if active_batches:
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
                tp_action = self._price_order_action(
                    side_state,
                    purpose="take_profit",
                    quantity=exit_quantity,
                    trigger_price=desired_tp,
                    trigger_rule=tp_rule,
                    reduce_only=True,
                    layer_no=exit_layer,
                    entitlement_carry_after_fill=next_carry,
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
    ) -> ExternalAction | None:
        current: ActivePriceOrder | None = next(
            (
                order
                for order in side_state.active_price_orders
                if order.purpose == purpose
            ),
            None,
        )
        if current is not None:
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
        )
