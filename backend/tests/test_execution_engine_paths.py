from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

from app.domain.execution.types import Side, TakeProfitTracker
from app.services.execution_engine import (
    CancelPriceOrderAction,
    CreatePriceOrderAction,
    ExecutionEngine,
)
from app.services.execution_state import (
    ActivePriceOrder,
    ReplenishmentRule,
    SideExecutionState,
)

from .test_execution_engine import NOW, batch, empty_state


def test_short_replenishment_is_mirrored() -> None:
    short = SideExecutionState(
        side=Side.SHORT,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("103").with_sides(
        SideExecutionState(side=Side.LONG, opening_pending=True), short
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreatePriceOrderAction(
            Side.SHORT, D("10"), "replenishment", D("102.48"), "lte", False, 1
        ),
    )


def test_replenishment_quantity_uses_half_up_rounding_to_contract_step() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = replace(
        empty_state("97"),
        base_margin_usdt=D("0.35"),
        replenishment_rules=(
            ReplenishmentRule(1, D("1.5"), D("2"), D("0.5")),
        ),
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreatePriceOrderAction(
            Side.LONG, D("11"), "replenishment", D("97.49"), "gte", False, 1
        ),
    )


def test_changed_target_cancels_before_replacement() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        replenishment_armed=True,
        replenishment_extremum=D("97"),
        batches=(batch(1, 1, "7", "7", "100"),),
        active_price_orders=(
            ActivePriceOrder(44, "replenishment", D("97.49"), D("7")),
        ),
    )
    state = empty_state("96").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CancelPriceOrderAction(Side.LONG, 44, "replenishment"),
    )
    assert decision.projection_for(Side.LONG).desired_replenishment_trigger == D("96.48")


def test_layer_one_aggregate_uses_half_of_rolling_base_plus_tail() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("7"),
        batches=(
            batch(1, 1, "7", "7", "100"),
            batch(2, 2, "7", "7", "90"),
        ),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("96").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.reduce_only is True
    assert action.quantity == D("11")
    assert action.entitlement_carry_after_fill == D("0")


def test_layer_two_aggregate_uses_one_quarter_of_rolling_base_plus_tail() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=3,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("8"),
        batches=(
            batch(1, 1, "8", "8", "100"),
            batch(2, 2, "4", "4", "95"),
            batch(3, 3, "4", "4", "90"),
        ),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("95").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.layer_no == 2
    assert action.quantity == D("6")
    assert action.entitlement_carry_after_fill == D("0")


def test_promoted_base_rebases_historical_layer_two_tail_to_layer_one() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=3,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("7"),
        batches=(
            batch(1, 1, "7", "7", "100"),
            batch(2, 2, "8", "8", "90"),
        ),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("96").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.layer_no == 1
    assert action.quantity == D("12")


def test_multiple_promotions_rebase_share_by_current_active_batch_count() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=6,
        last_fill_price=D("80"),
        rolling_base_batch_id=10,
        rolling_base_reference_quantity=D("7"),
        batches=(
            batch(10, 10, "7", "7", "100"),
            batch(11, 11, "8", "8", "90"),
            batch(12, 12, "21", "21", "80"),
        ),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("90").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.layer_no == 2
    assert action.quantity == D("23")


def test_standalone_take_profit_ignores_base_entitlement_carry() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        base_exit_entitlement_carry=D("0.7"),
        batches=(batch(1, 4, "7", "4", "100"),),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("101.5").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.quantity == D("4")
    assert action.layer_no == 0
    assert action.entitlement_carry_after_fill is None


def test_promoted_standalone_base_uses_effective_layer_zero() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=6,
        last_fill_price=D("100"),
        rolling_base_batch_id=4,
        rolling_base_reference_quantity=D("7"),
        batches=(batch(4, 4, "7", "7", "100"),),
        take_profit_tracker=TakeProfitTracker(),
    )
    state = empty_state("102").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)
    action = decision.actions[0]

    assert isinstance(action, CreatePriceOrderAction)
    assert action.purpose == "take_profit"
    assert action.layer_no == 0
    assert action.quantity == D("7")


def test_aggregate_monitoring_uses_rounded_virtual_plan_and_real_available_exit() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("8"),
        batches=(
            batch(1, 1, "8", "2", "120"),
            batch(2, 2, "21", "21", "100"),
        ),
    )
    state = empty_state("105").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    action = decision.actions[0]
    assert isinstance(action, CreatePriceOrderAction)
    assert action.quantity == D("23")
    assert action.trigger_price == D("104.72")
    assert action.entitlement_carry_after_fill == D("0")


def test_take_profit_uses_the_run_snapshot_tiers_instead_of_defaults() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("10"),
        batches=(
            batch(1, 1, "10", "10", "100"),
            batch(2, 2, "10", "10", "90"),
        ),
    )
    state = replace(
        empty_state("93"),
        take_profit_tiers=(
            (1, D("5"), D("15")),
            (2, D("6"), D("10")),
            (3, D("7"), D("10")),
            (4, D("8"), D("10")),
        ),
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, CreatePriceOrderAction) and action.purpose == "take_profit"
        for action in decision.actions
    )


def test_take_profit_order_has_priority_over_replenishment_write() -> None:
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("100"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("10"),
        batches=(
            batch(1, 1, "10", "10", "100"),
            batch(2, 2, "10", "10", "90"),
        ),
    )
    # Layer-1 aggregate average is about 93.33; 95 is above the first tier while
    # also below the 2% replenishment activation from the latest 100 fill.
    state = empty_state("95").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert len(decision.actions) == 1
    assert decision.actions[0].purpose == "take_profit"
