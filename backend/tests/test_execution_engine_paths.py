from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

from app.domain.execution.types import Side, TakeProfitTracker
from app.services.execution_engine import (
    CancelPriceOrderAction,
    CreateCrossAggregateGroupAction,
    ApplyCrossAggregateReplanAction,
    CreateOrdinaryAction,
    CreatePriceOrderAction,
    ExecutionEngine,
    RequestCrossAggregateReplanAction,
)
from app.services.execution_state import (
    ActiveCrossAggregateGroup,
    CrossAggregateAllocationView,
    ActivePriceOrder,
    ReplenishmentRule,
    SideExecutionState,
)

from .test_execution_engine import NOW, batch, empty_state


def test_active_price_order_defaults_to_known_state():
    order = ActivePriceOrder(1, "take_profit", D("100"), D("1"))

    assert order.is_unknown is False
    assert order.allocation_metadata_valid is False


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


def _capacity_state(
    side: Side, market: str, *, base_remaining: str = "8"
) -> tuple:
    base_price, tail_price = (
        ("100", "90") if side is Side.LONG else ("100", "110")
    )
    active = SideExecutionState(
        side=side,
        next_layer=2,
        last_fill_price=D(tail_price),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D(base_price),
        batches=(
            batch(1, 1, "8", base_remaining, base_price),
            batch(2, 2, "8", "8", tail_price),
        ),
    )
    other = SideExecutionState(
        side=Side.SHORT if side is Side.LONG else Side.LONG,
        opening_pending=True,
    )
    state = replace(
        empty_state(market), cross_first_order_aggregate_enabled=True
    ).with_sides(active, other)
    return state, active


def test_full_long_base_can_aggregate_on_both_sides_of_the_anchor():
    below, _ = _capacity_state(Side.LONG, "96")
    above, _ = _capacity_state(Side.LONG, "101")

    below_action = ExecutionEngine().decide(below).actions[0]
    above_action = ExecutionEngine().decide(above).actions[0]

    assert below_action.allocation_mode == "aggregate"
    assert below_action.base_allocation_quantity == D("4")
    assert below_action.quantity == D("12")
    assert above_action.allocation_mode == "aggregate"
    assert above_action.base_allocation_quantity == D("4")
    assert above_action.quantity == D("12")


def test_full_short_base_can_aggregate_on_both_sides_of_the_anchor():
    above, _ = _capacity_state(Side.SHORT, "104")
    below, _ = _capacity_state(Side.SHORT, "99")

    above_action = ExecutionEngine().decide(above).actions[0]
    below_action = ExecutionEngine().decide(below).actions[0]

    assert above_action.allocation_mode == "aggregate"
    assert above_action.base_allocation_quantity == D("4")
    assert below_action.allocation_mode == "aggregate"
    assert below_action.base_allocation_quantity == D("4")
    assert below_action.quantity == D("12")


def test_partial_long_base_on_profit_side_exits_tail_without_aggregation():
    state, _ = _capacity_state(Side.LONG, "101", base_remaining="2")

    action = ExecutionEngine().decide(state).actions[0]

    assert action.allocation_mode == "tail_only"
    assert action.base_allocation_quantity == D("0")
    assert action.quantity == D("8")


def test_partial_short_base_on_profit_side_exits_tail_without_aggregation():
    state, _ = _capacity_state(Side.SHORT, "99", base_remaining="2")

    action = ExecutionEngine().decide(state).actions[0]

    assert action.allocation_mode == "tail_only"
    assert action.base_allocation_quantity == D("0")
    assert action.quantity == D("8")


def test_partial_bases_at_the_anchor_refill_before_take_profit():
    long_equal, _ = _capacity_state(
        Side.LONG, "100", base_remaining="2"
    )
    short_equal, _ = _capacity_state(
        Side.SHORT, "100", base_remaining="2"
    )

    long_action = ExecutionEngine().decide(long_equal).actions[0]
    short_action = ExecutionEngine().decide(short_equal).actions[0]

    assert long_action.purpose == "base_refill"
    assert short_action.purpose == "base_refill"
    assert long_action.quantity == D("6")
    assert short_action.quantity == D("6")


def test_tail_only_mode_stays_stable_while_price_remains_on_profit_side():
    state, side = _capacity_state(Side.LONG, "101", base_remaining="2")
    first = ExecutionEngine().decide(state)
    action = first.actions[0]
    prepared = replace(
        first.projection_for(Side.LONG).side_state,
        active_price_orders=(
            ActivePriceOrder(
                91, "take_profit", action.trigger_price, action.quantity
            ),
        ),
    )

    still_profitable = state.with_market(D("101"), state.now).with_side(prepared)
    second = ExecutionEngine().decide(still_profitable)

    assert not second.actions
    assert second.projection_for(Side.LONG).take_profit_tracker == (
        first.projection_for(Side.LONG).take_profit_tracker
    )


def test_base_refill_creates_one_anchor_gtc_order_without_churn():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(batch(1, 1, "24", "2", "100"),),
    )
    state = replace(
        empty_state("90"), cross_first_order_aggregate_enabled=True
    ).with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    first = ExecutionEngine().decide(state)
    action = first.actions[0]
    unchanged = replace(
        long,
        active_price_orders=(
            ActivePriceOrder(88, "base_refill", D("100"), D("22")),
        ),
    )
    second = ExecutionEngine().decide(state.with_side(unchanged))

    assert isinstance(action, CreateOrdinaryAction)
    assert action.purpose == "base_refill"
    assert action.quantity == D("22")
    assert action.limit_price == D("100")
    assert action.time_in_force == "gtc"
    assert action.reduce_only is False
    assert action.layer_no == 0
    assert action.reference_version == 7
    assert not second.actions


def test_selected_group_target_refills_anchor_with_legacy_switch_disabled():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(batch(1, 1, "24", "2", "100"),),
    )
    state = replace(
        empty_state("90"),
        cross_first_order_aggregate_enabled=False,
        cross_first_order_aggregate_status="disabled",
        group_target_contract="SOXL_USDT",
        group_target_side=Side.LONG,
        group_target_depth=11,
    ).with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateOrdinaryAction(
            side=Side.LONG,
            quantity=D("22"),
            purpose="base_refill",
            reduce_only=False,
            layer_no=0,
            reference_version=7,
            limit_price=D("100"),
            time_in_force="gtc",
        ),
    )


def test_triggered_partial_refill_child_is_not_canceled_when_feature_is_disabled():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "7", "100"),),
        active_price_orders=(
            ActivePriceOrder(
                88,
                "base_refill",
                D("100"),
                D("17"),
                is_triggered_child=True,
            ),
        ),
    )
    state = empty_state("99").with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    assert not ExecutionEngine().decide(state).actions


def test_triggered_partial_refill_child_is_not_canceled_outside_anchor_zone():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "7", "100"),),
        active_price_orders=(
            ActivePriceOrder(
                88,
                "base_refill",
                D("100"),
                D("17"),
                is_triggered_child=True,
            ),
        ),
    )
    state = replace(
        empty_state("101"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))

    assert not ExecutionEngine().decide(state).actions


def test_short_base_refill_uses_resting_gtc_at_frozen_anchor():
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=3,
        batches=(batch(2, 1, "24", "8", "100"),),
    )
    state = replace(
        empty_state("101"), cross_first_order_aggregate_enabled=True
    ).with_sides(
        SideExecutionState(side=Side.LONG, opening_pending=True), short
    )

    action = ExecutionEngine().decide(state).actions[0]

    assert action.purpose == "base_refill"
    assert action.quantity == D("16")
    assert action.limit_price == D("100")
    assert action.time_in_force == "gtc"
    assert action.reference_version == 3


def test_changed_base_refill_reference_cancels_before_replacement():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("101"),
        rolling_base_reference_version=8,
        batches=(batch(1, 1, "24", "2", "100"),),
        active_price_orders=(
            ActivePriceOrder(88, "base_refill", D("100"), D("22")),
        ),
    )
    state = replace(
        empty_state("90"), cross_first_order_aggregate_enabled=True
    ).with_sides(
        long, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CancelPriceOrderAction(Side.LONG, 88, "base_refill"),
    )


def test_profitable_take_profit_cancels_resting_refill_before_reduction():
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(
            batch(1, 1, "24", "2", "100"),
            batch(2, 2, "7", "7", "90"),
        ),
        active_price_orders=(
            ActivePriceOrder(88, "base_refill", D("100"), D("22")),
        ),
    )
    state = replace(
        empty_state("101"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))

    decision = ExecutionEngine().decide(state)

    assert len(decision.actions) == 1
    assert isinstance(decision.actions[0], CancelPriceOrderAction)
    assert decision.actions[0].purpose == "base_refill"
    assert decision.actions[0].managed_order_id == 88


def test_stale_take_profit_is_canceled_before_loss_side_base_refill():
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(
            batch(1, 1, "24", "2", "100"),
            batch(2, 2, "7", "7", "90"),
        ),
    )
    state = replace(
        empty_state("96"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))
    with_take_profit = replace(
        long,
        active_price_orders=(
            ActivePriceOrder(
                89,
                "take_profit",
                D("95"),
                D("7"),
            ),
        ),
    )

    decision = ExecutionEngine().decide(state.with_side(with_take_profit))

    assert len(decision.actions) == 1
    assert decision.actions[0] == CancelPriceOrderAction(
        Side.LONG, 89, "take_profit"
    )


def _active_cross_group() -> ActiveCrossAggregateGroup:
    return ActiveCrossAggregateGroup(
        id=51,
        version=1,
        status="planned",
        initiator_side=Side.LONG,
        opposite_side=Side.SHORT,
        opposite_layer_count=1,
        total_layer_count=2,
        replan_requested=False,
        selection_share=D("0.25"),
        initiator_quantity=D("24"),
        aggregate_quantity=D("2"),
        net_quantity=D("22"),
        initiator_reference_price=D("100"),
        opposite_reference_price=D("80"),
        virtual_price=D("101.818181818181818182"),
        active_tier=None,
        peak_profit_rate=D("0"),
        trigger_price=None,
        initiator_allocations=(
            CrossAggregateAllocationView(1, D("24"), D("0")),
        ),
        opposite_allocations=(
            CrossAggregateAllocationView(2, D("2"), D("0")),
        ),
        opposite_reference_quantity=D("8"),
    )


def _cross_group_identity_state(group: ActiveCrossAggregateGroup):
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    return replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)


def test_cross_group_uses_virtual_price_and_emits_two_shared_trigger_legs():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    state = replace(
        empty_state("112.2"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert len(decision.actions) == 2
    initiator, opposite = decision.actions
    assert initiator.purpose == opposite.purpose == "cross_take_profit"
    assert initiator.quantity == D("24")
    assert opposite.quantity == D("2")
    assert initiator.trigger_price == opposite.trigger_price == D("111.16")
    assert initiator.trigger_rule == opposite.trigger_rule == "lte"
    assert initiator.cross_aggregate_group_id == 51
    assert initiator.cross_aggregate_leg == "initiator"
    assert opposite.cross_aggregate_leg == "opposite"
    assert initiator.reduce_only is opposite.reduce_only is True


def test_selected_group_target_tracks_cross_group_with_legacy_switch_disabled():
    state = replace(
        _cross_group_identity_state(_active_cross_group()).with_market(D("112.2"), NOW),
        cross_first_order_aggregate_enabled=False,
        cross_first_order_aggregate_status="disabled",
        group_target_contract="SOXL_USDT",
        group_target_side=Side.SHORT,
        group_target_depth=2,
    )

    decision = ExecutionEngine().decide(state)

    assert len(decision.actions) == 2
    assert all(action.purpose == "cross_take_profit" for action in decision.actions)


def test_cross_group_arms_then_cancels_refill_before_exposing_exit_legs():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "2", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
        active_price_orders=(
            ActivePriceOrder(88, "base_refill", D("80"), D("6")),
        ),
    )
    state = replace(
        empty_state("112.2"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CancelPriceOrderAction(Side.SHORT, 88, "base_refill"),
    )
    tracker = decision.projection_for(Side.LONG).cross_group_tracker
    assert tracker is not None
    assert tracker.active_tier is not None
    assert tracker.peak_rate > D("0")


def test_cross_group_does_not_block_initiator_replenishment_maintenance():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    state = replace(
        empty_state("97"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    replenishment = next(
        item for item in decision.actions if item.purpose == "replenishment"
    )
    assert replenishment.side is Side.LONG
    assert replenishment.trigger_price == D("97.49")


def test_active_cross_group_keeps_target_base_refill_available_while_tracking():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "2", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateOrdinaryAction(
            side=Side.SHORT,
            quantity=D("6"),
            purpose="base_refill",
            reduce_only=False,
            layer_no=0,
            reference_version=1,
            limit_price=D("80"),
            time_in_force="gtc",
        ),
    )


def test_cross_group_requests_replan_when_combined_depth_changes():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(
            batch(1, 1, "24", "24", "100"),
            batch(4, 2, "7", "7", "90"),
        ),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        RequestCrossAggregateReplanAction(group.id, group.version),
    )


def test_cross_group_requests_replan_when_source_tail_batch_identity_changes():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=4,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(4, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )

    decision = ExecutionEngine().decide(
        replace(empty_state("100"), cross_first_order_aggregate_enabled=True)
        .with_sides(long, short)
    )

    assert decision.actions == (
        RequestCrossAggregateReplanAction(group.id, group.version),
    )


def test_cross_group_requests_replan_when_target_base_identity_or_reference_changes():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    changed_base = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=5,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(5, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    changed_reference = replace(
        changed_base,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("9"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    changed_reference_with_refill = replace(
        changed_reference,
        active_price_orders=(
            ActivePriceOrder(92, "base_refill", D("80"), D("1")),
        ),
    )
    state = replace(empty_state("100"), cross_first_order_aggregate_enabled=True)

    for sides in (
        (long, changed_base),
        (long, changed_reference),
        (changed_reference, long),
        (changed_reference_with_refill, long),
    ):
        decision = ExecutionEngine().decide(state.with_sides(*sides))

        assert decision.actions == (
            RequestCrossAggregateReplanAction(group.id, group.version),
        )


def test_cross_group_with_matching_identity_does_not_request_replan():
    group = _active_cross_group()
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )

    decision = ExecutionEngine().decide(
        replace(empty_state("100"), cross_first_order_aggregate_enabled=True)
        .with_sides(long, short)
    )

    assert decision.actions == ()


def test_legacy_cross_group_without_reference_identity_requests_replan():
    group = replace(_active_cross_group(), opposite_reference_quantity=None)
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )

    decision = ExecutionEngine().decide(
        replace(empty_state("100"), cross_first_order_aggregate_enabled=True)
        .with_sides(long, short)
    )

    assert decision.actions == (
        RequestCrossAggregateReplanAction(group.id, group.version),
    )


def test_draining_cross_group_with_legacy_identity_never_requests_replan():
    group = replace(
        _active_cross_group(),
        status="draining",
        opposite_reference_quantity=None,
    )

    decision = ExecutionEngine().decide(_cross_group_identity_state(group))

    assert not any(
        isinstance(
            action,
            (
                RequestCrossAggregateReplanAction,
                ApplyCrossAggregateReplanAction,
                CancelPriceOrderAction,
            ),
        )
        for action in decision.actions
    )


def test_cross_group_with_applied_allocation_never_requests_replan():
    group = replace(
        _active_cross_group(),
        status="active",
        opposite_reference_quantity=None,
        opposite_allocations=(
            CrossAggregateAllocationView(2, D("2"), D("1")),
        ),
    )

    decision = ExecutionEngine().decide(_cross_group_identity_state(group))

    assert not any(
        isinstance(action, RequestCrossAggregateReplanAction)
        for action in decision.actions
    )


def test_cross_group_with_parent_fill_never_requests_replan():
    group = replace(
        _active_cross_group(),
        opposite_reference_quantity=None,
        has_nonzero_parent_fill=True,
    )

    decision = ExecutionEngine().decide(_cross_group_identity_state(group))

    assert not any(
        isinstance(
            action,
            (
                RequestCrossAggregateReplanAction,
                ApplyCrossAggregateReplanAction,
                CancelPriceOrderAction,
            ),
        )
        for action in decision.actions
    )


def test_draining_requested_cross_group_never_cancels_or_applies_replan():
    group = replace(
        _active_cross_group(),
        status="draining",
        replan_requested=True,
        opposite_reference_quantity=None,
    )

    decision = ExecutionEngine().decide(_cross_group_identity_state(group))

    assert not any(
        isinstance(
            action,
            (ApplyCrossAggregateReplanAction, CancelPriceOrderAction),
        )
        for action in decision.actions
    )


def test_zero_fill_replannable_cross_group_statuses_request_replan():
    for status in ("planned", "prepared", "active"):
        group = replace(
            _active_cross_group(),
            status=status,
            opposite_reference_quantity=None,
        )

        decision = ExecutionEngine().decide(_cross_group_identity_state(group))

        assert decision.actions == (
            RequestCrossAggregateReplanAction(group.id, group.version),
        )


def test_requested_cross_replan_cancels_both_untriggered_parent_legs():
    group = replace(_active_cross_group(), replan_requested=True, version=2)
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        active_price_orders=(
            ActivePriceOrder(91, "cross_take_profit", D("111"), D("24"), 51, "initiator"),
        ),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
        active_price_orders=(
            ActivePriceOrder(92, "cross_take_profit", D("111"), D("8"), 51, "opposite"),
        ),
    )
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert {(item.managed_order_id, item.purpose) for item in decision.actions} == {
        (91, "cross_take_profit"),
        (92, "cross_take_profit"),
    }


def test_requested_cross_replan_applies_after_both_parents_are_terminal():
    group = replace(_active_cross_group(), replan_requested=True, version=2)
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(2, 1, "8", "8", "80"),
            batch(3, 2, "8", "8", "90"),
        ),
    )
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        ApplyCrossAggregateReplanAction(group.id, group.version),
    )


def test_cross_group_blocks_new_initial_until_both_legs_finish():
    group = replace(
        _active_cross_group(),
        status="draining",
        opposite_allocations=(
            CrossAggregateAllocationView(2, D("8"), D("8")),
        ),
    )
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
        cross_aggregate_group=group,
    )
    short = SideExecutionState(side=Side.SHORT, batches=())
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert not any(isinstance(item, CreateOrdinaryAction) for item in decision.actions)


def test_cross_group_creation_suppresses_ordinary_single_base_take_profit():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("100"),
        batches=(
            batch(2, 1, "8", "8", "100"),
            batch(3, 2, "8", "8", "110"),
        ),
    )
    state = replace(
        empty_state("102"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.LONG, Side.SHORT, 2),
    )


def _max_depth_cross_sides() -> tuple[SideExecutionState, SideExecutionState]:
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("19"),
        rolling_base_reference_average_price=D("156"),
        batches=tuple(
            batch(index, index, "19" if index == 1 else "1", "19" if index == 1 else "1", "156")
            for index in range(1, 11)
        ),
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=20,
        rolling_base_reference_quantity=D("26"),
        rolling_base_reference_average_price=D("113"),
        batches=(
            batch(20, 1, "26", "26", "113"),
            batch(21, 2, "26", "26", "113"),
        ),
    )
    return long, short


def _max_depth_cross_state(
    long: SideExecutionState | None = None,
    short: SideExecutionState | None = None,
):
    default_long, default_short = _max_depth_cross_sides()
    return replace(
        empty_state("120"), cross_first_order_aggregate_enabled=True
    ).with_sides(long or default_long, short or default_short)


def test_selected_group_target_creates_cross_group_with_legacy_switch_disabled():
    state = replace(
        _max_depth_cross_state(),
        cross_first_order_aggregate_enabled=False,
        cross_first_order_aggregate_status="disabled",
        group_target_contract="SOXL_USDT",
        group_target_side=Side.LONG,
        group_target_depth=11,
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 11),
    )


def _bound_target_take_profit_state(
    *,
    target_orders: tuple[ActivePriceOrder, ...] = (),
    target_batches=None,
):
    long, short = _max_depth_cross_sides()
    group = ActiveCrossAggregateGroup(
        id=82,
        version=1,
        status="active",
        initiator_side=Side.SHORT,
        opposite_side=Side.LONG,
        opposite_layer_count=9,
        total_layer_count=10,
        replan_requested=False,
        selection_share=D("0.05"),
        initiator_quantity=D("26"),
        aggregate_quantity=D("1"),
        net_quantity=D("25"),
        initiator_reference_price=D("113"),
        opposite_reference_price=D("100"),
        virtual_price=D("111.28"),
        active_tier=None,
        peak_profit_rate=D("0"),
        trigger_price=None,
        initiator_allocations=(
            CrossAggregateAllocationView(21, D("26"), D("0")),
        ),
        opposite_allocations=(
            CrossAggregateAllocationView(1, D("1"), D("0")),
        ),
        opposite_reference_quantity=D("19"),
    )
    source = replace(short, cross_aggregate_group=group)
    target = replace(
        long,
        rolling_base_reference_average_price=D("100"),
        batches=target_batches
        or tuple(
            batch(
                index,
                index,
                "19" if index == 1 else "1",
                "19" if index == 1 else "1",
                "100" if index == 1 else "90",
            )
            for index in range(1, 11)
        ),
        active_price_orders=target_orders,
    )
    return replace(
        _max_depth_cross_state(target, source).with_market(D("105"), NOW),
        cross_first_order_aggregate_status="disabled",
    )


def test_ten_long_layers_make_short_tail_the_source_and_long_base_the_target():
    decision = ExecutionEngine().decide(_max_depth_cross_state())

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 10),
    )
    assert not any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.SHORT
        and action.purpose == "take_profit"
        for action in decision.actions
    )


def test_target_base_refill_can_coexist_with_cross_group_tracking():
    long, short = _max_depth_cross_sides()
    with_refill = replace(
        long,
        active_price_orders=(
            ActivePriceOrder(71, "base_refill", D("156"), D("5")),
        ),
    )
    state = _max_depth_cross_state(with_refill, short)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 10),
    )


def test_unknown_base_refill_blocks_cross_group_without_cancellation():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(
                    76,
                    "base_refill",
                    D("156"),
                    D("1"),
                    is_unknown=True,
                ),
            ),
        ),
        short,
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, (CancelPriceOrderAction, CreateCrossAggregateGroupAction))
        for action in decision.actions
    )


def test_unknown_source_take_profit_blocks_cross_group_without_cancellation():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        long,
        replace(
            short,
            active_price_orders=(
                ActivePriceOrder(
                    77,
                    "take_profit",
                    D("115"),
                    D("26"),
                    is_unknown=True,
                ),
            ),
        ),
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, (CancelPriceOrderAction, CreateCrossAggregateGroupAction))
        for action in decision.actions
    )


def test_unknown_target_take_profit_blocks_cross_group_without_cancellation():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(
                    78,
                    "take_profit",
                    D("160"),
                    D("1"),
                    is_unknown=True,
                ),
            ),
        ),
        short,
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, (CancelPriceOrderAction, CreateCrossAggregateGroupAction))
        for action in decision.actions
    )


def test_target_unknown_precedes_source_take_profit_and_refill_cancellations():
    long, short = _max_depth_cross_sides()
    source = replace(
        short,
        batches=(
            batch(20, 1, "26", "2", "113"),
            batch(21, 2, "26", "26", "113"),
        ),
        active_price_orders=(
            ActivePriceOrder(79, "base_refill", D("113"), D("24")),
            ActivePriceOrder(80, "take_profit", D("115"), D("26")),
        ),
    )
    target = replace(
        long,
        active_price_orders=(
            ActivePriceOrder(
                81,
                "take_profit",
                D("160"),
                D("1"),
                is_unknown=True,
            ),
        ),
    )

    decision = ExecutionEngine().decide(
        _max_depth_cross_state(target, source).with_market(D("120"), NOW)
    )

    assert not any(
        isinstance(action, CancelPriceOrderAction)
        and action.managed_order_id in {79, 80}
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_infeasible_candidate_precedes_source_take_profit_and_refill_cancellations():
    long, short = _max_depth_cross_sides()
    source = replace(
        short,
        batches=(
            batch(20, 1, "26", "2", "113"),
            batch(21, 2, "1", "1", "113"),
        ),
        active_price_orders=(
            ActivePriceOrder(82, "base_refill", D("113"), D("24")),
            ActivePriceOrder(83, "take_profit", D("115"), D("1")),
        ),
    )

    decision = ExecutionEngine().decide(
        _max_depth_cross_state(long, source).with_market(D("120"), NOW)
    )

    assert not any(
        isinstance(action, CancelPriceOrderAction)
        and action.managed_order_id in {82, 83}
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_feasible_candidate_still_cancels_source_refill_before_group_creation():
    long, short = _max_depth_cross_sides()
    source = replace(
        short,
        batches=(
            batch(20, 1, "26", "2", "113"),
            batch(21, 2, "26", "26", "113"),
        ),
        active_price_orders=(
            ActivePriceOrder(84, "base_refill", D("113"), D("24")),
        ),
    )

    decision = ExecutionEngine().decide(_max_depth_cross_state(long, source))

    assert decision.actions == (
        CancelPriceOrderAction(Side.SHORT, 84, "base_refill"),
    )


def test_infeasible_source_tail_falls_back_to_normal_take_profit_maintenance():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        long,
        replace(
            short,
            rolling_base_reference_average_price=D("200"),
            batches=(
                batch(20, 1, "26", "26", "200"),
                batch(21, 2, "1", "1", "200"),
            ),
        ),
    ).with_market(D("100"), NOW)

    decision = ExecutionEngine().decide(state)

    assert any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.SHORT
        and action.purpose == "take_profit"
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_nonpositive_cross_virtual_price_falls_back_to_normal_maintenance():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        long,
        replace(
            short,
            rolling_base_reference_average_price=D("50"),
            batches=(
                batch(20, 1, "26", "26", "50"),
                batch(21, 2, "2", "2", "50"),
            ),
        ),
    ).with_market(D("40"), NOW)

    decision = ExecutionEngine().decide(state)

    assert any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.SHORT
        and action.purpose == "take_profit"
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_triggered_refill_blocks_cross_candidate_without_preempting_other_refill():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(
                    74,
                    "base_refill",
                    D("156"),
                    D("5"),
                    is_triggered_child=True,
                ),
            ),
        ),
        replace(
            short,
            batches=(
                batch(20, 1, "26", "2", "113"),
                batch(21, 2, "26", "26", "113"),
            ),
            active_price_orders=(
                ActivePriceOrder(75, "base_refill", D("113"), D("24")),
            ),
        ),
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, CancelPriceOrderAction)
        and action.managed_order_id == 75
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_untriggered_target_take_profit_can_coexist_with_cross_group_creation():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(
                    73,
                    "take_profit",
                    D("160"),
                    D("1"),
                    allocation_mode="tail_only",
                    base_allocation_quantity=D("0"),
                    allocation_metadata_valid=True,
                ),
            ),
        ),
        short,
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 10),
    )


def test_legacy_target_take_profit_metadata_blocks_group_and_keeps_normal_maintenance():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(85, "take_profit", D("160"), D("1")),
            ),
        ),
        short,
    ).with_market(D("100"), NOW)

    decision = ExecutionEngine().decide(state)

    assert any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.SHORT
        and action.purpose == "take_profit"
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_target_aggregate_reservation_cascades_to_next_real_batch():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        replace(
            long,
            active_price_orders=(
                ActivePriceOrder(
                    86,
                    "take_profit",
                    D("160"),
                    D("19"),
                    allocation_mode="aggregate",
                    base_allocation_quantity=D("19"),
                    allocation_metadata_valid=True,
                ),
            ),
        ),
        short,
    ).with_market(D("100"), NOW)

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 10),
    )


def test_source_take_profit_parent_is_canceled_before_group_creation():
    long, short = _max_depth_cross_sides()
    with_take_profit = replace(
        short,
        active_price_orders=(
            ActivePriceOrder(72, "take_profit", D("115"), D("26")),
        ),
    )
    state = _max_depth_cross_state(long, with_take_profit)

    first = ExecutionEngine().decide(state)
    second = ExecutionEngine().decide(state.with_side(short))

    assert first.actions == (
        CancelPriceOrderAction(Side.SHORT, 72, "take_profit"),
    )
    assert second.actions == (
        CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG, 10),
    )


def test_source_triggered_take_profit_is_not_preempted():
    long, short = _max_depth_cross_sides()
    state = _max_depth_cross_state(
        long,
        replace(
            short,
            active_price_orders=(
                ActivePriceOrder(
                    72,
                    "take_profit",
                    D("115"),
                    D("26"),
                    is_triggered_child=True,
                ),
            ),
        ),
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )
    assert not any(
        isinstance(action, CancelPriceOrderAction) and action.managed_order_id == 72
        for action in decision.actions
    )


def test_equal_depths_keep_both_sides_on_normal_take_profit():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("12"),
        rolling_base_reference_average_price=D("80"),
        batches=(
            batch(1, 1, "12", "12", "80"),
            batch(2, 2, "8", "8", "90"),
        ),
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=3,
        rolling_base_reference_quantity=D("12"),
        rolling_base_reference_average_price=D("120"),
        batches=(
            batch(3, 1, "12", "12", "120"),
            batch(4, 2, "8", "8", "110"),
        ),
    )
    state = replace(
        empty_state("100"), cross_first_order_aggregate_enabled=True
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert {action.side for action in decision.actions if action.purpose == "take_profit"} == {
        Side.LONG,
        Side.SHORT,
    }
    assert not any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


def test_target_side_keeps_normal_same_side_aggregate_take_profit_while_bound():
    long, short = _max_depth_cross_sides()
    group = ActiveCrossAggregateGroup(
        id=81,
        version=1,
        status="planned",
        initiator_side=Side.SHORT,
        opposite_side=Side.LONG,
        opposite_layer_count=9,
        total_layer_count=10,
        replan_requested=False,
        selection_share=D("0.05"),
        initiator_quantity=D("26"),
        aggregate_quantity=D("1"),
        net_quantity=D("25"),
        initiator_reference_price=D("113"),
        opposite_reference_price=D("156"),
        virtual_price=D("111.28"),
        active_tier=None,
        peak_profit_rate=D("0"),
        trigger_price=None,
        initiator_allocations=(
            CrossAggregateAllocationView(21, D("26"), D("0")),
        ),
        opposite_allocations=(
            CrossAggregateAllocationView(1, D("1"), D("0")),
        ),
        opposite_reference_quantity=D("19"),
    )
    source = replace(short, cross_aggregate_group=group)
    target = replace(
        long,
        rolling_base_reference_average_price=D("100"),
        batches=tuple(
            batch(index, index, "19" if index == 1 else "1", "19" if index == 1 else "1", "100" if index == 1 else "90")
            for index in range(1, 11)
        ),
    )
    state = _max_depth_cross_state(target, source).with_market(D("105"), NOW)

    decision = ExecutionEngine().decide(state)

    assert any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.LONG
        and action.purpose == "take_profit"
        for action in decision.actions
    )


def test_full_bound_target_keeps_aggregate_metadata_when_phase_is_disabled():
    long, short = _max_depth_cross_sides()
    group = ActiveCrossAggregateGroup(
        id=82,
        version=1,
        status="active",
        initiator_side=Side.SHORT,
        opposite_side=Side.LONG,
        opposite_layer_count=9,
        total_layer_count=10,
        replan_requested=False,
        selection_share=D("0.05"),
        initiator_quantity=D("26"),
        aggregate_quantity=D("1"),
        net_quantity=D("25"),
        initiator_reference_price=D("113"),
        opposite_reference_price=D("100"),
        virtual_price=D("111.28"),
        active_tier=None,
        peak_profit_rate=D("0"),
        trigger_price=None,
        initiator_allocations=(
            CrossAggregateAllocationView(21, D("26"), D("0")),
        ),
        opposite_allocations=(
            CrossAggregateAllocationView(1, D("1"), D("0")),
        ),
        opposite_reference_quantity=D("19"),
    )
    source = replace(short, cross_aggregate_group=group)
    target = replace(
        long,
        rolling_base_reference_average_price=D("100"),
        batches=tuple(
            batch(
                index,
                index,
                "19" if index == 1 else "1",
                "19" if index == 1 else "1",
                "100" if index == 1 else "90",
            )
            for index in range(1, 11)
        ),
    )
    state = replace(
        _max_depth_cross_state(target, source).with_market(D("105"), NOW),
        cross_first_order_aggregate_status="disabled",
    )

    decision = ExecutionEngine().decide(state)
    action = next(
        item
        for item in decision.actions
        if isinstance(item, CreatePriceOrderAction)
        and item.side is Side.LONG
        and item.purpose == "take_profit"
    )

    assert action.allocation_mode == "aggregate"
    assert action.base_allocation_quantity == D("1")


def test_bound_target_take_profit_replaces_known_order_with_invalid_allocation_metadata():
    baseline = ExecutionEngine().decide(_bound_target_take_profit_state())
    desired = next(
        action
        for action in baseline.actions
        if isinstance(action, CreatePriceOrderAction)
        and action.side is Side.LONG
        and action.purpose == "take_profit"
    )
    invalid_orders = (
        ActivePriceOrder(701, "take_profit", desired.trigger_price, desired.quantity),
        ActivePriceOrder(
            702,
            "take_profit",
            desired.trigger_price,
            desired.quantity,
            allocation_mode="tail_only",
            base_allocation_quantity=D("0"),
            allocation_metadata_valid=True,
        ),
        ActivePriceOrder(
            703,
            "take_profit",
            desired.trigger_price,
            desired.quantity,
            allocation_mode="aggregate",
            base_allocation_quantity=desired.base_allocation_quantity + D("1"),
            allocation_metadata_valid=True,
        ),
    )

    for order in invalid_orders:
        decision = ExecutionEngine().decide(
            _bound_target_take_profit_state(target_orders=(order,))
        )

        assert decision.actions == (
            CancelPriceOrderAction(Side.LONG, order.managed_order_id, "take_profit"),
        )


def test_bound_target_take_profit_keeps_known_order_with_matching_allocation_metadata():
    baseline = ExecutionEngine().decide(_bound_target_take_profit_state())
    desired = next(
        action
        for action in baseline.actions
        if isinstance(action, CreatePriceOrderAction)
        and action.side is Side.LONG
        and action.purpose == "take_profit"
    )
    order = ActivePriceOrder(
        704,
        "take_profit",
        desired.trigger_price,
        desired.quantity,
        allocation_mode=desired.allocation_mode,
        base_allocation_quantity=desired.base_allocation_quantity,
        allocation_metadata_valid=True,
    )

    decision = ExecutionEngine().decide(
        _bound_target_take_profit_state(target_orders=(order,))
    )

    assert decision.actions == ()


def test_bound_target_with_only_rolling_base_does_not_create_unallocated_take_profit():
    state = _bound_target_take_profit_state(
        target_batches=(batch(1, 1, "19", "19", "100"),),
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.LONG
        and action.purpose == "take_profit"
        for action in decision.actions
    )


def test_waiting_cycle_does_not_retroactively_group_existing_first_order():
    long = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "24", "100"),),
    )
    short = SideExecutionState(
        side=Side.SHORT,
        rolling_base_batch_id=2,
        rolling_base_reference_quantity=D("8"),
        rolling_base_reference_average_price=D("100"),
        batches=(
            batch(2, 1, "8", "8", "100"),
            batch(3, 2, "8", "8", "110"),
        ),
    )
    state = replace(
        empty_state("100"),
        cross_first_order_aggregate_enabled=True,
        cross_first_order_aggregate_status="enabled_waiting_cycle",
    ).with_sides(long, short)

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(item, CreateCrossAggregateGroupAction)
        for item in decision.actions
    )


def test_waiting_cycle_still_maintains_rolling_base_refill():
    long = SideExecutionState(
        side=Side.LONG,
        next_layer=2,
        last_fill_price=D("90"),
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(batch(1, 1, "24", "2", "100"),),
    )
    state = replace(
        empty_state("90"),
        cross_first_order_aggregate_enabled=True,
        cross_first_order_aggregate_status="enabled_waiting_cycle",
    ).with_sides(long, SideExecutionState(side=Side.SHORT, opening_pending=True))

    decision = ExecutionEngine().decide(state)

    refill = next(item for item in decision.actions if item.purpose == "base_refill")
    assert refill.quantity == D("22")
    assert refill.limit_price == D("100")
    assert refill.time_in_force == "gtc"
    assert not any(
        isinstance(item, CreateCrossAggregateGroupAction)
        for item in decision.actions
    )
