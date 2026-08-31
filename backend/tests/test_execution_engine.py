from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from app.domain.execution.types import Side, VirtualBatchView
from app.services.execution_engine import (
    CancelPriceOrderAction,
    CreateOrdinaryAction,
    CreatePriceOrderAction,
    ExecutionEngine,
)
from app.services.local_trigger_engine import LocalTriggerState, MarketSignal
from app.services.execution_state import (
    ActivePriceOrder,
    ContractRules,
    ExecutionState,
    MarketState,
    ReplenishmentRule,
    SideExecutionState,
)


NOW = datetime(2026, 8, 11, 6, 0, tzinfo=timezone.utc)


def batch(batch_id: int, sequence: int, original: str, remaining: str, price: str):
    return VirtualBatchView(batch_id, sequence, D(original), D(remaining), D(price))


def empty_state(price: str = "133.92") -> ExecutionState:
    return ExecutionState(
        run_id=1,
        contract="SOXL_USDT",
        leverage=D("20"),
        base_margin_usdt=D("0.5"),
        opening_double_enabled=False,
        cycle_mode="cycle",
        market=MarketState(D(price), D(price), NOW),
        now=NOW,
        contract_rules=ContractRules(
            quanto_multiplier=D("0.01"),
            size_step=D("1"),
            size_min=D("1"),
            size_max=D("100000"),
            price_tick=D("0.01"),
        ),
        replenishment_rules=(ReplenishmentRule(1, D("1"), D("2"), D("0.5")),),
        sides=(
            SideExecutionState(side=Side.LONG),
            SideExecutionState(side=Side.SHORT),
        ),
    )


def test_first_tick_opens_equal_long_and_short_from_margin() -> None:
    decision = ExecutionEngine().decide(empty_state())

    assert decision.actions == (
        CreateOrdinaryAction(Side.LONG, D("7"), "initial", False, 0),
        CreateOrdinaryAction(Side.SHORT, D("7"), "initial", False, 0),
    )


def test_bbo_market_opens_long_at_ask_and_short_at_bid() -> None:
    state = replace(
        empty_state("100"),
        market=MarketState(
            D("100"),
            D("100"),
            NOW,
            bid_price=D("90"),
            ask_price=D("110"),
        ),
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreateOrdinaryAction(Side.LONG, D("9"), "initial", False, 0),
        CreateOrdinaryAction(Side.SHORT, D("11"), "initial", False, 0),
    )


def test_long_replenishment_tracks_lower_extremum_and_rounds_to_gate_tick() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("97").with_sides(side, SideExecutionState(side=Side.SHORT, opening_pending=True))

    first = ExecutionEngine().decide(state)
    projection = first.projection_for(Side.LONG)
    assert first.actions == (
        CreatePriceOrderAction(
            Side.LONG, D("10"), "replenishment", D("97.49"), "gte", False, 1
        ),
    )
    assert projection.replenishment_tracker.extremum_price == D("97")
    assert projection.replenishment_tracker.target_price == D("97.485")

    lower = state.with_market(D("96"), NOW + timedelta(seconds=1)).with_side(
        projection.side_state
    )
    second = ExecutionEngine().decide(lower)
    assert second.actions[0].trigger_price == D("96.48")


def test_replenishment_uses_effective_base_margin_not_historical_first_batch() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("150"),
        batches=(batch(1, 1, "7", "7", "150"),),
    )
    state = replace(empty_state("145"), base_margin_usdt=D("1.5")).with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions[0].purpose == "replenishment"
    assert decision.actions[0].quantity == D("20")


def test_effective_base_margin_respects_layer_multiple_but_not_opening_double() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("150"),
        batches=(batch(1, 1, "7", "7", "150"),),
    )
    state = replace(
        empty_state("145"),
        base_margin_usdt=D("1.5"),
        opening_double_enabled=True,
        replenishment_rules=(ReplenishmentRule(1, D("2"), D("2"), D("0.5")),),
    ).with_sides(side, SideExecutionState(side=Side.SHORT, opening_pending=True))

    decision = ExecutionEngine().decide(state)

    assert decision.actions[0].quantity == D("40")


def test_effective_base_quantity_stays_anchored_to_last_fill_during_callback() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("150"),
        batches=(batch(1, 1, "7", "7", "150"),),
    )
    first_state = replace(empty_state("145"), base_margin_usdt=D("1.5")).with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )
    first = ExecutionEngine().decide(first_state)
    lowered_state = first_state.with_market(D("140"), NOW + timedelta(seconds=1)).with_side(
        first.projection_for(Side.LONG).side_state
    )

    lowered = ExecutionEngine().decide(lowered_state)

    assert first.actions[0].quantity == lowered.actions[0].quantity == D("20")


def test_one_long_batch_uses_full_quantity_for_trailing_take_profit() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("101.5").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreatePriceOrderAction(
            Side.LONG, D("7"), "take_profit", D("101.27"), "lte", True, 0
        ),
    )
    tracker = decision.projection_for(Side.LONG).take_profit_tracker
    assert tracker is not None
    assert tracker.active_tier == 1
    assert tracker.peak_rate == D("1.50000000")


def test_one_short_batch_mirrors_standalone_trailing_take_profit() -> None:
    side = SideExecutionState(
        side=Side.SHORT,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(2, 1, "7", "7", "100"),),
    )
    state = empty_state("98.5").with_sides(
        SideExecutionState(side=Side.LONG, opening_pending=True), side
    )

    decision = ExecutionEngine().decide(state)

    assert decision.actions == (
        CreatePriceOrderAction(
            Side.SHORT, D("7"), "take_profit", D("98.73"), "gte", True, 0
        ),
    )


def test_one_batch_below_first_tier_has_no_take_profit_order() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("101.49").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine().decide(state)

    assert not any(
        isinstance(action, CreatePriceOrderAction) and action.purpose == "take_profit"
        for action in decision.actions
    )


def test_stale_market_data_fails_closed_without_actions() -> None:
    state = empty_state().with_now(NOW + timedelta(seconds=4))

    decision = ExecutionEngine(max_market_age=timedelta(seconds=3)).decide(state)

    assert decision.actions == ()
    assert decision.pause_reason == "stale_market_data"


def test_group_websocket_mode_emits_local_trigger_and_no_price_order() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("97").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine(runtime_mode="group_websocket").decide(state)

    assert decision.actions == ()
    assert decision.local_triggers == (
        LocalTriggerState(
            trigger_price=D("97.49"),
            trigger_rule="gte",
            signal=MarketSignal(
                purpose="replenishment",
                side=Side.LONG,
                quantity=D("10"),
                reduce_only=False,
                layer_no=1,
            ),
        ),
    )
    assert not any(isinstance(action, CreatePriceOrderAction) for action in decision.actions)


def test_group_websocket_mode_can_cancel_an_ordinary_gtc_base_refill() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        batches=(batch(1, 1, "24", "2", "100"),),
        active_price_orders=(
            ActivePriceOrder(88, "base_refill", D("100"), D("22")),
        ),
    )
    state = empty_state("99").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine(runtime_mode="group_websocket").decide(state)

    assert decision.actions == (
        CancelPriceOrderAction(Side.LONG, 88, "base_refill"),
    )
    assert decision.pause_reason is None


def test_group_websocket_mode_tracks_base_refill_until_reference_recross() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        rolling_base_batch_id=1,
        rolling_base_reference_quantity=D("24"),
        rolling_base_reference_average_price=D("100"),
        rolling_base_reference_version=7,
        batches=(batch(1, 1, "24", "2", "100"),),
    )
    state = replace(
        empty_state("90"),
        cross_first_order_aggregate_enabled=True,
    ).with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )

    decision = ExecutionEngine(runtime_mode="group_websocket").decide(state)

    assert decision.actions == ()
    assert decision.local_triggers == (
        LocalTriggerState(
            trigger_price=D("100"),
            trigger_rule="gte",
            signal=MarketSignal(
                purpose="base_refill",
                side=Side.LONG,
                quantity=D("22"),
                reduce_only=False,
                layer_no=0,
                reference_version=7,
            ),
        ),
    )
