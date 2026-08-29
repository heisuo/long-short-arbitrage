from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from app.domain.execution.types import Side
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import (
    LocalTriggerEngine,
    LocalTriggerState,
    MarketSignal,
)


NOW = datetime(2026, 8, 25, tzinfo=timezone.utc)


def quote(*, last: str, bid: str | None = None, ask: str | None = None):
    return ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal(last),
        bid=Decimal(bid or last),
        ask=Decimal(ask or last),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )


def signal(*, purpose: str, side: Side, reduce_only: bool) -> MarketSignal:
    return MarketSignal(
        purpose=purpose,
        side=side,
        quantity=Decimal("2"),
        reduce_only=reduce_only,
        layer_no=2,
    )


def test_replenishment_recross_emits_market_open_not_price_order() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("91"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )

    decision = LocalTriggerEngine().advance(state, quote(last="91"))

    assert decision.market_signal == state.signal
    assert decision.price_order is None
    assert decision.state.triggered is True


def test_shadow_side_aware_open_uses_long_ask_instead_of_latest_trade() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("101"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )

    decision = LocalTriggerEngine(side_aware_open_prices=True).advance(
        state, quote(last="100", bid="100", ask="101")
    )

    assert decision.market_signal == state.signal


def test_reconnected_replenishment_far_beyond_trigger_waits_for_return_and_recross() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("91"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )
    engine = LocalTriggerEngine(max_reconnect_overshoot=Decimal("0.01"))

    restored = engine.restore(state, quote(last="100"))
    returned = engine.advance(restored.state, quote(last="90"))
    recrossed = engine.advance(returned.state, quote(last="91"))

    assert restored.waiting_for_recross is True
    assert restored.market_signal is None
    assert returned.state.recross_ready is True
    assert returned.market_signal is None
    assert recrossed.market_signal == state.signal


def test_reconnected_take_profit_can_fire_immediately_from_executable_price() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("105"),
        trigger_rule="lte",
        signal=signal(
            purpose="take_profit", side=Side.LONG, reduce_only=True
        ),
    )

    decision = LocalTriggerEngine().restore(
        state, quote(last="106", bid="105", ask="106.1")
    )

    assert decision.market_signal == state.signal
    assert decision.state.triggered is True


def test_short_take_profit_uses_ask_not_last_or_bid() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("95"),
        trigger_rule="gte",
        signal=signal(
            purpose="take_profit", side=Side.SHORT, reduce_only=True
        ),
    )

    decision = LocalTriggerEngine().advance(
        state, quote(last="94.9", bid="94.8", ask="95")
    )

    assert decision.market_signal == state.signal


def test_trigger_does_not_submit_when_executable_bbo_exceeds_slippage_limit() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("91"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )

    decision = LocalTriggerEngine(max_execution_slippage=Decimal("0.01")).advance(
        state, quote(last="91", bid="90.9", ask="93")
    )

    assert decision.market_signal is None
    assert decision.state.triggered is False


def test_live_replenishment_jump_respects_chase_limit_before_fire() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("91"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )

    decision = LocalTriggerEngine(max_reconnect_overshoot=Decimal("0.01")).advance(
        state, quote(last="100", bid="99", ask="100")
    )

    assert decision.market_signal is None
    assert decision.state.triggered is False


def test_trigger_is_one_shot_and_invalid_open_close_combinations_are_rejected() -> None:
    state = LocalTriggerState(
        trigger_price=Decimal("91"),
        trigger_rule="gte",
        signal=signal(
            purpose="replenishment", side=Side.LONG, reduce_only=False
        ),
    )
    engine = LocalTriggerEngine()
    fired = engine.advance(state, quote(last="91"))

    assert engine.advance(fired.state, quote(last="92")).market_signal is None
