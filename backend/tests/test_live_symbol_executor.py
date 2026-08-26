from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.domain.execution.types import Side
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_market_hub import ExecutableQuote
from app.services.live_symbol_executor import LiveSymbolExecutor
from app.services.local_trigger_engine import MarketSignal


NOW = datetime(2026, 8, 25, tzinfo=timezone.utc)


def quote(sequence: int) -> ExecutableQuote:
    return ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("68000") + sequence,
        bid=Decimal("67999") + sequence,
        ask=Decimal("68001") + sequence,
        exchange_at=NOW,
        received_at=NOW,
        sequence=sequence,
    )


def market(*, reduce_only: bool) -> MarketSignal:
    return MarketSignal(
        purpose="take_profit" if reduce_only else "replenishment",
        side=Side.LONG,
        quantity=Decimal("1"),
        reduce_only=reduce_only,
        layer_no=1,
    )


@pytest.mark.asyncio
async def test_symbol_quote_processing_is_strictly_serial() -> None:
    active = 0
    maximum = 0
    seen: list[int] = []

    async def decide(item: ExecutableQuote):
        nonlocal active, maximum
        active += 1
        maximum = max(maximum, active)
        await asyncio.sleep(0.01)
        seen.append(item.sequence)
        active -= 1
        return ()

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
    )
    await executor.start()

    await asyncio.gather(executor.on_quote(quote(1)), executor.on_quote(quote(2)))

    assert maximum == 1
    assert seen == [1, 2]


@pytest.mark.asyncio
async def test_non_candidate_quotes_use_one_hundred_millisecond_safety_review() -> None:
    clock = [0.0]
    decided: list[int] = []

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda item: decided.append(item.sequence) or (),
        submit_market=lambda _signal: None,
        should_review=lambda item: item.sequence == 3,
        review_clock=lambda: clock[0],
        safety_review_seconds=0.1,
    )
    await executor.start()

    await executor.on_quote(quote(1))
    clock[0] = 0.01
    await executor.on_quote(quote(2))
    clock[0] = 0.02
    await executor.on_quote(quote(3))
    clock[0] = 0.05
    await executor.on_quote(quote(4))
    clock[0] = 0.121
    await executor.on_quote(quote(5))

    assert decided == [1, 3, 5]
    assert executor.quote_sequences == [1, 2, 3, 4, 5]


@pytest.mark.asyncio
async def test_review_candidate_must_return_a_boolean() -> None:
    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        should_review=lambda _quote: "yes",
    )
    await executor.start()

    with pytest.raises(RuntimeError, match="review candidate"):
        await executor.on_quote(quote(1))


@pytest.mark.asyncio
async def test_exit_only_blocks_new_open_but_keeps_reduce_only_exit() -> None:
    submitted: list[MarketSignal] = []

    async def decide(_quote: ExecutableQuote):
        return (market(reduce_only=False), market(reduce_only=True))

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda item: submitted.append(item),
    )
    await executor.start()
    await executor.request_exit_only()
    await executor.on_quote(quote(1))

    assert submitted == [market(reduce_only=True)]
    assert executor.lifecycle_state == "exit_only"


@pytest.mark.asyncio
async def test_emergency_isolation_blocks_signal_after_inflight_decision() -> None:
    decision_started = asyncio.Event()
    release_decision = asyncio.Event()
    submitted: list[MarketSignal] = []

    async def decide(_quote: ExecutableQuote):
        decision_started.set()
        await release_decision.wait()
        return (market(reduce_only=True),)

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda item: submitted.append(item),
    )
    await executor.start()
    decision = asyncio.create_task(executor.on_quote(quote(1)))
    await decision_started.wait()

    executor.emergency_isolate()
    release_decision.set()
    await decision

    assert submitted == []
    assert executor.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_close_all_is_serial_and_stops_symbol() -> None:
    calls: list[str] = []

    async def close_all() -> None:
        calls.append("close")

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        close_all=close_all,
    )
    await executor.start()
    await executor.request_close()
    await executor.on_quote(quote(1))

    assert calls == ["close"]
    assert executor.lifecycle_state == "stopped"
    assert executor.quote_sequences == []


@pytest.mark.asyncio
async def test_private_events_share_the_symbol_serialization_lock() -> None:
    seen: list[str] = []

    async def decide(_quote: ExecutableQuote):
        seen.append("quote-start")
        await asyncio.sleep(0.01)
        seen.append("quote-end")
        return ()

    async def private(_event: GateStreamEvent) -> None:
        seen.append("private")

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
        apply_private=private,
    )
    await executor.start()
    private_event = GateStreamEvent(
        kind="private",
        channel="futures.usertrades",
        event="update",
        occurred_at=NOW,
        contract="BTC_USDT",
        identifier="1",
    )

    await asyncio.gather(
        executor.on_quote(quote(1)), executor.on_private_event(private_event)
    )

    assert seen == ["quote-start", "quote-end", "private"]


@pytest.mark.asyncio
async def test_settled_lane_ignores_quote_private_and_cross_callbacks() -> None:
    settled = {"value": False}
    seen: list[str] = []

    async def decide(_quote: ExecutableQuote):
        seen.append("settle")
        settled["value"] = True
        return ()

    executor = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
        apply_private=lambda _event: seen.append("private"),
        cross_market_change=lambda _quote: seen.append("cross"),
        is_settled=lambda: settled["value"],
    )
    await executor.start()
    await executor.request_exit_only()
    await executor.on_quote(quote(1))
    await executor.on_quote(quote(2))
    await executor.on_private_event(
        GateStreamEvent(
            kind="private",
            channel="futures.positions",
            event="update",
            occurred_at=NOW,
            contract="BTC_USDT",
        )
    )
    await executor.on_cross_quote(quote(3))

    assert seen == ["settle"]
    assert executor.quote_sequences == [1]
