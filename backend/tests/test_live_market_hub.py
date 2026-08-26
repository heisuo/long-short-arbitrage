from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_market_hub import LiveMarketHub, MarketDataUnavailable


UTC = timezone.utc
T0 = datetime(2026, 8, 25, 0, 0, tzinfo=UTC)


def event(
    kind: str,
    *,
    contract: str = "BTC_USDT",
    at: datetime = T0,
    received_at: datetime | None = None,
    identifier: str = "1",
    **payload: object,
) -> GateStreamEvent:
    return GateStreamEvent(
        kind=kind,
        channel={
            "trade": "futures.trades",
            "book_ticker": "futures.book_ticker",
            "private": "futures.usertrades",
        }[kind],
        event="update",
        occurred_at=at,
        contract=contract,
        price=payload.pop("price", None),
        identifier=identifier,
        payload=payload,
        received_at=received_at,
    )


@pytest.mark.asyncio
async def test_public_ticks_coalesce_and_waiters_receive_latest_quote() -> None:
    now = T0
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: now
    )
    await hub.publish(
        event("trade", price=Decimal("68000"), identifier="trade-1")
    )
    first = await hub.publish(
        event(
            "book_ticker",
            identifier="book-1",
            bid=Decimal("67999"),
            bid_size=Decimal("2"),
            ask=Decimal("68001"),
            ask_size=Decimal("3"),
        )
    )
    waiter = asyncio.create_task(
        hub.wait_for_contract("BTC_USDT", after_sequence=first.sequence)
    )
    await hub.publish(
        event("trade", at=T0 + timedelta(milliseconds=1), price=Decimal("68002"))
    )

    latest = await asyncio.wait_for(waiter, timeout=0.1)
    assert latest.last == Decimal("68002")
    assert latest.bid == Decimal("67999")
    assert latest.ask == Decimal("68001")
    assert hub.quote("BTC_USDT") == latest
    assert hub.latest_sequence == latest.sequence


@pytest.mark.asyncio
async def test_private_fills_are_lossless_and_backpressure_never_drops_them() -> None:
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        private_queue_size=1,
        clock=lambda: T0,
    )
    first = event("private", identifier="fill-1", order_id="10")
    second = event("private", identifier="fill-2", order_id="10")
    assert hub.private_queue_capacity == 1
    assert hub.private_queue_depth == 0
    await hub.publish(first)
    assert hub.private_queue_depth == 1
    blocked = asyncio.create_task(hub.publish(second))
    await asyncio.sleep(0)
    assert not blocked.done()

    stream = hub.account_events()
    assert await anext(stream) == first
    assert hub.private_queue_depth == 0
    await asyncio.wait_for(blocked, timeout=0.1)
    assert await anext(stream) == second
    await stream.aclose()


@pytest.mark.asyncio
async def test_rejects_old_public_events_and_unsubscribed_contracts() -> None:
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: T0
    )
    await hub.publish(event("trade", at=T0, price=Decimal("2")))
    assert (
        await hub.publish(
            event("trade", at=T0 - timedelta(milliseconds=1), price=Decimal("1"))
        )
        is None
    )
    with pytest.raises(MarketDataUnavailable, match="contract"):
        await hub.publish(event("trade", contract="ETH_USDT", price=Decimal("1")))


@pytest.mark.asyncio
async def test_same_exchange_timestamp_changed_quote_advances_sequence() -> None:
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: T0
    )
    await hub.publish(event("trade", at=T0, price=Decimal("10")))
    first = await hub.publish(
        event("book_ticker", at=T0, bid=Decimal("9"), ask=Decimal("11"))
    )

    second = await hub.publish(
        event("book_ticker", at=T0, bid=Decimal("10"), ask=Decimal("12"))
    )

    assert first is not None
    assert second is not None
    assert second.sequence == first.sequence + 1
    assert second.bid == Decimal("10")


@pytest.mark.asyncio
async def test_queue_dwell_is_preserved_in_quote_received_at() -> None:
    dispatch_time = T0 + timedelta(seconds=1)
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: dispatch_time,
    )
    await hub.publish(
        event("trade", at=T0, price=Decimal("10"), received_at=T0)
    )
    quote = await hub.publish(
        event(
            "book_ticker",
            at=T0,
            bid=Decimal("9"),
            ask=Decimal("11"),
            received_at=T0,
        )
    )

    assert quote is not None
    assert quote.received_at == T0
    assert quote.trade_received_at == T0
    assert quote.book_received_at == T0


@pytest.mark.asyncio
async def test_freshness_requires_both_trade_and_bbo_and_connected_stream() -> None:
    now = T0
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: now,
    )
    for contract in ("BTC_USDT", "ETH_USDT"):
        await hub.publish(event("trade", contract=contract, price=Decimal("10")))
        await hub.publish(
            event(
                "book_ticker",
                contract=contract,
                bid=Decimal("9"),
                bid_size=Decimal("1"),
                ask=Decimal("11"),
                ask_size=Decimal("1"),
            )
        )
    hub.assert_fresh({"BTC_USDT", "ETH_USDT"}, now=now)

    now += timedelta(seconds=4)
    with pytest.raises(MarketDataUnavailable, match="stale"):
        hub.assert_fresh({"BTC_USDT", "ETH_USDT"}, now=now)

    now = T0
    hub.mark_disconnected()
    with pytest.raises(MarketDataUnavailable, match="disconnected"):
        hub.assert_fresh({"BTC_USDT"}, now=now)


@pytest.mark.asyncio
async def test_fresh_trade_cannot_mask_stale_book_component() -> None:
    now = T0
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: now
    )
    await hub.publish(event("trade", at=T0, price=Decimal("10")))
    quote = await hub.publish(
        event(
            "book_ticker",
            at=T0,
            bid=Decimal("9"),
            ask=Decimal("11"),
        )
    )
    now = T0 + timedelta(seconds=4)
    quote = await hub.publish(
        event("trade", at=now, price=Decimal("12"), identifier="fresh-trade")
    )

    assert quote.trade_received_at == now
    assert quote.book_received_at == T0
    assert quote.received_at == T0
    with pytest.raises(MarketDataUnavailable, match="stale"):
        hub.assert_fresh({"BTC_USDT"}, now=now)


def test_hub_rejects_unsafe_bounds() -> None:
    with pytest.raises(ValueError):
        LiveMarketHub(set(), stale_after=timedelta(seconds=3))
    with pytest.raises(ValueError):
        LiveMarketHub(
            {f"C{index}_USDT" for index in range(1_001)},
            stale_after=timedelta(seconds=3),
        )
    with pytest.raises(ValueError):
        LiveMarketHub({"BTC_USDT"}, stale_after=timedelta(0))
