from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.market_event_pump import (
    MarketEventBackpressure,
    MarketEventPump,
)


NOW = datetime(2026, 8, 26, tzinfo=timezone.utc)


def _trade(contract: str, identifier: str) -> GateStreamEvent:
    return GateStreamEvent(
        kind="trade",
        channel="futures.trades",
        event="update",
        occurred_at=NOW,
        contract=contract,
        price=Decimal("100"),
        identifier=identifier,
    )


def _private(identifier: str) -> GateStreamEvent:
    return GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=NOW,
        contract="SOXL_USDT",
        identifier=identifier,
    )


@pytest.mark.asyncio
async def test_pump_coalesces_public_and_preserves_private_fifo() -> None:
    pump = MarketEventPump(private_capacity=2)
    await pump.offer(_trade("SOXL_USDT", "1"))
    await pump.offer(_trade("SOXL_USDT", "2"))
    await pump.offer(_trade("BNB_USDT", "3"))
    await pump.offer(_private("order-1"))
    await pump.offer(_private("order-2"))

    assert [item.identifier for item in pump.drain_public()] == ["2", "3"]
    assert (await pump.next_private()).identifier == "order-1"
    assert (await pump.next_private()).identifier == "order-2"


@pytest.mark.asyncio
async def test_private_overflow_is_fail_closed() -> None:
    pump = MarketEventPump(private_capacity=1)
    await pump.offer(_private("order-1"))

    with pytest.raises(
        MarketEventBackpressure,
        match="PRIVATE_EVENT_BACKPRESSURE",
    ):
        await pump.offer(_private("order-2"))
