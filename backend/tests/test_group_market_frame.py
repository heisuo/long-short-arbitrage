from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.services.group_market_frame import GroupMarketFrameCache
from app.services.live_market_hub import ExecutableQuote, MarketDataUnavailable


def _quote(sequence: int) -> ExecutableQuote:
    now = datetime(2026, 8, 26, tzinfo=timezone.utc)
    return ExecutableQuote(
        contract="SOXL_USDT",
        last=Decimal("100"),
        bid=Decimal("99.9"),
        ask=Decimal("100.1"),
        exchange_at=now,
        received_at=now,
        sequence=sequence,
    )


class CountingCoordinator:
    def __init__(self) -> None:
        self.refresh_count = 0

    def active_source_batch_ids(self) -> frozenset[int]:
        return frozenset({100 + self.refresh_count})

    def refresh(self) -> tuple[object, ...]:
        self.refresh_count += 1
        return (object(),)


def test_frame_cache_refreshes_once_per_quote_sequence() -> None:
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(coordinator)

    first = cache.for_quote(_quote(sequence=9))
    second = cache.for_quote(_quote(sequence=9))

    assert first is second
    assert coordinator.refresh_count == 1
    assert first.blocked_before == frozenset({100})
    assert first.blocked_after == frozenset({101})


def test_frame_cache_rejects_quote_sequence_regression() -> None:
    cache = GroupMarketFrameCache(CountingCoordinator())
    cache.for_quote(_quote(sequence=9))

    with pytest.raises(MarketDataUnavailable, match="moved backwards"):
        cache.for_quote(_quote(sequence=8))
