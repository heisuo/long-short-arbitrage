from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.services.group_market_frame import GroupMarketFrameCache
from app.services.cross_symbol_price_index import CrossSymbolPriceIndex
from app.services.live_market_hub import ExecutableQuote, MarketDataUnavailable


def _quote(
    sequence: int,
    *,
    received_offset_ms: int = 0,
    updated_received_offset_ms: int | None = None,
    contract: str = "SOXL_USDT",
    bid: str = "99.9",
    ask: str = "100.1",
) -> ExecutableQuote:
    now = datetime(2026, 8, 26, tzinfo=timezone.utc) + timedelta(
        milliseconds=received_offset_ms
    )
    return ExecutableQuote(
        contract=contract,
        last=Decimal("100"),
        bid=Decimal(bid),
        ask=Decimal(ask),
        exchange_at=now,
        received_at=now,
        sequence=sequence,
        updated_received_at=(
            None
            if updated_received_offset_ms is None
            else datetime(2026, 8, 26, tzinfo=timezone.utc)
            + timedelta(milliseconds=updated_received_offset_ms)
        ),
    )


class CountingCoordinator:
    def __init__(self) -> None:
        self.refresh_count = 0
        self.boundaries = {"SOXL_USDT": (("long", Decimal("100")),)}
        self.boundary_prices = {("SOXL_USDT", "long"): Decimal("101")}

    def active_source_batch_ids(self) -> frozenset[int]:
        return frozenset({100 + self.refresh_count})

    def refresh(self) -> tuple[object, ...]:
        self.refresh_count += 1
        return (
            SimpleNamespace(
                id=1,
                source_contract="SOXL_USDT",
                target_contract="BNB_USDT",
            ),
        )

    def price_boundaries(self):
        return self.boundaries

    def boundary_close_prices(self):
        return self.boundary_prices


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


def test_frame_refresh_atomically_replaces_price_dependencies() -> None:
    index = CrossSymbolPriceIndex()
    cache = GroupMarketFrameCache(CountingCoordinator(), price_index=index)

    cache.for_quote(_quote(sequence=9))

    assert [item.id for item in index.affected("SOXL_USDT")] == [1]
    assert [item.id for item in index.affected("BNB_USDT")] == [1]


def test_frame_cache_limits_non_trigger_safety_refresh_to_ten_per_second() -> None:
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(
        coordinator, refresh_interval=timedelta(milliseconds=100)
    )

    first = cache.for_quote(_quote(1, received_offset_ms=0))
    second = cache.for_quote(_quote(2, received_offset_ms=99))
    third = cache.for_quote(_quote(3, received_offset_ms=100))

    assert first is second
    assert third is not second
    assert coordinator.refresh_count == 2


def test_loss_layer_boundary_cross_forces_immediate_group_refresh() -> None:
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(
        coordinator, refresh_interval=timedelta(milliseconds=100)
    )

    first = cache.for_quote(_quote(1, received_offset_ms=0, bid="101"))
    second = cache.for_quote(_quote(2, received_offset_ms=50, bid="99"))

    assert second is not first
    assert coordinator.refresh_count == 2


def test_explicit_invalidation_forces_refresh_before_next_evaluation() -> None:
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(
        coordinator, refresh_interval=timedelta(milliseconds=100)
    )
    first = cache.for_quote(_quote(1, received_offset_ms=0))

    cache.invalidate()
    second = cache.for_quote(_quote(2, received_offset_ms=1))

    assert second is not first
    assert coordinator.refresh_count == 2


def test_other_contract_first_boundary_cross_forces_refresh() -> None:
    coordinator = CountingCoordinator()
    coordinator.boundaries["BNB_USDT"] = (("long", Decimal("100")),)
    coordinator.boundary_prices[("BNB_USDT", "long")] = Decimal("101")
    cache = GroupMarketFrameCache(
        coordinator, refresh_interval=timedelta(milliseconds=100)
    )
    cache.for_quote(_quote(1, received_offset_ms=0, bid="101"))

    cache.for_quote(
        _quote(
            2,
            received_offset_ms=50,
            contract="BNB_USDT",
            bid="99",
        )
    )

    assert coordinator.refresh_count == 2


def test_periodic_refresh_uses_current_event_receipt_not_composite_age() -> None:
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(
        coordinator, refresh_interval=timedelta(milliseconds=100)
    )
    cache.for_quote(_quote(1, received_offset_ms=0))

    cache.for_quote(
        _quote(
            2,
            received_offset_ms=0,
            updated_received_offset_ms=100,
        )
    )

    assert coordinator.refresh_count == 2
