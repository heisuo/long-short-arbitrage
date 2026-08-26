from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest

from app.models import ContractCache, ExecutionCycleRuntime
from app.models import GroupTargetSelection
from sqlalchemy import select
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.group_aggregation_repository import GroupAggregationRepository
from app.services.group_cross_symbol_coordinator import GroupCrossSymbolCoordinator
from app.services.live_market_hub import LiveMarketHub
from tests.cross_symbol_fixtures import NOW, cross_symbol_context


def market(
    kind: str,
    contract: str,
    *,
    price: str | None = None,
    bid: str = "89",
    ask: str = "90",
    at=NOW,
):
    return GateStreamEvent(
        kind=kind,
        channel=("futures.trades" if kind == "trade" else "futures.book_ticker"),
        event="update",
        occurred_at=at,
        contract=contract,
        price=None if price is None else Decimal(price),
        identifier=f"{kind}-{contract}",
        payload=(
            {}
            if kind == "trade"
            else {
                "bid": Decimal(bid),
                "bid_size": Decimal("1"),
                "ask": Decimal(ask),
                "ask_size": Decimal("1"),
            }
        ),
    )


@pytest.mark.asyncio
async def test_coordinator_uses_group_max_loss_target_and_target_layer_share(tmp_path):
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.001")):
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=NOW,
                )
            )
        target_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        )
        # Target first-order size must not drive the cross-symbol amount.
        # Deliberately make it very different from the source tail notional.
        target_runtime.rolling_base_reference_quantity = Decimal("100")
        # The fixture is structurally a live execution ledger for this focused
        # coordinator test; only the contract cache environment is consulted.
        session.commit()
    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    for contract in ("ETH_USDT", "BTC_USDT"):
        await hub.publish(market("trade", contract, price="90"))
        await hub.publish(market("book_ticker", contract))
    repository = GroupAggregationRepository(database)
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
    )

    groups = coordinator.refresh()

    assert len(groups) == 1
    planned = groups[0]
    assert planned.source_contract == "ETH_USDT"
    assert planned.source_side == "short"
    assert planned.target_contract == "BTC_USDT"
    assert planned.target_side == "long"
    assert planned.target_loss_layers == 2
    assert planned.target_active_layers == 2
    assert planned.selection_share == Decimal("0.25")
    # ETH tail entry notional is 2 * 0.01 * 102 = 2.04 USDT.  The BTC target
    # has two active layers, so 25% is converted at the fixed BTC rolling-base
    # entry value of 101 * 0.001 USDT per contract and half-up rounded.
    assert planned.target_quantity == Decimal("5")
    assert coordinator.active_source_batch_ids() == {ids["ETH_USDT:batch:2"]}

    await hub.publish(market("trade", "ETH_USDT", price="80"))
    await hub.publish(
        market("book_ticker", "ETH_USDT", bid="79", ask="80")
    )
    refreshed = coordinator.refresh()

    assert len(refreshed) == 1
    assert refreshed[0].id == planned.id
    assert refreshed[0].target_quantity == Decimal("5")


def test_tracking_plan_accepts_minimum_one_above_point_nine_five_raw(tmp_path):
    from dataclasses import replace

    from tests.test_group_aggregation_repository import plan

    _database, ids = cross_symbol_context(tmp_path)
    result = replace(
        plan(ids, target_quantity="1"),
        target_reference_quantity=Decimal("19"),
        raw_target_quantity=Decimal("0.95"),
    )

    assert result.target_quantity == Decimal("1")


@pytest.mark.asyncio
async def test_stale_market_keeps_existing_tracking_plan(tmp_path):
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.001")):
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=NOW,
                )
            )
        session.commit()
    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    for contract in ("ETH_USDT", "BTC_USDT"):
        await hub.publish(market("trade", contract, price="90"))
        await hub.publish(market("book_ticker", contract))
    repository = GroupAggregationRepository(database)
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
    )
    planned = coordinator.refresh()
    assert len(planned) == 1
    seeded_boundaries = coordinator.boundary_close_prices()
    assert seeded_boundaries

    hub.mark_disconnected()
    retained = coordinator.refresh()

    assert len(retained) == 1
    assert retained[0].id == planned[0].id
    assert retained[0].status == "tracking"
    assert coordinator.boundary_close_prices() == seeded_boundaries


@pytest.mark.asyncio
async def test_one_stale_symbol_preserves_existing_selection_and_tracking_plan(
    tmp_path,
):
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.001")):
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=NOW,
                )
            )
        session.commit()
    class BoundaryClock:
        current = NOW
        boundary_mode = False
        boundary_calls = 0

        def __call__(self):
            if not self.boundary_mode:
                return self.current
            self.boundary_calls += 1
            if self.boundary_calls == 1:
                return NOW + timedelta(milliseconds=2999)
            return NOW + timedelta(milliseconds=3001)

    clock = BoundaryClock()
    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=clock,
    )
    for contract in ("ETH_USDT", "BTC_USDT"):
        await hub.publish(market("trade", contract, price="90"))
        await hub.publish(market("book_ticker", contract))
    repository = GroupAggregationRepository(database)
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
    )
    (planned,) = coordinator.refresh()
    advanced, should_fire = repository.advance_tracking_metrics(
        planned.id,
        expected_version=planned.version,
        source_pnl_usdt=Decimal("0.05"),
        target_pnl_usdt=Decimal("-0.01"),
        combined_pnl_usdt=Decimal("0.04"),
        current_profit_rate=Decimal("2"),
    )
    assert not should_fire
    preserved_fields = (
        "source_batch_id",
        "source_contract",
        "source_side",
        "source_quantity",
        "source_entry_price",
        "target_symbol_id",
        "target_cycle_id",
        "target_contract",
        "target_side",
        "target_loss_layers",
        "target_active_layers",
        "target_reference_version",
        "target_reference_quantity",
        "target_reference_price",
        "selection_version",
        "selection_share",
        "raw_target_quantity",
        "target_quantity",
        "source_projected_pnl_usdt",
        "target_projected_pnl_usdt",
        "combined_projected_pnl_usdt",
        "current_profit_rate",
        "active_tier",
        "peak_profit_rate",
        "trigger_profit_rate",
        "version",
    )
    original_plan = {
        field: getattr(advanced, field) for field in preserved_fields
    }
    with database.session() as session:
        original_selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
        original_selection_contract = original_selection.selected_contract
        original_selection_version = original_selection.version

    clock.current = NOW + timedelta(milliseconds=2500)
    await hub.publish(
        market("trade", "ETH_USDT", price="101.5", at=clock.current)
    )
    await hub.publish(
        market(
            "book_ticker",
            "ETH_USDT",
            bid="101",
            ask="101.5",
            at=clock.current,
        )
    )
    clock.boundary_mode = True
    retained = coordinator.refresh()

    with database.session() as session:
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
    assert len(retained) == 1
    assert retained[0].id == advanced.id
    assert retained[0].status == "tracking"
    assert coordinator.active_source_batch_ids() == {
        ids["ETH_USDT:batch:2"]
    }
    assert {
        field: getattr(retained[0], field) for field in preserved_fields
    } == original_plan
    assert selection.selected_contract == original_selection_contract
    assert selection.version == original_selection_version


@pytest.mark.asyncio
async def test_unsafe_minimum_target_contract_never_blocks_normal_take_profit(
    tmp_path,
):
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.1")):
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=NOW,
                )
            )
        session.commit()
    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    await hub.publish(market("trade", "ETH_USDT", price="90"))
    await hub.publish(market("book_ticker", "ETH_USDT"))
    await hub.publish(market("trade", "BTC_USDT", price="90"))
    await hub.publish(market("book_ticker", "BTC_USDT"))
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=GroupAggregationRepository(database),
        market_hub=hub,
        strategy_group_id=ids["group"],
    )

    assert coordinator.refresh() == ()
    assert coordinator.active_source_batch_ids() == frozenset()
