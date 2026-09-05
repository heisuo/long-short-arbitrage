from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
import hashlib

import pytest
from alembic import command

from app.core.database import _alembic_config
from app.models import (
    ContractCache,
    CrossSymbolAggregateGroup,
    ExecutionCycleRuntime,
    GroupTargetSelection,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyGroupSymbol,
    StrategyRun,
    VirtualBatch,
)
from sqlalchemy import select
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.group_aggregation_repository import GroupAggregationRepository
from app.services.group_cross_symbol_coordinator import GroupCrossSymbolCoordinator
from app.services.live_market_hub import LiveMarketHub
from app.services.market_engine_protocol import (
    FrameHeader,
    decode_client_frame,
    encode_frame,
    state_snapshot_frame,
)
from app.services.market_engine_snapshot import MarketEngineSnapshotBuilder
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
        await hub.publish(
            market(
                "book_ticker",
                contract,
                bid="101.5" if contract == "BTC_USDT" else "89",
                ask="102" if contract == "BTC_USDT" else "90",
            )
        )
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
    assert planned.target_loss_layers == 1
    assert planned.target_active_layers == 2
    assert planned.selection_share == Decimal("0.5")
    # ETH tail entry notional is 2 * 0.01 * 102 = 2.04 USDT.  The BTC target
    # has one real loss layer despite two active layers, so 50% is converted at the fixed BTC rolling-base
    # entry value of 101 * 0.001 USDT per contract and half-up rounded.
    assert planned.target_quantity == Decimal("10")
    assert coordinator.active_source_batch_ids() == {ids["ETH_USDT:batch:2"]}

    await hub.publish(market("trade", "ETH_USDT", price="80"))
    await hub.publish(
        market("book_ticker", "ETH_USDT", bid="79", ask="80")
    )
    refreshed = coordinator.refresh()

    assert len(refreshed) == 1
    assert refreshed[0].id == planned.id
    assert refreshed[0].target_quantity == Decimal("10")


@pytest.mark.asyncio
async def test_same_contract_max_target_cancels_stale_tracking_without_a_successor(tmp_path):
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
        eth_run = session.get(StrategyRun, ids["ETH_USDT:run"])
        long_cycle = SideCycle(
            run_id=eth_run.id,
            side="long",
            cycle_no=2,
            status="running",
            next_layer=3,
            last_fill_price=Decimal("100"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(long_cycle)
        session.flush()
        runtime = ExecutionCycleRuntime(
            side_cycle_id=long_cycle.id,
            rolling_base_reference_version=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(runtime)
        for index in (1, 2):
            order = ManagedOrder(
                run_id=eth_run.id,
                side_cycle_id=long_cycle.id,
                side="long",
                source_namespace=eth_run.source_namespace,
                purpose="initial" if index == 1 else "replenishment",
                kind="ordinary",
                client_tag=f"t-sf-{index}-fixture",
                gate_order_id=str(eth_run.id * 1000 + index),
                status="filled",
                requested_quantity=Decimal("1"),
                filled_quantity=Decimal("1"),
                terminal_fill_quantity=Decimal("1"),
                average_fill_price=Decimal("100") + index,
                reduce_only=False,
                layer_no=index - 1,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            batch = VirtualBatch(
                side_cycle_id=long_cycle.id,
                sequence_no=index,
                layer_no=index - 1,
                source_order_id=order.id,
                original_quantity=Decimal("1"),
                remaining_quantity=Decimal("1"),
                average_price=Decimal("100") + index,
                opened_at=NOW,
            )
            session.add(batch)
            session.flush()
            if index == 1:
                runtime.rolling_base_batch_id = batch.id
                runtime.rolling_base_reference_quantity = Decimal("1")
                runtime.rolling_base_reference_average_price = batch.average_price
        session.commit()

    from tests.test_group_aggregation_repository import plan

    repository = GroupAggregationRepository(database)
    stale = repository.upsert_tracking_group(plan(ids))
    with database.session() as session:
        session.get(
            StrategyGroupSymbol, ids["BTC_USDT:symbol"]
        ).target_enabled = False
        session.commit()
    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    for contract in ("ETH_USDT", "BTC_USDT"):
        await hub.publish(market("trade", contract, price="90"))
        await hub.publish(market("book_ticker", contract, bid="89", ask="90"))
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
        selection_index_factory=lambda _length: 0,
    )

    assert coordinator.refresh() == ()
    with database.session() as session:
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
        assert selection.selected_contract == "ETH_USDT"
        groups = list(session.scalars(select(CrossSymbolAggregateGroup)))
        assert [(item.id, item.status) for item in groups] == [(stale.id, "canceled")]


@pytest.mark.parametrize("no_current_loss", (False, True))
@pytest.mark.asyncio
async def test_revision19_seed_backfill_repairs_selected_sol_before_snapshot(
    tmp_path, no_current_loss
):
    database, ids = cross_symbol_context(
        tmp_path,
        allowed_contracts_json='["BTC_USDT","SOL_USDT"]',
        source_contract="SOL_USDT",
    )
    digest = hashlib.sha256(
        b"BTC_USDT:long|SOL_USDT:short"
    ).hexdigest()
    with database.session() as session:
        symbol = session.get(StrategyGroupSymbol, ids["SOL_USDT:symbol"])
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
        selection.selected_symbol_id = symbol.id
        selection.selected_contract = "SOL_USDT"
        selection.selected_side = "short"
        selection.max_loss_layers = 2
        selection.target_active_layers = 2
        selection.candidate_digest = digest
        selection.selection_seed = 1
        selection.version = 7
        for environment in ("live", "testnet"):
            for contract, multiplier in (
                ("BTC_USDT", "0.001"),
                ("SOL_USDT", "0.01"),
            ):
                session.add(
                    ContractCache(
                        environment=environment,
                        settle="usdt",
                        symbol=contract,
                        status="trading",
                        quanto_multiplier=Decimal(multiplier),
                        order_size_min=Decimal("1"),
                        order_size_step=Decimal("1"),
                        price_precision=8,
                        leverage_max=Decimal("100"),
                        raw_version=f"{environment}-{contract}",
                        synced_at=NOW,
                    )
                )
        for contract, long_size, short_size in (
            ("BTC_USDT", Decimal("3"), Decimal("0")),
            ("SOL_USDT", Decimal("0"), Decimal("4")),
        ):
            run = session.get(StrategyRun, ids[f"{contract}:run"])
            session.add(
                PositionAuditSnapshot(
                    run_id=run.id,
                    strategy_id=run.strategy_id,
                    api_connection_id=ids["connection"],
                    environment="testnet",
                    settle="usdt",
                    contract=contract,
                    observed_at=NOW,
                    reason="startup_reconcile",
                    consistency_status="matched",
                    event_fingerprint=format(run.id, "064x"),
                    gate_long_size=long_size,
                    gate_long_entry_price=(
                        Decimal("101") if long_size > 0 else None
                    ),
                    gate_short_size=short_size,
                    gate_short_entry_price=(
                        Decimal("101") if short_size > 0 else None
                    ),
                    local_long_size=long_size,
                    local_long_average_price=(
                        Decimal("101") if long_size > 0 else None
                    ),
                    local_short_size=short_size,
                    local_short_average_price=(
                        Decimal("101") if short_size > 0 else None
                    ),
                    open_ordinary_orders=0,
                    open_condition_orders=0,
                    created_at=NOW,
                )
            )
        session.commit()

    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, "20260825_19")
        command.upgrade(config, "20260829_21")
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []

    repository = GroupAggregationRepository(database)
    migrated = repository.target_selection(ids["group"])
    assert migrated is not None
    assert migrated.selected_contract == "SOL_USDT"
    assert migrated.selection_seed == 0
    assert migrated.candidate_material is None
    assert migrated.version == 7

    hub = LiveMarketHub(
        {"BTC_USDT", "SOL_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    btc_price = "200" if no_current_loss else "89"
    sol_price = "50" if no_current_loss else "103"
    await hub.publish(market("trade", "BTC_USDT", price=btc_price))
    await hub.publish(
        market("book_ticker", "BTC_USDT", bid=btc_price, ask=btc_price)
    )
    await hub.publish(market("trade", "SOL_USDT", price=sol_price))
    await hub.publish(
        market("book_ticker", "SOL_USDT", bid=sol_price, ask=sol_price)
    )
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
        selection_index_factory=lambda _length: (_ for _ in ()).throw(
            AssertionError("legacy seed repair must not randomize")
        ),
    )

    coordinator.refresh()

    repaired = repository.target_selection(ids["group"])
    assert repaired is not None
    assert repaired.selected_contract == "SOL_USDT"
    expected_material = (
        "SOL_USDT:short"
        if no_current_loss
        else "BTC_USDT:long|SOL_USDT:short"
    )
    assert repaired.selection_seed == (0 if no_current_loss else 1)
    assert repaired.candidate_material == expected_material
    assert repaired.candidate_digest == hashlib.sha256(
        expected_material.encode("ascii")
    ).hexdigest()
    assert repaired.version == 8
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-legacy")
    assert len(snapshot.target_selections) == 1
    assert snapshot.target_selections[0].contract == "SOL_USDT"
    assert snapshot.target_selections[0].selection_seed == (
        0 if no_current_loss else 1
    )
    assert snapshot.target_selections[0].candidate_material == expected_material
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-legacy",
        strategy_group_id=ids["group"],
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=1,
    )
    encoded = encode_frame(state_snapshot_frame(header, snapshot))
    decoded = decode_client_frame(encoded[4:])
    assert decoded.payload["target_selections"][0]["contract"] == "SOL_USDT"
    assert decoded.payload["target_selections"][0]["selection_seed"] == (
        0 if no_current_loss else 1
    )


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


@pytest.mark.parametrize("existing_tracking", (False, True))
@pytest.mark.parametrize(
    "side,remaining,entry,bid,ask,expected_count",
    (
        pytest.param("long", "1", "100", "110", "111", 0, id="partial-long-profit"),
        pytest.param("short", "1", "100", "89", "90", 0, id="partial-short-profit"),
        pytest.param("long", "2", "100", "110", "111", 1, id="full-long-profit"),
        pytest.param("short", "2", "100", "89", "90", 1, id="full-short-profit"),
        # The real batch can be profitable while its frozen reference still loses.
        pytest.param("long", "1", "80", "95", "96", 1, id="partial-long-reference-loss"),
        pytest.param("short", "1", "120", "104", "105", 1, id="partial-short-reference-loss"),
        # The executable close, not the opposite BBO or latest trade, is decisive.
        pytest.param("long", "1", "80", "100", "101", 1, id="partial-long-reference-equal"),
        pytest.param("short", "1", "120", "99", "100", 1, id="partial-short-reference-equal"),
    ),
)
@pytest.mark.asyncio
async def test_single_base_cross_source_respects_partial_reference_profit_exception(
    tmp_path, side, remaining, entry, bid, ask, expected_count, existing_tracking
):
    database, ids = cross_symbol_context(tmp_path)
    source_contract = "BTC_USDT" if side == "long" else "ETH_USDT"
    target_contract = "ETH_USDT" if side == "long" else "BTC_USDT"
    with database.session() as session:
        for contract, multiplier in ((source_contract, "0.01"), (target_contract, "0.001")):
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
        cycle = session.get(SideCycle, ids[f"{source_contract}:cycle"])
        base = session.get(VirtualBatch, ids[f"{source_contract}:batch:1"])
        base.original_quantity = Decimal("2")
        base.remaining_quantity = Decimal(remaining)
        base.average_price = Decimal(entry)
        session.get(VirtualBatch, ids[f"{source_contract}:batch:2"]).remaining_quantity = Decimal("0")
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle.id
            )
        )
        runtime.rolling_base_reference_quantity = Decimal("2")
        runtime.rolling_base_reference_average_price = Decimal("100")
        session.commit()

    hub = LiveMarketHub(
        {"ETH_USDT", "BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    target_bid, target_ask = ("110", "111") if side == "long" else ("89", "90")
    await hub.publish(market("trade", target_contract, price=target_bid))
    await hub.publish(market("book_ticker", target_contract, bid=target_bid, ask=target_ask))
    await hub.publish(market("trade", source_contract, price="110" if side == "long" else "90"))
    await hub.publish(market("book_ticker", source_contract, bid=bid, ask=ask))
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=GroupAggregationRepository(database),
        market_hub=hub,
        strategy_group_id=ids["group"],
    )

    previous_id = None
    if existing_tracking:
        with database.session() as session:
            session.get(VirtualBatch, base.id).remaining_quantity = Decimal("2")
            session.commit()
        (previous,) = coordinator.refresh()
        previous_id = previous.id
        with database.session() as session:
            session.get(VirtualBatch, base.id).remaining_quantity = Decimal(remaining)
            session.commit()

    groups = coordinator.refresh()

    assert len(groups) == expected_count
    if expected_count:
        assert groups[0].source_batch_id == base.id
        assert groups[0].source_quantity == Decimal(remaining)
        assert groups[0].target_contract == target_contract
        assert coordinator.active_source_batch_ids() == {base.id}
    else:
        assert coordinator.active_source_batch_ids() == frozenset()
        with database.session() as session:
            assert session.get(VirtualBatch, base.id).remaining_quantity == Decimal("1")
            if previous_id is not None:
                assert session.get(CrossSymbolAggregateGroup, previous_id).status == "canceled"
