from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from app.models import ContractCache, ExecutionCycleRuntime, ExecutionIntent
from app.services.cross_symbol_executor import (
    CrossSymbolDispatchResult,
    CrossSymbolExecutor,
    CrossSymbolFill,
)
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.group_aggregation_repository import GroupAggregationRepository
from app.services.group_cross_symbol_coordinator import GroupCrossSymbolCoordinator
from app.services.live_market_hub import LiveMarketHub
from tests.cross_symbol_fixtures import NOW, cross_symbol_context


def _event(kind: str, contract: str) -> GateStreamEvent:
    return GateStreamEvent(
        kind=kind,
        channel="futures.trades" if kind == "trade" else "futures.book_ticker",
        event="update",
        occurred_at=NOW,
        contract=contract,
        price=Decimal("90") if kind == "trade" else None,
        identifier=f"{kind}-{contract}",
        payload=(
            {}
            if kind == "trade"
            else {
                "bid": Decimal("89"),
                "bid_size": Decimal("1"),
                "ask": Decimal("90"),
                "ask_size": Decimal("1"),
            }
        ),
    )


@pytest.mark.asyncio
async def test_cross_symbol_crash_recovers_exact_unknown_leg_without_new_post(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        target_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        )
        target_runtime.rolling_base_reference_quantity = Decimal("8")
        # The target fixture has exactly three available contracts.  A 0.002
        # target multiplier converts the fixed source-tail value share to three.
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.002")):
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
        await hub.publish(_event("trade", contract))
        await hub.publish(_event("book_ticker", contract))
    repository = GroupAggregationRepository(database)
    coordinator = GroupCrossSymbolCoordinator(
        database=database,
        repository=repository,
        market_hub=hub,
        strategy_group_id=ids["group"],
    )
    (group,) = coordinator.refresh()

    class CrashAfterTargetPost:
        posts = []

        async def submit(self, order):
            self.posts.append(order.role)
            if order.role == "target":
                return CrossSymbolDispatchResult("unknown", "target-unknown")
            return CrossSymbolDispatchResult(
                "terminal",
                "source-order",
                (CrossSymbolFill("source-fill", order.quantity, Decimal("90")),),
            )

    first_transport = CrashAfterTargetPost()
    first = CrossSymbolExecutor(
        database=database,
        repository=repository,
        market_hub=hub,
        owner_symbol_id=ids["ETH_USDT:symbol"],
        owner_contract="ETH_USDT",
        dispatcher=first_transport,
    )
    assert await first.fire(group.id) == "recovery_required"
    assert first_transport.posts == ["source", "target"]

    class RecoveryOnly:
        recoveries = []
        posts = []

        async def submit(self, order):
            self.posts.append(order.role)
            raise AssertionError("recovery must not create a duplicate order")

        async def recover(self, aggregate_group_id, leg_id):
            self.recoveries.append(leg_id)
            leg = repository.leg(aggregate_group_id, "target")
            assert leg.id == leg_id
            return CrossSymbolDispatchResult(
                "terminal",
                "target-recovered",
                (
                    CrossSymbolFill(
                        "target-fill", leg.planned_quantity, Decimal("89")
                    ),
                ),
            )

    recovery_transport = RecoveryOnly()
    restarted = CrossSymbolExecutor(
        database=database,
        repository=repository,
        market_hub=hub,
        owner_symbol_id=ids["ETH_USDT:symbol"],
        owner_contract="ETH_USDT",
        dispatcher=recovery_transport,
    )

    assert await restarted.recover(group.id) == "completed"
    assert len(recovery_transport.recoveries) == 1
    assert recovery_transport.posts == []
    assert repository.group(group.id).status == "completed"
    with database.session() as session:
        assert session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "create_price_triggered"
            )
        ) is None
