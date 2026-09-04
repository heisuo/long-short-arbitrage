from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from app.models import CrossAggregateGroup, ExecutionFill, FillWatermark, ManagedOrder, SideCycle, StrategyRun, VirtualBatch
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.gate_trading_client import GateFillRecovery
from app.services.live_execution_worker import LiveStrategyWorker
from app.services.order_reconciler import OrderReconciler
from tests.test_gate_recovery_snapshot import (
    TO_TIME, _single_fill_recovery_handler, recovery_client_factory,
)


def test_recovery_inspects_unresolved_cross_close_with_durable_group_binding(recovery_client_factory):
    fixture = recovery_client_factory
    with fixture.database.session() as session:
        order = session.get(ManagedOrder, fixture.order_id)
        opposite = SideCycle(run_id=order.run_id, side="short", cycle_no=1, status="running")
        session.add(opposite)
        session.flush()
        group = CrossAggregateGroup(
            run_id=order.run_id, initiator_cycle_id=order.side_cycle_id,
            opposite_cycle_id=opposite.id, initiator_side="long", status="active",
            opposite_layer_count=2, selection_share=Decimal("0.25"),
            initiator_quantity=Decimal("5"), aggregate_quantity=Decimal("1"),
            net_quantity=Decimal("4"), initiator_reference_price=Decimal("100"),
            opposite_reference_price=Decimal("90"), virtual_price=Decimal("102.5"),
        )
        session.add(group)
        session.flush()
        order.purpose = "cross_take_profit"
        order.reduce_only = True
        order.cross_aggregate_group_id = group.id
        order.cross_aggregate_leg = "initiator"
        session.commit()
    state = fixture.repository.inspect_fill_recovery(fixture.connection_id, "usdt")
    binding = next(order for order in state.orders if order.managed_order_id == fixture.order_id)
    assert binding.purpose == "cross_take_profit"
    assert binding.reduce_only is True
    assert binding.signed_size == -5


@pytest.mark.asyncio
async def test_base_refill_exact_fill_ingests_once_without_creating_an_extra_layer(recovery_client_factory):
    fixture = recovery_client_factory
    with fixture.database.session() as session:
        session.get(ManagedOrder, fixture.order_id).purpose = "base_refill"
        session.commit()
    client = fixture(_single_fill_recovery_handler)
    recovery = GateFillRecovery(client, fixture.repository)
    for _ in range(2):
        snapshot = await recovery.snapshot("usdt", "BTC_USDT")
        assert snapshot.discrepancies == ()
        recovery.ingest(snapshot)
    with fixture.database.session() as session:
        assert len(session.scalars(select(ExecutionFill)).all()) == 1
        assert session.get(ManagedOrder, fixture.order_id).filled_quantity == Decimal("2")
        assert session.scalar(select(VirtualBatch)) is None
        assert session.scalar(select(FillWatermark)).last_gate_time == TO_TIME


@pytest.mark.asyncio
async def test_private_event_recovers_verified_history_after_multi_day_idle(recovery_client_factory):
    fixture = recovery_client_factory
    with fixture.database.session() as session:
        session.add(FillWatermark(
            source_namespace=fixture.namespace, settle="usdt",
            last_gate_time=TO_TIME - timedelta(days=5),
            overlap_window_version=1,
        ))
        run = session.get(StrategyRun, session.get(ManagedOrder, fixture.order_id).run_id)
        session.commit()
    client = fixture(_single_fill_recovery_handler)
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._database = fixture.database
    worker._repository = fixture.repository
    worker._reconciler = OrderReconciler(
        repository=fixture.repository, ordinary=None, price=None, preflight=None,
        fill_recovery=GateFillRecovery(client, fixture.repository),
    )
    async def process(_run_id):
        pass  # Allocation/application is independently tested; exercise real recovery here.
    worker._process_completed_orders = process
    event = GateStreamEvent(
        kind="private", channel="futures.positions", event="update",
        occurred_at=TO_TIME, contract="BTC_USDT", identifier="position-1",
    )
    await worker.stage_group_private_event(run, event)
    with fixture.database.session() as session:
        assert session.scalar(select(FillWatermark)).last_gate_time == TO_TIME
        assert session.get(ManagedOrder, fixture.order_id).filled_quantity == Decimal("2")
