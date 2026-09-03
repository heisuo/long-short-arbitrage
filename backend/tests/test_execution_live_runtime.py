import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
import json

import app.services.live_execution_worker as live_execution_worker_module

from cryptography.fernet import Fernet
import pytest
from sqlalchemy import select

from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    ApiConnection,
    AuditLog,
    ContractCache,
    CrossAggregateGroup,
    ExecutionCycleRuntime,
    ExecutionFill,
    ExecutionIntent,
    ExecutionRunRuntime,
    ManagedOrder,
    NotificationOutbox,
    NotificationSetting,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
    VirtualBatch,
)
from app.services.connections import execution_source_namespace, gate_account_identity_hash
from app.services.execution_repository import AllocationConflict, ExecutionRepository
from app.services.execution_projection import ExecutionProjectionLoader
from app.services.execution_actions import (
    ExecutionActionExecutor,
    take_profit_peak_price_after_projection,
)
from app.services.execution_engine import (
    ApplyCrossAggregateReplanAction,
    CancelPriceOrderAction,
    CreateCrossAggregateGroupAction,
    CreateOrdinaryAction,
    CreatePriceOrderAction,
    ExecutionDecision,
    ExecutionEngine,
    RequestCrossAggregateReplanAction,
    SideProjection,
)
from app.domain.execution.types import ReplenishmentTracker, Side, TakeProfitTracker
from app.services.order_reconciler import CoordinationResult
from app.services.gate_client import GateApiError
from app.services.gate_trading_client import GateFuturesContract, GateLatestTrade
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_execution_worker import (
    LiveExecutionError,
    LiveExecutionNotificationSink,
    LiveStrategyWorker,
    MarketEnginePrivateLaneStage,
    _bootstrap_action_prefix,
    _initial_fill_recovery_request,
    _opening_contract_quantity,
    _maximum_planned_order_contracts,
)
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import (
    LocalTriggerEngine,
    LocalTriggerState,
    MarketSignal,
)


NOW = datetime(2026, 8, 11, 0, 0, tzinfo=timezone.utc)


def test_take_profit_peak_price_projection_tracks_exact_market_peak_and_reset():
    assert take_profit_peak_price_after_projection(
        prior_peak_rate=Decimal("1"),
        prior_peak_price=Decimal("110"),
        projected_peak_rate=Decimal("2"),
        market_price=Decimal("112"),
    ) == Decimal("112")
    assert take_profit_peak_price_after_projection(
        prior_peak_rate=Decimal("2"),
        prior_peak_price=Decimal("112"),
        projected_peak_rate=Decimal("2"),
        market_price=Decimal("111"),
    ) == Decimal("112")
    assert take_profit_peak_price_after_projection(
        prior_peak_rate=Decimal("2"),
        prior_peak_price=Decimal("112"),
        projected_peak_rate=Decimal("0"),
        market_price=Decimal("100"),
    ) is None
    assert take_profit_peak_price_after_projection(
        prior_peak_rate=Decimal("2"),
        prior_peak_price=None,
        projected_peak_rate=Decimal("2"),
        market_price=Decimal("111"),
    ) == Decimal("111")


def test_initial_fill_recovery_request_uses_maximum_bounded_lookback() -> None:
    request = _initial_fill_recovery_request("POL_USDT")

    assert request.settle == "usdt"
    assert request.contract == "POL_USDT"
    assert request.max_lookback_seconds == 2_592_000


@pytest.mark.asyncio
async def test_group_private_recovery_uncertainty_pauses_before_further_trading() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"

    class Reconciler:
        async def recover_fills(self, _request):
            return CoordinationResult(
                "pause_required", "recover_fills", "fill_snapshot_incomplete"
            )

    worker._reconciler = Reconciler()
    run = StrategyRun(id=7, contract="BTC_USDT")
    event = GateStreamEvent(
        kind="private",
        channel="futures.positions",
        event="update",
        occurred_at=NOW,
        contract="BTC_USDT",
        identifier="position-1",
    )

    with pytest.raises(LiveExecutionError, match="private_fill_recovery"):
        await worker.apply_group_private_event(run, event)


@pytest.mark.asyncio
async def test_group_private_retries_transient_fill_snapshot_discrepancy() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._assert_group_private_order_identity = lambda *_args: None
    worker._apply_group_ordinary_lifecycle_event = lambda *_args: None
    worker._private_stage_position_events = None
    worker._private_stage_notifications = None
    calls: list[str] = []
    sleeps: list[float] = []

    class Reconciler:
        async def recover_fills(self, _request):
            calls.append("recover")
            if len(calls) == 1:
                return CoordinationResult(
                    "pause_required", "recover_fills", "fill_snapshot_discrepancy"
                )
            return CoordinationResult("completed", "recover_fills", "fills_ingested")

    async def sleep(delay):
        sleeps.append(delay)

    async def process(_run_id):
        calls.append("process")

    worker._reconciler = Reconciler()
    worker._sleep = sleep
    worker._process_completed_orders = process
    event = GateStreamEvent(
        kind="private",
        channel="futures.positions",
        event="update",
        occurred_at=NOW,
        contract="BTC_USDT",
        identifier="position-1",
    )

    stage = await worker.stage_group_private_event(
        StrategyRun(id=7, contract="BTC_USDT"), event
    )

    assert stage.run_id == 7
    assert calls == ["recover", "recover", "process"]
    assert sleeps == [0.25]


@pytest.mark.asyncio
async def test_group_private_manual_order_is_rejected_before_recovery(tmp_path) -> None:
    database, _repository, _namespace, (run_id, _cycles) = _runtime_fixture(
        tmp_path
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._database = database
    event = GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=NOW,
        contract="SOXL_USDT",
        identifier="98123",
        payload={"order_id": "98123", "text": "web-manual-order"},
    )

    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        with pytest.raises(LiveExecutionError, match="private_order_identity_conflict"):
            await worker.apply_group_private_event(run, event)


def _bind_open_market_engine_base_refill(
    database, namespace, run_id, cycle_id, *, gate_price_order_id="991"
):
    with database.session() as session:
        base_order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycle_id,
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-owned-refill-base",
            gate_order_id="990",
            status="filled",
            requested_quantity=Decimal("20"),
            filled_quantity=Decimal("20"),
            terminal_fill_quantity=Decimal("20"),
            average_fill_price=Decimal("101"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(base_order)
        session.flush()
        base_batch = VirtualBatch(
            side_cycle_id=cycle_id,
            sequence_no=1,
            layer_no=0,
            source_order_id=base_order.id,
            original_quantity=Decimal("20"),
            remaining_quantity=Decimal("1"),
            average_price=Decimal("101"),
            opened_at=NOW,
        )
        session.add(base_batch)
        session.flush()
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycle_id,
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-rust-owned-refill",
            gate_price_order_id=gate_price_order_id,
            status="open",
            requested_quantity=Decimal("19"),
            filled_quantity=Decimal("0"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            trigger_price=Decimal("101"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="market-engine:owned-refill",
                payload_json=json.dumps(
                    {
                        "market_engine_binding": {
                            "engine_generation": "gen-owned-refill",
                            "strategy_group_id": 1,
                        }
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                status="submitted",
                gate_order_id=gate_price_order_id,
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle_id
            )
        )
        runtime.rolling_base_batch_id = base_batch.id
        runtime.rolling_base_reference_quantity = Decimal("20")
        runtime.rolling_base_reference_average_price = Decimal("101")
        runtime.rolling_base_refill_order_id = order.id
        session.commit()
        return order.id


def test_group_rust_startup_allows_its_bound_base_refill_price_order(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(
        tmp_path
    )
    _bind_open_market_engine_base_refill(
        database, namespace, run_id, cycles["long"]
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database

    worker._assert_group_has_no_live_price_orders(run_id)


@pytest.mark.asyncio
async def test_group_private_owned_base_refill_autoorder_reconciles(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(
        tmp_path
    )
    _bind_open_market_engine_base_refill(
        database, namespace, run_id, cycles["long"]
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._database = database
    worker._private_stage_position_events = None
    worker._private_stage_notifications = None
    calls = []

    async def reconcile(run):
        calls.append(("price", run.id))

    class Reconciler:
        async def recover_fills(self, _request):
            calls.append(("fills", run_id))
            return CoordinationResult("completed", "recover_fills", "fills_ingested")

    async def process(observed_run_id):
        calls.append(("process", observed_run_id))

    worker._reconcile_price_orders = reconcile
    worker._reconciler = Reconciler()
    worker._process_completed_orders = process
    event = GateStreamEvent(
        kind="private",
        channel="futures.autoorders",
        event="update",
        occurred_at=NOW,
        contract="SOXL_USDT",
        identifier="991",
    )
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        session.expunge(run)

    stage = await worker.stage_group_private_event(run, event)

    assert stage.run_id == run_id
    assert calls == [
        ("price", run_id),
        ("fills", run_id),
        ("process", run_id),
    ]


def test_group_private_accepts_duplicate_terminal_owned_base_refill_autoorder(
    tmp_path,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(
        tmp_path
    )
    order_id = _bind_open_market_engine_base_refill(
        database, namespace, run_id, cycles["long"]
    )
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("0")
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        runtime.rolling_base_refill_order_id = None
        session.commit()
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    event = GateStreamEvent(
        kind="private",
        channel="futures.autoorders",
        event="update",
        occurred_at=NOW,
        contract="SOXL_USDT",
        identifier="991",
    )

    worker._assert_group_private_autoorder_identity(run_id, event)


@pytest.mark.asyncio
async def test_bound_group_rust_lane_forbids_legacy_single_lane_fill_finalize() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._market_engine_dispatcher = SimpleNamespace()
    worker._market_engine_group_id = 7
    worker._market_engine_generation = "gen-strict-group"

    class Repository:
        def committed_market_engine_no_fills(self, *_args, **_kwargs):
            pytest.fail("group-rust cannot claim recovery through a single lane")

        def committed_market_engine_fills(self, *_args, **_kwargs):
            pytest.fail("group-rust cannot claim recovery through a single lane")

    worker._repository = Repository()
    stage = MarketEnginePrivateLaneStage(
        worker=worker,
        run_id=11,
        contract="BTC_USDT",
    )

    with pytest.raises(
        LiveExecutionError,
        match="market_engine_group_recovery_barrier_required",
    ):
        await worker.finalize_group_private_stage(stage)


@pytest.mark.asyncio
async def test_group_private_stage_defers_gate_position_audit_until_group_audit() -> None:
    events: list[str] = []
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._assert_group_private_order_identity = lambda *_args: None
    worker._apply_group_ordinary_lifecycle_event = lambda *_args: None

    class Reconciler:
        async def recover_fills(self, _request):
            return CoordinationResult("completed", "recover_fills", None)

    class Audit:
        def event_exists(self, *_args, **_kwargs):
            return False

        def record_event(self, *_args, **_kwargs):
            events.append("position_event_committed")

    async def audited_gate_sides(_run_id):
        events.append("gate_position_audit")
        return ()

    async def process(_run_id):
        events.append("ledger_committed")
        assert await worker._record_position_event(
            11,
            reason="take_profit_fill",
            event_key="order:41:ledger:take_profit",
        )

    async def assert_match(_run_id):
        events.append("position_ledger_matched")

    worker._reconciler = Reconciler()
    worker._audit = Audit()
    worker._audited_gate_sides = audited_gate_sides
    worker._process_completed_orders = process
    worker._assert_position_ledger_match = assert_match
    event = GateStreamEvent(
        kind="private",
        channel="futures.positions",
        event="update",
        occurred_at=NOW,
        contract="BTC_USDT",
        identifier="position-1",
    )

    stage = await worker.stage_group_private_event(
        StrategyRun(id=11, contract="BTC_USDT"), event
    )

    assert events == ["ledger_committed"]
    await worker.audit_group_private_stage(stage)
    assert events == [
        "ledger_committed",
        "gate_position_audit",
        "position_event_committed",
        "position_ledger_matched",
    ]


@pytest.mark.parametrize(
    (
        "order_status",
        "requested_quantity",
        "filled_quantity",
        "terminal_quantity",
        "intent_status",
        "terminal",
        "terminal_after",
    ),
    (
        (
            "filled",
            Decimal("1"),
            Decimal("1"),
            Decimal("1"),
            "confirmed",
            True,
            None,
        ),
        (
            "partially_filled",
            Decimal("10"),
            Decimal("3"),
            None,
            "submitted",
            False,
            Decimal("5"),
        ),
        (
            "partially_filled",
            Decimal("10"),
            Decimal("3"),
            None,
            "submitted",
            False,
            Decimal("3"),
        ),
    ),
)
def test_same_symbol_market_engine_terminal_fill_uses_exact_strict_ledger_before_audit(
    tmp_path,
    order_status,
    requested_quantity,
    filled_quantity,
    terminal_quantity,
    intent_status,
    terminal,
    terminal_after,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        aggregate = CrossAggregateGroup(
            run_id=run_id,
            initiator_cycle_id=cycles["long"],
            opposite_cycle_id=cycles["short"],
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("2"),
            aggregate_quantity=Decimal("1"),
            net_quantity=Decimal("1"),
            initiator_reference_price=Decimal("101"),
            opposite_reference_price=Decimal("101"),
            virtual_price=Decimal("101"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(aggregate)
        session.flush()
        aggregate_id = aggregate.id
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="cross_take_profit",
            kind="ordinary",
            client_tag="t-market-engine-same-terminal",
            gate_order_id="99001",
            status=order_status,
            requested_quantity=requested_quantity,
            filled_quantity=filled_quantity,
            terminal_fill_quantity=terminal_quantity,
            average_fill_price=Decimal("103"),
            reduce_only=True,
            layer_no=0,
            cross_aggregate_group_id=aggregate_id,
            cross_aggregate_leg="initiator",
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        binding = {
            "engine_generation": "gen-same",
            "aggregate_group_version": 4,
            "aggregate_plan": {
                "kind": "same_symbol",
                "aggregate_group_id": aggregate_id,
                "role": "initiator",
                "cycle_id": cycles["long"],
                "side": "long",
                "leg_id": None,
                "allocations": [
                    {
                        "allocation_id": 901,
                        "installed_at_candidate": True,
                        "batch_id": 501,
                        "planned_quantity": f"{requested_quantity:.18f}",
                        "applied_quantity": "0.000000000000000000",
                    }
                ],
            },
            "resolved_allocations": [
                {
                    "allocation_id": 901,
                    "kind": "same_symbol",
                    "aggregate_group_id": aggregate_id,
                    "role": "initiator",
                    "batch_id": 501,
                }
            ],
        }
        session.add_all(
            (
                ExecutionIntent(
                    run_id=run_id,
                    managed_order_id=order.id,
                    side="long",
                    kind="create_ordinary",
                    idempotency_key="market-engine-same-terminal",
                    payload_json=json.dumps(
                        {"market_engine_binding": binding}, separators=(",", ":")
                    ),
                    status=intent_status,
                    gate_order_id="99001",
                    gate_order_id_format_version=1,
                    created_at=NOW,
                    updated_at=NOW,
                ),
                ExecutionFill(
                    managed_order_id=order.id,
                    source_namespace=namespace,
                    gate_trade_id="9900101",
                    quantity=filled_quantity,
                    price=Decimal("103"),
                    fee=Decimal("0"),
                    occurred_at=NOW,
                    created_at=NOW,
                ),
            )
        )
        session.commit()
        order_id = order.id

    events = []
    terminal_receipt = SimpleNamespace(
        terminal=terminal,
        aggregate_group_id=aggregate_id,
    )

    class Repository:
        def __init__(self):
            self.applied = Decimal("0")

        def prepared_same_symbol_fill_quantity(self, *_args, **_kwargs):
            return self.applied

        def apply_prepared_same_symbol_fill(self, *args, **kwargs):
            events.append(("strict", args, kwargs))
            self.applied += args[1]
            return None if args[1] == Decimal("0") else terminal_receipt

        def allocate_executable_batch_exit(self, *_args, **_kwargs):
            pytest.fail("ordinary take-profit allocator cannot own a Rust aggregate fill")

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    repository = Repository()
    worker._repository = repository
    worker._market_engine_cross_fill_receipts = []

    async def record(_run_id, *, reason, event_key):
        events.append(("audit", reason, event_key))
        return True

    worker._record_position_event = record
    worker._notify_position_change = lambda *_args, **_kwargs: None

    asyncio.run(worker._process_completed_orders(run_id))
    asyncio.run(worker._process_completed_orders(run_id))

    assert events[0][0] == "strict"
    assert events[0][1][:2] == (order_id, filled_quantity)
    assert events[1] == (
        "audit",
        "cross_take_profit_fill",
        f"order:{order_id}:ledger:cross_take_profit",
    )
    if terminal:
        assert events[2] == (
            "audit",
            "cross_aggregate_completed",
            f"cross-group:{aggregate_id}:completed",
        )
    else:
        assert len(events) == 2
    assert len(worker._market_engine_cross_fill_receipts) == 1
    assert worker._market_engine_cross_fill_receipts[0][1] is terminal_receipt
    if not terminal:
        with database.session() as session:
            stored = session.get(ManagedOrder, order_id)
            stored.status = "canceled"
            stored.filled_quantity = terminal_after
            stored.terminal_fill_quantity = terminal_after
            stored.average_fill_price = (
                Decimal("103")
                if terminal_after == filled_quantity
                else Decimal("104")
            )
            create_intent = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.managed_order_id == order_id,
                    ExecutionIntent.kind == "create_ordinary",
                )
            )
            create_intent.status = "confirmed"
            if terminal_after > filled_quantity:
                session.add(
                    ExecutionFill(
                        managed_order_id=order_id,
                        source_namespace=namespace,
                        gate_trade_id="9900102",
                        quantity=terminal_after - filled_quantity,
                        price=Decimal("105.5"),
                        fee=Decimal("0"),
                        occurred_at=NOW + timedelta(milliseconds=1),
                        created_at=NOW,
                    )
                )
            session.commit()
        asyncio.run(worker._process_completed_orders(run_id))
        assert [
            item[1][1] for item in events if item[0] == "strict"
        ] == [filled_quantity, terminal_after - filled_quantity]
        assert repository.applied == terminal_after


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("terminal_cumulative", "terminal_average", "terminal_delta_price"),
    (
        (Decimal("5"), Decimal("104"), Decimal("105.5")),
        (Decimal("3"), Decimal("103"), Decimal("103")),
    ),
)
async def test_canceled_partial_cross_symbol_ioc_uses_frozen_strict_ledger_once(
    tmp_path,
    terminal_cumulative,
    terminal_average,
    terminal_delta_price,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    binding = {
        "engine_generation": "gen-cross-partial",
        "aggregate_group_version": 4,
        "aggregate_plan": {
            "kind": "cross_symbol",
            "aggregate_group_id": 81,
            "role": "source",
            "cycle_id": cycles["long"],
            "side": "long",
            "leg_id": 91,
            "allocations": [
                {
                    "allocation_id": 101,
                    "installed_at_candidate": True,
                    "batch_id": 111,
                    "planned_quantity": "10.000000000000000000",
                    "applied_quantity": "0.000000000000000000",
                }
            ],
        },
        "resolved_allocations": [
            {
                "allocation_id": 101,
                "kind": "cross_symbol",
                "aggregate_group_id": 81,
                "role": "source",
                "batch_id": 111,
            }
        ],
    }
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="take_profit",
            kind="ordinary",
            client_tag="t-market-engine-cross-partial",
            gate_order_id="99101",
            status="partially_filled",
            requested_quantity=Decimal("10"),
            filled_quantity=Decimal("3"),
            terminal_fill_quantity=None,
            average_fill_price=Decimal("103"),
            reduce_only=True,
            layer_no=0,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        intent = ExecutionIntent(
            run_id=run_id,
            managed_order_id=order.id,
            side="long",
            kind="create_ordinary",
            idempotency_key="market-engine-cross-partial",
            payload_json=json.dumps(
                {"market_engine_binding": binding}, separators=(",", ":")
            ),
            status="submitted",
            gate_order_id="99101",
            gate_order_id_format_version=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add_all(
            (
                intent,
                ExecutionFill(
                    managed_order_id=order.id,
                    source_namespace=namespace,
                    gate_trade_id="9910101",
                    quantity=Decimal("3"),
                    price=Decimal("103"),
                    fee=Decimal("0"),
                    occurred_at=NOW,
                    created_at=NOW,
                ),
            )
        )
        session.commit()
        session.expunge(order)
        session.expunge(intent)

    calls = []
    receipts = (object(), object())

    class Aggregation:
        def __init__(self):
            self.applied = Decimal("0")

        def prepared_leg_fill_quantity(self, *_args, **_kwargs):
            return self.applied

        def apply_prepared_leg_fill(self, *args, **kwargs):
            calls.append((args, kwargs))
            self.applied += kwargs["quantity"]
            return (
                None
                if kwargs["quantity"] == Decimal("0")
                else receipts[
                    len([item for item in calls if item[1]["quantity"] > 0]) - 1
                ]
            )

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._group_aggregation = Aggregation()
    worker._market_engine_cross_fill_receipts = []
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(
        0, result=True
    )
    worker._notify_position_change = lambda *_args, **_kwargs: None

    assert await worker._apply_market_engine_cross_symbol_order(
        run_id, order, intent, binding
    )
    assert await worker._apply_market_engine_cross_symbol_order(
        run_id, order, intent, binding
    )
    if terminal_cumulative > Decimal("3"):
        with database.session() as session:
            session.add(
                ExecutionFill(
                    managed_order_id=order.id,
                    source_namespace=namespace,
                    gate_trade_id="9910102",
                    quantity=terminal_cumulative - Decimal("3"),
                    price=terminal_delta_price,
                    fee=Decimal("0"),
                    occurred_at=NOW + timedelta(milliseconds=1),
                    created_at=NOW,
                )
            )
            session.commit()
    order.filled_quantity = terminal_cumulative
    order.status = "canceled"
    order.terminal_fill_quantity = terminal_cumulative
    order.average_fill_price = terminal_average
    intent.status = "confirmed"
    assert await worker._apply_market_engine_cross_symbol_order(
        run_id, order, intent, binding
    )
    assert await worker._apply_market_engine_cross_symbol_order(
        run_id, order, intent, binding
    )

    expected_delta = terminal_cumulative - Decimal("3")
    assert [item[1]["quantity"] for item in calls] == [
        Decimal("3"),
        expected_delta,
        Decimal("0"),
    ]
    assert [item[1]["price"] for item in calls] == [
        Decimal("103"),
        terminal_delta_price,
        terminal_average,
    ]
    expected_receipts = [(intent.id, receipts[0])]
    if expected_delta > 0:
        expected_receipts.append((intent.id, receipts[1]))
    assert worker._market_engine_cross_fill_receipts == expected_receipts


def _attach_market_engine_group(
    database: Database,
    run_id: int,
    *,
    long_size: Decimal = Decimal("0"),
    short_size: Decimal = Decimal("0"),
) -> int:
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        group = StrategyGroup(
            name=f"market-engine-group-{run_id}",
            api_connection_id=run.api_connection_id,
            status="running",
            config_version=1,
            version=1,
        )
        session.add(group)
        session.flush()
        session.add(
            StrategyGroupSymbol(
                group_id=group.id,
                strategy_id=run.strategy_id,
                contract=run.contract,
                leverage=Decimal("20"),
                base_margin_usdt=Decimal("0.5"),
                lifecycle_state="running",
            )
        )
        session.add(
            ContractCache(
                environment=run.environment,
                settle=run.settle,
                symbol=run.contract,
                status="trading",
                mark_price=Decimal("100"),
                quanto_multiplier=Decimal("0.01"),
                order_size_min=Decimal("1"),
                order_size_max=Decimal("1000"),
                order_size_step=Decimal("1"),
                leverage_max=Decimal("100"),
                synced_at=NOW,
            )
        )
        session.add(
            PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=NOW,
                reason="startup_reconcile",
                consistency_status="matched",
                event_fingerprint="a" * 64,
                gate_long_size=long_size,
                gate_long_entry_price=(
                    Decimal("100") if long_size > 0 else None
                ),
                gate_short_size=short_size,
                gate_short_entry_price=(
                    Decimal("100") if short_size > 0 else None
                ),
                local_long_size=long_size,
                local_long_average_price=(
                    Decimal("100") if long_size > 0 else None
                ),
                local_short_size=short_size,
                local_short_average_price=(
                    Decimal("100") if short_size > 0 else None
                ),
                open_ordinary_orders=0,
                open_condition_orders=0,
                created_at=NOW,
            )
        )
        session.commit()
        return group.id


def test_direct_market_engine_partial_ioc_ledgers_each_cumulative_delta_before_audit(
    tmp_path,
) -> None:
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 121), (1, 122)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["short"],
            side="short",
            layer=layer,
            order_id=order_id,
            quantity=Decimal("7"),
        )
        repository.apply_entry_order_completion(cycles["short"], entry_id)
    group_id = _attach_market_engine_group(
        database, run_id, short_size=Decimal("14")
    )
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=123,
        quantity=Decimal("11"),
        allocation_mode="aggregate",
        base_allocation_quantity=Decimal("4"),
    )
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        order.status = "submitted"
        order.filled_quantity = Decimal("0")
        order.terminal_fill_quantity = None
        order.average_fill_price = None
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order_id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        intent.status = "submitted"
        payload = json.loads(intent.payload_json)
        payload["managed_order_id"] = order_id
        payload["order_kind"] = "ordinary"
        payload["market_engine_binding"] = {
            "protocol_version": 1,
            "engine_generation": "gen-direct-partial",
            "strategy_group_id": group_id,
            "candidate_id": "cand-direct-partial",
            "trigger_identity": "trigger-direct-partial",
            "quote_sequence": 1,
            "quote_received_at": 1,
            "config_version": 1,
            "position_version": 1,
            "aggregate_group_version": 1,
            "aggregate_plan": None,
            "resolved_allocations": [],
        }
        intent.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        session.commit()

    repository.record_fill(
        cycles["short"],
        order_id,
        "12301",
        1,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=NOW,
    )
    audits = []

    class Audit:
        keys = set()

        def event_exists(self, _run_id, *, reason, event_key):
            return (reason, event_key) in self.keys

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._audit = Audit()

    async def record(_run_id, **kwargs):
        audits.append(kwargs)
        worker._audit.keys.add((kwargs["reason"], kwargs["event_key"]))
        return False

    worker._record_position_event = record
    worker._notify_position_change = lambda *_args, **_kwargs: None
    worker._cancel_active_price_orders = lambda *_args, **_kwargs: asyncio.sleep(0)

    asyncio.run(worker._process_completed_orders(run_id))
    asyncio.run(worker._process_completed_orders(run_id))
    with database.session() as session:
        first_batches = list(
            session.scalars(
                select(VirtualBatch)
                .where(VirtualBatch.side_cycle_id == cycles["short"])
                .order_by(VirtualBatch.sequence_no)
            )
        )
        live_order = session.get(ManagedOrder, order_id)
        first_version = live_order.version
    assert [item.remaining_quantity for item in first_batches] == [
        Decimal("7"),
        Decimal("4"),
    ]
    assert len(
        [item for item in audits if item["reason"] == "take_profit_fill"]
    ) == 1

    repository.apply_ordinary_order_lifecycle_snapshot(
        order_id,
        expected_version=first_version,
        gate_order_id=str(9000 + order_id),
        order_status="canceled",
        cumulative_filled_quantity=Decimal("5"),
    )
    repository.record_fill(
        cycles["short"],
        order_id,
        "12302",
        1,
        Decimal("2"),
        Decimal("105.5"),
        Decimal("0"),
        occurred_at=NOW + timedelta(milliseconds=1),
    )
    asyncio.run(worker._process_completed_orders(run_id))
    asyncio.run(worker._process_completed_orders(run_id))

    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        batches = list(
            session.scalars(
                select(VirtualBatch)
                .where(VirtualBatch.side_cycle_id == cycles["short"])
                .order_by(VirtualBatch.sequence_no)
            )
        )
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit",
            )
        )
    assert order.filled_quantity == Decimal("5")
    assert order.average_fill_price == Decimal("104")
    assert [item.remaining_quantity for item in batches] == [
        Decimal("7"),
        Decimal("2"),
    ]
    assert Decimal(json.loads(receipt.payload_json)["filled_quantity"]) == Decimal("5")
    assert len(
        [item for item in audits if item["reason"] == "take_profit_fill"]
    ) == 2


def test_direct_market_engine_partial_entry_snapshots_batch_before_terminal_completion(
    tmp_path,
) -> None:
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    group_id = _attach_market_engine_group(database, run_id)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-market-engine-partial-entry",
            gate_order_id="12401",
            status="submitted",
            requested_quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            terminal_fill_quantity=None,
            reduce_only=False,
            layer_no=0,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        binding = {
            "protocol_version": 1,
            "engine_generation": "gen-entry-partial",
            "strategy_group_id": group_id,
            "candidate_id": "cand-entry-partial",
            "trigger_identity": "trigger-entry-partial",
            "quote_sequence": 1,
            "quote_received_at": 1,
            "config_version": 1,
            "position_version": 1,
            "aggregate_group_version": 1,
            "aggregate_plan": None,
            "resolved_allocations": [],
        }
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_ordinary",
                idempotency_key="market-engine-partial-entry",
                payload_json=json.dumps(
                    {
                        "managed_order_id": order.id,
                        "order_kind": "ordinary",
                        "market_engine_binding": binding,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                status="submitted",
                gate_order_id="12401",
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
        order_id = order.id

    repository.record_fill(
        cycles["long"],
        order_id,
        "1240101",
        0,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=NOW,
    )
    keys = set()
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._audit = SimpleNamespace(
        event_exists=lambda _run_id, *, reason, event_key: (
            reason,
            event_key,
        )
        in keys
    )

    async def record(_run_id, *, reason, event_key):
        keys.add((reason, event_key))
        return False

    worker._record_position_event = record
    worker._notify_position_change = lambda *_args, **_kwargs: None

    asyncio.run(worker._process_completed_orders(run_id))
    with database.session() as session:
        partial_order = session.get(ManagedOrder, order_id)
        partial_batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == order_id)
        )
        partial_version = partial_order.version
        cycle = session.get(SideCycle, cycles["long"])
    assert partial_batch.original_quantity == Decimal("3")
    assert partial_batch.average_price == Decimal("103")
    assert cycle.last_fill_price is None

    repository.apply_ordinary_order_lifecycle_snapshot(
        order_id,
        expected_version=partial_version,
        gate_order_id="12401",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("5"),
    )
    repository.record_fill(
        cycles["long"],
        order_id,
        "1240102",
        0,
        Decimal("2"),
        Decimal("105.5"),
        Decimal("0"),
        occurred_at=NOW + timedelta(milliseconds=1),
    )
    asyncio.run(worker._process_completed_orders(run_id))
    asyncio.run(worker._process_completed_orders(run_id))

    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == order_id)
        )
        cycle = session.get(SideCycle, cycles["long"])
    assert order.average_fill_price == Decimal("104")
    assert batch.original_quantity == Decimal("5")
    assert batch.remaining_quantity == Decimal("5")
    assert cycle.last_fill_price == Decimal("104")
    assert cycle.next_layer == 1


@pytest.mark.asyncio
async def test_group_quote_can_pause_replenishment_without_blocking_initial() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = False
    worker._holder = "group-lane-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    async def no_op(_run_id):
        return None

    worker._resume_prepared_orders = no_op
    worker._process_completed_orders = no_op
    loaded = SimpleNamespace(state=SimpleNamespace(sides=()))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(
                CreateOrdinaryAction(Side.LONG, Decimal("1"), "initial", False, 0),
                CreateOrdinaryAction(
                    Side.LONG, Decimal("2"), "replenishment", False, 1
                ),
            ),
            projections=(),
        )
    )
    captured = []

    async def execute(_loaded, decision, *, holder_id):
        captured.extend(decision.actions)
        assert holder_id == "group-lane-test"

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=7, contract="BTC_USDT")
    quote = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )

    await worker.step_group_quote(
        run,
        quote,
        allow_new_positions=True,
        allow_replenishment=False,
    )

    assert [item.purpose for item in captured] == ["initial"]


@pytest.mark.asyncio
async def test_group_quote_observes_final_python_decision_before_execution() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = False
    worker._group_local_trigger_states = {}
    worker._holder = "group-shadow-observer-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    process_calls = []

    async def process(_run_id):
        process_calls.append("processed")
        return None

    async def resume(_run_id):
        return None

    worker._resume_prepared_orders = resume
    worker._process_completed_orders = process
    side_state = SimpleNamespace(side=Side.LONG, active_batches=lambda: ())
    loaded = SimpleNamespace(state=SimpleNamespace(sides=(side_state,)))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    trigger = LocalTriggerState(
        trigger_price=Decimal("100"),
        trigger_rule="gte",
        signal=MarketSignal(
            purpose="take_profit",
            side=Side.LONG,
            quantity=Decimal("1"),
            reduce_only=True,
            layer_no=1,
        ),
    )
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(), projections=(), local_triggers=(trigger,)
        )
    )
    worker._local_trigger = LocalTriggerEngine()
    order = []
    observed = []

    async def observe(batch):
        order.append("observe")
        observed.append(batch)

    async def completed(batch):
        assert batch is observed[0]
        assert order == ["observe", "execute"]
        assert process_calls == ["processed", "processed"]
        order.append("complete")

    async def execute(_loaded, decision, *, holder_id):
        order.append("execute")
        assert [item.purpose for item in decision.actions] == ["take_profit"]

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=70, contract="BTC_USDT")
    market = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("101"),
        bid=Decimal("100"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=9,
    )

    await worker.step_group_quote(
        run,
        market,
        decision_observer=observe,
        decision_completed_observer=completed,
    )

    assert order == ["observe", "execute", "complete"]
    assert len(observed) == 1
    assert observed[0].loaded is loaded
    assert observed[0].quote is market
    assert observed[0].decision.actions[0].purpose == "take_profit"
    assert observed[0].trigger_states == (trigger,)


@pytest.mark.asyncio
async def test_group_quote_shadow_observer_failure_does_not_stop_python_execution() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = False
    worker._group_local_trigger_states = {}
    worker._holder = "group-shadow-fail-open-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    async def no_op(_run_id):
        return None

    worker._resume_prepared_orders = no_op
    worker._process_completed_orders = no_op
    loaded = SimpleNamespace(state=SimpleNamespace(sides=()))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(
                CreateOrdinaryAction(Side.LONG, Decimal("1"), "initial", False, 0),
            ),
            projections=(),
        )
    )
    executed = []

    def broken_observer(_batch):
        raise RuntimeError("shadow audit unavailable")

    async def execute(_loaded, decision, *, holder_id):
        executed.extend(decision.actions)

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=71, contract="BTC_USDT")
    market = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=10,
    )

    await worker.step_group_quote(run, market, decision_observer=broken_observer)

    assert [item.purpose for item in executed] == ["initial"]


@pytest.mark.asyncio
async def test_group_quote_blocks_normal_close_on_quantity_locked_side() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = False
    worker._holder = "group-lock-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    async def no_op(_run_id):
        return None

    worker._resume_prepared_orders = no_op
    worker._process_completed_orders = no_op
    loaded = SimpleNamespace(state=SimpleNamespace(sides=()))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(
                CreateOrdinaryAction(
                    Side.LONG, Decimal("2"), "take_profit", True, 2
                ),
            ),
            projections=(),
        )
    )
    captured = []

    async def execute(_loaded, decision, *, holder_id):
        captured.extend(decision.actions)

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=9, contract="BTC_USDT")
    market = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )

    await worker.step_group_quote(
        run, market, blocked_cycle_sides=frozenset({"long"})
    )

    assert captured == []


@pytest.mark.asyncio
async def test_group_quote_blocks_normal_take_profit_for_cross_source_batch() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = False
    worker._group_local_trigger_states = {}
    worker._holder = "group-cross-source-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    async def no_op(_run_id):
        return None

    worker._resume_prepared_orders = no_op
    worker._process_completed_orders = no_op
    source_batch = SimpleNamespace(id=111)
    side_state = SimpleNamespace(
        side=Side.LONG,
        active_batches=lambda: (source_batch,),
    )
    loaded = SimpleNamespace(state=SimpleNamespace(sides=(side_state,)))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    trigger = LocalTriggerState(
        trigger_price=Decimal("100"),
        trigger_rule="gte",
        signal=MarketSignal(
            purpose="take_profit",
            side=Side.LONG,
            quantity=Decimal("1"),
            reduce_only=True,
            layer_no=2,
        ),
    )
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(), projections=(), local_triggers=(trigger,)
        )
    )
    worker._local_trigger = LocalTriggerEngine()
    captured = []

    async def execute(_loaded, decision, *, holder_id):
        captured.extend(decision.actions)
        assert holder_id == "group-cross-source-test"

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=10, contract="BTC_USDT")
    market = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("110"),
        bid=Decimal("109"),
        ask=Decimal("110"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )

    await worker.step_group_quote(
        run,
        market,
        blocked_source_batch_ids=frozenset({111}),
    )

    assert captured == []


def test_group_lane_resolves_connection_from_strategy_override(tmp_path) -> None:
    database, _repository, _namespace, (first_run_id, _cycles) = _runtime_fixture(
        tmp_path
    )
    with database.session() as session:
        first = session.get(StrategyRun, first_run_id)
        second_connection = ApiConnection(
            name="override-connection",
            environment="live",
            purpose="trading",
            account_identity="e" * 64,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="OVER••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        second = StrategyConfig(
            name="override-strategy",
            connection=second_connection,
            symbol="BTC_USDT",
            status="running",
        )
        session.add(second)
        session.commit()
        first_strategy_id = first.strategy_id
        second_strategy_id = second.id
        second_connection_id = second_connection.id
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._strategy_id = second_strategy_id
    worker._settings = SimpleNamespace(live_strategy_id=first_strategy_id)

    assert worker._connection_id() == second_connection_id


@pytest.mark.asyncio
async def test_group_reconnect_wait_for_recross_persists_across_quotes() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._runtime_mode = "group_websocket"
    worker._group_contract = object()
    worker._group_restore_next_quote = True
    worker._group_local_trigger_states = {}
    worker._holder = "group-recross-test"
    worker._assert_group_has_no_live_price_orders = lambda _run_id: None

    async def no_op(_run_id):
        return None

    worker._resume_prepared_orders = no_op
    worker._process_completed_orders = no_op
    side_state = SimpleNamespace(side=Side.LONG, active_batches=lambda: ())
    loaded = SimpleNamespace(state=SimpleNamespace(sides=(side_state,)))
    worker._projection = SimpleNamespace(load=lambda *_args, **_kwargs: loaded)
    trigger = LocalTriggerState(
        trigger_price=Decimal("100"),
        trigger_rule="gte",
        signal=MarketSignal(
            purpose="replenishment",
            side=Side.LONG,
            quantity=Decimal("1"),
            reduce_only=False,
            layer_no=1,
        ),
    )
    worker._engine = SimpleNamespace(
        decide=lambda _state: ExecutionDecision(
            actions=(), projections=(), local_triggers=(trigger,)
        )
    )
    worker._local_trigger = LocalTriggerEngine()
    captured = []

    async def execute(_loaded, decision, *, holder_id):
        captured.extend(decision.actions)
        assert holder_id == "group-recross-test"

    worker._actions = SimpleNamespace(execute=execute)
    run = StrategyRun(id=8, contract="BTC_USDT")

    def quote(sequence):
        return ExecutableQuote(
            contract="BTC_USDT",
            last=Decimal("110"),
            bid=Decimal("109"),
            ask=Decimal("110"),
            exchange_at=NOW,
            received_at=NOW,
            sequence=sequence,
        )

    await worker.step_group_quote(run, quote(1))
    await worker.step_group_quote(run, quote(2))

    assert captured == []
    assert next(iter(worker._group_local_trigger_states.values())).waiting_for_recross


def test_group_quote_candidate_advances_local_state_without_database() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._group_restore_next_quote = False
    worker._local_trigger = LocalTriggerEngine()
    key = ("long", "replenishment", 1, None, None)
    trigger = LocalTriggerState(
        trigger_price=Decimal("100"),
        trigger_rule="gte",
        signal=MarketSignal(
            purpose="replenishment",
            side=Side.LONG,
            quantity=Decimal("1"),
            reduce_only=False,
            layer_no=1,
        ),
    )
    worker._group_local_trigger_states = {key: trigger}

    below = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("99"),
        bid=Decimal("98"),
        ask=Decimal("99"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )
    crossed = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("101"),
        bid=Decimal("100"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=2,
    )

    assert worker.group_quote_requires_review(below) is False
    assert worker.group_quote_requires_review(crossed) is True
    assert worker._group_local_trigger_states[key].triggered is False


def test_group_quote_candidate_forces_reload_after_private_state_change() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._group_restore_next_quote = True
    worker._local_trigger = LocalTriggerEngine()
    worker._group_local_trigger_states = {}
    market = ExecutableQuote(
        contract="BTC_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=NOW,
        received_at=NOW,
        sequence=1,
    )

    assert worker.group_quote_requires_review(market) is True


def test_worker_snapshot_includes_cross_first_order_option():
    strategy = SimpleNamespace(
        symbol="SOXL_USDT",
        settle="usdt",
        leverage=Decimal("20"),
        base_margin_usdt=Decimal("1.5"),
        opening_double_enabled=False,
        cross_first_order_aggregate_enabled=True,
        cycle_mode="cycle",
        first_order_share=Decimal("0.10"),
        max_layers=0,
    )

    snapshot = LiveStrategyWorker._snapshot(strategy, [], [])

    assert snapshot["cross_first_order_aggregate_enabled"] is True


@pytest.mark.asyncio
async def test_live_worker_enters_reconciling_before_observing() -> None:
    class Leases:
        def acquire_lease(self, *_args):
            return True

        def release_lease(self, *_args):
            return True

    class Runtime:
        phase = "stopped"
        transitions = []

        def claim_holder(self, _holder):
            self.phase = "starting"

        def transition(self, _holder, phase, **_kwargs):
            allowed = {
                "starting": {"reconciling", "error"},
                "reconciling": {"observing", "error"},
                "observing": {"error"},
            }
            assert phase in allowed[self.phase]
            self.phase = phase
            self.transitions.append(phase)

        def release_holder(self, _holder):
            self.phase = "stopped"

        def heartbeat(self, _holder):
            return None

    class Notifications:
        def error(self, _code):
            return None

    worker = object.__new__(LiveStrategyWorker)
    worker._repository = Leases()
    worker._runtime = Runtime()
    worker._holder = "live-strategy-1"
    worker._settings = type(
        "Settings",
        (),
        {
            "execution_worker_lease_ttl_seconds": 10,
            "execution_worker_renew_interval_seconds": 1,
            "live_poll_interval_seconds": 1,
        },
    )()
    worker._notifications = Notifications()

    async def load_run():
        return type("Run", (), {"id": 1})()

    async def record_position_event(_run_id, reason, event_key):
        assert reason == "startup_reconcile"
        assert event_key.startswith("startup:run-1:")
        return None

    worker._load_or_bootstrap_run = load_run
    worker._record_position_event = record_position_event
    stop = asyncio.Event()
    worker._strategy_status = lambda: "running"
    worker._renew_leases = lambda _run: None

    async def one_step(_run):
        stop.set()

    worker._step = one_step

    await worker.run(stop)

    assert worker._runtime.transitions == ["reconciling", "observing"]


@pytest.mark.asyncio
async def test_live_worker_renews_global_lease_while_execution_step_is_blocked() -> None:
    renewed = asyncio.Event()

    class Leases:
        renew_calls = 0

        def acquire_lease(self, *_args):
            return True

        def renew_lease(self, *_args):
            self.renew_calls += 1
            renewed.set()
            return True

        def release_lease(self, *_args):
            return True

    class Runtime:
        def claim_holder(self, _holder):
            return None

        def transition(self, _holder, _phase, **_kwargs):
            return None

        def release_holder(self, _holder):
            return None

        def heartbeat(self, _holder):
            return None

    class Notifications:
        def error(self, *_args, **_kwargs):
            return None

    worker = object.__new__(LiveStrategyWorker)
    worker._repository = Leases()
    worker._runtime = Runtime()
    worker._holder = "live-strategy-1"
    worker._settings = type(
        "Settings",
        (),
        {
            "execution_worker_lease_ttl_seconds": 10,
            "execution_worker_renew_interval_seconds": 0.01,
            "live_poll_interval_seconds": 1,
        },
    )()
    worker._notifications = Notifications()

    async def load_run():
        return type("Run", (), {"id": 1})()

    worker._load_or_bootstrap_run = load_run
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(0)
    worker._strategy_status = lambda: "running"
    worker._renew_leases = lambda _run: None
    stop = asyncio.Event()

    async def blocked_step(_run):
        await asyncio.wait_for(renewed.wait(), timeout=0.2)
        stop.set()

    worker._step = blocked_step

    await worker.run(stop)

    assert worker._repository.renew_calls >= 1


@pytest.mark.asyncio
async def test_live_worker_defers_one_unconfirmed_gate_query_without_stopping() -> None:
    class Leases:
        def acquire_lease(self, *_args):
            return True

        def renew_lease(self, *_args):
            return True

        def release_lease(self, *_args):
            return True

    class Runtime:
        transitions = []

        def claim_holder(self, _holder):
            return None

        def transition(self, _holder, phase, **kwargs):
            self.transitions.append((phase, kwargs))

        def release_holder(self, _holder):
            return None

        def heartbeat(self, _holder):
            return None

    class Notifications:
        def error(self, *_args, **_kwargs):
            raise AssertionError("one transient query failure must not notify a stop")

    worker = object.__new__(LiveStrategyWorker)
    worker._repository = Leases()
    worker._runtime = Runtime()
    worker._holder = "live-strategy-1"
    worker._strategy_id = 1
    worker._settings = SimpleNamespace(
        execution_worker_lease_ttl_seconds=10,
        execution_worker_renew_interval_seconds=1,
        live_poll_interval_seconds=1,
    )
    worker._notifications = Notifications()
    worker._strategy_status = lambda: "running"
    worker._renew_leases = lambda _run: None
    worker._set_strategy_status = lambda status: (_ for _ in ()).throw(
        AssertionError(f"transient query changed strategy status to {status}")
    )
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(0)
    worker._record_position_event_before_error = (
        lambda *_args, **_kwargs: asyncio.sleep(0)
    )
    worker._load_or_bootstrap_run = lambda: asyncio.sleep(
        0, result=SimpleNamespace(id=1)
    )
    worker._wait_for_poll = lambda *_args: asyncio.sleep(0)
    stop = asyncio.Event()
    steps = 0

    async def step(_run):
        nonlocal steps
        steps += 1
        if steps == 1:
            raise live_execution_worker_module._GateQueryDeferred()
        stop.set()

    worker._step = step

    await worker.run(stop)

    assert steps == 2
    observing = [item for item in worker._runtime.transitions if item[0] == "observing"]
    assert observing[-2][1]["rest_failures"] == 1
    assert observing[-2][1]["error_code"] == "GATE_QUERY_UNCONFIRMED"
    assert observing[-1][1]["rest_failures"] == 0
    assert observing[-1][1]["error_code"] is None


@pytest.mark.asyncio
async def test_live_worker_stops_after_three_consecutive_unconfirmed_gate_queries() -> None:
    class Leases:
        def acquire_lease(self, *_args):
            return True

        def renew_lease(self, *_args):
            return True

        def release_lease(self, *_args):
            return True

    class Runtime:
        def claim_holder(self, _holder):
            return None

        def transition(self, _holder, _phase, **_kwargs):
            return None

        def release_holder(self, _holder):
            return None

        def heartbeat(self, _holder):
            return None

    notifications = []
    statuses = []
    worker = object.__new__(LiveStrategyWorker)
    worker._repository = Leases()
    worker._runtime = Runtime()
    worker._holder = "live-strategy-1"
    worker._strategy_id = 1
    worker._settings = SimpleNamespace(
        execution_worker_lease_ttl_seconds=10,
        execution_worker_renew_interval_seconds=1,
        live_poll_interval_seconds=1,
    )
    worker._notifications = SimpleNamespace(
        error=lambda code, **_kwargs: notifications.append(code)
    )
    worker._strategy_status = lambda: "running"
    worker._renew_leases = lambda _run: None
    worker._set_strategy_status = statuses.append
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(0)
    worker._record_position_event_before_error = (
        lambda *_args, **_kwargs: asyncio.sleep(0)
    )
    worker._load_or_bootstrap_run = lambda: asyncio.sleep(
        0, result=SimpleNamespace(id=1)
    )
    worker._wait_for_poll = lambda *_args: asyncio.sleep(0)

    async def step(_run):
        raise live_execution_worker_module._GateQueryDeferred()

    worker._step = step

    with pytest.raises(
        live_execution_worker_module.LiveExecutionError,
        match="price_reconcile_gate_query_unconfirmed",
    ):
        await worker.run(asyncio.Event())

    assert notifications == ["price_reconcile_gate_query_unconfirmed"]
    assert statuses == ["error"]


def test_maximum_planned_order_includes_tail_and_rolling_base_share() -> None:
    assert _maximum_planned_order_contracts(
        Decimal("7"), Decimal("1"), Decimal("0.50")
    ) == Decimal("11")


def test_opening_double_applies_to_the_initial_dual_pair_quantity() -> None:
    assert _opening_contract_quantity(Decimal("7"), False) == Decimal("7")
    assert _opening_contract_quantity(Decimal("7"), True) == Decimal("14")


def test_each_bootstrap_uses_a_fresh_bounded_account_action_namespace() -> None:
    assert _bootstrap_action_prefix(1, "0123456789abcdef01234567") == (
        "live:1:bootstrap:0123456789abcdef01234567"
    )
    with pytest.raises(ValueError, match="bootstrap action identity"):
        _bootstrap_action_prefix(1, "not-a-canonical-nonce")


def test_live_execution_failure_is_queued_for_pushplus(tmp_path) -> None:
    database, _repository, _namespace, (run_id, _cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
                transaction_enabled=False,
            )
        )
        session.commit()

    LiveExecutionNotificationSink(database).error(
        "position_ledger_mismatch",
        strategy_id=1,
        run_id=run_id,
    )

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert event is not None
        assert event.category == "transaction"
        assert event.environment == "testnet"
        assert event.event_code == "live_execution_position_ledger_mismatch"


def test_position_change_uses_compact_values_and_position_semantics(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    order_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=1,
        order_id=71,
        quantity=Decimal("8.000000000000000000"),
    )
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        order.average_fill_price = Decimal("136.110000000000000000")
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
            )
        )
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._notify_position_change(order_id)

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert event.title == "仓位变动 · SOXL_USDT · 空仓补仓"
        assert event.priority == "normal"
        assert "8 张" in event.body
        assert "136.11" in event.body
        assert "[已脱敏]" not in event.body
        assert f"运行编号 {run_id}" in event.body
        assert f"托管订单 {order_id}" in event.body


def test_fill_position_change_notice_uses_exact_fill_not_order_cumulative(tmp_path):
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    order_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=72,
        quantity=Decimal("5"),
    )
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        order.purpose = "base_refill"
        order.average_fill_price = Decimal("100.4")
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
            )
        )
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._notify_position_change(
        order_id,
        event_code="position_change_fill_7201",
        fill_quantity=Decimal("2"),
        fill_price=Decimal("101"),
    )

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert "2 张" in event.body
        assert "均价 101" in event.body
        assert "5 张" not in event.body


def test_feature_refill_and_each_cross_leg_create_deduplicated_position_notices(
    tmp_path,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
            )
        )
        refill = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="ordinary",
            client_tag="t-notice-base-refill",
            status="filled",
            requested_quantity=Decimal("22"),
            filled_quantity=Decimal("22"),
            terminal_fill_quantity=Decimal("22"),
            average_fill_price=Decimal("100.05"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(refill)
        group = CrossAggregateGroup(
            run_id=run_id,
            initiator_cycle_id=cycles["long"],
            opposite_cycle_id=cycles["short"],
            initiator_side="long",
            status="completed",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("24"),
            aggregate_quantity=Decimal("8"),
            net_quantity=Decimal("16"),
            initiator_reference_price=Decimal("300"),
            opposite_reference_price=Decimal("100"),
            virtual_price=Decimal("400"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        cross_orders = []
        for leg, side, quantity in (
            ("initiator", "long", Decimal("24")),
            ("opposite", "short", Decimal("8")),
        ):
            order = ManagedOrder(
                run_id=run_id,
                side_cycle_id=cycles[side],
                side=side,
                source_namespace=namespace,
                purpose="cross_take_profit",
                kind="ordinary",
                client_tag=f"t-notice-cross-{leg}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=Decimal("410"),
                reduce_only=True,
                layer_no=0,
                attempt_no=1,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg=leg,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            cross_orders.append(order)
        session.commit()
        order_ids = [refill.id, *(item.id for item in cross_orders)]

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    for order_id in order_ids:
        worker._notify_position_change(order_id)
        worker._notify_position_change(order_id)

    with database.session() as session:
        events = list(session.scalars(select(NotificationOutbox).order_by(NotificationOutbox.id)))
        assert len(events) == 3
        assert "首仓回补成交" in events[0].body
        assert all("跨方向首仓聚合止盈成交" in item.body for item in events[1:])
        assert [item.repeat_count for item in events] == [1, 1, 1]


def test_live_error_contains_strategy_run_context(tmp_path) -> None:
    database, _repository, _namespace, (run_id, _cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
                transaction_enabled=False,
            )
        )
        session.commit()

    LiveExecutionNotificationSink(database).error(
        "position_ledger_mismatch",
        strategy_id=1,
        run_id=run_id,
    )

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert event.title == "交易异常 · SOXL_USDT · 执行器已停写"
        assert event.priority == "critical"
        assert event.dedup_key == (
            f"1:run-{run_id}:live_execution_position_ledger_mismatch"
        )
        assert "runtime-strategy" in event.body
        assert "SOXL_USDT" in event.body
        assert f"运行编号：{run_id}" in event.body
        assert "错误码：position_ledger_mismatch" in event.body


def test_first_position_take_profit_notification_uses_standalone_label(
    tmp_path,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=72,
        layer_no=0,
    )
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••token",
            )
        )
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._notify_position_change(order_id)

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert event.title == "仓位变动 · SOXL_USDT · 多仓首仓止盈"
        assert "首仓止盈成交" in event.body


def test_position_ledger_check_tolerates_brief_gate_visibility_lag(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=81,
    )
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=82,
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    snapshots = [
        {Side.LONG: Decimal("0"), Side.SHORT: Decimal("0")},
        {Side.LONG: Decimal("7"), Side.SHORT: Decimal("7")},
    ]

    async def positions():
        return snapshots.pop(0)

    async def no_sleep(_seconds: float):
        return None

    worker._positions = positions
    worker._sleep = no_sleep
    import asyncio

    asyncio.run(worker._assert_position_ledger_match(run_id))
    assert snapshots == []


def test_position_ledger_check_reconciles_price_fill_that_lands_after_snapshot(
    tmp_path,
) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=91,
    )
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=92,
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._sleep = lambda _seconds: asyncio.sleep(0)
    worker._positions = lambda: asyncio.sleep(
        0,
        result={Side.LONG: Decimal("7"), Side.SHORT: Decimal("14")},
    )
    calls = []

    async def reconcile(run):
        calls.append(("reconcile", run.id))

    async def process(completed_run_id):
        calls.append(("process", completed_run_id))
        _filled_entry(
            database,
            namespace,
            run_id,
            cycles["short"],
            side="short",
            layer=1,
            order_id=93,
        )

    async def reject_mismatch(*_args, **_kwargs):
        raise AssertionError("a managed fill must be reconciled before mismatch audit")

    worker._reconcile_price_orders = reconcile
    worker._process_completed_orders = process
    worker._record_position_event = reject_mismatch
    run = type("Run", (), {"id": run_id})()

    asyncio.run(
        worker._assert_position_ledger_match(run_id, reconcile_run=run)
    )

    assert calls == [("reconcile", run_id), ("process", run_id)]


def test_price_parent_query_uncertainty_defers_remaining_execution_work(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-query-deferred-refill",
            gate_price_order_id="7000000000000091",
            status="open",
            requested_quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            reduce_only=False,
            trigger_price=Decimal("100"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="query-deferred-refill",
                payload_json="{}",
                status="submitted",
                gate_order_id="7000000000000091",
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    class Reconciler:
        async def reconcile_order(self, *_args):
            return CoordinationResult(
                "pause_required",
                "create_price_triggered",
                "gate_query_unconfirmed",
            )

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._reconciler = Reconciler()
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(0)
    run = SimpleNamespace(id=run_id)

    with pytest.raises(live_execution_worker_module._GateQueryDeferred):
        asyncio.run(worker._reconcile_price_orders(run))


def test_triggered_price_child_query_uncertainty_is_deferred(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        session.add(
            ManagedOrder(
                run_id=run_id,
                side_cycle_id=cycles["long"],
                side="long",
                source_namespace=namespace,
                purpose="base_refill",
                kind="price_triggered",
                client_tag="t-child-query-deferred",
                gate_order_id="8000000000000092",
                gate_price_order_id="7000000000000092",
                status="open",
                requested_quantity=Decimal("7"),
                filled_quantity=Decimal("0"),
                reduce_only=False,
                trigger_price=Decimal("100"),
                layer_no=0,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    class Client:
        async def get_price_triggered_child_order(self, *_args, **_kwargs):
            raise GateApiError(502, "NETWORK_ERROR", "Gate request failed")

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._client = Client()
    worker._repository = SimpleNamespace()
    worker._reconciler = SimpleNamespace()
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(0)
    run = SimpleNamespace(
        id=run_id,
        api_connection_id=1,
        contract="SOXL_USDT",
    )

    with pytest.raises(live_execution_worker_module._GateQueryDeferred):
        asyncio.run(worker._reconcile_price_orders(run))


def test_gate_query_defer_stops_remaining_step_before_processing_or_actions() -> None:
    worker = object.__new__(LiveStrategyWorker)
    calls = []

    async def resume(_run_id):
        calls.append("resume")

    async def reconcile(_run):
        calls.append("reconcile")
        raise live_execution_worker_module._GateQueryDeferred()

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("deferred query allowed remaining execution work")

    worker._resume_prepared_orders = resume
    worker._reconcile_price_orders = reconcile
    worker._process_completed_orders = forbidden
    worker._repository = SimpleNamespace(
        settle_cross_aggregate_runtime_status=lambda *_args: forbidden()
    )
    worker._assert_position_ledger_match = forbidden
    worker._client = SimpleNamespace(
        get_latest_trade=forbidden,
        get_contract=forbidden,
    )

    with pytest.raises(live_execution_worker_module._GateQueryDeferred):
        asyncio.run(worker._step(SimpleNamespace(id=1)))

    assert calls == ["resume", "reconcile"]


def test_exact_fill_query_uncertainty_is_deferred_without_weakening_validation() -> None:
    class Repository:
        def resolve_fill_order_bindings(self, *_args):
            return [SimpleNamespace(managed_order_id=91)]

    class Client:
        async def list_order_fills(self, *_args):
            raise GateApiError(502, "NETWORK_ERROR", "Gate request failed")

        def validate_fill_for_order(self, *_args):
            raise AssertionError("an unconfirmed fill query returned no fill to validate")

    worker = object.__new__(LiveStrategyWorker)
    worker._repository = Repository()
    worker._client = Client()

    with pytest.raises(live_execution_worker_module._GateQueryDeferred):
        asyncio.run(
            worker._ingest_exact_fills(
                1,
                "SOXL_USDT",
                "8000000000000093",
                Decimal("7"),
            )
        )


def test_triggered_price_child_uses_parent_bound_gate_auto_identity(tmp_path) -> None:
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["short"],
            side="short",
            source_namespace=namespace,
            purpose="replenishment",
            kind="price_triggered",
            client_tag="t-runtime-short-child",
            gate_order_id="8000000000000001",
            gate_price_order_id="7000000000000001",
            status="submitted",
            requested_quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            reduce_only=False,
            trigger_price=Decimal("134.78"),
            layer_no=1,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="short",
                kind="create_price_triggered",
                idempotency_key="runtime-short-child",
                payload_json="{}",
                status="confirmed",
                gate_order_id="7000000000000001",
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
        managed_order_id = order.id

    class Client:
        calls = []

        async def get_price_triggered_child_order(self, *args, **kwargs):
            self.calls.append((args, kwargs))
            return type(
                "Child",
                (),
                {
                    "gate_id": "8000000000000001",
                    "signed_size": -7,
                    "left": 0,
                    "lifecycle_state": "filled",
                },
            )()

    class Repository:
        calls = []

        def apply_price_child_snapshot(self, order_id, **kwargs):
            self.calls.append((order_id, kwargs))
            return type("Updated", (), {"requested_quantity": Decimal("7")})()

    client = Client()
    repository = Repository()
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._client = client
    worker._repository = repository
    worker._reconciler = type("Reconciler", (), {})()
    audit_events = []
    ingested = []

    async def audit(run_id_value, *, reason, event_key):
        audit_events.append((run_id_value, reason, event_key))

    async def ingest(connection_id, contract, gate_order_id, quantity):
        ingested.append((connection_id, contract, gate_order_id, quantity))

    worker._record_position_event = audit
    worker._ingest_exact_fills = ingest
    worker._process_completed_orders = lambda _run_id: asyncio.sleep(0)
    run = type(
        "Run",
        (),
        {"id": run_id, "api_connection_id": 1, "contract": "SOXL_USDT"},
    )()

    asyncio.run(worker._reconcile_price_orders(run))

    assert client.calls == [
        (
            ("usdt", "SOXL_USDT", "8000000000000001"),
            {
                "parent_order_id": "7000000000000001",
                "expected_signed_size": -7,
                "expected_reduce_only": False,
            },
        )
    ]
    assert repository.calls[0][0] == managed_order_id
    assert ingested == [(1, "SOXL_USDT", "8000000000000001", Decimal("7"))]
    assert audit_events[0][1] == "order_reconciled"


@pytest.mark.parametrize("initial_status", ("open", "canceled"))
def test_canceled_partial_base_refill_ingests_before_releasing_binding(
    tmp_path, initial_status
):
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-partial-base-refill",
            gate_order_id="8000000000000011",
            gate_price_order_id="7000000000000011",
            status=initial_status,
            requested_quantity=Decimal("7"),
            terminal_fill_quantity=(
                Decimal("5") if initial_status == "canceled" else None
            ),
            reduce_only=False,
            trigger_price=Decimal("100"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.commit()

    class Client:
        async def get_price_triggered_child_order(self, *args, **kwargs):
            return type(
                "Child",
                (),
                {
                    "gate_id": "8000000000000011",
                    "signed_size": 7,
                    "left": 2,
                    "lifecycle_state": "canceled",
                },
            )()

    calls = []

    class Repository:
        def apply_price_child_snapshot(self, order_id, **kwargs):
            calls.append(("snapshot", kwargs["terminal_fill_quantity"]))
            return type("Updated", (), {"requested_quantity": Decimal("7")})()

        def clear_terminal_base_refill_binding(self, order_id):
            calls.append(("clear", order_id))

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._client = Client()
    worker._repository = Repository()
    worker._reconciler = type("Reconciler", (), {})()
    worker._record_position_event = lambda *args, **kwargs: asyncio.sleep(
        0, result=True
    )

    async def ingest(*_args):
        calls.append(("ingest", Decimal("5")))

    async def process(_run_id):
        calls.append(("process", run_id))

    worker._ingest_exact_fills = ingest
    worker._process_completed_orders = process
    run = type(
        "Run",
        (),
        {"id": run_id, "api_connection_id": 1, "contract": "SOXL_USDT"},
    )()

    asyncio.run(worker._reconcile_price_orders(run))

    assert calls == [
        ("snapshot", Decimal("5")),
        ("ingest", Decimal("5")),
        ("process", run_id),
        ("clear", order.id),
    ]


def test_active_partial_price_child_is_ingested_immediately(tmp_path):
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-active-partial-base-refill",
            gate_order_id="8000000000000012",
            gate_price_order_id="7000000000000012",
            status="partially_filled",
            requested_quantity=Decimal("7"),
            filled_quantity=Decimal("5"),
            average_fill_price=Decimal("100.2"),
            reduce_only=False,
            trigger_price=Decimal("100"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.commit()

    class Client:
        async def get_price_triggered_child_order(self, *args, **kwargs):
            return type(
                "Child",
                (),
                {
                    "gate_id": "8000000000000012",
                    "signed_size": 7,
                    "left": 2,
                    "lifecycle_state": "partially_filled",
                },
            )()

    calls = []

    class Repository:
        def apply_price_child_snapshot(self, order_id, **kwargs):
            calls.append(("snapshot", kwargs["order_status"]))
            return type("Updated", (), {"requested_quantity": Decimal("7")})()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._client = Client()
    worker._repository = Repository()
    worker._reconciler = type("Reconciler", (), {})()
    worker._record_position_event = lambda *args, **kwargs: asyncio.sleep(
        0, result=True
    )

    async def ingest(*args):
        calls.append(("ingest", args[-1]))

    async def process(_run_id):
        calls.append(("process", _run_id))

    worker._ingest_exact_fills = ingest
    worker._process_completed_orders = process
    run = type(
        "Run",
        (),
        {"id": run_id, "api_connection_id": 1, "contract": "SOXL_USDT"},
    )()

    asyncio.run(worker._reconcile_price_orders(run))

    assert calls == [
        ("snapshot", "partially_filled"),
        ("ingest", Decimal("5")),
        ("process", run_id),
    ]


def test_projection_keeps_only_partial_child_remainder_in_active_slot(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    for side, order_id in (("long", 821), ("short", 822)):
        entry = _filled_entry(
            database,
            namespace,
            run_id,
            cycles[side],
            side=side,
            layer=0,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles[side], entry)
    with database.session() as session:
        partial = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-projected-partial-refill",
            gate_order_id="8000000000000021",
            gate_price_order_id="7000000000000021",
            status="partially_filled",
            requested_quantity=Decimal("5"),
            filled_quantity=Decimal("2"),
            average_fill_price=Decimal("100.1"),
            reduce_only=False,
            trigger_price=Decimal("100"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(partial)
        session.flush()
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        runtime.rolling_base_refill_order_id = partial.id
        session.commit()

    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    long = next(item for item in loaded.state.sides if item.side is Side.LONG)

    assert len(long.active_price_orders) == 1
    assert long.active_price_orders[0].quantity == Decimal("3")
    assert long.active_price_orders[0].is_triggered_child is True


def test_projection_marks_unknown_price_parent_as_unknown(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    for side, order_id in (("long", 823), ("short", 824)):
        entry = _filled_entry(
            database,
            namespace,
            run_id,
            cycles[side],
            side=side,
            layer=0,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles[side], entry)
    with database.session() as session:
        session.add(
            ManagedOrder(
                run_id=run_id,
                side_cycle_id=cycles["long"],
                side="long",
                source_namespace=namespace,
                purpose="take_profit",
                kind="price_triggered",
                client_tag="t-projected-unknown-tp",
                status="unknown",
                requested_quantity=Decimal("7"),
                filled_quantity=Decimal("0"),
                reduce_only=True,
                trigger_price=Decimal("101"),
                layer_no=0,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    long = next(item for item in loaded.state.sides if item.side is Side.LONG)

    assert long.active_price_orders[0].is_unknown is True


@pytest.mark.parametrize(
    ("payload", "expected_mode", "expected_quantity", "expected_valid"),
    (
        (
            {
                "allocation_mode": "tail_only",
                "base_allocation_quantity": "0",
            },
            "tail_only",
            Decimal("0"),
            True,
        ),
        (
            {"allocation_mode": "aggregate"},
            None,
            None,
            False,
        ),
    ),
)
def test_projection_exposes_target_take_profit_allocation_provenance(
    tmp_path,
    payload,
    expected_mode,
    expected_quantity,
    expected_valid,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    for side, order_id in (("long", 825), ("short", 826)):
        entry = _filled_entry(
            database,
            namespace,
            run_id,
            cycles[side],
            side=side,
            layer=0,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles[side], entry)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag="t-projected-tp-allocation",
            status="prepared",
            requested_quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            reduce_only=True,
            trigger_price=Decimal("101"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key=f"projected-tp-allocation-{order.id}",
                payload_json=json.dumps(payload, sort_keys=True, separators=(",", ":")),
                status="prepared",
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    long = next(item for item in loaded.state.sides if item.side is Side.LONG)
    order = long.active_price_orders[0]

    assert order.allocation_mode == expected_mode
    assert order.base_allocation_quantity == expected_quantity
    assert order.allocation_metadata_valid is expected_valid


def test_target_take_profit_reservation_allows_global_target_to_cascade_to_next_batch(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    for side, layer_count, quantity, first_order_id in (
        ("long", 10, Decimal("19"), 830),
        ("short", 2, Decimal("26"), 840),
    ):
        for layer in range(layer_count):
            entry = _filled_entry(
                database,
                namespace,
                run_id,
                cycles[side],
                side=side,
                layer=layer,
                order_id=first_order_id + layer,
                quantity=quantity,
            )
            repository.apply_entry_order_completion(cycles[side], entry)
    with database.session() as session:
        active_run = session.get(StrategyRun, run_id)
        snapshot = json.loads(active_run.config_snapshot_json)
        snapshot["cross_first_order_aggregate_enabled"] = True
        active_run.config_snapshot_json = json.dumps(
            snapshot, sort_keys=True, separators=(",", ":")
        )
        session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        ).cross_first_order_aggregate_status = "enabled"
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag="t-target-base-reservation",
            status="prepared",
            requested_quantity=Decimal("19"),
            filled_quantity=Decimal("0"),
            reduce_only=True,
            trigger_price=Decimal("101"),
            layer_no=9,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key=f"target-base-reservation-{order.id}",
                payload_json=(
                    '{"allocation_mode":"aggregate",'
                    '"base_allocation_quantity":"19"}'
                ),
                status="prepared",
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    decision = ExecutionEngine().decide(loaded.state)

    assert any(
        isinstance(action, CreateCrossAggregateGroupAction)
        for action in decision.actions
    )


@pytest.mark.parametrize(
    (
        "terminal_status",
        "terminal_fill",
        "remaining_before_fill",
        "expected_remaining",
    ),
    (
        ("canceled", Decimal("0"), Decimal("2"), Decimal("2")),
        ("canceled", Decimal("3"), Decimal("2"), Decimal("5")),
        ("filled", Decimal("5"), Decimal("1"), Decimal("6")),
    ),
)
def test_resume_and_fill_processing_release_terminal_base_refill_binding(
    tmp_path,
    terminal_status,
    terminal_fill,
    remaining_before_fill,
    expected_remaining,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    entry = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=823,
    )
    applied = repository.apply_entry_order_completion(cycles["long"], entry)
    with database.session() as session:
        batch = session.get(VirtualBatch, applied.runtime.rolling_base_batch_id)
        batch.remaining_quantity = Decimal("2")
        refill = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-refill-crash-1",
            gate_price_order_id="7000000000000023",
            status="open",
            requested_quantity=Decimal("5"),
            reduce_only=False,
            trigger_price=Decimal("100"),
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(refill)
        session.commit()
        refill_id = refill.id
    repository.bind_base_refill_order(
        cycles["long"],
        applied.runtime.rolling_base_reference_version,
        refill_id,
    )
    with database.session() as session:
        refill = session.get(ManagedOrder, refill_id)
        session.get(
            VirtualBatch, applied.runtime.rolling_base_batch_id
        ).remaining_quantity = remaining_before_fill
        refill.status = terminal_status
        refill.filled_quantity = terminal_fill
        refill.terminal_fill_quantity = terminal_fill
        refill.average_fill_price = (
            None if terminal_fill == 0 else Decimal("100.1")
        )
        if terminal_fill > 0:
            session.add(
                ExecutionFill(
                    managed_order_id=refill_id,
                    source_namespace=namespace,
                    gate_trade_id="9000000000000011",
                    quantity=terminal_fill,
                    price=Decimal("100.1"),
                    fee=Decimal("0"),
                    occurred_at=NOW,
                    created_at=NOW,
                )
            )
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._holder = "live-worker-test"
    worker._reconciler = type("Reconciler", (), {})()
    worker._record_position_event = lambda *args, **kwargs: asyncio.sleep(0)

    asyncio.run(worker._resume_prepared_orders(run_id))

    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        assert runtime.rolling_base_refill_order_id == (
            None if terminal_fill == 0 else refill_id
        )
    if terminal_fill > 0:
        worker._audit = type(
            "Audit",
            (),
            {"event_exists": lambda *_args, **_kwargs: True},
        )()
        worker._record_position_event = lambda *args, **kwargs: asyncio.sleep(
            0, result=False
        )
        worker._notify_position_change = lambda *args, **kwargs: None
        asyncio.run(worker._process_completed_orders(run_id))
        with database.session() as session:
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == cycles["long"]
                )
            )
            batch = session.get(VirtualBatch, runtime.rolling_base_batch_id)
            assert runtime.rolling_base_refill_order_id is None
            assert batch.remaining_quantity == expected_remaining


def test_resume_prepared_cross_peer_uses_current_group_version(tmp_path):
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        group = CrossAggregateGroup(
            run_id=run_id,
            initiator_cycle_id=cycles["long"],
            opposite_cycle_id=cycles["short"],
            initiator_side="long",
            status="prepared",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("24"),
            aggregate_quantity=Decimal("8"),
            net_quantity=Decimal("16"),
            initiator_reference_price=Decimal("300"),
            opposite_reference_price=Decimal("100"),
            virtual_price=Decimal("400"),
            version=7,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles["short"],
            side="short",
            source_namespace=namespace,
            purpose="cross_take_profit",
            kind="price_triggered",
            client_tag="t-cross-resume-peer",
            status="prepared",
            requested_quantity=Decimal("8"),
            reduce_only=True,
            trigger_price=Decimal("400"),
            layer_no=0,
            attempt_no=1,
            cross_aggregate_group_id=group.id,
            cross_aggregate_leg="opposite",
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="short",
                kind="create_price_triggered",
                idempotency_key="cross-resume-peer:1",
                payload_json=json.dumps(
                    {
                        "operation": "short_cross_take_profit_lte",
                        "expiration": 86400,
                        "max_trade_age_seconds": 300,
                    },
                    separators=(",", ":"),
                ),
                status="prepared",
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
        group_id = group.id

    class Repository:
        def cross_price_order_dispatch_ready(self, _order_id):
            return True

        def activate_cross_aggregate_group_if_dispatched(self, _group_id):
            assert _group_id == group_id

    class Reconciler:
        requests = []

        async def submit_price_create(self, request):
            self.requests.append(request)
            return CoordinationResult(
                "completed",
                "create_price_triggered",
                "order_open",
                intent_id=901,
                managed_order_id=order.id,
                gate_price_order_id="7000000000000091",
            )

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = Repository()
    worker._holder = "live-worker-test"
    worker._reconciler = Reconciler()
    worker._record_position_event = lambda *args, **kwargs: asyncio.sleep(0)

    asyncio.run(worker._resume_prepared_orders(run_id))

    assert len(worker._reconciler.requests) == 1
    assert worker._reconciler.requests[0].cross_aggregate_group_version == 7


def _runtime_fixture(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'live-runtime.db'}")
    database.migrate()
    box = SecretBox(Fernet.generate_key().decode())
    identity = gate_account_identity_hash(box, "123456")
    namespace = execution_source_namespace("testnet", identity, "usdt")
    with database.session() as session:
        connection = ApiConnection(
            name="live-runtime",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=box.encrypt("key"),
            api_secret_encrypted=box.encrypt("secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="runtime-strategy",
            connection=connection,
            symbol="SOXL_USDT",
            settle="usdt",
            direction="both",
            cycle_mode="cycle",
            leverage=Decimal("20"),
            base_margin_usdt=Decimal("0.5"),
            opening_double_enabled=False,
        )
        session.add(strategy)
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=namespace,
            settle="usdt",
            contract="SOXL_USDT",
            config_snapshot_json=(
                '{"base_margin_usdt":"0.5","cycle_mode":"cycle",'
                '"leverage":"20","opening_double_enabled":false,'
                '"replenishment_rules":[],"settle":"usdt",'
                '"symbol":"SOXL_USDT","take_profit_tiers":['
                '{"activation_profit_rate":"1.5","peak_drawdown_rate":"15","tier_no":1},'
                '{"activation_profit_rate":"2.2","peak_drawdown_rate":"10","tier_no":2},'
                '{"activation_profit_rate":"3.5","peak_drawdown_rate":"10","tier_no":3},'
                '{"activation_profit_rate":"4.0","peak_drawdown_rate":"10","tier_no":4}]}'
            ),
            status="starting",
            desired_state="running",
            started_at=NOW,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(run)
        session.flush()
        cycles = {}
        for side in ("long", "short"):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="opening",
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle.id
            session.add(
                ExecutionCycleRuntime(
                    side_cycle_id=cycle.id,
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
        session.add(
            ExecutionRunRuntime(
                run_id=run.id,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
        ids = run.id, cycles
    return database, ExecutionRepository(database, clock=lambda: NOW), namespace, ids


def test_group_lane_detects_flat_local_inventory_before_exit_settlement(tmp_path):
    database, _repository, _namespace, (run_id, _cycles) = _runtime_fixture(
        tmp_path
    )
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database

    assert worker.group_lane_is_locally_flat(run_id) is True


def _filled_entry(
    database, namespace, run_id, cycle_id, *, side, layer, order_id, quantity=Decimal("7")
):
    price = Decimal("100") + Decimal(layer)
    with database.session() as session:
        order = ManagedOrder(
            id=order_id,
            run_id=run_id,
            side_cycle_id=cycle_id,
            side=side,
            source_namespace=namespace,
            purpose="initial" if layer == 0 else "replenishment",
            kind="ordinary" if layer == 0 else "price_triggered",
            client_tag=f"t-runtime-{side[0]}-{layer}",
            gate_order_id=str(9000 + order_id),
            gate_price_order_id=None if layer == 0 else str(8000 + order_id),
            status="filled",
            requested_quantity=quantity,
            filled_quantity=quantity,
            average_fill_price=price,
            reduce_only=False,
            terminal_fill_quantity=quantity,
            layer_no=layer,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side=side,
                kind="create_ordinary" if layer == 0 else "create_price_triggered",
                idempotency_key=f"entry-{order_id}",
                payload_json="{}",
                status="confirmed",
                gate_order_id=(
                    order.gate_order_id if layer == 0 else order.gate_price_order_id
                ),
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.add(
            VirtualBatch(
                side_cycle_id=cycle_id,
                sequence_no=layer + 1,
                layer_no=layer,
                source_order_id=order.id,
                original_quantity=quantity,
                remaining_quantity=quantity,
                average_price=price,
                opened_at=NOW,
            )
        )
        session.commit()
        return order.id


def _filled_ordinary_take_profit(
    database,
    namespace,
    run_id,
    cycle_id,
    *,
    side,
    order_id,
    quantity=Decimal("7"),
    intent_gate_order_id=None,
    layer_no=1,
    average_fill_price=Decimal("102"),
    allocation_mode=None,
    base_allocation_quantity=None,
):
    gate_order_id = str(9000 + order_id)
    with database.session() as session:
        order = ManagedOrder(
            id=order_id,
            run_id=run_id,
            side_cycle_id=cycle_id,
            side=side,
            source_namespace=namespace,
            purpose="take_profit",
            kind="ordinary",
            client_tag=f"t-runtime-{side[0]}-manual-tp-{order_id}",
            gate_order_id=gate_order_id,
            status="filled",
            requested_quantity=quantity,
            filled_quantity=quantity,
            average_fill_price=average_fill_price,
            reduce_only=True,
            terminal_fill_quantity=quantity,
            layer_no=layer_no,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side=side,
                kind="create_ordinary",
                idempotency_key=f"manual-tp-{order_id}",
                payload_json=json.dumps(
                    {
                        "allocation_mode": allocation_mode,
                        "base_allocation_quantity": (
                            None
                            if base_allocation_quantity is None
                            else str(base_allocation_quantity)
                        ),
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                status="confirmed",
                gate_order_id=(
                    intent_gate_order_id
                    if intent_gate_order_id is not None
                    else gate_order_id
                ),
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
    return order_id


def test_tail_only_exit_persists_mode_and_never_deducts_rolling_base(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 491), (1, 492)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
            quantity=Decimal("8"),
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=493,
        quantity=Decimal("8"),
        layer_no=1,
        allocation_mode="tail_only",
        base_allocation_quantity=Decimal("0"),
    )

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("8"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in result.batches] == [
        Decimal("8"),
        Decimal("0"),
    ]
    assert result.runtime.rolling_base_reference_quantity == Decimal("8")
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit"
            )
        )
        assert json.loads(receipt.payload_json)["mode"] == "tail_only"


def test_activate_live_run_requires_exact_dual_cycles(tmp_path):
    database, repository, _namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    activated, activated_cycles = repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    assert activated.status == "running"
    assert activated.desired_state == "running"
    assert {item.side: item.status for item in activated_cycles} == {
        "long": "running",
        "short": "running",
    }


def test_entry_completion_advances_layer_once_and_resets_trackers(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    order_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=101,
    )
    first = repository.apply_entry_order_completion(cycles["long"], order_id)
    repeated = repository.apply_entry_order_completion(cycles["long"], order_id)
    assert first.cycle.status == "opening"
    assert first.cycle.last_fill_price == Decimal("100")
    assert first.cycle.next_layer == 1
    initial_batch = repository.batch_for_order(order_id)
    assert first.runtime.rolling_base_batch_id == initial_batch.id
    assert first.runtime.rolling_base_reference_quantity == Decimal("7")
    assert repeated.cycle.version == first.cycle.version

    with database.session() as session:
        cycle = session.get(SideCycle, cycles["long"])
        cycle.armed = True
        cycle.extremum_price = Decimal("95")
        cycle.peak_profit_rate = Decimal("2")
        cycle.active_tier = 1
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle.id
            )
        )
        runtime.replenishment_armed = True
        runtime.replenishment_target_price = Decimal("95.5")
        runtime.active_tier_snapshot = 1
        runtime.take_profit_peak_price = Decimal("102")
        runtime.take_profit_target_price = Decimal("101")
        session.commit()

    replenishment_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=1,
        order_id=102,
    )
    advanced = repository.apply_entry_order_completion(
        cycles["long"], replenishment_id
    )
    assert advanced.cycle.next_layer == 2
    assert advanced.cycle.last_fill_price == Decimal("101")
    assert advanced.cycle.armed is False
    assert advanced.cycle.extremum_price is None
    assert advanced.cycle.peak_profit_rate == Decimal("0")
    assert advanced.runtime.replenishment_armed is False
    assert advanced.runtime.take_profit_peak_price is None
    assert advanced.runtime.take_profit_target_price is None
    assert advanced.runtime.rolling_base_batch_id == initial_batch.id
    assert advanced.runtime.rolling_base_reference_quantity == Decimal("7")


def test_new_initial_fill_activates_waiting_cross_aggregate_mode(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        )
        runtime.cross_first_order_aggregate_status = "enabled_waiting_cycle"
        session.commit()
    order_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=810,
    )

    repository.apply_entry_order_completion(cycles["long"], order_id)

    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        )
        assert runtime.cross_first_order_aggregate_status == "enabled"


def test_projection_exposes_one_exact_active_cross_group(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    long_order = _filled_entry(
        database, namespace, run_id, cycles["long"],
        side="long", layer=0, order_id=811, quantity=Decimal("24")
    )
    short_order = _filled_entry(
        database, namespace, run_id, cycles["short"],
        side="short", layer=0, order_id=812, quantity=Decimal("8")
    )
    repository.apply_entry_order_completion(cycles["long"], long_order)
    repository.apply_entry_order_completion(cycles["short"], short_order)
    short_tail = _filled_entry(
        database, namespace, run_id, cycles["short"],
        side="short", layer=1, order_id=813, quantity=Decimal("8")
    )
    repository.apply_entry_order_completion(cycles["short"], short_tail)
    with database.session() as session:
        active_run = session.get(StrategyRun, run_id)
        snapshot = json.loads(active_run.config_snapshot_json)
        snapshot["cross_first_order_aggregate_enabled"] = True
        active_run.config_snapshot_json = json.dumps(
            snapshot, sort_keys=True, separators=(",", ":")
        )
        session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        ).cross_first_order_aggregate_status = "enabled"
        session.commit()
        current_run_version = session.get(StrategyRun, run_id).version
        cycle_versions = {
            item.id: item.version
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
        runtime_versions = {
            item.side_cycle_id: item.version
            for item in session.scalars(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id.in_(cycles.values())
                )
            )
        }
    group = repository.create_cross_aggregate_group(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=current_run_version,
        expected_cycle_versions=cycle_versions,
        expected_runtime_versions=runtime_versions,
        size_step=Decimal("1"),
    )

    projected = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    long_state = next(
        item for item in projected.state.sides if item.side is Side.LONG
    )

    assert long_state.cross_aggregate_group is not None
    assert long_state.cross_aggregate_group.id == group.id
    assert long_state.cross_aggregate_group.initiator_quantity == Decimal("24")
    assert long_state.cross_aggregate_group.aggregate_quantity == Decimal("2")
    assert (
        long_state.cross_aggregate_group.opposite_reference_quantity
        == Decimal("8")
    )
    assert long_state.cross_aggregate_group.has_nonzero_parent_fill is False
    assert sum(
        item.planned_quantity
        for item in long_state.cross_aggregate_group.opposite_allocations
    ) == Decimal("2")
    assert all(
        type(item.allocation_id) is int and item.allocation_id > 0
        for item in (
            *long_state.cross_aggregate_group.initiator_allocations,
            *long_state.cross_aggregate_group.opposite_allocations,
        )
    )

    with database.session() as session:
        group_row = session.get(CrossAggregateGroup, group.id)
        group_row.status = "draining"
        group_row.opposite_reference_quantity = None
        session.commit()
    draining = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )

    draining_decision = ExecutionEngine().decide(
        draining.state.with_market(Decimal("102"), NOW)
    )

    assert not any(
        isinstance(action, RequestCrossAggregateReplanAction)
        for action in draining_decision.actions
    )

    with database.session() as session:
        group_row = session.get(CrossAggregateGroup, group.id)
        group_row.status = "active"
        group_row.opposite_reference_quantity = Decimal("8")
        session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        ).cross_first_order_aggregate_status = "disabled"
        session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == short_tail)
        ).remaining_quantity = Decimal("0")
        session.commit()

    single_base_target = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    single_base_decision = ExecutionEngine().decide(
        single_base_target.state.with_market(Decimal("102"), NOW)
    )

    assert not any(
        isinstance(action, CreatePriceOrderAction)
        and action.side is Side.SHORT
        and action.purpose == "take_profit"
        for action in single_base_decision.actions
    )
    asyncio.run(
        ExecutionActionExecutor(database, repository, object()).execute(
            single_base_target,
            single_base_decision,
            holder_id="cross-single-base-test",
        )
    )

    with database.session() as session:
        session.get(CrossAggregateGroup, group.id).status = "planned"
        session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        ).cross_first_order_aggregate_status = "enabled"
        session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == short_tail)
        ).remaining_quantity = Decimal("8")
        session.commit()

    projected = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    decision = ExecutionEngine().decide(
        projected.state.with_market(Decimal("102"), NOW)
    )

    class FakeReconciler:
        requests = []

        async def submit_price_create(self, request):
            with database.session() as session:
                group_row = session.get(CrossAggregateGroup, group.id)
                prepared_orders = list(
                    session.scalars(
                        select(ManagedOrder)
                        .where(
                            ManagedOrder.cross_aggregate_group_id == group.id,
                            ManagedOrder.purpose == "cross_take_profit",
                        )
                        .order_by(ManagedOrder.id)
                    )
                )
                prepared_intents = list(
                    session.scalars(
                        select(ExecutionIntent)
                        .join(
                            ManagedOrder,
                            ExecutionIntent.managed_order_id == ManagedOrder.id,
                        )
                        .where(
                            ManagedOrder.cross_aggregate_group_id == group.id,
                            ExecutionIntent.kind == "create_price_triggered",
                        )
                        .order_by(ExecutionIntent.id)
                    )
                )
            assert group_row.status == "prepared"
            assert {item.cross_aggregate_leg for item in prepared_orders} == {
                "initiator",
                "opposite",
            }
            assert len(prepared_intents) == 2
            self.requests.append(request)
            sequence = len(self.requests)
            return CoordinationResult(
                "completed",
                "create_price_triggered",
                "order_open",
                intent_id=900 + sequence,
                managed_order_id=950 + sequence,
                gate_price_order_id=str(9900 + sequence),
            )

    fake = FakeReconciler()
    asyncio.run(
        ExecutionActionExecutor(database, repository, fake).execute(
            projected, decision, holder_id="cross-group-test"
        )
    )
    assert [item.operation for item in fake.requests] == [
        "long_cross_take_profit_lte",
        "short_cross_take_profit_lte",
    ]
    assert [item.cross_aggregate_leg for item in fake.requests] == [
        "initiator",
        "opposite",
    ]
    assert {item.cross_aggregate_group_id for item in fake.requests} == {
        group.id
    }

    with database.session() as session:
        current_group = session.get(CrossAggregateGroup, group.id)
        assert current_group is not None
        current_group_version = current_group.version
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=current_group_version,
    )
    assert requested.replan_requested is True

    with database.session() as session:
        parents = list(
            session.scalars(
                select(ManagedOrder)
                .where(ManagedOrder.cross_aggregate_group_id == group.id)
                .order_by(ManagedOrder.id)
            )
        )
        assert len(parents) == 2
        for index, parent in enumerate(parents):
            parent.status = "canceled"
            parent.filled_quantity = Decimal("0")
            parent.terminal_fill_quantity = Decimal("1" if index == 0 else "0")
            parent.average_fill_price = None
        session.commit()

    terminal_cap_projection = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    terminal_cap_group = next(
        side.cross_aggregate_group
        for side in terminal_cap_projection.state.sides
        if side.cross_aggregate_group is not None
    )

    assert terminal_cap_group is not None
    assert terminal_cap_group.has_nonzero_parent_fill is True

    terminal_cap_decision = ExecutionEngine().decide(
        terminal_cap_projection.state.with_market(Decimal("100"), NOW)
    )

    assert not any(
        isinstance(
            action,
            (
                RequestCrossAggregateReplanAction,
                ApplyCrossAggregateReplanAction,
                CancelPriceOrderAction,
            ),
        )
        for action in terminal_cap_decision.actions
    )
    asyncio.run(
        ExecutionActionExecutor(database, repository, object()).execute(
            terminal_cap_projection,
            ExecutionDecision(
                actions=(
                    ApplyCrossAggregateReplanAction(
                        group.id,
                        requested.version,
                    ),
                ),
                projections=(),
            ),
            holder_id="cross-replan-terminal-cap-test",
        )
    )

    with database.session() as session:
        persisted_group = session.get(CrossAggregateGroup, group.id)
        persisted_parents = list(
            session.scalars(
                select(ManagedOrder)
                .where(ManagedOrder.cross_aggregate_group_id == group.id)
                .order_by(ManagedOrder.id)
            )
        )
    assert persisted_group is not None
    assert persisted_group.replan_requested is True
    assert [
        (parent.status, parent.filled_quantity, parent.terminal_fill_quantity)
        for parent in persisted_parents
    ] == [
        ("canceled", Decimal("0"), Decimal("1")),
        ("canceled", Decimal("0"), Decimal("0")),
    ]

def test_cross_group_plan_and_replan_request_use_registered_audit_reason(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    long_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=811,
        quantity=Decimal("24"),
    )
    short_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=812,
        quantity=Decimal("8"),
    )
    repository.apply_entry_order_completion(cycles["long"], long_order)
    repository.apply_entry_order_completion(cycles["short"], short_order)
    short_tail_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=1,
        order_id=813,
        quantity=Decimal("8"),
    )
    repository.apply_entry_order_completion(cycles["short"], short_tail_order)

    def load_projection():
        return ExecutionProjectionLoader(database).load(
            run_id,
            latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
            contract=GateFuturesContract(
                "SOXL_USDT",
                "trading",
                False,
                quanto_multiplier=Decimal("0.01"),
                order_size_min=Decimal("1"),
                market_order_slip_ratio=Decimal("0.05"),
                order_price_round=Decimal("0.01"),
            ),
            now=NOW,
        )

    audit_events = []

    async def audit_event(event_run_id, reason, event_key):
        audit_events.append((event_run_id, reason, event_key))

    executor = ExecutionActionExecutor(
        database,
        repository,
        object(),
        audit_event=audit_event,
    )
    asyncio.run(
        executor.execute(
            load_projection(),
            ExecutionDecision(
                actions=(
                    CreateCrossAggregateGroupAction(Side.LONG, Side.SHORT, 2),
                ),
                projections=(),
            ),
            holder_id="cross-plan-audit-test",
        )
    )
    with database.session() as session:
        group = session.scalar(select(CrossAggregateGroup))
    asyncio.run(
        executor.execute(
            load_projection(),
            ExecutionDecision(
                actions=(
                    RequestCrossAggregateReplanAction(group.id, group.version),
                ),
                projections=(),
            ),
            holder_id="cross-replan-request-audit-test",
        )
    )

    assert audit_events == [
        (run_id, "order_reconciled", f"cross-group:{group.id}:planned"),
        (
            run_id,
            "order_reconciled",
            f"cross-group:{group.id}:replan:{group.version + 1}",
        ),
    ]


def test_apply_replan_audits_safe_cancellation_when_depths_tie(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: row.version for side, row in cycle_rows.items()
        },
    )
    long_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=814,
        quantity=Decimal("24"),
    )
    short_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=815,
        quantity=Decimal("8"),
    )
    repository.apply_entry_order_completion(cycles["long"], long_order)
    repository.apply_entry_order_completion(cycles["short"], short_order)
    short_tail_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=1,
        order_id=816,
        quantity=Decimal("8"),
    )
    repository.apply_entry_order_completion(cycles["short"], short_tail_order)
    with database.session() as session:
        current_run_version = session.get(StrategyRun, run_id).version
        cycle_versions = {
            item.id: item.version
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            )
        }
        runtime_versions = {
            item.side_cycle_id: item.version
            for item in session.scalars(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id.in_(cycles.values())
                )
            )
        }
    group = repository.create_cross_aggregate_group(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=current_run_version,
        expected_cycle_versions=cycle_versions,
        expected_runtime_versions=runtime_versions,
        size_step=Decimal("1"),
    )
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )
    with database.session() as session:
        session.scalar(
            select(VirtualBatch).where(
                VirtualBatch.source_order_id == short_tail_order
            )
        ).remaining_quantity = Decimal("0")
        session.commit()
    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    audit_events = []

    async def audit_event(event_run_id, reason, event_key):
        audit_events.append((event_run_id, reason, event_key))

    asyncio.run(
        ExecutionActionExecutor(
            database,
            repository,
            object(),
            audit_event=audit_event,
        ).execute(
            loaded,
            ExecutionDecision(
                actions=(
                    ApplyCrossAggregateReplanAction(
                        group.id,
                        requested.version,
                    ),
                ),
                projections=(),
            ),
            holder_id="cross-replan-cancel-test",
        )
    )

    assert audit_events == [
        (
            run_id,
            "order_reconciled",
            f"cross-group:{group.id}:replanned:{requested.version + 1}",
        )
    ]


def test_initial_completion_keeps_both_cycles_opening_until_atomic_activation(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    long_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=151,
    )
    short_order = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=152,
    )

    repository.apply_entry_order_completion(cycles["long"], long_order)
    repository.apply_entry_order_completion(cycles["short"], short_order)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
        assert long_cycle.status == short_cycle.status == "opening"

    activated, activated_cycles = repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    assert activated.status == "running"
    assert {item.status for item in activated_cycles} == {"running"}


def test_projection_restores_dual_ledger_and_original_base_quantity(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    long_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=201,
    )
    short_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=202,
    )
    repository.apply_entry_order_completion(cycles["long"], long_initial)
    repository.apply_entry_order_completion(cycles["short"], short_initial)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=1,
        order_id=203,
        quantity=Decimal("14"),
    )
    with database.session() as session:
        depleted = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == long_initial)
        )
        promoted = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == 203)
        )
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        depleted.remaining_quantity = Decimal("0")
        runtime.rolling_base_batch_id = promoted.id
        runtime.rolling_base_reference_quantity = Decimal("13")
        runtime.rolling_base_reference_average_price = promoted.average_price
        session.commit()

    projected = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade(
            "1",
            "SOXL_USDT",
            Decimal("101"),
            NOW - timedelta(minutes=10),
            observed_at=NOW,
        ),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    long_side = next(item for item in projected.state.sides if item.side.value == "long")
    assert long_side.base_contract_quantity == Decimal("7")
    assert long_side.rolling_base_batch_id == promoted.id
    assert long_side.rolling_base_reference_quantity == Decimal("13")
    assert long_side.rolling_base_reference_average_price == Decimal("101")
    assert long_side.rolling_base_reference_version == 1
    assert [item.remaining_quantity for item in long_side.batches] == [
        Decimal("0"),
        Decimal("14"),
    ]
    assert projected.cycle_ids == {
        "long": cycles["long"],
        "short": cycles["short"],
    }
    assert projected.state.market.occurred_at == NOW
    assert projected.state.cross_first_order_aggregate_enabled is False
    with database.session() as session:
        normalized = json.loads(
            session.get(StrategyRun, run_id).config_snapshot_json
        )
    assert normalized["cross_first_order_aggregate_enabled"] is False


def test_projection_rejects_active_batches_without_rolling_base_binding(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        cycle_rows = {
            item.side: item
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == run_id)
            ).all()
        }
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            side: cycle_rows[side].version for side in ("long", "short")
        },
    )
    for side, order_id in (("long", 211), ("short", 212)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles[side],
            side=side,
            layer=0,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles[side], entry_id)
    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        runtime.rolling_base_batch_id = None
        runtime.rolling_base_reference_quantity = None
        runtime.rolling_base_reference_average_price = None
        session.commit()

    with pytest.raises(RuntimeError, match="rolling base"):
        ExecutionProjectionLoader(database).load(
            run_id,
            latest=GateLatestTrade("1", "SOXL_USDT", Decimal("101"), NOW),
            contract=GateFuturesContract(
                "SOXL_USDT",
                "trading",
                False,
                quanto_multiplier=Decimal("0.01"),
                order_size_min=Decimal("1"),
                market_order_slip_ratio=Decimal("0.05"),
                order_price_round=Decimal("0.01"),
            ),
            now=NOW,
        )


def test_action_executor_submits_exact_trigger_and_persists_projection(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    long_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=301,
    )
    short_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=302,
    )
    repository.apply_entry_order_completion(cycles["long"], long_initial)
    repository.apply_entry_order_completion(cycles["short"], short_initial)
    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("98"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT", "trading", False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )

    class FakeReconciler:
        requests = []

        async def submit_price_create(self, request):
            self.requests.append(request)
            return CoordinationResult(
                "completed",
                "create_price_triggered",
                "order_open",
                intent_id=1,
                managed_order_id=401,
                gate_price_order_id="9001",
            )

        async def submit_cancel(self, request):
            raise AssertionError("no cancel expected")

    long_state = next(item for item in loaded.state.sides if item.side is Side.LONG)
    short_state = next(item for item in loaded.state.sides if item.side is Side.SHORT)
    decision = ExecutionDecision(
        actions=(
            CreatePriceOrderAction(
                Side.LONG,
                Decimal("7"),
                "replenishment",
                Decimal("98.49"),
                "gte",
                False,
                1,
            ),
        ),
        projections=(
            SideProjection(
                long_state,
                ReplenishmentTracker(True, Decimal("98"), Decimal("98.49")),
                TakeProfitTracker(1, Decimal("2"), Decimal("1.7")),
                desired_replenishment_trigger=Decimal("98.49"),
                desired_take_profit_trigger=Decimal("101.7"),
            ),
            SideProjection(
                short_state,
                ReplenishmentTracker(),
                TakeProfitTracker(),
            ),
        ),
    )
    fake = FakeReconciler()
    audit_events = []

    async def audit_event(run_id, reason, event_key):
        audit_events.append((run_id, reason, event_key))
    import asyncio

    asyncio.run(
        ExecutionActionExecutor(
            database, repository, fake, audit_event=audit_event
        ).execute(
            loaded, decision, holder_id="live-worker-test"
        )
    )
    request = fake.requests[0]
    assert request.trigger_price == Decimal("98.49")
    assert request.expiration == 86400
    assert request.attempt_no == 1
    assert audit_events == [
        (run_id, "order_reconciled", "intent:1:create_price_triggered:order_open")
    ]
    with database.session() as session:
        cycle = session.get(SideCycle, cycles["long"])
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle.id
            )
        )
        assert cycle.armed is True
        assert cycle.extremum_price == Decimal("98")
        assert runtime.replenishment_target_price == Decimal("98.49")
        assert runtime.take_profit_peak_price == Decimal("98")

    reloaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("97"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    reloaded_long = next(
        item for item in reloaded.state.sides if item.side is Side.LONG
    )
    assert reloaded_long.take_profit_peak_price == Decimal("98")


@pytest.mark.parametrize(
    (
        "action_side",
        "purpose",
        "trigger_price",
        "trigger_rule",
        "reduce_only",
        "layer_no",
        "expected_operation",
    ),
    (
        (
            Side.LONG,
            "take_profit",
            Decimal("101.50"),
            "lte",
            True,
            1,
            "long_close",
        ),
        (
            Side.SHORT,
            "replenishment",
            Decimal("102.50"),
            "lte",
            False,
            2,
            "short_open",
        ),
        (
            Side.LONG,
            "base_refill",
            Decimal("100"),
            "gte",
            False,
            0,
            "long_open",
        ),
    ),
)
def test_action_executor_falls_back_to_ordinary_order_when_trigger_crosses_before_send(
    tmp_path,
    action_side,
    purpose,
    trigger_price,
    trigger_rule,
    reduce_only,
    layer_no,
    expected_operation,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    long_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=361,
    )
    short_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=362,
    )
    repository.apply_entry_order_completion(cycles["long"], long_initial)
    repository.apply_entry_order_completion(cycles["short"], short_initial)
    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("102"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    if purpose == "base_refill":
        repository.bind_base_refill_order = lambda *_args, **_kwargs: (
            SimpleNamespace(version=loaded.runtime_versions[action_side.value])
        )
    decision = ExecutionDecision(
        actions=(
            CreatePriceOrderAction(
                action_side,
                Decimal("7"),
                purpose,
                trigger_price,
                trigger_rule,
                reduce_only,
                layer_no,
                reference_version=(
                    next(
                        side
                        for side in loaded.state.sides
                        if side.side is action_side
                    ).rolling_base_reference_version
                    if purpose == "base_refill"
                    else None
                ),
            ),
        ),
        projections=(),
    )

    class FakeReconciler:
        price_requests = []
        ordinary_requests = []
        fill_requests = []

        async def submit_price_create(self, request):
            self.price_requests.append(request)
            with database.session() as session:
                session.add(
                    ManagedOrder(
                        id=401,
                        run_id=request.run_id,
                        side_cycle_id=request.side_cycle_id,
                        side=action_side.value,
                        source_namespace=namespace,
                        purpose=request.purpose,
                        kind="price_triggered",
                        client_tag=request.client_tag,
                        status="canceled",
                        requested_quantity=request.requested_quantity,
                        filled_quantity=Decimal("0"),
                        terminal_fill_quantity=Decimal("0"),
                        trigger_price=request.trigger_price,
                        reduce_only=reduce_only,
                        layer_no=request.layer_no,
                        attempt_no=request.attempt_no,
                        created_at=NOW,
                        updated_at=NOW,
                    )
                )
                session.flush()
                session.add(
                    ExecutionIntent(
                        id=101,
                        run_id=request.run_id,
                        managed_order_id=401,
                        side=action_side.value,
                        kind="create_price_triggered",
                        idempotency_key=request.idempotency_key,
                        payload_json="{}",
                        status="failed",
                        error_code="price_trigger_crossed_before_send",
                        created_at=NOW,
                        updated_at=NOW,
                    )
                )
                session.commit()
            return CoordinationResult(
                "completed",
                "create_price_triggered",
                "price_trigger_crossed_before_send",
                intent_id=101,
                managed_order_id=401,
            )

        async def submit_ordinary_create(self, request):
            self.ordinary_requests.append(request)
            return CoordinationResult(
                "completed",
                "create_ordinary",
                "order_filled",
                intent_id=102,
                managed_order_id=402,
                gate_order_id="9902",
            )

        async def recover_fills(self, request):
            self.fill_requests.append(request)
            return CoordinationResult("completed", "recover_fills", "fills_recovered")

    fake = FakeReconciler()
    exact_recoveries = []

    async def recover_exact_completed_order(managed_order_id):
        exact_recoveries.append(managed_order_id)

    asyncio.run(
        ExecutionActionExecutor(
            database,
            repository,
            fake,
            completed_fill_recovery=recover_exact_completed_order,
        ).execute(
            loaded, decision, holder_id="live-worker-test"
        )
    )

    assert len(fake.price_requests) == 1
    assert len(fake.ordinary_requests) == 1
    request = fake.ordinary_requests[0]
    assert request.operation == expected_operation
    assert request.purpose == purpose
    assert request.requested_quantity == Decimal("7")
    assert request.reduce_only is reduce_only
    assert request.layer_no == layer_no
    assert request.attempt_no == 1
    side_code = "l" if action_side is Side.LONG else "s"
    assert request.client_tag == f"t-r{run_id}-{side_code}-x-{layer_no}-1"
    assert request.idempotency_key == f"run:{run_id}:crossed-price:401:ordinary"
    assert request.market_order_slip_ratio == Decimal("0.01")
    assert exact_recoveries == [402]
    assert fake.fill_requests == []


def test_action_executor_reopens_only_the_flat_cycle_side(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    short_initial = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=351,
    )
    repository.apply_entry_order_completion(cycles["short"], short_initial)
    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    decision = ExecutionEngine().decide(loaded.state)

    class FakeReconciler:
        ordinary_requests = []
        fill_requests = []

        async def submit_ordinary_create(self, request):
            self.ordinary_requests.append(request)
            return CoordinationResult(
                "completed",
                "create_ordinary",
                "order_filled",
                intent_id=91,
                managed_order_id=92,
                gate_order_id="9901",
            )

        async def recover_fills(self, request):
            self.fill_requests.append(request)
            return CoordinationResult("completed", "recover_fills", "fills_recovered")

    fake = FakeReconciler()
    exact_entry_recoveries = []

    async def recover_exact_entry(managed_order_id):
        exact_entry_recoveries.append(managed_order_id)

    asyncio.run(
        ExecutionActionExecutor(
            database,
            repository,
            fake,
            completed_fill_recovery=recover_exact_entry,
        ).execute(
            loaded, decision, holder_id="live-worker-test"
        )
    )

    assert len(fake.ordinary_requests) == 1
    request = fake.ordinary_requests[0]
    assert request.operation == "long_open"
    assert request.purpose == "initial"
    assert request.requested_quantity == Decimal("10")
    assert request.attempt_no == 1
    assert request.idempotency_key == f"run:{run_id}:long:cycle-entry:1"
    assert exact_entry_recoveries == [92]
    assert fake.fill_requests == []


def test_action_executor_submits_local_replenishment_as_ordinary_market_order(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        long_cycle = session.get(SideCycle, cycles["long"])
        short_cycle = session.get(SideCycle, cycles["short"])
    repository.activate_strategy_run(
        run_id,
        cycles["long"],
        cycles["short"],
        expected_run_version=run.version,
        expected_cycle_versions={
            "long": long_cycle.version,
            "short": short_cycle.version,
        },
    )
    loaded = ExecutionProjectionLoader(database).load(
        run_id,
        latest=GateLatestTrade("1", "SOXL_USDT", Decimal("100"), NOW),
        contract=GateFuturesContract(
            "SOXL_USDT",
            "trading",
            False,
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            market_order_slip_ratio=Decimal("0.05"),
            order_price_round=Decimal("0.01"),
        ),
        now=NOW,
    )
    baseline = ExecutionEngine().decide(loaded.state)
    decision = ExecutionDecision(
        (
            CreateOrdinaryAction(
                Side.LONG,
                Decimal("3"),
                "replenishment",
                False,
                1,
            ),
        ),
        baseline.projections,
    )

    class FakeReconciler:
        requests = []

        async def submit_ordinary_create(self, request):
            self.requests.append(request)
            return CoordinationResult(
                "completed",
                "create_ordinary",
                "order_filled",
                intent_id=101,
                managed_order_id=102,
                gate_order_id="9902",
            )

    fake = FakeReconciler()
    recoveries = []

    async def recover(managed_order_id):
        recoveries.append(managed_order_id)

    asyncio.run(
        ExecutionActionExecutor(
            database,
            repository,
            fake,
            completed_fill_recovery=recover,
        ).execute(loaded, decision, holder_id="local-trigger-test")
    )

    assert len(fake.requests) == 1
    request = fake.requests[0]
    assert request.operation == "long_open"
    assert request.purpose == "replenishment"
    assert request.reduce_only is False
    assert request.requested_quantity == Decimal("3")
    assert request.layer_no == 1
    assert request.idempotency_key == (
        f"run:{run_id}:long:local-market:replenishment:1:1"
    )
    assert recoveries == [102]


def test_completed_entry_recovers_exact_fill_before_batch_completion(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    gate_order_id = "350999296981452055"
    with database.session() as session:
        order = ManagedOrder(
            id=352,
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-runtime-l-reopen",
            gate_order_id=gate_order_id,
            status="filled",
            requested_quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            terminal_fill_quantity=Decimal("7"),
            reduce_only=False,
            layer_no=0,
            attempt_no=2,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_ordinary",
                idempotency_key="runtime-long-reopen-2",
                payload_json="{}",
                status="confirmed",
                gate_order_id=gate_order_id,
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._audit = type(
        "Audit",
        (),
        {"event_exists": lambda *_args, **_kwargs: False},
    )()
    recovered = []

    async def ingest(connection_id, contract, order_id, quantity):
        recovered.append((connection_id, contract, order_id, quantity))
        repository.record_fill(
            cycles["long"],
            352,
            "6359730",
            0,
            Decimal("7"),
            Decimal("139.08"),
            Decimal("0.0048678"),
            occurred_at=NOW,
        )

    async def audit(_run_id, *, reason, event_key):
        assert reason == "initial_fill"
        assert event_key == "order:352:ledger:initial"
        return False

    worker._ingest_exact_fills = ingest
    worker._record_position_event = audit

    asyncio.run(worker._process_completed_orders(run_id))

    assert recovered == [(1, "SOXL_USDT", gate_order_id, Decimal("7"))]
    with database.session() as session:
        order = session.get(ManagedOrder, 352)
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == 352)
        )
        cycle = session.get(SideCycle, cycles["long"])
        assert order.filled_quantity == Decimal("7")
        assert order.average_fill_price == Decimal("139.08")
        assert batch is not None
        assert batch.remaining_quantity == Decimal("7")
        assert batch.average_price == Decimal("139.08")
        assert cycle.last_fill_price == Decimal("139.08")
        assert cycle.next_layer == 1


def test_completed_take_profit_recovers_exact_fill_before_batch_exit(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_order_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=354,
        quantity=Decimal("29"),
    )
    repository.apply_entry_order_completion(cycles["short"], initial_order_id)
    gate_order_id = "350999297077402566"
    _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=355,
        quantity=Decimal("29"),
        layer_no=0,
        average_fill_price=Decimal("120.57"),
    )
    with database.session() as session:
        order = session.get(ManagedOrder, 355)
        order.gate_order_id = gate_order_id
        order.client_tag = "t-r12-s-x-3-7"
        order.filled_quantity = Decimal("0")
        order.average_fill_price = None
        intent = session.scalar(
            select(ExecutionIntent).where(ExecutionIntent.managed_order_id == 355)
        )
        intent.gate_order_id = gate_order_id
        session.commit()

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._audit = type(
        "Audit",
        (),
        {
            "event_exists": lambda _self, _run_id, *, reason, event_key: (
                reason == "initial_fill" and event_key == "order:354:ledger:initial"
            )
        },
    )()
    recovered = []
    canceled = []

    async def ingest(connection_id, contract, order_id, quantity):
        recovered.append((connection_id, contract, order_id, quantity))
        repository.record_fill(
            cycles["short"],
            355,
            "7235915",
            0,
            Decimal("29"),
            Decimal("120.57"),
            Decimal("0.01748265"),
            occurred_at=NOW,
        )

    worker._ingest_exact_fills = ingest

    async def cancel(*args, **kwargs):
        canceled.append((args, kwargs))

    async def audit(*_args, **_kwargs):
        return False

    worker._cancel_active_price_orders = cancel
    worker._record_position_event = audit
    worker._notify_position_change = lambda _order_id: None

    asyncio.run(worker._process_completed_orders(run_id))

    assert recovered == [(1, "SOXL_USDT", gate_order_id, Decimal("29"))]
    with database.session() as session:
        order = session.get(ManagedOrder, 355)
        assert order.filled_quantity == Decimal("29")
        assert order.average_fill_price == Decimal("120.57")
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == 354)
        )
        assert batch.remaining_quantity == Decimal("0")
    assert canceled == [
        ((run_id,), {"side": "short", "purpose": "replenishment"})
    ]


def test_already_audited_take_profit_does_not_cancel_current_replenishment(
    tmp_path,
):
    database, _repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=353,
        layer_no=1,
    )

    class Audit:
        calls = []

        def event_exists(self, run_id_value, *, reason, event_key):
            self.calls.append((run_id_value, reason, event_key))
            return True

    class Repository:
        allocations = []

        def allocate_executable_batch_exit(self, *args, **kwargs):
            self.allocations.append((args, kwargs))

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._audit = Audit()
    worker._repository = Repository()
    canceled = []

    async def cancel(*args, **kwargs):
        canceled.append((args, kwargs))

    async def record(*_args, **_kwargs):
        raise AssertionError("an already audited fill must not be recorded again")

    worker._cancel_active_price_orders = cancel
    worker._record_position_event = record
    worker._notify_position_change = lambda _order_id: None

    asyncio.run(worker._process_completed_orders(run_id))

    assert worker._audit.calls == [
        (run_id, "take_profit_fill", "order:353:ledger:take_profit")
    ]
    assert worker._repository.allocations == []
    assert canceled == []


def test_executable_aggregate_exit_rounds_half_up_without_fractional_carry(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database, namespace, run_id, cycles["long"],
        side="long", layer=0, order_id=501, quantity=Decimal("7"),
    )
    repository.apply_entry_order_completion(cycles["long"], initial_id)
    tail_id = _filled_entry(
        database, namespace, run_id, cycles["long"],
        side="long", layer=1, order_id=502, quantity=Decimal("14"),
    )
    repository.apply_entry_order_completion(cycles["long"], tail_id)
    with database.session() as session:
        order = ManagedOrder(
            id=503,
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag="t-runtime-tp-1",
            gate_order_id="9503",
            gate_price_order_id="8503",
            status="filled",
            requested_quantity=Decimal("18"),
            filled_quantity=Decimal("18"),
            average_fill_price=Decimal("102"),
            reduce_only=True,
            terminal_fill_quantity=Decimal("18"),
            trigger_price=Decimal("101"),
            layer_no=1,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="tp-exit-503",
                payload_json="{}",
                status="confirmed",
                gate_order_id="8503",
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    first = repository.allocate_executable_batch_exit(
        cycles["long"], 503, Decimal("18"), size_step=Decimal("1")
    )
    repeated = repository.allocate_executable_batch_exit(
        cycles["long"], 503, Decimal("18"), size_step=Decimal("1")
    )
    assert first.runtime.base_exit_entitlement_carry == Decimal("0")
    assert repeated.runtime.version == first.runtime.version
    assert first.cycle.last_fill_price == Decimal("100")
    assert first.cycle.next_layer == 1
    assert first.cycle.armed is False
    assert first.cycle.extremum_price is None
    assert [item.remaining_quantity for item in first.batches] == [
        Decimal("3"),
        Decimal("0"),
    ]
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit"
            )
        )
        payload = json.loads(receipt.payload_json)
        assert payload["version"] == 3
        assert payload["tail_layer"] == 1
        assert Decimal(payload["base_reference_quantity"]) == Decimal("7")
        assert Decimal(payload["raw_base_quantity"]) == Decimal("3.5")
        assert Decimal(payload["planned_base_quantity"]) == Decimal("4")
        assert Decimal(payload["tail_average_price"]) == Decimal("101")
        assert [
            (item["batch_id"], Decimal(item["quantity"]), Decimal(item["average_price"]))
            for item in payload["base_allocations"]
        ] == [(first.batches[0].id, Decimal("4"), Decimal("100"))]


def test_aggregate_exit_can_reduce_base_while_untriggered_refill_remains_bound(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=511,
        quantity=Decimal("8"),
    )
    initial = repository.apply_entry_order_completion(cycles["long"], initial_id)
    tail_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=1,
        order_id=512,
        quantity=Decimal("21"),
    )
    repository.apply_entry_order_completion(cycles["long"], tail_id)
    with database.session() as session:
        base = session.get(VirtualBatch, initial.runtime.rolling_base_batch_id)
        base.remaining_quantity = Decimal("6")
        refill = ManagedOrder(
            id=513,
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-live-safe-refill",
            gate_price_order_id="8513",
            status="open",
            requested_quantity=Decimal("2"),
            filled_quantity=Decimal("0"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(refill)
        session.commit()
    repository.bind_base_refill_order(
        cycles["long"],
        initial.runtime.rolling_base_reference_version,
        513,
    )
    take_profit_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=514,
        quantity=Decimal("25"),
        layer_no=1,
    )

    first = repository.allocate_executable_batch_exit(
        cycles["long"], take_profit_id, Decimal("25"), size_step=Decimal("1")
    )
    replayed = repository.allocate_executable_batch_exit(
        cycles["long"], take_profit_id, Decimal("25"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in first.batches] == [
        Decimal("2"),
        Decimal("0"),
    ]
    assert first.runtime.rolling_base_refill_order_id == 513
    assert replayed.runtime.version == first.runtime.version


@pytest.mark.parametrize(
    ("refill_status", "child_order_id", "terminal_fill"),
    (
        ("open", None, None),
        ("filled", "9517", Decimal("4")),
    ),
)
def test_aggregate_exit_cannot_deplete_base_while_refill_is_unresolved(
    tmp_path,
    refill_status,
    child_order_id,
    terminal_fill,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=515,
        quantity=Decimal("8"),
    )
    initial = repository.apply_entry_order_completion(cycles["long"], initial_id)
    tail_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=1,
        order_id=516,
        quantity=Decimal("21"),
    )
    repository.apply_entry_order_completion(cycles["long"], tail_id)
    with database.session() as session:
        base = session.get(VirtualBatch, initial.runtime.rolling_base_batch_id)
        base.remaining_quantity = Decimal("4")
        refill = ManagedOrder(
            id=517,
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-live-unsafe-refill",
            gate_price_order_id="8517",
            gate_order_id=child_order_id,
            status=refill_status,
            requested_quantity=Decimal("4"),
            filled_quantity=Decimal("0"),
            terminal_fill_quantity=terminal_fill,
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(refill)
        session.commit()
    repository.bind_base_refill_order(
        cycles["long"],
        initial.runtime.rolling_base_reference_version,
        517,
    )
    take_profit_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=518,
        quantity=Decimal("25"),
        layer_no=1,
    )

    with pytest.raises(AllocationConflict, match="unresolved base refill"):
        repository.allocate_executable_batch_exit(
            cycles["long"],
            take_profit_id,
            Decimal("25"),
            size_step=Decimal("1"),
        )


def test_completed_base_refill_recovers_exact_fill_before_ledger_apply(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=519,
        quantity=Decimal("7"),
    )
    initial = repository.apply_entry_order_completion(cycles["long"], initial_id)
    with database.session() as session:
        base = session.get(VirtualBatch, initial.runtime.rolling_base_batch_id)
        base.remaining_quantity = Decimal("1")
        refill = ManagedOrder(
            id=520,
            run_id=run_id,
            side_cycle_id=cycles["long"],
            side="long",
            source_namespace=namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag="t-live-terminal-refill-crash",
            gate_price_order_id="8520",
            gate_order_id="9520",
            status="filled",
            requested_quantity=Decimal("6"),
            filled_quantity=Decimal("0"),
            terminal_fill_quantity=Decimal("6"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(refill)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=refill.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="terminal-refill-crash-create",
                payload_json=json.dumps(
                    {
                        "managed_order_id": refill.id,
                        "order_kind": "price_triggered",
                    },
                    separators=(",", ":"),
                ),
                status="confirmed",
                gate_order_id="8520",
                gate_order_id_format_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
    repository.bind_base_refill_order(
        cycles["long"],
        initial.runtime.rolling_base_reference_version,
        520,
    )

    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    worker._audit = type(
        "Audit",
        (),
        {"event_exists": lambda *_args, **_kwargs: False},
    )()
    recovered = []

    async def recover(managed_order_id):
        recovered.append(managed_order_id)
        repository.record_fill(
            cycles["long"],
            managed_order_id,
            "9520001",
            0,
            Decimal("6"),
            Decimal("100.2"),
            Decimal("0.01"),
            occurred_at=NOW,
        )

    worker._recover_completed_order_fill = recover
    worker._record_position_event = lambda *_args, **_kwargs: asyncio.sleep(
        0, result=False
    )
    worker._notify_position_change = lambda *_args, **_kwargs: None

    asyncio.run(worker._process_completed_orders(run_id))

    assert recovered == [520]
    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        base = session.get(VirtualBatch, runtime.rolling_base_batch_id)
        assert base.remaining_quantity == Decimal("7")
        assert runtime.rolling_base_refill_order_id is None


def test_aggregate_exit_keeps_virtual_plan_but_only_deducts_available_old_base(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=521,
        quantity=Decimal("8"),
    )
    repository.apply_entry_order_completion(cycles["long"], initial_id)
    tail_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=1,
        order_id=522,
        quantity=Decimal("21"),
    )
    repository.apply_entry_order_completion(cycles["long"], tail_id)
    with database.session() as session:
        initial = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == initial_id)
        )
        initial.remaining_quantity = Decimal("2")
        session.commit()
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=523,
        quantity=Decimal("23"),
        layer_no=1,
    )

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("23"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in result.batches] == [
        Decimal("0"),
        Decimal("0"),
    ]
    assert result.runtime.rolling_base_batch_id is None
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit"
            )
        )
        payload = json.loads(receipt.payload_json)
    assert Decimal(payload["planned_base_quantity"]) == Decimal("4")
    assert Decimal(payload["virtual_quantity"]) == Decimal("25")
    assert Decimal(payload["actual_base_quantity"]) == Decimal("2")
    assert Decimal(payload["actual_quantity"]) == Decimal("23")


def test_aggregate_exit_promotes_post_deduction_next_oldest_as_fixed_base(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    entries = []
    for layer, order_id, quantity in (
        (0, 531, Decimal("8")),
        (1, 532, Decimal("8")),
        (2, 533, Decimal("21")),
    ):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
            quantity=quantity,
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
        entries.append(entry_id)
    with database.session() as session:
        initial = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == entries[0])
        )
        initial.remaining_quantity = Decimal("1")
        session.commit()
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=534,
        quantity=Decimal("23"),
        layer_no=2,
    )

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("23"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in result.batches] == [
        Decimal("0"),
        Decimal("7"),
        Decimal("0"),
    ]
    assert result.runtime.rolling_base_batch_id == result.batches[1].id
    assert result.runtime.rolling_base_reference_quantity == Decimal("7")
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit"
            )
        )
        payload = json.loads(receipt.payload_json)
    assert [
        (item["batch_id"], Decimal(item["quantity"]), Decimal(item["average_price"]))
        for item in payload["base_allocations"]
    ] == [
        (result.batches[0].id, Decimal("1"), Decimal("100")),
        (result.batches[1].id, Decimal("1"), Decimal("101")),
    ]
    assert Decimal(payload["virtual_average_price"]) == Decimal(
        "101.8260869565217391304347826"
    )

    promoted_take_profit_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=535,
        quantity=Decimal("7"),
        layer_no=0,
    )
    closed = repository.allocate_executable_batch_exit(
        cycles["long"],
        promoted_take_profit_id,
        Decimal("7"),
        size_step=Decimal("1"),
    )

    assert [item.remaining_quantity for item in closed.batches] == [
        Decimal("0"),
        Decimal("0"),
        Decimal("0"),
    ]
    assert closed.runtime.rolling_base_batch_id is None


def test_standalone_take_profit_exit_closes_the_sole_batch_once_in_cycle_mode(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=571,
    )
    repository.apply_entry_order_completion(cycles["long"], initial_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=572,
        layer_no=0,
    )

    first = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("7"), size_step=Decimal("1")
    )
    replayed = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("7"), size_step=Decimal("1")
    )

    assert first.batches[0].remaining_quantity == Decimal("0")
    assert first.runtime.base_exit_entitlement_carry == Decimal("0")
    assert first.runtime.rolling_base_batch_id is None
    assert first.runtime.rolling_base_reference_quantity is None
    assert first.cycle.status == "running"
    assert first.cycle.last_fill_price is None
    assert first.cycle.next_layer == 1
    assert first.cycle.active_tier is None
    assert first.cycle.peak_profit_rate == Decimal("0")
    assert replayed.runtime.version == first.runtime.version
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_executable_batch_exit"
            )
        )
        payload = json.loads(receipt.payload_json)
        assert payload["mode"] == "single_batch"
        assert payload["batch_id"] == first.batches[0].id
        assert Decimal(payload["quantity"]) == Decimal("7")
        assert Decimal(payload["average_price"]) == Decimal("100")
        assert "base_batch_id" not in payload
        assert "tail_batch_id" not in payload


def test_single_batch_exit_completes_a_noncycling_side(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        snapshot = json.loads(run.config_snapshot_json)
        snapshot["cycle_mode"] = "single"
        run.config_snapshot_json = json.dumps(snapshot, separators=(",", ":"))
        session.commit()
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=573,
    )
    repository.apply_entry_order_completion(cycles["short"], initial_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=574,
        layer_no=0,
    )

    result = repository.allocate_executable_batch_exit(
        cycles["short"], order_id, Decimal("7"), size_step=Decimal("1")
    )

    assert result.cycle.status == "complete"


def test_single_batch_take_profit_cannot_be_reinterpreted_after_replenishment(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 575), (1, 576)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
    stale_order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=577,
        layer_no=0,
    )

    with pytest.raises(
        AllocationConflict, match="aggregate exit cannot be authorized"
    ):
        repository.allocate_executable_batch_exit(
            cycles["long"], stale_order_id, Decimal("7"), size_step=Decimal("1")
        )
    with database.session() as session:
        remaining = list(
            session.scalars(
                select(VirtualBatch.remaining_quantity)
                .join(SideCycle, SideCycle.id == VirtualBatch.side_cycle_id)
                .where(SideCycle.id == cycles["long"])
                .order_by(VirtualBatch.sequence_no)
            ).all()
        )
        assert remaining == [Decimal("7"), Decimal("7")]


def test_aggregate_exit_hands_off_to_standalone_tracker_at_fill_price(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 578), (1, 579)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=580,
        quantity=Decimal("11"),
        layer_no=1,
        average_fill_price=Decimal("102"),
    )

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("11"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in result.batches] == [
        Decimal("3"),
        Decimal("0"),
    ]
    assert result.cycle.active_tier == 1
    assert result.cycle.peak_profit_rate == Decimal("2.00000000")
    assert result.runtime.active_tier_snapshot == 1
    assert result.runtime.take_profit_peak_price == Decimal("102")
    assert result.runtime.take_profit_target_price == Decimal("101.7")
    assert result.runtime.last_market_at == NOW


def test_executable_aggregate_exit_accepts_confirmed_ordinary_take_profit(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=601,
        quantity=Decimal("7"),
    )
    repository.apply_entry_order_completion(cycles["short"], initial_id)
    tail_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=1,
        order_id=602,
        quantity=Decimal("7"),
    )
    repository.apply_entry_order_completion(cycles["short"], tail_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=603,
        quantity=Decimal("11"),
    )

    first = repository.allocate_executable_batch_exit(
        cycles["short"], order_id, Decimal("11"), size_step=Decimal("1")
    )
    repeated = repository.allocate_executable_batch_exit(
        cycles["short"], order_id, Decimal("11"), size_step=Decimal("1")
    )

    assert first.runtime.base_exit_entitlement_carry == Decimal("0")
    assert repeated.runtime.version == first.runtime.version
    assert first.cycle.last_fill_price == Decimal("100")
    assert first.cycle.next_layer == 1
    assert [item.remaining_quantity for item in first.batches] == [
        Decimal("3"),
        Decimal("0"),
    ]


def test_canceled_partial_ordinary_ioc_applies_only_cumulative_fill_and_can_retry_remaining(
    tmp_path,
) -> None:
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 611), (1, 612)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["short"],
            side="short",
            layer=layer,
            order_id=order_id,
            quantity=Decimal("7"),
        )
        repository.apply_entry_order_completion(cycles["short"], entry_id)
    partial_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=613,
        quantity=Decimal("11"),
    )
    with database.session() as session:
        partial = session.get(ManagedOrder, partial_id)
        partial.status = "canceled"
        partial.filled_quantity = Decimal("3")
        partial.terminal_fill_quantity = Decimal("3")
        session.commit()

    first = repository.allocate_executable_batch_exit(
        cycles["short"], partial_id, Decimal("3"), size_step=Decimal("1")
    )
    replayed = repository.allocate_executable_batch_exit(
        cycles["short"], partial_id, Decimal("3"), size_step=Decimal("1")
    )
    assert [item.remaining_quantity for item in first.batches] == [
        Decimal("7"),
        Decimal("4"),
    ]
    assert replayed.runtime.version == first.runtime.version

    with database.session() as session:
        partial = session.get(ManagedOrder, partial_id)
        partial.filled_quantity = Decimal("5")
        partial.terminal_fill_quantity = Decimal("5")
        partial.average_fill_price = Decimal("103.4")
        session.commit()
    advanced = repository.allocate_executable_batch_exit(
        cycles["short"], partial_id, Decimal("5"), size_step=Decimal("1")
    )
    repeated_five = repository.allocate_executable_batch_exit(
        cycles["short"], partial_id, Decimal("5"), size_step=Decimal("1")
    )
    assert [item.remaining_quantity for item in advanced.batches] == [
        Decimal("7"),
        Decimal("2"),
    ]
    assert repeated_five.runtime.version == advanced.runtime.version

    retry_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=614,
        quantity=Decimal("6"),
    )
    completed = repository.allocate_executable_batch_exit(
        cycles["short"], retry_id, Decimal("6"), size_step=Decimal("1")
    )
    assert [item.remaining_quantity for item in completed.batches] == [
        Decimal("3"),
        Decimal("0"),
    ]


def test_executable_exit_hands_off_to_next_tail_from_exit_fill_price(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for layer, order_id in ((0, 621), (1, 622), (2, 623)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=624,
        layer_no=2,
        quantity=Decimal("9"),
    )
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        order.average_fill_price = Decimal("105")
        session.commit()

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("9"), size_step=Decimal("1")
    )

    assert result.cycle.last_fill_price == Decimal("101")
    assert result.cycle.next_layer == 2
    assert result.cycle.active_tier == 4
    assert result.cycle.peak_profit_rate > Decimal("4")
    assert result.runtime.active_tier_snapshot == 4
    assert result.runtime.take_profit_target_price is not None


def test_promoted_aggregate_handoff_rebases_remaining_layers_at_fill_price(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    entry_ids = []
    for layer, order_id in ((0, 631), (1, 632), (2, 633), (3, 634)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles["long"],
            side="long",
            layer=layer,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles["long"], entry_id)
        entry_ids.append(entry_id)
    with database.session() as session:
        initial = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == entry_ids[0])
        )
        promoted = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == entry_ids[1])
        )
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycles["long"]
            )
        )
        initial.remaining_quantity = Decimal("0")
        runtime.rolling_base_batch_id = promoted.id
        runtime.rolling_base_reference_quantity = Decimal("7")
        runtime.rolling_base_reference_average_price = promoted.average_price
        session.commit()
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        order_id=635,
        layer_no=2,
        quantity=Decimal("9"),
        average_fill_price=Decimal("105"),
    )

    result = repository.allocate_executable_batch_exit(
        cycles["long"], order_id, Decimal("9"), size_step=Decimal("1")
    )

    assert [item.remaining_quantity for item in result.batches] == [
        Decimal("0"),
        Decimal("5"),
        Decimal("7"),
        Decimal("0"),
    ]
    assert result.cycle.next_layer == 3
    assert result.cycle.active_tier == 2
    assert result.cycle.peak_profit_rate == Decimal("3.30948121")
    assert result.runtime.active_tier_snapshot == 2
    assert result.runtime.take_profit_target_price == Decimal(
        "104.663636357729090909"
    )


def test_external_flat_reconciliation_closes_only_the_local_ledger_with_evidence(
    tmp_path,
):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    for side, order_id in (("long", 701), ("short", 702)):
        entry_id = _filled_entry(
            database,
            namespace,
            run_id,
            cycles[side],
            side=side,
            layer=0,
            order_id=order_id,
        )
        repository.apply_entry_order_completion(cycles[side], entry_id)
    evidence = {
        "contract": "SOXL_USDT",
        "gate_long_size": "0",
        "gate_short_size": "0",
        "long_close_order_id": "350999296976185104",
        "short_close_order_id": "350999296976185956",
    }

    reconciled = repository.reconcile_externally_flat_run(
        run_id, evidence=evidence
    )
    repeated = repository.reconcile_externally_flat_run(
        run_id, evidence=evidence
    )

    assert reconciled.status == "stopped"
    assert reconciled.desired_state == "stopped"
    assert repeated.version == reconciled.version
    with database.session() as session:
        assert sum(
            session.scalars(select(VirtualBatch.remaining_quantity)).all(),
            Decimal("0"),
        ) == 0
        assert session.get(StrategyConfig, 1).status == "validated"
        audit = session.scalar(
            select(AuditLog).where(
                AuditLog.event_type == f"strategy.external_flat:{run_id}"
            )
        )
        assert audit is not None
        assert "350999296976185104" in audit.redacted_detail


def test_executable_aggregate_exit_rejects_ordinary_intent_order_id_mismatch(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    initial_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=611,
        quantity=Decimal("7"),
    )
    repository.apply_entry_order_completion(cycles["short"], initial_id)
    tail_id = _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=1,
        order_id=612,
        quantity=Decimal("7"),
    )
    repository.apply_entry_order_completion(cycles["short"], tail_id)
    order_id = _filled_ordinary_take_profit(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        order_id=613,
        intent_gate_order_id="999999",
    )

    with pytest.raises(AllocationConflict, match="evidence conflicts"):
        repository.allocate_executable_batch_exit(
            cycles["short"], order_id, Decimal("7"), size_step=Decimal("1")
        )
