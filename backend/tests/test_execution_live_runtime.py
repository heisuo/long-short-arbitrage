import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

from cryptography.fernet import Fernet
import pytest
from sqlalchemy import select

from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    ApiConnection,
    AuditLog,
    ExecutionCycleRuntime,
    ExecutionIntent,
    ExecutionRunRuntime,
    ManagedOrder,
    NotificationOutbox,
    NotificationSetting,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)
from app.services.connections import execution_source_namespace, gate_account_identity_hash
from app.services.execution_repository import AllocationConflict, ExecutionRepository
from app.services.execution_projection import ExecutionProjectionLoader
from app.services.execution_actions import ExecutionActionExecutor
from app.services.execution_engine import (
    CreatePriceOrderAction,
    ExecutionDecision,
    ExecutionEngine,
    SideProjection,
)
from app.domain.execution.types import ReplenishmentTracker, Side, TakeProfitTracker
from app.services.order_reconciler import CoordinationResult
from app.services.gate_trading_client import GateFuturesContract, GateLatestTrade
from app.services.live_execution_worker import (
    LiveExecutionNotificationSink,
    LiveStrategyWorker,
    _bootstrap_action_prefix,
    _opening_contract_quantity,
    _maximum_planned_order_contracts,
)


NOW = datetime(2026, 8, 11, 0, 0, tzinfo=timezone.utc)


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
                payload_json="{}",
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
    assert advanced.runtime.take_profit_target_price is None
    assert advanced.runtime.rolling_base_batch_id == initial_batch.id
    assert advanced.runtime.rolling_base_reference_quantity == Decimal("7")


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
    assert [item.remaining_quantity for item in long_side.batches] == [
        Decimal("0"),
        Decimal("14"),
    ]
    assert projected.cycle_ids == {
        "long": cycles["long"],
        "short": cycles["short"],
    }
    assert projected.state.market.occurred_at == NOW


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
                TakeProfitTracker(),
                desired_replenishment_trigger=Decimal("98.49"),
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

    with pytest.raises(AllocationConflict, match="current take-profit mode"):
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
