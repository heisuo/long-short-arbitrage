import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import MetaData, event, func, insert, select
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.domain.execution import (
    AggregateSlice,
    CycleStatus,
    ClientTag,
    DesiredState,
    IntentStatus,
    OrderPurpose,
    OrderStatus,
    ReplenishmentTracker,
    RunStatus,
    Side,
    VirtualBatchView,
)
from app.models import (
    AccountActionJournal,
    ApiConnection,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    ExecutionFill,
    ExecutionIntent,
    FillWatermark,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
    WorkerLease,
)


def _strategy(session):
    connection = ApiConnection(
        name="execution-test-connection",
        environment="testnet",
        api_key_masked="TEST••••KEY",
        api_key_encrypted="placeholder-encrypted-key",
        api_secret_encrypted="placeholder-encrypted-secret",
    )
    strategy = StrategyConfig(name="execution-test", connection=connection, symbol="BTC_USDT")
    session.add(strategy)
    session.flush()
    return connection, strategy


def _run(session):
    connection, strategy = _strategy(session)
    run = StrategyRun(
        strategy=strategy,
        connection=connection,
        environment="testnet",
        source_namespace="test",
        settle="usdt",
        contract="BTC_USDT",
        config_snapshot_json="{}",
    )
    session.add(run)
    session.flush()
    return run


def test_strategy_run_execution_identity_is_database_immutable(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'immutable-run-identity.db'}")
    database.migrate()
    with database.session() as session:
        run = _run(session)
        session.commit()
        run_id = run.id

    for assignment in (
        "strategy_id=999",
        "api_connection_id=999",
        "environment='live'",
        "source_namespace='test.raw-changed'",
        "settle='btc'",
        "contract='ETH_USDT'",
    ):
        with pytest.raises(
            IntegrityError, match="strategy run execution identity is immutable"
        ):
            with database.engine.begin() as connection:
                connection.exec_driver_sql(
                    f"UPDATE strategy_runs SET {assignment} WHERE id=?", (run_id,)
                )
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT strategy_id, api_connection_id, environment, source_namespace, "
            "settle, contract "
            "FROM strategy_runs WHERE id=?",
            (run_id,),
        ).one() == (1, 1, "testnet", "test", "usdt", "BTC_USDT")

    with database.session() as session:
        stored = session.get(StrategyRun, run_id)
        stored.source_namespace = "test.changed"
        with pytest.raises(
            IntegrityError, match="strategy run execution identity is immutable"
        ):
            session.commit()
        session.rollback()
        assert session.get(StrategyRun, run_id).source_namespace == "test"

    with database.session() as session:
        stored = session.get(StrategyRun, run_id)
        stored.status = "running"
        stored.version += 1
        session.commit()
        assert stored.status == "running"
        assert stored.version == 2


def test_execution_value_objects_are_immutable_and_export_stable_literals():
    assert Side.LONG.value == "long"
    assert RunStatus.RECONCILING.value == "reconciling"
    assert DesiredState.PAUSED.value == "paused"
    assert CycleStatus.COMPLETE.value == "complete"
    assert OrderPurpose.TAKE_PROFIT.value == "take_profit"
    assert OrderPurpose.BASE_REFILL.value == "base_refill"
    assert OrderPurpose.CROSS_TAKE_PROFIT.value == "cross_take_profit"
    assert OrderStatus.PARTIALLY_FILLED.value == "partially_filled"
    assert IntentStatus.CONFIRMED.value == "confirmed"
    assert ReplenishmentTracker().armed is False
    with pytest.raises(AttributeError):
        ReplenishmentTracker().armed = True
    assert VirtualBatchView(1, 2, Decimal("3"), Decimal("2"), Decimal("4")).sequence_no == 2
    assert AggregateSlice(1, 2, Decimal("1"), Decimal("2"), Decimal("3"), Decimal("4")).quantity == 3


def test_strategy_cross_aggregate_defaults_off(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'cross-default.db'}")
    database.migrate()
    with database.session() as session:
        _connection, strategy = _strategy(session)
        session.commit()
        assert strategy.cross_first_order_aggregate_enabled is False


def test_cross_aggregate_model_classes_expose_persisted_identity():
    group = CrossAggregateGroup(
        run_id=1,
        initiator_cycle_id=1,
        opposite_cycle_id=2,
        initiator_side="long",
        status="planned",
        opposite_layer_count=1,
        selection_share=Decimal("0.5"),
        initiator_quantity=Decimal("24"),
        aggregate_quantity=Decimal("8"),
        net_quantity=Decimal("16"),
        initiator_reference_price=Decimal("300"),
        opposite_reference_price=Decimal("100"),
        virtual_price=Decimal("400"),
    )
    allocation = CrossAggregateAllocation(
        group_id=1,
        leg="opposite",
        batch_id=2,
        planned_quantity=Decimal("8"),
    )

    assert group.status == "planned"
    assert group.aggregate_quantity == Decimal("8")
    assert allocation.applied_quantity is None


@pytest.mark.parametrize("value", ["t-a", "t-abcdefghijklmnopqrstuvwxyz12"])
def test_client_tag_accepts_gate_ascii_boundaries(value):
    assert ClientTag(value).value == value


@pytest.mark.parametrize("value", ["tag", "t-", "t-abcdefghijklmnopqrstuvwxyz123", "t-中", "t-a b", "t-a/b"])
def test_client_tag_rejects_invalid_gate_tags(value):
    with pytest.raises(ValueError):
        ClientTag(value)


def test_strategy_run_owns_independent_long_and_short_cycles(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution.db'}")
    database.migrate()

    with database.session() as session:
        run = _run(session)
        long_cycle = SideCycle(run=run, side=Side.LONG.value, cycle_no=1)
        short_cycle = SideCycle(run=run, side=Side.SHORT.value, cycle_no=1)
        session.add_all((long_cycle, short_cycle))
        session.commit()

        assert run.strategy.runs == [run]
        assert run.connection.strategy_runs == [run]
        assert {cycle.side for cycle in run.side_cycles} == {"long", "short"}


def test_execution_database_constraints_reject_invalid_rows_and_keep_negative_fill_fee(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'constraints.db'}")
    database.migrate()

    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(
            run=run,
            side_cycle=cycle,
            side="long",
            purpose="initial",
            client_tag="t-execution-order-1",
            requested_quantity=Decimal("2"),
        )
        session.add_all((cycle, order))
        session.flush()
        session.add(ExecutionFill(
            managed_order=order,
            gate_trade_id="1",
            quantity=Decimal("1"),
            price=Decimal("100"),
            fee=Decimal("-0.01"),
            occurred_at=datetime.now(timezone.utc),
        ))
        session.commit()

    invalid_rows = (
        SideCycle(run_id=1, side="invalid", cycle_no=2),
        SideCycle(run_id=1, side="long", cycle_no=2, status="invalid"),
        SideCycle(run_id=1, side="long", cycle_no=0),
        ManagedOrder(run_id=1, side_cycle_id=1, side="long", purpose="initial", client_tag="t-bad-q", requested_quantity=Decimal("-1")),
        ManagedOrder(run_id=1, side_cycle_id=1, side="long", purpose="initial", client_tag="t-bad-fill", requested_quantity=Decimal("1"), filled_quantity=Decimal("2")),
        ManagedOrder(run_id=1, side_cycle_id=1, side="long", purpose="initial", client_tag="t-bad-layer", requested_quantity=Decimal("1"), layer_no=31),
        StrategyRun(
            strategy_id=1,
            api_connection_id=1,
            environment="testnet",
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json="{}",
            version=0,
        ),
    )
    for invalid in invalid_rows:
        with database.session() as session:
            session.add(invalid)
            with pytest.raises(IntegrityError):
                session.commit()

    with database.engine.begin() as connection:
        for column, value in (
            ("settle", None),
            ("settle", "btc"),
            ("contract", None),
            ("contract", "bad contract"),
            ("contract", "BTC__USDT"),
            ("contract", "B_USDT"),
            ("contract", "BTC_U"),
        ):
            with pytest.raises(IntegrityError):
                connection.exec_driver_sql(
                    f"UPDATE strategy_runs SET {column}=? WHERE id=1", (value,)
                )


def test_fill_watermark_allows_empty_cursor_but_rejects_noncanonical_ids(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'nullable-fill-watermark.db'}")
    database.migrate()
    with database.session() as session:
        watermark = FillWatermark(
            source_namespace="gate.testnet.empty.usdt",
            settle="usdt",
            last_gate_time=datetime(2026, 8, 8, tzinfo=timezone.utc),
            last_gate_trade_id=None,
            overlap_window_version=1,
        )
        session.add(watermark)
        session.commit()
        watermark_id = watermark.id

    with pytest.raises(IntegrityError):
        with database.engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE fill_watermarks SET last_gate_trade_id='01' WHERE id=?",
                (watermark_id,),
            )

    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT last_gate_trade_id FROM fill_watermarks WHERE id=?",
            (watermark_id,),
        ).one() == (None,)


def test_execution_direct_sql_rejects_noncanonical_utc_and_out_of_range_trade_ids(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-direct-sql.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        for name, timestamp in (
            ("bad-zone", "2026-08-07T00:00:00+08:00"),
            ("bad-month", "2026-99-99 00:00:00"),
            ("bad-day", "2025-02-29 00:00:00"),
            ("bad-hour", "2026-08-07 25:00:00"),
            ("bad-minute", "2026-08-07 00:61:00"),
            ("bad-second", "2026-08-07 00:00:61"),
        ):
            with pytest.raises(IntegrityError):
                    connection.exec_driver_sql(
                        "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES (?, 'holder', ?, ?)",
                        (name, timestamp, "2026-08-08 00:00:00"),
                )
    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="initial", client_tag="t-int64", requested_quantity=Decimal("1"))
        session.add_all((cycle, order))
        session.flush()
        with pytest.raises(IntegrityError):
            session.connection().exec_driver_sql(
                "INSERT INTO execution_fills "
                "(managed_order_id, source_namespace, gate_trade_id, quantity, price, fee, occurred_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    order.id,
                    "test",
                    "7",
                    "1000000000000000001.000000000000000000",
                    "1000000000000000001.000000000000000000",
                    "0999999999999999999.999999999999999999",
                    "2026-08-07 00:00:00.000000",
                ),
            )
        session.connection().exec_driver_sql(
            "INSERT INTO execution_fills "
            "(managed_order_id, source_namespace, gate_trade_id, quantity, price, fee, occurred_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                order.id,
                "test",
                "8",
                "1000000000000000001.000000000000000000",
                "1000000000000000001.000000000000000000",
                "0000000000000000000.000000000000000000",
                "2026-08-07 00:00:00.000000",
            ),
        )
        assert session.scalar(select(ExecutionFill.fee).where(ExecutionFill.gate_trade_id == "8")) == Decimal("-999999999999999999.999999999999999999")
        session.connection().exec_driver_sql(
            "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
            "('leap-day', 'holder', '2024-02-29 00:00:00.000000', '2024-02-29 00:00:01.000000')"
        )
        with pytest.raises(IntegrityError):
            session.connection().exec_driver_sql(
                "INSERT INTO execution_fills "
                "(managed_order_id, source_namespace, gate_trade_id, quantity, price, fee, occurred_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    order.id,
                    "test",
                    "9",
                    "1000000000000000001.000000000000000000",
                    "1000000000000000001.000000000000000000",
                    "1000000000000000000.000000000000000000",
                    "2026-99-99 00:00:00",
                ),
            )
        session.add(
            ExecutionFill(
                managed_order=order,
                gate_trade_id="9223372036854775808",
                quantity=Decimal("1"),
                price=Decimal("1"),
                occurred_at=datetime.now(timezone.utc),
            )
        )
        with pytest.raises(IntegrityError):
            session.commit()


def test_execution_utc_text_accepts_orm_year_bounds_and_rejects_year_zero(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'utc-year-bounds.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
            "('year-one', 'holder', '0001-01-01 00:00:00.000000', '0001-01-01 00:00:01.000000')"
        )
        connection.exec_driver_sql(
            "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
            "('year-nine', 'holder', '9999-12-31 23:59:58.000000', '9999-12-31 23:59:59.000000')"
        )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
                "('year-zero', 'holder', '0000-01-01 00:00:00', '0000-01-01 00:00:01')"
            )
    with database.session() as session:
        assert session.get(WorkerLease, "year-one").heartbeat_at.year == 1
        assert session.get(WorkerLease, "year-nine").expires_at.year == 9999


def test_execution_utc_text_requires_fixed_microsecond_width_and_server_defaults(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'utc-width.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
                "('short', 'holder', '2026-08-07 00:00:00', '2026-08-07 00:00:01')"
            )
        connection.exec_driver_sql(
            "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
            "('micro', 'holder', '2026-08-07 00:00:00.000000', '2026-08-07 00:00:00.000001')"
        )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
                "('same-instant', 'holder', '2026-08-07 00:00:00.000000', '2026-08-07 00:00:00.000000')"
            )
        connection.exec_driver_sql(
            "INSERT INTO worker_leases (name, holder_id, heartbeat_at, expires_at) VALUES "
            "('micro-first', 'holder', '2026-08-07 00:00:00.000001', '2026-08-07 00:00:01.000001'), "
            "('micro-last', 'holder', '2026-08-07 00:00:00.999999', '2026-08-07 00:00:01.999999')"
        )
        assert connection.exec_driver_sql(
            "SELECT name FROM worker_leases WHERE name LIKE 'micro-%' ORDER BY heartbeat_at"
        ).scalars().all() == ["micro-first", "micro-last"]

    heartbeat_at = datetime(2026, 8, 7, 0, 0, 0, 123456, tzinfo=timezone.utc)
    with database.session() as session:
        session.add(
            WorkerLease(
                name="orm-equality",
                holder_id="holder",
                heartbeat_at=heartbeat_at,
                expires_at=heartbeat_at + timedelta(microseconds=1),
            )
        )
        session.commit()
        assert session.scalar(
            select(WorkerLease.name).where(WorkerLease.heartbeat_at == heartbeat_at)
        ) == "orm-equality"


def test_execution_namespace_is_explicit_and_run_delete_uses_database_cascades(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-delete.db'}")
    database.migrate()
    with database.session() as session:
        connection, strategy = _strategy(session)
        with pytest.raises(IntegrityError):
            session.execute(
                insert(StrategyRun.__table__).values(
                    strategy_id=strategy.id,
                    api_connection_id=connection.id,
                    environment="testnet",
                    config_snapshot_json="{}",
                )
            )
        session.rollback()
    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="initial", client_tag="t-delete-tree", requested_quantity=Decimal("1"))
        batch = VirtualBatch(side_cycle=cycle, sequence_no=1, layer_no=0, source_order=order, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("1"))
        fill = ExecutionFill(managed_order=order, gate_trade_id="5", quantity=Decimal("1"), price=Decimal("1"), occurred_at=datetime.now(timezone.utc))
        session.add_all((cycle, order, batch, fill))
        session.commit()
        run_id = run.id
    statements: list[str] = []

    def capture_statement(_connection, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)

    event.listen(database.engine, "before_cursor_execute", capture_statement)
    try:
        with database.session() as session:
            session.delete(session.get(StrategyRun, run_id))
            session.commit()
    finally:
        event.remove(database.engine, "before_cursor_execute", capture_statement)
    assert not any(statement.lstrip().upper().startswith("UPDATE") for statement in statements)
    assert sum(statement.lstrip().upper().startswith("DELETE") for statement in statements) == 1
    with database.session() as session:
        for model in (StrategyRun, SideCycle, ManagedOrder, VirtualBatch, ExecutionFill):
            assert session.scalar(select(func.count()).select_from(model)) == 0
    with database.session() as session:
        strategy = session.scalar(select(StrategyConfig))
        assert strategy is not None
        run = StrategyRun(
            strategy=strategy,
            connection=strategy.connection,
            environment="testnet",
            source_namespace="test-raw",
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json="{}",
        )
        session.add(run)
        session.flush()
        cycle = SideCycle(run=run, side="short", cycle_no=1)
        order = ManagedOrder(run=run, side_cycle=cycle, side="short", purpose="initial", client_tag="t-delete-raw", requested_quantity=Decimal("1"))
        session.add_all((cycle, order, VirtualBatch(side_cycle=cycle, sequence_no=1, layer_no=0, source_order=order, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("1")), ExecutionFill(managed_order=order, gate_trade_id="6", quantity=Decimal("1"), price=Decimal("1"), occurred_at=datetime.now(timezone.utc))))
        session.commit()
        run_id = run.id
    with database.engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM strategy_runs WHERE id = ?", (run_id,))
        for table_name in ("strategy_runs", "side_cycles", "managed_orders", "virtual_batches", "execution_fills"):
            assert connection.exec_driver_sql(f"SELECT count(*) FROM {table_name}").scalar_one() == 0


def test_virtual_batch_preserves_source_order_but_allows_deferred_run_tree_delete(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'source-order-protection.db'}")
    database.migrate()
    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="initial", client_tag="t-source-order-protected", requested_quantity=Decimal("1"))
        batch = VirtualBatch(side_cycle=cycle, sequence_no=1, layer_no=0, source_order=order, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("1"))
        session.add_all((cycle, order, batch))
        session.commit()
        order_id, batch_id, run_id = order.id, batch.id, run.id
    with pytest.raises(IntegrityError):
        with database.engine.begin() as connection:
            connection.exec_driver_sql("DELETE FROM managed_orders WHERE id = ?", (order_id,))
    with database.session() as session:
        assert session.get(ManagedOrder, order_id) is not None
        assert session.get(VirtualBatch, batch_id) is not None
        session.delete(session.get(ManagedOrder, order_id))
        with pytest.raises(IntegrityError):
            session.commit()
        session.rollback()
    with database.engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM strategy_runs WHERE id = ?", (run_id,))
        assert connection.exec_driver_sql("SELECT count(*) FROM virtual_batches").scalar_one() == 0


def test_execution_uniques_and_worker_lease_primary_key_are_enforced(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'uniques.db'}")
    database.migrate()

    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="initial", client_tag="t-duplicate-tag", requested_quantity=Decimal("1"))
        batch = VirtualBatch(side_cycle=cycle, sequence_no=1, layer_no=0, source_order=order, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("100"))
        fill = ExecutionFill(managed_order=order, gate_trade_id="2", quantity=Decimal("1"), price=Decimal("100"), occurred_at=datetime.now(timezone.utc))
        now = datetime.now(timezone.utc)
        session.add_all((cycle, order, batch, fill, WorkerLease(name="worker", holder_id="one", heartbeat_at=now, expires_at=now + timedelta(seconds=1))))
        session.commit()

    duplicates = (
        SideCycle(run_id=1, side="long", cycle_no=1),
        ManagedOrder(run_id=1, side_cycle_id=1, side="long", purpose="initial", client_tag="t-duplicate-tag", requested_quantity=Decimal("1")),
        ExecutionFill(managed_order_id=1, gate_trade_id="2", quantity=Decimal("1"), price=Decimal("100"), occurred_at=datetime.now(timezone.utc)),
        VirtualBatch(side_cycle_id=1, sequence_no=2, layer_no=0, source_order_id=1, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("100")),
        WorkerLease(name="worker", holder_id="two", heartbeat_at=datetime.now(timezone.utc), expires_at=datetime.now(timezone.utc)),
    )
    for duplicate in duplicates:
        with database.session() as session:
            session.add(duplicate)
            with pytest.raises(IntegrityError):
                session.commit()


def test_execution_intent_has_unique_idempotency_key(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'intents.db'}")
    database.migrate()
    with database.session() as session:
        run = _run(session)
        session.add(ExecutionIntent(run=run, side="long", kind="submit", idempotency_key="same-key", payload_json="{}"))
        session.commit()
    with database.session() as session:
        session.add(ExecutionIntent(run_id=1, side="short", kind="submit", idempotency_key="same-key", payload_json="{}"))
        with pytest.raises(IntegrityError):
            session.commit()


def _prepared_metadata_rows(database):
    with database.session() as session:
        identity = "a" * 64
        connection = ApiConnection(
            name="prepared-metadata-connection",
            environment="testnet",
            account_identity=identity,
            api_key_masked="TEST••••KEY",
            api_key_encrypted="placeholder-encrypted-key",
            api_secret_encrypted="placeholder-encrypted-secret",
        )
        strategy = StrategyConfig(
            name="prepared-metadata-strategy",
            connection=connection,
            symbol="BTC_USDT",
        )
        run = StrategyRun(
            strategy=strategy,
            connection=connection,
            environment="testnet",
            source_namespace="test",
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json="{}",
        )
        action = AccountActionJournal(
            connection=connection,
            environment="testnet",
            account_identity=identity,
            settle="usdt",
            contract="BTC_USDT",
            kind="preflight",
            idempotency_key="prepared-metadata-base-action",
            payload_json="{}",
        )
        intent = ExecutionIntent(
            run=run,
            side="long",
            kind="create_order",
            idempotency_key="prepared-metadata-base-intent",
            payload_json="{}",
        )
        session.add_all((action, intent))
        session.commit()
        return run.id, run.api_connection_id, action.id, intent.id, identity


def test_prepared_metadata_checks_reject_direct_sql_atomically(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'prepared-metadata-sql.db'}")
    database.migrate()
    _run_id, _connection_id, action_id, intent_id, _identity = (
        _prepared_metadata_rows(database)
    )

    for assignment in (
        "gate_result_id='123'",
        "error_code='gate_rejected'",
    ):
        with pytest.raises(IntegrityError):
            with database.engine.begin() as connection:
                connection.exec_driver_sql(
                    f"UPDATE account_action_journal SET {assignment} WHERE id=?",
                    (action_id,),
                )
        with database.engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT status, gate_result_id, error_code, version "
                "FROM account_action_journal WHERE id=?",
                (action_id,),
            ).one() == ("prepared", None, None, 1)

    for assignment in (
        "gate_order_id='456'",
        "gate_order_id='456', gate_order_id_format_version=1",
        "gate_order_id_format_version=1",
        "error_code='gate_rejected'",
    ):
        with pytest.raises(IntegrityError):
            with database.engine.begin() as connection:
                connection.exec_driver_sql(
                    f"UPDATE execution_intents SET {assignment} WHERE id=?",
                    (intent_id,),
                )
        with database.engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT status, gate_order_id, gate_order_id_format_version, "
                "error_code, version FROM execution_intents WHERE id=?",
                (intent_id,),
            ).one() == ("prepared", None, None, None, 1)

    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE account_action_journal SET status='dispatching', "
            "gate_result_id='123', error_code='gate_rejected' WHERE id=?",
            (action_id,),
        )
        connection.exec_driver_sql(
            "UPDATE execution_intents SET status='dispatching', "
            "gate_order_id='456', gate_order_id_format_version=1, "
            "error_code='gate_rejected' WHERE id=?",
            (intent_id,),
        )
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT status, gate_result_id, error_code "
            "FROM account_action_journal WHERE id=?",
            (action_id,),
        ).one() == ("dispatching", "123", "gate_rejected")
        assert connection.exec_driver_sql(
            "SELECT status, gate_order_id, gate_order_id_format_version, error_code "
            "FROM execution_intents WHERE id=?",
            (intent_id,),
        ).one() == ("dispatching", "456", 1, "gate_rejected")


def test_prepared_metadata_checks_reject_orm_rows_and_allow_valid_states(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'prepared-metadata-orm.db'}")
    database.migrate()
    run_id, connection_id, _action_id, _intent_id, identity = (
        _prepared_metadata_rows(database)
    )
    action_values = {
        "api_connection_id": connection_id,
        "environment": "testnet",
        "account_identity": identity,
        "settle": "usdt",
        "contract": "BTC_USDT",
        "kind": "preflight",
        "payload_json": "{}",
    }
    for key, metadata in (
        ("prepared-action-result", {"gate_result_id": "123"}),
        ("prepared-action-error", {"error_code": "gate_rejected"}),
    ):
        _assert_rejected(
            database,
            AccountActionJournal(
                **action_values, idempotency_key=key, **metadata
            ),
            "ck_account_action_prepared_metadata",
        )
        with database.session() as session:
            assert session.scalar(
                select(func.count())
                .select_from(AccountActionJournal)
                .where(AccountActionJournal.idempotency_key == key)
            ) == 0

    intent_values = {
        "run_id": run_id,
        "side": "long",
        "kind": "create_order",
        "payload_json": "{}",
    }
    for key, metadata in (
        ("prepared-intent-order-only", {"gate_order_id": "456"}),
        (
            "prepared-intent-order",
            {"gate_order_id": "456", "gate_order_id_format_version": 1},
        ),
        ("prepared-intent-version", {"gate_order_id_format_version": 1}),
        ("prepared-intent-error", {"error_code": "gate_rejected"}),
    ):
        _assert_rejected(
            database,
            ExecutionIntent(**intent_values, idempotency_key=key, **metadata),
            "ck_execution_intents_prepared_metadata",
        )
        with database.session() as session:
            assert session.scalar(
                select(func.count())
                .select_from(ExecutionIntent)
                .where(ExecutionIntent.idempotency_key == key)
            ) == 0

    with database.session() as session:
        prepared_action = AccountActionJournal(
            **action_values,
            idempotency_key="valid-prepared-action",
        )
        dispatching_action = AccountActionJournal(
            **action_values,
            idempotency_key="valid-dispatching-action",
            status="dispatching",
            gate_result_id="123",
            error_code="gate_rejected",
        )
        prepared_intent = ExecutionIntent(
            **intent_values,
            idempotency_key="valid-prepared-intent",
        )
        dispatching_intent = ExecutionIntent(
            **intent_values,
            idempotency_key="valid-dispatching-intent",
            status="dispatching",
            gate_order_id="456",
            gate_order_id_format_version=1,
            error_code="gate_rejected",
        )
        submitted_action = AccountActionJournal(
            **action_values,
            idempotency_key="valid-submitted-action",
            status="submitted",
            gate_result_id="124",
            error_code="response_uncertain",
        )
        submitted_intent = ExecutionIntent(
            **intent_values,
            idempotency_key="valid-submitted-intent",
            status="submitted",
            gate_order_id="457",
            gate_order_id_format_version=1,
            error_code="response_uncertain",
        )
        session.add_all(
            (
                prepared_action,
                dispatching_action,
                prepared_intent,
                dispatching_intent,
                submitted_action,
                submitted_intent,
            )
        )
        session.commit()
        assert prepared_action.gate_result_id is None
        assert prepared_action.error_code is None
        assert prepared_intent.gate_order_id is None
        assert prepared_intent.gate_order_id_format_version is None
        assert prepared_intent.error_code is None
        assert dispatching_action.gate_result_id == "123"
        assert dispatching_intent.gate_order_id == "456"
        assert dispatching_intent.gate_order_id_format_version == 1
        assert submitted_action.gate_result_id == "124"
        assert submitted_intent.gate_order_id == "457"
        assert submitted_intent.gate_order_id_format_version == 1


def _assert_rejected(database, instance, constraint_name):
    with database.session() as session:
        session.add(instance)
        with pytest.raises(IntegrityError, match=constraint_name):
            session.commit()


def test_execution_constraints_reject_every_constrained_category(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'all-constraints.db'}")
    database.migrate()
    now = datetime.now(timezone.utc)
    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        order = ManagedOrder(
            run=run,
            side_cycle=cycle,
            side="long",
            purpose="initial",
            client_tag="t-constraint-base-order",
            requested_quantity=Decimal("2"),
        )
        session.add_all((cycle, order))
        session.commit()

    run_values = {
        "strategy_id": 1,
        "api_connection_id": 1,
        "environment": "testnet",
        "source_namespace": "test",
        "settle": "usdt",
        "contract": "BTC_USDT",
        "config_snapshot_json": "{}",
    }
    for values, constraint in (
        ({**run_values, "status": "invalid"}, "ck_strategy_runs_status"),
        ({**run_values, "desired_state": "invalid"}, "ck_strategy_runs_desired_state"),
        ({**run_values, "version": 0}, "ck_strategy_runs_version"),
    ):
        _assert_rejected(database, StrategyRun(**values), constraint)

    for values, constraint in (
        ({"side": "invalid", "cycle_no": 2}, "ck_side_cycles_side"),
        ({"side": "long", "cycle_no": 2, "status": "invalid"}, "ck_side_cycles_status"),
        ({"side": "long", "cycle_no": 0}, "ck_side_cycles_cycle_no"),
        ({"side": "long", "cycle_no": 2, "next_layer": 0}, "ck_side_cycles_next_layer"),
        ({"side": "long", "cycle_no": 2, "version": 0}, "ck_side_cycles_version"),
    ):
        _assert_rejected(database, SideCycle(run_id=1, **values), constraint)

    order_values = {"run_id": 1, "side_cycle_id": 1, "side": "long", "source_namespace": "test", "purpose": "initial", "requested_quantity": Decimal("1")}
    for client_tag, values, constraint in (
        ("t-bad-order-side", {"side": "invalid"}, "ck_managed_orders_side"),
        ("t-bad-order-purpose", {"purpose": "invalid"}, "ck_managed_orders_purpose"),
        ("t-bad-order-status", {"status": "invalid"}, "ck_managed_orders_status"),
        ("t-bad-order-request", {"requested_quantity": Decimal("0")}, "ck_managed_orders_requested_quantity"),
        ("t-bad-order-negative-fill", {"filled_quantity": Decimal("-1"), "average_fill_price": Decimal("1")}, "ck_managed_orders_filled_quantity_nonnegative"),
        ("t-bad-order-overfill", {"filled_quantity": Decimal("2"), "average_fill_price": Decimal("1")}, "ck_managed_orders_filled_quantity_bound"),
        ("t-bad-order-attempt", {"attempt_no": 0}, "ck_managed_orders_attempt_no"),
        ("t-bad-order-negative-layer", {"layer_no": -1}, "ck_managed_orders_layer_no"),
            ("t-bad-order-large-layer", {"layer_no": 32}, "ck_managed_orders_layer_no"),
    ):
        _assert_rejected(
            database, ManagedOrder(**(order_values | {"client_tag": client_tag} | values)), constraint
        )

    batch_values = {"side_cycle_id": 1, "sequence_no": 1, "layer_no": 0, "source_order_id": 1, "original_quantity": Decimal("1"), "remaining_quantity": Decimal("1"), "average_price": Decimal("100")}
    for values, constraint in (
        ({"original_quantity": Decimal("0")}, "ck_virtual_batches_original_quantity"),
        ({"remaining_quantity": Decimal("-1")}, "ck_virtual_batches_remaining_quantity_nonnegative"),
        ({"remaining_quantity": Decimal("2")}, "ck_virtual_batches_remaining_quantity_bound"),
        ({"average_price": Decimal("0")}, "ck_virtual_batches_average_price"),
        ({"layer_no": -1}, "ck_virtual_batches_layer_no"),
        ({"layer_no": 31}, "ck_virtual_batches_layer_no"),
    ):
        _assert_rejected(database, VirtualBatch(**(batch_values | values)), constraint)

    for trade_id, values, constraint in (
        ("3", {"quantity": Decimal("0"), "price": Decimal("1")}, "ck_execution_fills_quantity"),
        ("4", {"quantity": Decimal("1"), "price": Decimal("0")}, "ck_execution_fills_price"),
    ):
        _assert_rejected(database, ExecutionFill(managed_order_id=1, source_namespace="test", gate_trade_id=trade_id, occurred_at=now, **values), constraint)

    for key, values, constraint in (
        ("bad-intent-side", {"side": "invalid"}, "ck_execution_intents_side"),
        ("bad-intent-status", {"side": "long", "status": "invalid"}, "ck_execution_intents_status"),
        ("bad-intent-attempt", {"side": "long", "attempt_no": 0}, "ck_execution_intents_attempt_no"),
    ):
        _assert_rejected(database, ExecutionIntent(run_id=1, kind="submit", idempotency_key=key, payload_json="{}", **values), constraint)

    _assert_rejected(
        database,
        WorkerLease(name="missing-holder", holder_id=None, heartbeat_at=now, expires_at=now + timedelta(seconds=1)),
        "NOT NULL constraint failed: worker_leases.holder_id",
    )
    with database.session() as session:
        session.add(WorkerLease(name="lease", holder_id="one", heartbeat_at=now, expires_at=now + timedelta(seconds=1)))
        session.commit()
    _assert_rejected(
        database,
        WorkerLease(name="lease", holder_id="two", heartbeat_at=now, expires_at=now + timedelta(seconds=1)),
        "UNIQUE constraint failed: worker_leases.name",
    )


def test_virtual_batch_sequence_unique_uses_distinct_source_orders(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'batch-sequence.db'}")
    database.migrate()
    with database.session() as session:
        run = _run(session)
        cycle = SideCycle(run=run, side="long", cycle_no=1)
        first_order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="initial", client_tag="t-batch-sequence-one", requested_quantity=Decimal("1"))
        second_order = ManagedOrder(run=run, side_cycle=cycle, side="long", purpose="replenishment", client_tag="t-batch-sequence-two", requested_quantity=Decimal("1"))
        session.add_all((cycle, first_order, second_order))
        session.flush()
        session.add(VirtualBatch(side_cycle=cycle, sequence_no=1, layer_no=0, source_order=first_order, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("100")))
        session.commit()

    with database.session() as session:
        session.add(VirtualBatch(side_cycle_id=1, sequence_no=1, layer_no=1, source_order_id=2, original_quantity=Decimal("1"), remaining_quantity=Decimal("1"), average_price=Decimal("100")))
        with pytest.raises(IntegrityError, match=r"UNIQUE constraint failed: virtual_batches.side_cycle_id, virtual_batches.sequence_no"):
            session.commit()


def test_core_inserts_use_execution_database_server_defaults(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'server-defaults.db'}")
    database.migrate()
    now = datetime.now(timezone.utc)
    with database.session() as session:
        connection, strategy = _strategy(session)
        metadata = MetaData()
        metadata.reflect(bind=session.connection(), only=["strategy_runs", "side_cycles", "managed_orders", "execution_fills", "execution_intents"])
        tables = metadata.tables
        run_id = session.execute(
            insert(tables["strategy_runs"]).values(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment="testnet",
                source_namespace="test",
                settle="usdt",
                contract="BTC_USDT",
                config_snapshot_json="{}",
            )
        ).inserted_primary_key[0]
        cycle_id = session.execute(insert(tables["side_cycles"]).values(run_id=run_id, side="long", cycle_no=1)).inserted_primary_key[0]
        order_id = session.execute(insert(tables["managed_orders"]).values(run_id=run_id, side_cycle_id=cycle_id, side="long", source_namespace="test", purpose="initial", client_tag="t-core-default-order", requested_quantity="1000000000000000001.000000000000000000")).inserted_primary_key[0]
        fill_id = session.execute(insert(tables["execution_fills"]).values(managed_order_id=order_id, source_namespace="test", gate_trade_id="1", quantity="1000000000000000001.000000000000000000", price="1000000000000000100.000000000000000000", occurred_at=now)).inserted_primary_key[0]
        intent_id = session.execute(insert(tables["execution_intents"]).values(run_id=run_id, side="long", kind="submit", idempotency_key="core-default-intent", payload_json="{}")).inserted_primary_key[0]
        session.commit()

        run = session.get(StrategyRun, run_id)
        cycle = session.get(SideCycle, cycle_id)
        order = session.get(ManagedOrder, order_id)
        fill = session.get(ExecutionFill, fill_id)
        intent = session.get(ExecutionIntent, intent_id)
        assert (run.status, run.desired_state, run.version) == ("starting", "running", 1)
        assert (cycle.status, cycle.next_layer, cycle.armed, cycle.peak_profit_rate, cycle.version) == ("opening", 1, False, Decimal("0"), 1)
        assert (order.status, order.filled_quantity, order.reduce_only, order.attempt_no) == ("prepared", Decimal("0"), False, 1)
        assert fill.fee == Decimal("0")
        assert (intent.status, intent.attempt_no) == ("prepared", 1)
        assert all(
            timestamp.tzinfo == timezone.utc
            for timestamp in (run.started_at, run.created_at, run.updated_at, cycle.created_at)
        )
        stored_timestamps = session.connection().exec_driver_sql(
            "SELECT started_at, created_at, updated_at FROM strategy_runs WHERE id = ?", (run_id,)
        ).one()
        assert all(
            re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}", timestamp)
            for timestamp in stored_timestamps
        )
