from datetime import datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.models import ExecutionCycleRuntime, ExecutionRunRuntime
from app.services.execution_repository import (
    ExecutionRepository,
    RepositoryValidationError,
    StateConflict,
)


NOW = datetime(2026, 8, 11, 3, 0, tzinfo=timezone.utc)


def _runtime_domain(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'runtime.db'}")
    database.migrate()
    repository = ExecutionRepository(database, clock=lambda: NOW)
    with database.engine.begin() as connection:
        timestamp = "2026-08-11 03:00:00.000000"
        connection.exec_driver_sql(
            "INSERT INTO api_connections "
            "(id,name,environment,api_key_masked,api_key_encrypted,api_secret_encrypted,"
            "status,purpose,account_identity,allowed_contracts_json,created_at,updated_at) "
            "VALUES (1,'worker-runtime','live','MASK','cipher-key','cipher-secret','valid',"
            "'trading',?, '[\"SOXL_USDT\"]',?,?)",
            ("1" * 64, timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_configs "
            "(id,name,api_connection_id,symbol,settle,direction,cycle_mode,leverage,"
            "base_margin_usdt,opening_double_enabled,first_order_share,max_layers,"
            "risk_warning_layer,status,created_at,updated_at) VALUES "
            "(1,'SOXL live',1,'SOXL_USDT','usdt','both','cycle',20,0.5,0,0.1,30,10,"
            "'enabled',?,?)",
            (timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_runs "
            "(id,strategy_id,api_connection_id,environment,source_namespace,settle,contract,"
            "config_snapshot_json,status,desired_state,started_at,created_at,updated_at) "
            "VALUES (1,1,1,'live','live.runtime.usdt','usdt','SOXL_USDT','{}','running',"
            "'running',?,?,?)",
            (timestamp, timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO side_cycles (id,run_id,side,cycle_no,status,created_at,updated_at) "
            "VALUES (1,1,'long',1,'running',?,?)",
            (timestamp, timestamp),
        )
    return database, repository


def test_runtime_rows_are_idempotently_created_with_safe_defaults(tmp_path) -> None:
    database, repository = _runtime_domain(tmp_path)

    run_runtime = repository.ensure_run_runtime(1)
    repeated_run = repository.ensure_run_runtime(1)
    cycle_runtime = repository.ensure_cycle_runtime(1)
    repeated_cycle = repository.ensure_cycle_runtime(1)

    assert run_runtime.id == repeated_run.id
    assert run_runtime.command_kind == "start"
    assert run_runtime.command_seq == 1
    assert run_runtime.risk_action == "normal"
    assert run_runtime.consecutive_rest_failures == 0
    assert run_runtime.cross_first_order_aggregate_status == "disabled"
    assert cycle_runtime.id == repeated_cycle.id
    assert cycle_runtime.replenishment_target_price is None
    assert cycle_runtime.take_profit_target_price is None
    assert cycle_runtime.take_profit_peak_price is None
    assert cycle_runtime.base_exit_entitlement_carry == Decimal("0")
    assert cycle_runtime.rolling_base_batch_id is None
    assert cycle_runtime.rolling_base_reference_quantity is None
    assert cycle_runtime.rolling_base_reference_average_price is None
    assert cycle_runtime.rolling_base_refill_order_id is None
    assert cycle_runtime.rolling_base_reference_version == 1
    with database.session() as session:
        assert session.query(ExecutionRunRuntime).count() == 1
        assert session.query(ExecutionCycleRuntime).count() == 1


def test_cycle_state_persists_exact_replenishment_and_take_profit_targets(tmp_path) -> None:
    _database, repository = _runtime_domain(tmp_path)
    runtime = repository.ensure_cycle_runtime(1)

    updated = repository.update_cycle_trackers(
        1,
        expected_cycle_version=1,
        expected_runtime_version=runtime.version,
        next_layer=2,
        armed=True,
        extremum_price=Decimal("120"),
        replenishment_target_price=Decimal("120.60"),
        peak_profit_rate=Decimal("2.20"),
        active_tier=2,
        take_profit_peak_price=Decimal("121.42"),
        take_profit_target_price=Decimal("118.80"),
        base_exit_entitlement_carry=Decimal("0"),
        last_market_at=NOW,
    )

    assert updated.cycle.next_layer == 2
    assert updated.cycle.armed is True
    assert updated.cycle.extremum_price == Decimal("120")
    assert updated.runtime.replenishment_target_price == Decimal("120.60")
    assert updated.runtime.take_profit_peak_price == Decimal("121.42")
    assert updated.runtime.take_profit_target_price == Decimal("118.80")
    assert updated.runtime.base_exit_entitlement_carry == Decimal("0")
    assert updated.runtime.last_market_at == NOW

    with pytest.raises(StateConflict, match="version"):
        repository.update_cycle_trackers(
            1,
            expected_cycle_version=1,
            expected_runtime_version=runtime.version,
            next_layer=2,
            armed=True,
            extremum_price=Decimal("119"),
            replenishment_target_price=Decimal("119.595"),
            peak_profit_rate=Decimal("2.20"),
            active_tier=2,
            take_profit_peak_price=Decimal("121.42"),
            take_profit_target_price=Decimal("118.80"),
            base_exit_entitlement_carry=Decimal("0"),
            last_market_at=NOW,
        )

    with pytest.raises(RepositoryValidationError, match="peak price"):
        repository.update_cycle_trackers(
            1,
            expected_cycle_version=2,
            expected_runtime_version=runtime.version + 1,
            next_layer=2,
            armed=True,
            extremum_price=Decimal("120"),
            replenishment_target_price=Decimal("120.60"),
            peak_profit_rate=Decimal("2.20"),
            active_tier=2,
            take_profit_peak_price=None,
            take_profit_target_price=Decimal("118.80"),
            base_exit_entitlement_carry=Decimal("0"),
            last_market_at=NOW,
        )

    with pytest.raises(RepositoryValidationError, match="zero peak"):
        repository.update_cycle_trackers(
            1,
            expected_cycle_version=2,
            expected_runtime_version=runtime.version + 1,
            next_layer=2,
            armed=True,
            extremum_price=Decimal("120"),
            replenishment_target_price=Decimal("120.60"),
            peak_profit_rate=Decimal("0"),
            active_tier=None,
            take_profit_peak_price=Decimal("121"),
            take_profit_target_price=None,
            base_exit_entitlement_carry=Decimal("0"),
            last_market_at=NOW,
        )


def test_cycle_runtime_rejects_negative_base_exit_entitlement_carry(tmp_path) -> None:
    database, repository = _runtime_domain(tmp_path)
    runtime = repository.ensure_cycle_runtime(1)
    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.base_exit_entitlement_carry = Decimal("-0.1")
        with pytest.raises(IntegrityError):
            session.commit()


def test_cycle_runtime_requires_complete_positive_rolling_base_binding(tmp_path) -> None:
    database, repository = _runtime_domain(tmp_path)
    runtime = repository.ensure_cycle_runtime(1)
    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.rolling_base_batch_id = 7
        with pytest.raises(IntegrityError):
            session.commit()

    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.rolling_base_batch_id = 7
        row.rolling_base_reference_quantity = Decimal("0")
        with pytest.raises(IntegrityError):
            session.commit()

    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.rolling_base_batch_id = 7
        row.rolling_base_reference_quantity = Decimal("8")
        with pytest.raises(IntegrityError):
            session.commit()

    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.rolling_base_batch_id = 7
        row.rolling_base_reference_quantity = Decimal("8")
        row.rolling_base_reference_average_price = Decimal("100")
        session.commit()
        assert row.rolling_base_reference_version == 1


def test_database_constraints_reject_half_populated_runtime_targets(tmp_path) -> None:
    database, repository = _runtime_domain(tmp_path)
    runtime = repository.ensure_cycle_runtime(1)
    with database.session() as session:
        row = session.get(ExecutionCycleRuntime, runtime.id)
        assert row is not None
        row.replenishment_target_price = Decimal("120")
        with pytest.raises(IntegrityError):
            session.commit()


def test_run_commands_and_risk_updates_are_monotonic_and_versioned(tmp_path) -> None:
    _database, repository = _runtime_domain(tmp_path)
    runtime = repository.ensure_run_runtime(1)

    paused = repository.issue_run_command(
        1, "pause", expected_version=runtime.version
    )
    assert paused.command_kind == "pause"
    assert paused.command_seq == 2
    assert paused.version == runtime.version + 1

    risk = repository.update_run_risk(
        1,
        expected_version=paused.version,
        risk_action="stop_adds",
        consecutive_rest_failures=2,
        last_market_at=NOW,
    )
    assert risk.command_kind == "pause"
    assert risk.command_seq == 2
    assert risk.risk_action == "stop_adds"
    assert risk.consecutive_rest_failures == 2
    assert risk.last_market_at == NOW

    with pytest.raises(StateConflict, match="version"):
        repository.issue_run_command(1, "stop", expected_version=paused.version)
