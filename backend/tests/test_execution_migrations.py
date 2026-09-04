import os
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.util.exc import CommandError
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from sqlalchemy import Boolean, CheckConstraint, Column, Index, Integer, MetaData, String, Table, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

import app.core.database as database_module
from app.core.config import Settings
from app.core.database import Database, _alembic_config, _registered_validator
from app.core.schema_compat import (
    READONLY_BASELINE_METADATA,
    _sqlite_sql_has_comment_outside_string_literal,
    _server_default_fingerprint,
    execution_foundation_schema_mismatch,
    dynamic_full_close_schema_mismatch,
    price_cancel_unique_schema_mismatch,
    price_intent_link_schema_mismatch,
    readonly_baseline_legacy_schema_mismatch,
    readonly_baseline_schema_mismatch,
    terminal_fill_guard_schema_mismatch,
    terminal_fill_schema_mismatch,
    trading_connection_schema_mismatch,
)
from app.main import create_app
from app.models import (
    ApiConnection,
    Base,
    ExecutionIntent,
    ManagedOrder,
    ReplenishmentRuleModel,
    StrategyConfig,
    User,
)


BASELINE_TABLE_NAMES = {
    "api_connections",
    "audit_logs",
    "contract_cache",
    "replenishment_rules",
    "sessions",
    "strategy_configs",
    "take_profit_tiers",
    "users",
}

EXECUTION_TABLE_NAMES = {
    "strategy_runs",
    "side_cycles",
    "managed_orders",
    "virtual_batches",
    "execution_fills",
    "execution_intents",
    "worker_leases",
    "account_action_journal",
    "fill_watermarks",
    "account_contract_execution_leases",
    "notification_settings",
    "notification_outbox",
    "worker_runtime_status",
    "execution_run_runtime",
    "execution_cycle_runtime",
    "position_audit_snapshots",
    "cross_aggregate_groups",
    "cross_aggregate_allocations",
    "strategy_groups",
    "strategy_group_symbols",
    "strategy_group_replenishment_rules",
    "strategy_group_take_profit_tiers",
    "group_target_selections",
    "cross_symbol_aggregate_groups",
    "cross_symbol_aggregate_legs",
    "execution_quantity_locks",
    "cross_symbol_batch_allocations",
    "cross_symbol_leg_fills",
    "market_engine_recovery_outcomes",
    "market_engine_recovery_batches",
    "market_engine_recovery_items",
}

STRATEGY_RUN_IDENTITY_TRIGGER = "trg_strategy_runs_execution_identity_immutable"
CONNECTION_IDENTITY_TRIGGER = "trg_api_connections_execution_identity_immutable"


def _canonical_integral(value: int) -> str:
    return f"1{value:018d}.{'0' * 18}"


def insert_execution_order_fixture(
    connection,
    *,
    status: str = "canceled",
    requested: int = 3,
    filled: int = 0,
) -> None:
    timestamp = "2026-08-08 00:00:00.000000"
    connection.exec_driver_sql(
        "INSERT INTO api_connections "
        "(id, name, environment, api_key_masked, api_key_encrypted, "
        "api_secret_encrypted, status, created_at, updated_at) VALUES "
        "(1, 'terminal-cap-fixture', 'testnet', 'MASK', 'cipher-key', "
        "'cipher-secret', 'valid', ?, ?)",
        (timestamp, timestamp),
    )
    connection.exec_driver_sql(
        "INSERT INTO strategy_configs "
        "(id, name, api_connection_id, symbol, settle, direction, cycle_mode, "
        "leverage, base_margin_usdt, opening_double_enabled, first_order_share, "
        "max_layers, risk_warning_layer, status, created_at, updated_at) VALUES "
        "(1, 'terminal-cap-strategy', 1, 'BTC_USDT', 'usdt', 'both', "
        "'single', 2, 2.5, 1, 0.1, 30, 10, 'draft', ?, ?)",
        (timestamp, timestamp),
    )
    connection.exec_driver_sql(
        "INSERT INTO strategy_runs "
        "(id, strategy_id, api_connection_id, environment, source_namespace, "
        "config_snapshot_json, settle, contract) VALUES "
        "(1, 1, 1, 'testnet', 'terminal.cap.namespace', '{}', "
        "'usdt', 'BTC_USDT')"
    )
    connection.exec_driver_sql(
        "INSERT INTO side_cycles (id, run_id, side, cycle_no) "
        "VALUES (1, 1, 'long', 1)"
    )
    connection.exec_driver_sql(
        "INSERT INTO managed_orders "
        "(id, run_id, side_cycle_id, side, source_namespace, purpose, kind, "
        "client_tag, status, requested_quantity, filled_quantity, "
        "average_fill_price) VALUES "
        "(1, 1, 1, 'long', 'terminal.cap.namespace', 'initial', 'ordinary', "
        "'t-terminal-cap-fixture', ?, ?, ?, ?)",
        (
            status,
            _canonical_integral(requested),
            _canonical_integral(filled),
            None if filled == 0 else _canonical_integral(100),
        ),
    )


def clone_legacy_metadata() -> MetaData:
    metadata = MetaData()
    for table in READONLY_BASELINE_METADATA.tables.values():
        table.to_metadata(metadata)
    return metadata


def create_unversioned_readonly_baseline(database: Database) -> None:
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260806_00")
        connection.exec_driver_sql("DROP TABLE alembic_version")


def insert_readonly_strategy_fixture(
    connection,
    *,
    connection_name: str,
    strategy_name: str,
) -> None:
    now = datetime(2026, 8, 8, tzinfo=timezone.utc)
    connection.execute(
        READONLY_BASELINE_METADATA.tables["api_connections"].insert().values(
            id=1,
            name=connection_name,
            environment="testnet",
            api_key_masked="TEST••••KEY",
            api_key_encrypted="baseline-key-placeholder",
            api_secret_encrypted="baseline-secret-placeholder",
            status="untested",
            created_at=now,
            updated_at=now,
        )
    )
    connection.execute(
        READONLY_BASELINE_METADATA.tables["strategy_configs"].insert().values(
            id=1,
            name=strategy_name,
            api_connection_id=1,
            symbol="BTC_USDT",
            settle="usdt",
            direction="both",
            cycle_mode="single",
            leverage=Decimal("20"),
            base_margin_usdt=Decimal("2.5"),
            opening_double_enabled=True,
            first_order_share=Decimal("0.1"),
            max_layers=30,
            risk_warning_layer=10,
            status="draft",
            created_at=now,
            updated_at=now,
        )
    )
    connection.execute(
        READONLY_BASELINE_METADATA.tables["replenishment_rules"].insert().values(
            id=1,
            strategy_id=1,
            layer_no=1,
            quantity_multiple=Decimal("1"),
            price_gap_rate=Decimal("1"),
            callback_rate=Decimal("0.1"),
        )
    )


def test_migrate_empty_database_creates_readonly_baseline(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'empty.db'}")

    database.migrate()

    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )


def test_execution_head_migrates_empty_database_with_frozen_schema_and_metadata_match(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-head.db'}")

    database.migrate()

    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql("SELECT version_num FROM alembic_version").scalar_one() == "20260904_25"
        assert connection.exec_driver_sql(
            "SELECT count(*) FROM strategy_configs "
            "WHERE cross_first_order_aggregate_enabled <> 0"
        ).scalar_one() == 0
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [("ok",)]
        assert connection.exec_driver_sql("PRAGMA quick_check").all() == [("ok",)]
        assert trading_connection_schema_mismatch(connection) is None
        migration_context = MigrationContext.configure(
            connection, opts={"compare_type": True, "compare_server_default": True}
        )
        assert compare_metadata(migration_context, Base.metadata) == []
        assert set(
            connection.exec_driver_sql(
                "SELECT type, name, tbl_name FROM sqlite_master "
                "WHERE type IN ('trigger', 'view')"
            ).all()
        ) == {
            ("trigger", STRATEGY_RUN_IDENTITY_TRIGGER, "strategy_runs"),
            ("trigger", CONNECTION_IDENTITY_TRIGGER, "api_connections"),
        }


def test_take_profit_peak_price_revision_adds_nullable_column_and_downgrades_cleanly(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'take-profit-peak-price.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260825_19")
        assert "take_profit_peak_price" not in {
            item["name"]
            for item in inspect(connection).get_columns("execution_cycle_runtime")
        }

        command.upgrade(config, "head")
        columns = {
            item["name"]: item
            for item in inspect(connection).get_columns("execution_cycle_runtime")
        }
        assert columns["take_profit_peak_price"]["nullable"] is True

        command.downgrade(config, "20260825_19")
        downgraded_columns = {
            item["name"]
            for item in inspect(connection).get_columns("execution_cycle_runtime")
        }
        assert "take_profit_peak_price" not in downgraded_columns
        assert {
            "replenishment_target_price",
            "take_profit_target_price",
            "rolling_base_reference_version",
        } <= downgraded_columns


def test_database_migrate_accepts_deployed_take_profit_peak_revision(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'deployed-20260827-20.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260827_20")

    database.migrate()

    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260904_25"
        assert trading_connection_schema_mismatch(connection) is None


def test_rounded_aggregate_revision_clears_carry_and_adds_unbound_runtime_pair(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'rounded-aggregate-upgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260811_12")
        insert_execution_order_fixture(connection, status="prepared")
        connection.exec_driver_sql(
            "INSERT INTO execution_cycle_runtime "
            "(side_cycle_id, base_exit_entitlement_carry) VALUES (?, ?)",
            (1, _canonical_integral(0)[:-1] + "6"),
        )

        command.upgrade(config, "20260814_13")

        row = connection.exec_driver_sql(
            "SELECT base_exit_entitlement_carry, rolling_base_batch_id, "
            "rolling_base_reference_quantity FROM execution_cycle_runtime "
            "WHERE side_cycle_id = 1"
        ).one()
        assert row == (_canonical_integral(0), None, None)


def test_target_selection_seed_revision_backfills_zero_and_enforces_bounds(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'target-selection-seed.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260825_17")
        insert_execution_order_fixture(connection, status="prepared")
        command.upgrade(config, "20260825_19")
        group_id, symbol_id, contract = connection.exec_driver_sql(
            "SELECT g.id, s.id, s.contract FROM strategy_groups g "
            "JOIN strategy_group_symbols s ON s.group_id = g.id LIMIT 1"
        ).one()
        connection.exec_driver_sql(
            "INSERT INTO group_target_selections "
            "(strategy_group_id, selected_symbol_id, selected_contract, selected_side, "
            "max_loss_layers, target_active_layers, candidate_digest, "
            "target_reference_version, version) VALUES (?, ?, ?, 'long', 1, 1, ?, 1, 1)",
            (group_id, symbol_id, contract, "a" * 64),
        )

        command.upgrade(config, "20260828_20")

        assert connection.exec_driver_sql(
            "SELECT selection_seed FROM group_target_selections"
        ).scalar_one() == 0
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "UPDATE group_target_selections SET selection_seed = -1"
            )


def test_target_selection_material_revision_preserves_legacy_row_for_repair(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'target-selection-material.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260825_17")
        insert_execution_order_fixture(connection, status="prepared")
        command.upgrade(config, "20260828_20")
        group_id, symbol_id, contract = connection.exec_driver_sql(
            "SELECT g.id, s.id, s.contract FROM strategy_groups g "
            "JOIN strategy_group_symbols s ON s.group_id = g.id LIMIT 1"
        ).one()
        connection.exec_driver_sql(
            "INSERT INTO group_target_selections "
            "(strategy_group_id, selected_symbol_id, selected_contract, selected_side, "
            "max_loss_layers, target_active_layers, candidate_digest, selection_seed, "
            "target_reference_version, version) VALUES (?, ?, ?, 'long', 1, 1, ?, 0, 1, 1)",
            (group_id, symbol_id, contract, "a" * 64),
        )

        command.upgrade(config, "20260829_21")

        assert connection.exec_driver_sql(
            "SELECT candidate_material FROM group_target_selections"
        ).scalar_one() is None


def test_cross_aggregate_revision_defaults_existing_strategy_and_runtime_off(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'cross-aggregate-upgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260814_13")
        insert_execution_order_fixture(connection, status="prepared")
        connection.exec_driver_sql(
            "INSERT INTO execution_run_runtime (run_id) VALUES (1)"
        )

        command.upgrade(config, "20260821_14")

        assert connection.exec_driver_sql(
            "SELECT cross_first_order_aggregate_enabled "
            "FROM strategy_configs WHERE id=1"
        ).scalar_one() == 0
        assert connection.exec_driver_sql(
            "SELECT cross_first_order_aggregate_status "
            "FROM execution_run_runtime WHERE run_id=1"
        ).scalar_one() == "disabled"
        assert {
            row[1]
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(execution_cycle_runtime)"
            )
        } >= {
            "rolling_base_reference_average_price",
            "rolling_base_refill_order_id",
            "rolling_base_reference_version",
        }
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [("ok",)]
        assert connection.exec_driver_sql("PRAGMA quick_check").all() == [("ok",)]


def test_cross_aggregate_reference_identity_round_trips_revision16_active_and_draining_groups(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'cross-aggregate-reference-groups.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260822_16")
        insert_execution_order_fixture(connection, status="prepared")
        connection.exec_driver_sql(
            "INSERT INTO side_cycles (id, run_id, side, cycle_no) VALUES "
            "(2, 1, 'short', 1), (3, 1, 'long', 2), (4, 1, 'short', 2)"
        )
        group_values = (
            _canonical_integral(25),
            _canonical_integral(24),
            _canonical_integral(2),
            _canonical_integral(22),
            _canonical_integral(100),
            _canonical_integral(80),
            _canonical_integral(102),
        )
        connection.exec_driver_sql(
            "INSERT INTO cross_aggregate_groups "
            "(id, run_id, initiator_cycle_id, opposite_cycle_id, initiator_side, "
            "status, opposite_layer_count, selection_share, initiator_quantity, "
            "aggregate_quantity, net_quantity, initiator_reference_price, "
            "opposite_reference_price, virtual_price, total_layer_count, "
            "replan_requested) VALUES "
            "(11, 1, 1, 2, 'long', 'active', 1, ?, ?, ?, ?, ?, ?, ?, 2, 0), "
            "(12, 1, 3, 4, 'long', 'draining', 1, ?, ?, ?, ?, ?, ?, ?, 2, 0)",
            group_values + group_values,
        )

        command.upgrade(config, "20260825_17")

        assert connection.exec_driver_sql(
            "SELECT id, status, opposite_reference_quantity "
            "FROM cross_aggregate_groups ORDER BY id"
        ).all() == [(11, "active", None), (12, "draining", None)]

        command.downgrade(config, "20260822_16")

        assert "opposite_reference_quantity" not in {
            row[1]
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(cross_aggregate_groups)"
            )
        }
        assert connection.exec_driver_sql(
            "SELECT id, status FROM cross_aggregate_groups ORDER BY id"
        ).all() == [(11, "active"), (12, "draining")]

        command.upgrade(config, "20260825_17")
        command.upgrade(config, "20260825_17")

        assert connection.exec_driver_sql(
            "SELECT id, status, opposite_reference_quantity "
            "FROM cross_aggregate_groups ORDER BY id"
        ).all() == [(11, "active", None), (12, "draining", None)]
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [("ok",)]


def test_strategy_group_revision_backfills_rules_and_preserves_active_run(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'strategy-group-backfill.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260825_17")
        insert_execution_order_fixture(connection, status="prepared")
        connection.exec_driver_sql(
            "UPDATE strategy_configs SET status='running', "
            "cross_first_order_aggregate_enabled=1 WHERE id=1"
        )
        connection.exec_driver_sql(
            "INSERT INTO replenishment_rules "
            "(strategy_id, layer_no, quantity_multiple, price_gap_rate, callback_rate) "
            "VALUES (1, 1, 2, 0.01, 0.001)"
        )
        connection.exec_driver_sql(
            "INSERT INTO take_profit_tiers "
            "(strategy_id, tier_no, activation_profit_rate, peak_drawdown_rate) "
            "VALUES (1, 1, 0.01, 0.001)"
        )

        command.upgrade(config, "20260825_18")

        assert connection.exec_driver_sql(
            "SELECT id, api_connection_id, status, cross_symbol_aggregate_enabled "
            "FROM strategy_groups"
        ).one() == (1, 1, "validated", 1)
        assert connection.exec_driver_sql(
            "SELECT group_id, strategy_id, contract, lifecycle_state "
            "FROM strategy_group_symbols"
        ).one() == (1, 1, "BTC_USDT", "stopped")
        assert connection.exec_driver_sql(
            "SELECT group_id, layer_no, quantity_multiple, price_gap_rate, callback_rate "
            "FROM strategy_group_replenishment_rules"
        ).one() == (1, 1, 2, 0.01, 0.001)
        assert connection.exec_driver_sql(
            "SELECT group_id, tier_no, activation_profit_rate, peak_drawdown_rate "
            "FROM strategy_group_take_profit_tiers"
        ).one() == (1, 1, 0.01, 0.001)
        assert connection.exec_driver_sql(
            "SELECT id, strategy_id, status FROM strategy_runs"
        ).one() == (1, 1, "starting")
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []

        command.downgrade(config, "20260825_17")

        assert "strategy_groups" not in inspect(connection).get_table_names()
        assert connection.exec_driver_sql(
            "SELECT id, strategy_id, status FROM strategy_runs"
        ).one() == (1, 1, "starting")


def test_cross_aggregate_revision_rebuilds_managed_orders_with_linked_history(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'cross-aggregate-linked-history.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260814_13")
        insert_execution_order_fixture(connection, status="open", filled=1)
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json, status, "
            "managed_order_id) VALUES "
            "(1, 1, 'long', 'create_ordinary', 'cross-linked-history', "
            "'{\"managed_order_id\":1}', 'submitted', 1)"
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_fills "
            "(id, managed_order_id, source_namespace, gate_trade_id, quantity, "
            "price, fee, occurred_at) VALUES "
            "(1, 1, 'terminal.cap.namespace', '1', ?, ?, ?, "
            "'2026-08-08 00:00:00.000000')",
            (
                _canonical_integral(1),
                _canonical_integral(100),
                _canonical_integral(0),
            ),
        )

        command.upgrade(config, "20260821_14")

        assert connection.exec_driver_sql(
            "SELECT managed_order_id FROM execution_intents WHERE id=1"
        ).scalar_one() == 1
        assert connection.exec_driver_sql(
            "SELECT client_tag FROM managed_orders WHERE id=1"
        ).scalar_one() == "t-terminal-cap-fixture"
        assert connection.exec_driver_sql(
            "SELECT managed_order_id, gate_trade_id FROM execution_fills WHERE id=1"
        ).one() == (1, "1")
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []

        command.downgrade(config, "20260814_13")

        assert connection.exec_driver_sql(
            "SELECT managed_order_id FROM execution_intents WHERE id=1"
        ).scalar_one() == 1
        assert connection.exec_driver_sql(
            "SELECT managed_order_id, gate_trade_id FROM execution_fills WHERE id=1"
        ).one() == (1, "1")
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []


def test_rounded_aggregate_downgrade_rejects_bound_runtime_state(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'rounded-aggregate-downgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260814_13")
        insert_execution_order_fixture(connection, status="prepared")
        connection.exec_driver_sql(
            "INSERT INTO execution_cycle_runtime "
            "(side_cycle_id, rolling_base_batch_id, rolling_base_reference_quantity) "
            "VALUES (?, ?, ?)",
            (1, 7, _canonical_integral(8)),
        )

        with pytest.raises(RuntimeError, match="rolling aggregate base"):
            command.downgrade(config, "20260811_12")

        assert {
            row[1]
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(execution_cycle_runtime)"
            )
        } >= {"rolling_base_batch_id", "rolling_base_reference_quantity"}


def test_terminal_fill_revision_upgrades_revision_02_rows_with_null_cap(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'terminal-cap-upgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_02")
        insert_execution_order_fixture(connection)
        command.upgrade(config, "20260808_03")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_03"
        assert connection.exec_driver_sql(
            "SELECT terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).scalar_one_or_none() is None
        assert terminal_fill_schema_mismatch(connection) is None


@pytest.mark.parametrize("source_revision", ["20260808_02", "20260808_03"])
def test_terminal_fill_guard_upgrade_blocks_legacy_terminal_without_half_ddl(
    tmp_path, source_revision
):
    database = Database(
        f"sqlite:///{tmp_path / f'legacy-terminal-{source_revision}.db'}"
    )
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, source_revision)
        insert_execution_order_fixture(connection, status="canceled")
        before_guard = {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }
        with pytest.raises(RuntimeError, match="manual Gate reconciliation"):
            command.upgrade(config, "head")
        columns = {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }
        assert "terminal_fill_guard" not in columns
        assert columns == before_guard | {"terminal_fill_quantity"}
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_03"
        assert connection.exec_driver_sql(
            "SELECT status, terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).one() == ("canceled", None)


def test_terminal_fill_guard_upgrade_accepts_revision_03_without_terminal_history(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'clean-03-to-04.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        command.upgrade(config, "head")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
            ).scalar_one() == "20260904_25"
        assert "terminal_fill_guard" in {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }


def test_terminal_fill_revision_lossless_down_up_preserves_legacy_order(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'terminal-cap-down-up.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        insert_execution_order_fixture(connection)
        command.downgrade(config, "20260808_02")
        assert "terminal_fill_quantity" not in {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }
        assert connection.exec_driver_sql(
            "SELECT client_tag FROM managed_orders WHERE id=1"
        ).scalar_one() == "t-terminal-cap-fixture"
        command.upgrade(config, "20260808_03")
        assert connection.exec_driver_sql(
            "SELECT terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).scalar_one_or_none() is None
        assert terminal_fill_schema_mismatch(connection) is None


def test_terminal_fill_revision_blocks_lossy_downgrade_before_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'terminal-cap-loss.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        insert_execution_order_fixture(connection)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET terminal_fill_quantity=? WHERE id=1",
            (_canonical_integral(2),),
        )
        before_schema = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='managed_orders'"
        ).scalar_one()
        with pytest.raises(RuntimeError, match="terminal fill quantity state"):
            command.downgrade(config, "20260808_02")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_03"
        assert connection.exec_driver_sql(
            "SELECT terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).scalar_one() == _canonical_integral(2)
        assert connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='managed_orders'"
        ).scalar_one() == before_schema


@pytest.mark.parametrize(
    "mutation",
    ["malformed", "negative", "above_requested", "below_filled", "nonterminal"],
)
def test_terminal_fill_quantity_database_constraints_fail_closed(
    tmp_path, mutation
):
    database = Database(f"sqlite:///{tmp_path / f'terminal-cap-{mutation}.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        insert_execution_order_fixture(
            connection,
            filled=2 if mutation == "below_filled" else 0,
        )
        statement = "UPDATE managed_orders SET terminal_fill_quantity=? WHERE id=1"
        parameters = {
            "malformed": ("1",),
            "negative": ("0999999999999999998.999999999999999999",),
            "above_requested": (_canonical_integral(4),),
            "below_filled": (_canonical_integral(1),),
            "nonterminal": (_canonical_integral(1),),
        }[mutation]
        if mutation == "nonterminal":
            statement = (
                "UPDATE managed_orders SET status='open', "
                "terminal_fill_quantity=? WHERE id=1"
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(statement, parameters)
        assert connection.exec_driver_sql(
            "SELECT terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).scalar_one_or_none() is None


def test_terminal_fill_guard_upgrade_rejects_fractional_cap_before_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'fractional-cap-preflight.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        insert_execution_order_fixture(connection)
        fractional = "1000000000000000001.500000000000000000"
        connection.exec_driver_sql(
            "UPDATE managed_orders SET terminal_fill_quantity=? WHERE id=1",
            (fractional,),
        )
        before_schema = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='managed_orders'"
        ).scalar_one()

        with pytest.raises(RuntimeError, match="fractional.*manual Gate reconciliation"):
            command.upgrade(config, "20260808_04")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_03"
        assert connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='managed_orders'"
        ).scalar_one() == before_schema
        assert "terminal_fill_guard" not in {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }


def test_terminal_fill_guard_down_up_preserves_valid_terminal_cap(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'terminal-guard-down-up.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_03")
        insert_execution_order_fixture(connection)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET terminal_fill_quantity=? WHERE id=1",
            (_canonical_integral(2),),
        )
        command.upgrade(config, "20260808_04")
        assert terminal_fill_guard_schema_mismatch(connection) is None

        command.downgrade(config, "20260808_03")
        assert "terminal_fill_guard" not in {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }
        assert connection.exec_driver_sql(
            "SELECT status, terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).one() == ("canceled", _canonical_integral(2))

        command.upgrade(config, "20260808_04")
        assert terminal_fill_guard_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT status, terminal_fill_quantity, terminal_fill_guard "
            "FROM managed_orders WHERE id=1"
        ).one() == ("canceled", _canonical_integral(2), 1)


@pytest.mark.parametrize(
    ("mutation", "statement", "parameters"),
    [
        (
            "fractional",
            "UPDATE managed_orders SET status='canceled', terminal_fill_quantity=? WHERE id=1",
            ("1000000000000000001.500000000000000000",),
        ),
        (
            "terminal_null",
            "UPDATE managed_orders SET status='canceled' WHERE id=1",
            (),
        ),
        (
            "nonterminal_cap",
            "UPDATE managed_orders SET terminal_fill_quantity=? WHERE id=1",
            (_canonical_integral(1),),
        ),
    ],
)
def test_terminal_fill_guard_database_constraints_fail_closed(
    tmp_path, mutation, statement, parameters
):
    database = Database(f"sqlite:///{tmp_path / f'terminal-guard-{mutation}.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        insert_execution_order_fixture(connection, status="open")
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(statement, parameters)
        assert connection.exec_driver_sql(
            "SELECT status, terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).one() == ("open", None)


@pytest.mark.parametrize(
    ("authorized", "accepted"),
    [
        ("1000000000000000001.000000000000000000", True),
        ("1000000000000000000.000000000000000000", False),
        ("0999999999999999998.999999999999999999", False),
        ("1000000000000000001.500000000000000000", False),
        ("1", False),
    ],
)
def test_dynamic_full_close_authorized_max_raw_constraints(
    tmp_path, authorized, accepted
):
    database = Database(f"sqlite:///{tmp_path / f'dynamic-auth-{accepted}-{authorized[:3]}.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        insert_execution_order_fixture(connection, status="open", requested=1)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET kind='price_triggered', "
            "purpose='take_profit', reduce_only=1, trigger_price=? WHERE id=1",
            (_canonical_integral(100),),
        )
        statement = (
            "UPDATE managed_orders SET dynamic_full_close=1, "
            "authorized_max_quantity=? WHERE id=1"
        )
        if accepted:
            connection.exec_driver_sql(statement, (authorized,))
            assert connection.exec_driver_sql(
                "SELECT dynamic_full_close, authorized_max_quantity "
                "FROM managed_orders WHERE id=1"
            ).one() == (1, authorized)
        else:
            with pytest.raises(IntegrityError):
                connection.exec_driver_sql(statement, (authorized,))


def test_dynamic_full_close_database_allows_only_filled_quantity_convergence(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'dynamic-convergence.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        insert_execution_order_fixture(connection, status="open", requested=5)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET kind='price_triggered', "
            "purpose='take_profit', reduce_only=1, trigger_price=?, "
            "dynamic_full_close=1, authorized_max_quantity=? WHERE id=1",
            (_canonical_integral(100), _canonical_integral(5)),
        )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "UPDATE managed_orders SET requested_quantity=? WHERE id=1",
                (_canonical_integral(3),),
            )
        connection.exec_driver_sql(
            "UPDATE managed_orders SET status='filled', requested_quantity=?, "
            "terminal_fill_quantity=? WHERE id=1",
            (_canonical_integral(3), _canonical_integral(3)),
        )
        assert connection.exec_driver_sql(
            "SELECT status, requested_quantity, authorized_max_quantity, "
            "terminal_fill_quantity FROM managed_orders WHERE id=1"
        ).one() == (
            "filled",
            _canonical_integral(3),
            _canonical_integral(5),
            _canonical_integral(3),
        )


def test_dynamic_full_close_revision_04_down_up_preserves_static_order_and_topology(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'dynamic-down-up.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_04")
        insert_execution_order_fixture(connection, status="open")
        before_topology = connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('index', 'trigger') AND tbl_name IN "
            "('managed_orders', 'strategy_runs', 'api_connections') "
            "ORDER BY type, name"
        ).all()

        command.upgrade(config, "20260808_05")
        assert dynamic_full_close_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT dynamic_full_close, authorized_max_quantity, "
            "dynamic_full_close_guard FROM managed_orders WHERE id=1"
        ).one() == (0, None, 1)
        assert connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('index', 'trigger') AND tbl_name IN "
            "('managed_orders', 'strategy_runs', 'api_connections') "
            "ORDER BY type, name"
        ).all() == before_topology

        command.downgrade(config, "20260808_04")
        assert terminal_fill_guard_schema_mismatch(connection) is None
        assert "dynamic_full_close" not in {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }
        assert connection.exec_driver_sql(
            "SELECT status, requested_quantity FROM managed_orders WHERE id=1"
        ).one() == ("open", _canonical_integral(3))

        command.upgrade(config, "20260808_05")
        assert dynamic_full_close_schema_mismatch(connection) is None


def test_dynamic_full_close_downgrade_blocks_before_any_column_loss(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'dynamic-downgrade-block.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        insert_execution_order_fixture(connection, status="open", requested=1)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET kind='price_triggered', "
            "purpose='take_profit', reduce_only=1, trigger_price=?, "
            "dynamic_full_close=1, authorized_max_quantity=? WHERE id=1",
            (_canonical_integral(100), _canonical_integral(1)),
        )
        with pytest.raises(RuntimeError, match="manual Gate reconciliation"):
            command.downgrade(config, "20260808_04")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_05"
        assert {"dynamic_full_close", "authorized_max_quantity"} <= {
            row[1]
            for row in connection.exec_driver_sql("PRAGMA table_info(managed_orders)")
        }


def _insert_price_intent_link_fixture_05(
    connection, *, payload_json: str | None = None, side: str = "long"
) -> None:
    insert_execution_order_fixture(connection, status="open", requested=2)
    connection.exec_driver_sql(
        "UPDATE managed_orders SET kind='price_triggered', purpose='replenishment', "
        "trigger_price=? WHERE id=1",
        (_canonical_integral(101),),
    )
    payload_json = payload_json or json.dumps({"managed_order_id": 1})
    connection.exec_driver_sql(
        "INSERT INTO execution_intents "
        "(id, run_id, side, kind, idempotency_key, payload_json) VALUES "
        "(1, 1, ?, 'create_price_triggered', 'price-link-create-1', ?)",
        (side, payload_json),
    )


def _sqlite_table_shape(connection, table_name: str):
    return (
        tuple(connection.exec_driver_sql(f"PRAGMA table_info({table_name})").all()),
        tuple(
            connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master WHERE tbl_name=? "
                "AND type IN ('index', 'trigger') ORDER BY type, name",
                (table_name,),
            ).all()
        ),
    )
def test_price_intent_link_revision_backfills_05_payload_and_guards_raw_bypasses(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'price-link-backfill.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_06")
        assert price_intent_link_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT managed_order_id, managed_order_link_guard "
            "FROM execution_intents WHERE id=1"
        ).one() == (1, 1)

        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO execution_intents "
                "(run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
                "VALUES (1, 'long', 'create_price_triggered', 'null-link', '{}', NULL)"
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO execution_intents "
                "(run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
                "VALUES (1, 'long', 'preflight', 'generic-link', '{}', 1)"
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "UPDATE managed_orders SET gate_order_id='88' WHERE id=1"
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO managed_orders "
                "(id, run_id, side_cycle_id, side, source_namespace, purpose, kind, "
                "client_tag, status, requested_quantity, trigger_price) VALUES "
                "(2, 1, 1, 'long', 'terminal.cap.namespace', 'replenishment', "
                "'price_triggered', 't-second-active-price', 'prepared', ?, ?)",
                (_canonical_integral(2), _canonical_integral(102)),
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO execution_intents "
                "(run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
                "VALUES (1, 'long', 'create_price_triggered', 'missing-order', '{}', 999)"
            )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql("DELETE FROM managed_orders WHERE id=1")


@pytest.mark.parametrize(
    ("payload_json", "side"),
    [
        ("{", "long"),
        ("[]", "long"),
        ("{}", "long"),
        ('{"managed_order_id":999}', "long"),
        ('{"managed_order_id":1}', "short"),
        ('{"managed_order_id":true}', "long"),
    ],
)
def test_price_intent_link_backfill_fails_before_any_ddl(
    tmp_path, payload_json, side
):
    database = Database(f"sqlite:///{tmp_path / f'bad-price-link-{abs(hash((payload_json, side)))}.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(
            connection, payload_json=payload_json, side=side
        )
        columns_before = {
            row[1] for row in connection.exec_driver_sql("PRAGMA table_info(execution_intents)")
        }
        with pytest.raises(RuntimeError, match="order link"):
            command.upgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_05"
        assert {
            row[1] for row in connection.exec_driver_sql("PRAGMA table_info(execution_intents)")
        } == columns_before
        assert "managed_order_id" not in columns_before


def test_price_intent_link_duplicate_active_stream_fails_before_any_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'duplicate-active-05.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        connection.exec_driver_sql(
            "INSERT INTO managed_orders "
            "(id, run_id, side_cycle_id, side, source_namespace, purpose, kind, "
            "client_tag, status, requested_quantity, trigger_price) VALUES "
            "(2, 1, 1, 'long', 'terminal.cap.namespace', 'replenishment', "
            "'price_triggered', 't-duplicate-active', 'unknown', ?, ?)",
            (_canonical_integral(2), _canonical_integral(102)),
        )
        intent_shape = _sqlite_table_shape(connection, "execution_intents")
        order_shape = _sqlite_table_shape(connection, "managed_orders")
        with pytest.raises(RuntimeError, match="multiple active"):
            command.upgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_05"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape
        assert _sqlite_table_shape(connection, "managed_orders") == order_shape


def test_price_intent_link_orphan_child_fails_before_any_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'orphan-price-child-05.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        connection.exec_driver_sql(
            "UPDATE managed_orders SET gate_order_id='88', "
            "gate_order_id_format_version=1 WHERE id=1"
        )
        intent_shape = _sqlite_table_shape(connection, "execution_intents")
        order_shape = _sqlite_table_shape(connection, "managed_orders")
        with pytest.raises(RuntimeError, match="no durable parent"):
            command.upgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_05"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape
        assert _sqlite_table_shape(connection, "managed_orders") == order_shape


def test_price_intent_link_revision_06_down_up_rebackfills_without_order_loss(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'price-link-down-up.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        topology = connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master WHERE tbl_name='managed_orders' "
            "AND type IN ('index', 'trigger') ORDER BY type, name"
        ).all()
        command.upgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT managed_order_id FROM execution_intents WHERE id=1"
        ).scalar_one() == 1
        command.downgrade(config, "20260808_05")
        assert dynamic_full_close_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT status, kind FROM managed_orders WHERE id=1"
        ).one() == ("open", "price_triggered")
        assert connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master WHERE tbl_name='managed_orders' "
            "AND type IN ('index', 'trigger') ORDER BY type, name"
        ).all() == topology
        command.upgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT managed_order_id FROM execution_intents WHERE id=1"
        ).scalar_one() == 1
        assert price_intent_link_schema_mismatch(connection) is None


def _insert_price_cancel_intent_06(connection, *, intent_id: int, key: str) -> None:
    connection.exec_driver_sql(
        "INSERT INTO execution_intents "
        "(id, run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
        "VALUES (?, 1, 'long', 'cancel_price_triggered', ?, ?, 1)",
        (intent_id, key, json.dumps({"managed_order_id": 1})),
    )


def test_price_cancel_unique_revision_07_rejects_duplicates_before_any_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'duplicate-price-cancel-06.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_06")
        _insert_price_cancel_intent_06(connection, intent_id=2, key="cancel-first")
        _insert_price_cancel_intent_06(connection, intent_id=3, key="cancel-second")
        intent_shape = _sqlite_table_shape(connection, "execution_intents")

        with pytest.raises(RuntimeError, match="multiple durable cancel"):
            command.upgrade(config, "20260808_07")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_06"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape


def test_price_cancel_unique_revision_07_rejects_payload_column_link_divergence(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'payload-link-divergence-06.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_06")
        connection.exec_driver_sql(
            "UPDATE execution_intents SET payload_json=? WHERE id=1",
            (json.dumps({"managed_order_id": 999}),),
        )
        intent_shape = _sqlite_table_shape(connection, "execution_intents")

        with pytest.raises(RuntimeError, match="payload.*link|order link"):
            command.upgrade(config, "20260808_07")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_06"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape


def test_price_cancel_unique_revision_07_guards_raw_duplicate_and_uses_index(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'unique-price-cancel-07.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_07")
        _insert_price_cancel_intent_06(connection, intent_id=2, key="cancel-first")

        with pytest.raises(IntegrityError):
            _insert_price_cancel_intent_06(
                connection, intent_id=3, key="cancel-second"
            )

        plan = connection.exec_driver_sql(
            "EXPLAIN QUERY PLAN SELECT id FROM execution_intents "
            "WHERE managed_order_id=1 AND kind='cancel_price_triggered'"
        ).all()
        details = " ".join(str(row[-1]) for row in plan)
        assert "SEARCH execution_intents USING" in details
        assert "managed_order" in details
        assert "TEMP B-TREE" not in details


def test_price_cancel_unique_revision_07_also_guards_ordinary_cancel(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'unique-ordinary-cancel-07.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        insert_execution_order_fixture(connection, status="open", requested=2)
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json) VALUES "
            "(1, 1, 'long', 'create_ordinary', 'ordinary-create', ?)",
            (json.dumps({"managed_order_id": 1}),),
        )
        command.upgrade(config, "20260808_07")
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
            "VALUES (2, 1, 'long', 'cancel_ordinary', 'ordinary-cancel-first', ?, 1)",
            (json.dumps({"managed_order_id": 1}),),
        )
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO execution_intents "
                "(id, run_id, side, kind, idempotency_key, payload_json, managed_order_id) "
                "VALUES (3, 1, 'long', 'cancel_ordinary', 'ordinary-cancel-second', ?, 1)",
                (json.dumps({"managed_order_id": 1}),),
            )


def test_price_cancel_unique_revision_07_down_up_preserves_rows(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'price-cancel-down-up-07.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_06")
        _insert_price_cancel_intent_06(connection, intent_id=2, key="cancel-first")
        command.upgrade(config, "20260808_07")
        command.downgrade(config, "20260808_06")
        assert connection.exec_driver_sql(
            "SELECT idempotency_key FROM execution_intents WHERE id=2"
        ).scalar_one() == "cancel-first"
        _insert_price_cancel_intent_06(connection, intent_id=3, key="cancel-second")
        connection.exec_driver_sql("DELETE FROM execution_intents WHERE id=3")
        command.upgrade(config, "20260808_07")
        with pytest.raises(IntegrityError):
            _insert_price_cancel_intent_06(
                connection, intent_id=3, key="cancel-second"
            )


def test_head_downgrade_rejects_payload_link_corruption_before_any_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'corrupt-head-downgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_07")
        connection.exec_driver_sql(
            "UPDATE execution_intents SET payload_json=? WHERE id=1",
            (json.dumps({"managed_order_id": 999}),),
        )
        intent_shape = _sqlite_table_shape(connection, "execution_intents")
        order_shape = _sqlite_table_shape(connection, "managed_orders")
        row_before = connection.exec_driver_sql(
            "SELECT managed_order_id, payload_json FROM execution_intents WHERE id=1"
        ).one()

        with pytest.raises(RuntimeError, match="payload.*link|order link"):
            command.downgrade(config, "20260808_05")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_07"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape
        assert _sqlite_table_shape(connection, "managed_orders") == order_shape
        assert connection.exec_driver_sql(
            "SELECT managed_order_id, payload_json FROM execution_intents WHERE id=1"
        ).one() == row_before


def test_revision_06_downgrade_rejects_payload_link_corruption_before_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'corrupt-06-downgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_06")
        connection.exec_driver_sql(
            "UPDATE execution_intents SET payload_json=? WHERE id=1",
            (json.dumps({"managed_order_id": 999}),),
        )
        intent_shape = _sqlite_table_shape(connection, "execution_intents")

        with pytest.raises(RuntimeError, match="payload.*link|order link"):
            command.downgrade(config, "20260808_05")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_06"
        assert _sqlite_table_shape(connection, "execution_intents") == intent_shape


def test_clean_revision_07_down_to_05_and_back_preserves_rows(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'clean-07-05-07.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_05")
        _insert_price_intent_link_fixture_05(connection)
        command.upgrade(config, "20260808_07")
        command.downgrade(config, "20260808_05")
        assert dynamic_full_close_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT status, kind FROM managed_orders WHERE id=1"
        ).one() == ("open", "price_triggered")
        command.upgrade(config, "20260808_07")
        assert price_cancel_unique_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT managed_order_id FROM execution_intents WHERE id=1"
        ).scalar_one() == 1


def test_revision_06_backfill_uses_one_join_without_per_intent_order_lookup():
    revision_path = (
        Path(__file__).resolve().parents[1]
        / "alembic/versions/20260808_06_price_intent_links.py"
    )
    contents = revision_path.read_text(encoding="utf-8")

    assert "LEFT JOIN managed_orders" in contents
    assert "SELECT run_id, side, kind FROM managed_orders WHERE id=?" not in contents
    assert (
        "UPDATE execution_intents SET managed_order_id="
        "CAST(json_extract(payload_json, '$.managed_order_id') AS INTEGER)"
    ) in contents


@pytest.mark.parametrize("revision", ["20260806_00", "20260807_01"])
def test_ancestor_revisions_have_no_registered_sqlite_schema_objects(tmp_path, revision):
    database = Database(f"sqlite:///{tmp_path / f'{revision}.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, revision)
        assert connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('trigger', 'view')"
        ).all() == []


def test_execution_upgrade_preserves_real_baseline_rows_and_downgrade_removes_only_execution_tables(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-upgrade.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260806_00")
    with database.engine.begin() as connection:
        insert_readonly_strategy_fixture(
            connection,
            connection_name="baseline-before-execution",
            strategy_name="baseline strategy",
        )
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        assert trading_connection_schema_mismatch(connection) is None
        command.downgrade(config, "20260806_00")
        assert connection.exec_driver_sql(
            "SELECT 1 FROM sqlite_master WHERE type IN ('trigger', 'view')"
        ).first() is None
    assert set(inspect(database.engine).get_table_names()) == BASELINE_TABLE_NAMES | {"alembic_version"}
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT c.name FROM strategy_configs s JOIN api_connections c "
            "ON c.id=s.api_connection_id WHERE s.id=1"
        ).scalar_one() == "baseline-before-execution"
        assert connection.exec_driver_sql(
            "SELECT layer_no FROM replenishment_rules WHERE strategy_id=1"
        ).scalar_one() == 1
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )


def test_trading_revision_preserves_populated_execution_head_and_blocks_lossy_downgrade(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'populated-execution-head.db'}")
    config = _alembic_config(str(database.engine.url))
    timestamp = "2026-08-08 00:00:00.000000"
    canonical_one = "1000000000000000001.000000000000000000"
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260807_01")
        connection.exec_driver_sql(
            "INSERT INTO api_connections "
            "(id, name, environment, api_key_masked, api_key_encrypted, "
            "api_secret_encrypted, status, created_at, updated_at) "
            "VALUES (1, 'historical', 'testnet', 'MASK', 'cipher-key', "
            "'cipher-secret', 'valid', ?, ?)",
            (timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_configs "
            "(id, name, api_connection_id, symbol, settle, direction, cycle_mode, "
            "leverage, base_margin_usdt, opening_double_enabled, first_order_share, "
            "max_layers, risk_warning_layer, status, created_at, updated_at) "
            "VALUES (1, 'historical-strategy', 1, 'BTC_USDT', 'usdt', 'both', "
            "'single', 2, 2.5, 1, 0.1, 30, 10, 'draft', ?, ?)",
            (timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_runs "
            "(id, strategy_id, api_connection_id, environment, source_namespace, "
            "config_snapshot_json) VALUES "
            "(1, 1, 1, 'testnet', 'historical.namespace', '{}')"
        )
        connection.exec_driver_sql(
            "INSERT INTO side_cycles (id, run_id, side, cycle_no) "
            "VALUES (1, 1, 'long', 1)"
        )
        connection.exec_driver_sql(
            "INSERT INTO managed_orders "
            "(id, run_id, side_cycle_id, side, source_namespace, purpose, client_tag, "
            "gate_order_id, requested_quantity) VALUES "
            "(1, 1, 1, 'long', 'historical.namespace', 'initial', "
            "'t-historical-order', 'legacy-Gate-id', ?)",
            (canonical_one,),
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json, status, "
            "gate_order_id) VALUES "
            "(1, 1, 'long', 'create_order', 'legacy-intent', '{}', 'submitted', "
            "'legacy-Gate-id')"
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json, status) "
            "VALUES (2, 1, 'short', 'create_order', 'legacy-prepared-intent', "
            "'{}', 'prepared')"
        )
        command.upgrade(config, "head")
        assert trading_connection_schema_mismatch(connection) is None
        assert connection.exec_driver_sql(
            "SELECT purpose, account_identity FROM api_connections WHERE id=1"
        ).one() == ("read_only", None)
        assert connection.exec_driver_sql(
            "SELECT settle, contract FROM strategy_runs WHERE id=1"
        ).one() == ("usdt", "BTC_USDT")
        assert connection.exec_driver_sql(
            "SELECT kind, gate_order_id, gate_order_id_format_version, "
            "gate_price_order_id, version "
            "FROM managed_orders WHERE id=1"
        ).one() == ("ordinary", "legacy-Gate-id", 0, None, 1)
        orm_session = Session(bind=connection)
        legacy_order = orm_session.get(ManagedOrder, 1)
        assert legacy_order is not None
        assert legacy_order.gate_order_id == "legacy-Gate-id"
        assert legacy_order.gate_order_id_format_version == 0
        legacy_intent = orm_session.get(ExecutionIntent, 1)
        assert legacy_intent is not None
        assert legacy_intent.gate_order_id == "legacy-Gate-id"
        assert legacy_intent.gate_order_id_format_version == 0
        assert connection.exec_driver_sql(
            "SELECT status, gate_order_id, gate_order_id_format_version, error_code "
            "FROM execution_intents WHERE id=2"
        ).one() == ("prepared", None, None, None)
        orm_session.close()
        with pytest.raises(RuntimeError, match="immutable run identity"):
            command.downgrade(config, "20260807_01")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_02"


def test_trading_revision_rejects_invalid_run_identity_before_any_ddl(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'invalid-run-backfill.db'}")
    config = _alembic_config(str(database.engine.url))
    timestamp = "2026-08-08 00:00:00.000000"
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260807_01")
        connection.exec_driver_sql(
            "INSERT INTO api_connections "
            "(id, name, environment, api_key_masked, api_key_encrypted, "
            "api_secret_encrypted, status, created_at, updated_at) VALUES "
            "(1, 'invalid-run-parent', 'testnet', 'MASK', 'cipher-key', "
            "'cipher-secret', 'valid', ?, ?)",
            (timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_configs "
            "(id, name, api_connection_id, symbol, settle, direction, cycle_mode, "
            "leverage, base_margin_usdt, opening_double_enabled, first_order_share, "
            "max_layers, risk_warning_layer, status, created_at, updated_at) VALUES "
            "(1, 'invalid-run-strategy', 1, 'bad contract', 'usdt', 'both', "
            "'single', 2, 2.5, 1, 0.1, 30, 10, 'draft', ?, ?)",
            (timestamp, timestamp),
        )
        connection.exec_driver_sql(
            "INSERT INTO strategy_runs "
            "(id, strategy_id, api_connection_id, environment, source_namespace, "
            "config_snapshot_json) VALUES "
            "(1, 1, 1, 'testnet', 'invalid.backfill', '{}')"
        )
        before_schema = tuple(
            connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            ).all()
        )

        with pytest.raises(RuntimeError, match="backfill is invalid"):
            command.upgrade(config, "20260808_02")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260807_01"
        assert tuple(
            connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            ).all()
        ) == before_schema


def test_trading_revision_downgrade_preflight_preserves_schema_and_data_on_loss(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'blocked-downgrade.db'}")
    database.migrate()
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, "20260808_02")
    with database.session() as session:
        connection = ApiConnection(
            name="safe-read-only-parent",
            environment="testnet",
            purpose="read_only",
            account_identity=None,
            allowed_contracts_json="[]",
            api_key_masked="TEST••••KEY",
            api_key_encrypted="cipher-key-placeholder",
            api_secret_encrypted="cipher-secret-placeholder",
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO account_action_journal "
            "(api_connection_id, environment, account_identity, settle, contract, "
            "kind, idempotency_key, payload_json) VALUES (?, 'testnet', ?, 'usdt', "
            "'BTC_USDT', 'preflight', 'downgrade-sentinel', '{}')",
            (connection_id, "1" * 64),
        )
        before_schema = tuple(
            connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            ).all()
        )
        before_trigger_sql = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (STRATEGY_RUN_IDENTITY_TRIGGER,),
        ).scalar_one()
        config.attributes["connection"] = connection
        with pytest.raises(RuntimeError, match="downgrade blocked") as raised:
            command.downgrade(config, "20260807_01")
        assert "cipher" not in str(raised.value)
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_02"
        assert connection.exec_driver_sql(
            "SELECT idempotency_key FROM account_action_journal"
        ).scalar_one() == "downgrade-sentinel"
        assert tuple(
            connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            ).all()
        ) == before_schema
        assert connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (STRATEGY_RUN_IDENTITY_TRIGGER,),
        ).scalar_one() == before_trigger_sql


@pytest.mark.parametrize(
    "loss_kind",
    [
        "watermark",
        "lease",
        "trading_connection",
        "connection_identity",
        "connection_allowlist",
        "price_order_kind",
        "price_order_parent",
        "managed_order_version",
        "intent_dispatching",
        "intent_unknown",
        "intent_version",
    ],
)
def test_trading_revision_downgrade_blocks_every_non_lossless_state(
    tmp_path, loss_kind
):
    database = Database(f"sqlite:///{tmp_path / f'blocked-{loss_kind}.db'}")
    database.migrate()
    config = _alembic_config(str(database.engine.url))
    timestamp = "2026-08-08 00:00:00.000000"
    identity = "1" * 64
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO api_connections "
            "(id, name, environment, purpose, account_identity, allowed_contracts_json, "
            "api_key_masked, api_key_encrypted, api_secret_encrypted, status, "
            "created_at, updated_at) VALUES "
            "(1, 'downgrade-fixture', 'testnet', 'read_only', NULL, '[]', "
            "'MASK', 'cipher-key', 'cipher-secret', 'valid', ?, ?)",
            (timestamp, timestamp),
        )
        if loss_kind == "watermark":
            connection.exec_driver_sql(
                "INSERT INTO fill_watermarks "
                "(source_namespace, settle, last_gate_time, last_gate_trade_id, "
                "overlap_window_version) VALUES "
                "('gate:testnet:fixture:usdt', 'usdt', ?, '1', 1)",
                (timestamp,),
            )
        elif loss_kind == "lease":
            connection.exec_driver_sql(
                "INSERT INTO account_contract_execution_leases "
                "(environment, account_identity, settle, contract, holder_id, "
                "heartbeat_at, expires_at) VALUES "
                "('testnet', ?, 'usdt', 'BTC_USDT', 'worker', ?, ?)",
                (identity, timestamp, "2026-08-08 00:01:00.000000"),
            )
        elif loss_kind == "trading_connection":
            connection.exec_driver_sql(
                "UPDATE api_connections SET purpose='trading', account_identity=?, "
                "allowed_contracts_json='[\"BTC_USDT\"]' WHERE id=1",
                (identity,),
            )
        elif loss_kind == "connection_identity":
            connection.exec_driver_sql(
                "UPDATE api_connections SET account_identity=? WHERE id=1",
                (identity,),
            )
        elif loss_kind == "connection_allowlist":
            connection.exec_driver_sql(
                "UPDATE api_connections SET allowed_contracts_json='[\"BTC_USDT\"]' "
                "WHERE id=1"
            )
        else:
            connection.exec_driver_sql(
                "INSERT INTO strategy_configs "
                "(id, name, api_connection_id, symbol, settle, direction, cycle_mode, "
                "leverage, base_margin_usdt, opening_double_enabled, first_order_share, "
                "max_layers, risk_warning_layer, status, created_at, updated_at) "
                "VALUES (1, 'downgrade-strategy', 1, 'BTC_USDT', 'usdt', 'both', "
                "'single', 2, 2.5, 1, 0.1, 30, 10, 'draft', ?, ?)",
                (timestamp, timestamp),
            )
            connection.exec_driver_sql(
                "INSERT INTO strategy_runs "
                "(id, strategy_id, api_connection_id, environment, source_namespace, "
                "config_snapshot_json, settle, contract) VALUES "
                "(1, 1, 1, 'testnet', 'downgrade.namespace', '{}', "
                "'usdt', 'BTC_USDT')"
            )
            if loss_kind.startswith("price_order") or loss_kind == "managed_order_version":
                connection.exec_driver_sql(
                    "INSERT INTO side_cycles (id, run_id, side, cycle_no) "
                    "VALUES (1, 1, 'long', 1)"
                )
                parent = "'42'" if loss_kind == "price_order_parent" else "NULL"
                kind = "price_triggered" if loss_kind.startswith("price_order") else "ordinary"
                version = 2 if loss_kind == "managed_order_version" else 1
                connection.exec_driver_sql(
                    "INSERT INTO managed_orders "
                    "(id, run_id, side_cycle_id, side, source_namespace, purpose, kind, "
                    "client_tag, gate_price_order_id, requested_quantity, version) VALUES "
                    "(1, 1, 1, 'long', 'downgrade.namespace', 'initial', "
                    f"'{kind}', 't-downgrade-price', {parent}, "
                    f"'1000000000000000001.000000000000000000', {version})"
                )
            else:
                status_value = {
                    "intent_dispatching": "dispatching",
                    "intent_unknown": "unknown",
                    "intent_version": "prepared",
                }[loss_kind]
                version = 2 if loss_kind == "intent_version" else 1
                connection.exec_driver_sql(
                    "INSERT INTO execution_intents "
                    "(run_id, side, kind, idempotency_key, payload_json, status, version) "
                    "VALUES (1, 'long', 'create_order', ?, '{}', ?, ?)",
                    (f"downgrade-{loss_kind}", status_value, version),
                )
        config.attributes["connection"] = connection
        expected = {
            "managed_order_version": "managed order version",
            "intent_version": "execution intent version",
        }.get(loss_kind, "downgrade blocked")
        with pytest.raises(RuntimeError, match=expected):
            command.downgrade(config, "20260807_01")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260808_02"
        if loss_kind == "managed_order_version":
            assert connection.exec_driver_sql(
                "SELECT version FROM managed_orders WHERE id=1"
            ).scalar_one() == 2
        if loss_kind == "intent_version":
            assert connection.exec_driver_sql(
                "SELECT version FROM execution_intents WHERE run_id=1"
            ).scalar_one() == 2


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        ("DROP TABLE worker_leases", "table-set"),
        ("CREATE VIEW execution_probe AS SELECT id FROM strategy_runs", "schema-objects"),
        ("CREATE TRIGGER execution_probe AFTER INSERT ON strategy_runs BEGIN SELECT 1; END", "schema-objects"),
    ],
)
def test_execution_frozen_validator_rejects_missing_tables_and_extra_sqlite_objects(tmp_path, statement, expected):
    database = Database(f"sqlite:///{tmp_path / 'frozen-execution.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        connection.exec_driver_sql(statement)
        assert trading_connection_schema_mismatch(connection) == expected


@pytest.mark.parametrize(
    ("object_type", "name", "table_name", "sql"),
    [
        (
            "trigger",
            "sqlite_tampered_trigger",
            "strategy_runs",
            "CREATE TRIGGER sqlite_tampered_trigger AFTER INSERT ON strategy_runs "
            "BEGIN SELECT 1; END",
        ),
        (
            "view",
            "sqlite_tampered_view",
            "sqlite_tampered_view",
            "CREATE VIEW sqlite_tampered_view AS SELECT id FROM strategy_runs",
        ),
    ],
)
def test_trading_validator_rejects_sqlite_prefix_schema_objects(
    tmp_path, object_type, name, table_name, sql
):
    database = Database(f"sqlite:///{tmp_path / f'{object_type}-prefix.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql) "
            "VALUES (?, ?, ?, 0, ?)",
            (object_type, name, table_name, sql),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        assert connection.exec_driver_sql(
            "SELECT type, name FROM sqlite_master WHERE type=? AND name=?",
            (object_type, name),
        ).one() == (object_type, name)

        assert trading_connection_schema_mismatch(connection) == "schema-objects"


@pytest.mark.parametrize(
    ("trigger_name", "body_text", "when_text"),
    [
        (
            STRATEGY_RUN_IDENTITY_TRIGGER,
            "strategy run execution identity is immutable",
            "OLD.contract IS NOT NEW.contract",
        ),
        (
            CONNECTION_IDENTITY_TRIGGER,
            "referenced connection execution identity is immutable",
            "OLD.account_identity IS NOT NEW.account_identity",
        ),
    ],
)
@pytest.mark.parametrize("mutation", ["missing", "renamed", "body", "when"])
def test_trading_validator_requires_exact_immutable_identity_trigger(
    tmp_path, trigger_name, body_text, when_text, mutation
):
    database = Database(
        f"sqlite:///{tmp_path / f'{trigger_name}-{mutation}.db'}"
    )
    database.migrate()
    with database.engine.begin() as connection:
        trigger_sql = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (trigger_name,),
        ).scalar_one()
        if mutation == "missing":
            connection.exec_driver_sql(f'DROP TRIGGER "{trigger_name}"')
        elif mutation == "renamed":
            connection.exec_driver_sql(f'DROP TRIGGER "{trigger_name}"')
            connection.exec_driver_sql(
                trigger_sql.replace(
                    trigger_name,
                    f"{trigger_name}_renamed",
                    1,
                )
            )
        else:
            old = (
                f"SELECT RAISE(ABORT, '{body_text}')"
                if mutation == "body"
                else when_text
            )
            new = (
                "SELECT RAISE(ABORT, 'tampered trigger body')"
                if mutation == "body"
                else "OLD.contract IS NEW.contract"
            )
            schema_version = connection.exec_driver_sql(
                "PRAGMA schema_version"
            ).scalar_one()
            connection.exec_driver_sql("PRAGMA writable_schema=ON")
            connection.exec_driver_sql(
                "UPDATE sqlite_master SET sql=replace(sql, ?, ?) "
                "WHERE type='trigger' AND name=?",
                (old, new, trigger_name),
            )
            connection.exec_driver_sql("PRAGMA writable_schema=OFF")
            connection.exec_driver_sql(f"PRAGMA schema_version={schema_version + 1}")

        assert trading_connection_schema_mismatch(connection) == "schema-objects"


def test_execution_frozen_validator_rejects_missing_index_without_exposing_stored_data(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-index.db'}")
    database.migrate()
    with database.session() as session:
        session.add(
            ApiConnection(
                name="validator-sentinel",
                environment="testnet",
                api_key_masked="TEST••••KEY",
                api_key_encrypted="private-sentinel-key",
                api_secret_encrypted="private-sentinel-secret",
            )
        )
        session.commit()
    with database.engine.begin() as connection:
        connection.exec_driver_sql("DROP INDEX ix_managed_orders_gate_order_id")
        assert trading_connection_schema_mismatch(connection) == "indexes"

    with pytest.raises(RuntimeError, match=r"registered revision validator \(indexes\)") as error:
        database.migrate()
    assert "private-sentinel" not in str(error.value)


def test_execution_frozen_validator_rejects_tampered_check_constraint(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'execution-check.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace("
            "sql, \"CHECK (substr(quantity, 1, 1) = '1' AND quantity <> '1000000000000000000.000000000000000000')\", "
            "\"CHECK (quantity <> '1000000000000000000.000000000000000000')\") "
            "WHERE type = 'table' AND name = 'execution_fills'"
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")

    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "check-constraints"


@pytest.mark.parametrize(
    ("table_name", "old", "new"),
    [
        ("strategy_runs", "DEFAULT 'starting'", "DEFAULT 'running'"),
        ("strategy_runs", "version INTEGER DEFAULT 1", "version INTEGER DEFAULT 2"),
        (
            "managed_orders",
            "reduce_only BOOLEAN DEFAULT (false)",
            "reduce_only BOOLEAN DEFAULT (true)",
        ),
    ],
)
def test_execution_frozen_validator_rejects_tampered_server_default_and_migrate_fails_closed(
    tmp_path, table_name, old, new
):
    database = Database(f"sqlite:///{tmp_path / f'execution-default-{table_name}.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(sql, ?, ?) "
            "WHERE type = 'table' AND name = ?",
            (old, new, table_name),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")

    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "column-properties"
    with pytest.raises(RuntimeError, match=r"registered revision validator \(column-properties\)"):
        database.migrate()


def test_baseline_frozen_validator_rejects_tampered_server_default(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'baseline-default.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260806_00")
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace("
            "sql, 'password_hash VARCHAR(512) NOT NULL', "
            "'password_hash VARCHAR(512) DEFAULT ''changed'' NOT NULL') "
            "WHERE type = 'table' AND name = 'users'"
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")

    with database.engine.connect() as connection:
        assert readonly_baseline_schema_mismatch(connection) == "column-properties"
    with pytest.raises(RuntimeError, match=r"registered revision validator \(column-properties\)"):
        database.migrate()


def test_server_default_fingerprint_normalizes_sqlite_equivalents():
    boolean = Boolean()
    assert _server_default_fingerprint("(FALSE)", boolean) == _server_default_fingerprint("0", boolean)
    assert _server_default_fingerprint("(TRUE)", boolean) == _server_default_fingerprint("1", boolean)
    assert _server_default_fingerprint("((CURRENT_TIMESTAMP))", String()) == _server_default_fingerprint("CURRENT_TIMESTAMP", String())
    assert _server_default_fingerprint('(\"starting\")', String()) == _server_default_fingerprint("'starting'", String())
    assert _server_default_fingerprint("coalesce('a')", String()) != _server_default_fingerprint("coalesce('A')", String())


@pytest.mark.parametrize(
    ("kind", "expected"),
    [("nocase", "column-properties"), ("deferred", "foreign-keys"), ("without-rowid", "table-options")],
)
def test_execution_frozen_validator_rejects_sqlite_only_schema_tampering(tmp_path, kind, expected):
    database = Database(f"sqlite:///{tmp_path / f'sqlite-ddl-{kind}.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        if kind == "nocase":
            connection.exec_driver_sql(
                "UPDATE sqlite_master SET sql = replace(sql, 'environment VARCHAR(16) NOT NULL', "
                "'environment VARCHAR(16) COLLATE NOCASE NOT NULL') "
                "WHERE type = 'table' AND name = 'strategy_runs'"
            )
        elif kind == "deferred":
            connection.exec_driver_sql(
                "UPDATE sqlite_master SET sql = replace(sql, 'ON DELETE CASCADE', "
                "'ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED') "
                "WHERE type = 'table' AND name = 'side_cycles'"
            )
        else:
            connection.exec_driver_sql(
                "UPDATE sqlite_master SET sql = sql || ' WITHOUT ROWID' "
                "WHERE type = 'table' AND name = 'worker_leases'"
            )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == expected


def test_execution_frozen_validator_binds_deferred_options_to_the_correct_foreign_key(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'deferred-fk-owner.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(replace(sql, "
            "'ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED', 'ON DELETE NO ACTION'), "
            "'FOREIGN KEY(side_cycle_id) REFERENCES side_cycles (id) ON DELETE CASCADE', "
            "'FOREIGN KEY(side_cycle_id) REFERENCES side_cycles (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED') "
            "WHERE type = 'table' AND name = 'virtual_batches'"
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "foreign-keys"


def test_execution_frozen_validator_distinguishes_not_deferrable_fallback(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'not-deferrable.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(sql, 'DEFERRABLE INITIALLY DEFERRED', 'NOT DEFERRABLE') "
            "WHERE type = 'table' AND name = 'virtual_batches'"
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "foreign-keys"


@pytest.mark.parametrize("not_deferrable", ["NOT DEFERRABLE", "NOT\tDEFERRABLE", "NOT\n  DEFERRABLE"])
def test_execution_frozen_validator_normalizes_not_deferrable_whitespace(tmp_path, not_deferrable):
    database = Database(f"sqlite:///{tmp_path / 'not-deferrable-whitespace.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(sql, 'DEFERRABLE INITIALLY DEFERRED', ?) "
            "WHERE type = 'table' AND name = 'virtual_batches'",
            (f"{not_deferrable} INITIALLY DEFERRED",),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "foreign-keys"


@pytest.mark.parametrize(
    "comment",
    ["/* timing bypass */", "-- timing bypass\n"],
)
def test_execution_frozen_validator_rejects_fk_timing_comments_fail_closed(tmp_path, comment):
    database = Database(f"sqlite:///{tmp_path / 'fk-timing-comment.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(sql, 'DEFERRABLE INITIALLY DEFERRED', ?) "
            "WHERE type = 'table' AND name = 'virtual_batches'",
            (f"NOT{comment}DEFERRABLE INITIALLY DEFERRED",),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    with database.engine.connect() as connection:
        assert trading_connection_schema_mismatch(connection) == "schema-comments"


@pytest.mark.parametrize("comment", ["/* collation bypass */", "-- collation bypass\n"])
@pytest.mark.parametrize("revision", ["20260806_00", "head"])
def test_frozen_validators_reject_comments_in_baseline_table_ddl(tmp_path, comment, revision):
    database = Database(f"sqlite:///{tmp_path / f'baseline-comment-{revision}.db'}")
    if revision == "20260806_00":
        config = _alembic_config(str(database.engine.url))
        with database.engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, revision)
    else:
        database.migrate()
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = replace(sql, 'environment VARCHAR(16) NOT NULL', ?) "
            "WHERE type = 'table' AND name = 'api_connections'",
            (f"environment VARCHAR(16) COLLATE{comment}NOCASE NOT NULL",),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version = {schema_version + 1}")
    validator = (
        readonly_baseline_schema_mismatch
        if revision == "20260806_00"
        else trading_connection_schema_mismatch
    )
    with database.engine.connect() as connection:
        assert validator(connection) == "schema-comments"


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE example (value TEXT DEFAULT '-- not a comment')",
        "CREATE TABLE example (value TEXT DEFAULT 'escaped ''-- still not a comment''')",
    ],
)
def test_sqlite_ddl_comment_scanner_ignores_single_quoted_literals(sql):
    assert _sqlite_sql_has_comment_outside_string_literal(sql) is False


def test_sqlite_migration_failure_rolls_back_all_ddl_and_retries(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'atomic-migration.db'}")
    config = _alembic_config(str(database.engine.url))
    config.attributes["test_fail_after_execution_table"] = "managed_orders"
    with pytest.raises(RuntimeError, match="injected migration failure"):
        with database.engine.connect() as connection:
            connection.info["migration_transaction"] = True
            with connection.begin():
                config.attributes["connection"] = connection
                command.upgrade(config, "head")
    assert inspect(database.engine).get_table_names() == []
    database.migrate()
    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )


@pytest.mark.parametrize(
    "revision_name",
    [
        "20260807_01_execution_foundation.py",
        "20260808_02_trading_connection_purpose.py",
        "20260808_03_terminal_fill_quantity.py",
        "20260808_04_terminal_fill_guard.py",
        "20260808_05_dynamic_full_close.py",
        "20260808_06_price_intent_links.py",
        "20260808_07_price_cancel_unique.py",
        "20260808_08_fill_recovery_indexes.py",
        "20260809_09_pushplus_notifications.py",
        "20260810_10_worker_runtime_status.py",
        "20260811_11_execution_worker.py",
        "20260811_12_position_audit_snapshots.py",
        "20260814_13_rounded_aggregate_base.py",
        "20260821_14_cross_aggregate_foundation.py",
        "20260821_15_dynamic_cross_aggregate.py",
        "20260822_16_position_audit_execution_reasons.py",
        "20260825_17_cross_aggregate_reference_identity.py",
        "20260825_18_strategy_groups.py",
        "20260825_19_cross_symbol_aggregates.py",
        "20260827_20_take_profit_peak_price.py",
        "20260828_20_target_selection_seed.py",
        "20260829_21_target_selection_material.py",
        "20260829_22_cross_symbol_allocation_plans.py",
        "20260829_23_market_engine_recovery_batches.py",
        "20260831_24_price_depth_layers.py",
    ],
)
def test_execution_revision_is_self_contained_and_does_not_import_application_schema(revision_name):
    revision_path = Path(__file__).resolve().parents[1] / "alembic/versions" / revision_name
    contents = revision_path.read_text(encoding="utf-8")

    assert "app.core.schema_compat" not in contents
    assert "app.models" not in contents
    assert "op." in contents


def test_cross_symbol_allocation_plan_revision_backfills_and_round_trips(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'allocation-plan-roundtrip.db'}")
    database.migrate()
    config = _alembic_config(str(database.engine.url))
    applied = _canonical_integral(2)
    with database.engine.connect() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, "20260829_21")
        connection.commit()
        raw_connection = connection.connection.driver_connection
        raw_connection.execute("PRAGMA foreign_keys=OFF")
        assert raw_connection.execute("PRAGMA foreign_keys").fetchone() == (0,)
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_batch_allocations "
            "(id, aggregate_group_id, leg_id, batch_id, applied_quantity) "
            "VALUES (1, 11, 12, 13, ?)",
            (applied,),
        )
        connection.commit()

        command.upgrade(config, "20260829_22")
        assert connection.exec_driver_sql(
            "SELECT planned_quantity, applied_quantity "
            "FROM cross_symbol_batch_allocations WHERE id=1"
        ).one() == (applied, applied)
        connection.commit()

        command.downgrade(config, "20260829_21")
        assert "planned_quantity" not in {
            item["name"]
            for item in inspect(connection).get_columns(
                "cross_symbol_batch_allocations"
            )
        }
        assert connection.exec_driver_sql(
            "SELECT applied_quantity FROM cross_symbol_batch_allocations WHERE id=1"
        ).scalar_one() == applied


def test_cross_symbol_allocation_plan_downgrade_refuses_unapplied_plan(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'allocation-plan-blocked.db'}")
    database.migrate()
    config = _alembic_config(str(database.engine.url))
    planned = _canonical_integral(2)
    applied = _canonical_integral(0)
    with database.engine.connect() as connection:
        connection.commit()
        raw_connection = connection.connection.driver_connection
        raw_connection.execute("PRAGMA foreign_keys=OFF")
        assert raw_connection.execute("PRAGMA foreign_keys").fetchone() == (0,)
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_batch_allocations "
            "(id, aggregate_group_id, leg_id, batch_id, planned_quantity, applied_quantity) "
            "VALUES (1, 11, 12, 13, ?, ?)",
            (planned, applied),
        )
        connection.commit()
        config.attributes["connection"] = connection

        with pytest.raises(
            RuntimeError,
            match="allocation plans must be fully applied before downgrade",
        ):
            command.downgrade(config, "20260829_21")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260904_25"
        assert "planned_quantity" in {
            item["name"]
            for item in inspect(connection).get_columns(
                "cross_symbol_batch_allocations"
            )
        }
        assert connection.exec_driver_sql(
            "SELECT planned_quantity, applied_quantity "
            "FROM cross_symbol_batch_allocations WHERE id=1"
        ).one() == (planned, applied)


def test_market_engine_recovery_revision_creates_durable_batch_items_and_round_trips(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'market-engine-recovery.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260829_22")
        assert not {
            "market_engine_recovery_outcomes",
            "market_engine_recovery_batches",
            "market_engine_recovery_items",
        } & set(inspect(connection).get_table_names())

        command.upgrade(config, "20260829_23")
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260829_23"
        assert {
            "market_engine_recovery_outcomes",
            "market_engine_recovery_batches",
            "market_engine_recovery_items",
        } <= set(inspect(connection).get_table_names())
        assert {
            "strategy_group_id",
            "engine_generation",
            "event_identity",
            "request_id",
            "expected_config_version",
            "expected_state_version",
            "snapshot_engine_generation",
            "snapshot_config_version",
            "snapshot_state_version",
            "status",
            "version",
        } <= {
            item["name"]
            for item in inspect(connection).get_columns(
                "market_engine_recovery_batches"
            )
        }
        assert {
            "strategy_group_id",
            "source_engine_generation",
            "run_id",
            "candidate_intent_id",
            "managed_order_id",
            "outcome_kind",
            "outcome_identity",
            "cumulative_quantity",
            "terminal",
            "aggregate_kind",
            "aggregate_group_id",
            "post_position_version",
            "post_state_version",
            "receipt_payload_json",
            "incremental_request_message_id",
            "status",
        } <= {
            item["name"]
            for item in inspect(connection).get_columns(
                "market_engine_recovery_outcomes"
            )
        }
        assert {"recovery_batch_id", "outcome_id", "status"} <= {
            item["name"]
            for item in inspect(connection).get_columns(
                "market_engine_recovery_items"
            )
        }
        outcome_uniques = {
            tuple(item["column_names"])
            for item in inspect(connection).get_unique_constraints(
                "market_engine_recovery_outcomes"
            )
        }
        item_uniques = {
            tuple(item["column_names"])
            for item in inspect(connection).get_unique_constraints(
                "market_engine_recovery_items"
            )
        }
        assert ("outcome_identity",) in outcome_uniques
        assert ("outcome_id",) in item_uniques

        command.downgrade(config, "20260829_22")
        assert not {
            "market_engine_recovery_outcomes",
            "market_engine_recovery_batches",
            "market_engine_recovery_items",
        } & set(inspect(connection).get_table_names())


def test_price_depth_revision_preserves_rebuilt_parent_dependents(tmp_path):
    """Recreating parent tables must not cascade-delete durable execution state."""

    database = Database(f"sqlite:///{tmp_path / 'price-depth-dependents.db'}")
    config = _alembic_config(str(database.engine.url))
    one = _canonical_integral(1)
    zero = _canonical_integral(0)
    price = _canonical_integral(100)
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260825_17")
        insert_execution_order_fixture(
            connection,
            status="partially_filled",
            requested=3,
            filled=1,
        )
        command.upgrade(config, "20260829_23")
        connection.exec_driver_sql(
            "INSERT INTO virtual_batches "
            "(id, side_cycle_id, sequence_no, layer_no, source_order_id, "
            "original_quantity, remaining_quantity, average_price, opened_at) "
            "VALUES (1, 1, 1, 0, 1, ?, ?, ?, '2026-08-31 00:00:00.000000')",
            (one, one, price),
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_fills "
            "(id, managed_order_id, source_namespace, gate_trade_id, quantity, "
            "price, fee, occurred_at) VALUES "
            "(1, 1, 'terminal.cap.namespace', '9001', ?, ?, ?, "
            "'2026-08-31 00:00:00.000000')",
            (one, price, zero),
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_intents "
            "(id, run_id, side, kind, idempotency_key, payload_json, status, "
            "managed_order_id) VALUES "
            "(1, 1, 'long', 'create_ordinary', 'price-depth-dependent', "
            "'{\"managed_order_id\":1}', 'submitted', 1)"
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_cycle_runtime "
            "(side_cycle_id, rolling_base_batch_id, rolling_base_reference_quantity, "
            "rolling_base_reference_average_price, rolling_base_refill_order_id) "
            "VALUES (1, 1, ?, ?, 1)",
            (one, price),
        )
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_aggregate_groups "
            "(id, strategy_group_id, owner_symbol_id, source_symbol_id, "
            "target_symbol_id, source_run_id, source_cycle_id, source_batch_id, "
            "target_cycle_id, source_contract, source_side, target_contract, "
            "target_side, target_loss_layers, target_active_layers, "
            "target_reference_version, config_version, selection_version, "
            "selection_share, source_quantity, target_reference_quantity, "
            "source_entry_price, target_reference_price, "
            "source_contract_multiplier, target_contract_multiplier, "
            "raw_target_quantity, target_quantity, source_notional_usdt) "
            "VALUES (1, 1, 1, 1, 1, 1, 1, 1, 1, 'BTC_USDT', 'long', "
            "'BTC_USDT', 'long', 1, 1, 1, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (one, one, one, price, price, one, one, one, one, price),
        )
        connection.exec_driver_sql(
            "INSERT INTO group_target_selections "
            "(id, strategy_group_id, selected_symbol_id, selected_contract, "
            "selected_side, max_loss_layers, target_active_layers, "
            "candidate_digest, selection_seed, candidate_material, "
            "target_reference_version, version) VALUES "
            "(1, 1, 1, 'BTC_USDT', 'long', 1, 1, ?, 7, "
            "'BTC_USDT:long', 1, 3)",
            ("a" * 64,),
        )
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_aggregate_legs "
            "(id, aggregate_group_id, role, contract, side, cycle_id, "
            "planned_quantity, filled_quantity, client_tag) VALUES "
            "(1, 1, 'source', 'BTC_USDT', 'long', 1, ?, ?, 't-depth-source'), "
            "(2, 1, 'target', 'BTC_USDT', 'long', 1, ?, ?, 't-depth-target')",
            (one, zero, one, zero),
        )
        connection.exec_driver_sql(
            "INSERT INTO execution_quantity_locks "
            "(id, strategy_group_id, aggregate_group_id, cycle_id, role, "
            "contract, side, quantity, consumed_quantity) VALUES "
            "(1, 1, 1, 1, 'source', 'BTC_USDT', 'long', ?, ?), "
            "(2, 1, 1, 1, 'target', 'BTC_USDT', 'long', ?, ?)",
            (one, zero, one, zero),
        )
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_batch_allocations "
            "(id, aggregate_group_id, leg_id, batch_id, planned_quantity, "
            "applied_quantity) VALUES (1, 1, 1, 1, ?, ?)",
            (one, one),
        )
        connection.exec_driver_sql(
            "INSERT INTO cross_symbol_leg_fills "
            "(id, aggregate_group_id, leg_id, source_namespace, fill_id, "
            "quantity, price) VALUES "
            "(1, 1, 1, 'terminal.cap.namespace', 'leg-fill-1', ?, ?)",
            (one, price),
        )
        connection.exec_driver_sql(
            "INSERT INTO market_engine_recovery_outcomes "
            "(id, strategy_group_id, source_engine_generation, run_id, "
            "candidate_intent_id, managed_order_id, outcome_kind, "
            "outcome_identity, cumulative_quantity, terminal, "
            "post_position_version, post_state_version, status) VALUES "
            "(1, 1, 'depth-engine', 1, 1, 1, 'fill', "
            "'order:1:kind:fill:cumulative:1:terminal:1', ?, 1, 2, 3, "
            "'snapshot_absorbed')",
            (one,),
        )

        preserved_tables = (
            "managed_orders",
            "group_target_selections",
            "cross_symbol_aggregate_groups",
            "execution_fills",
            "execution_cycle_runtime",
            "cross_symbol_aggregate_legs",
            "execution_quantity_locks",
            "cross_symbol_batch_allocations",
            "cross_symbol_leg_fills",
            "virtual_batches",
            "execution_intents",
            "market_engine_recovery_outcomes",
        )

        def durable_rows():
            return {
                table_name: connection.exec_driver_sql(
                    f"SELECT * FROM {table_name} ORDER BY id"
                ).all()
                for table_name in preserved_tables
            }

        before = durable_rows()

        command.upgrade(config, "20260831_24")

        assert durable_rows() == before
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [
            ("ok",)
        ]

        command.downgrade(config, "20260829_23")

        assert durable_rows() == before
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [
            ("ok",)
        ]

        command.upgrade(config, "20260831_24")

        assert durable_rows() == before
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        assert connection.exec_driver_sql("PRAGMA integrity_check").all() == [
            ("ok",)
        ]


@pytest.mark.parametrize(
    "blocked_state",
    ("pending", "incremental_claimed", "batch_claimed", "pending_batch"),
)
def test_market_engine_recovery_downgrade_refuses_unabsorbed_work_without_ddl_change(
    tmp_path,
    blocked_state,
) -> None:
    database = Database(
        f"sqlite:///{tmp_path / f'market-engine-recovery-{blocked_state}.db'}"
    )
    database.migrate()
    config = _alembic_config(str(database.engine.url))
    with database.engine.connect() as connection:
        connection.commit()
        raw_connection = connection.connection.driver_connection
        raw_connection.execute("PRAGMA foreign_keys=OFF")
        assert raw_connection.execute("PRAGMA foreign_keys").fetchone() == (0,)
        if blocked_state == "pending_batch":
            connection.exec_driver_sql(
                "INSERT INTO market_engine_recovery_batches "
                "(id, strategy_group_id, engine_generation, event_identity, "
                "request_id, expected_config_version, expected_state_version, status) "
                "VALUES (1, 1, 'gen-downgrade', 'event-downgrade', "
                "'request-downgrade', 1, 1, 'pending')"
            )
        else:
            connection.exec_driver_sql(
                "INSERT INTO market_engine_recovery_outcomes "
                "(id, strategy_group_id, source_engine_generation, run_id, "
                "candidate_intent_id, managed_order_id, outcome_kind, "
                "outcome_identity, cumulative_quantity, terminal, "
                "post_position_version, post_state_version, status) "
                "VALUES (1, 1, 'gen-downgrade', 1, 1, 1, 'fill', "
                "'order:1:kind:fill:cumulative:1:terminal:1', ?, 1, 2, 2, ?)",
                (_canonical_integral(1), blocked_state),
            )
        connection.commit()
        config.attributes["connection"] = connection

        with pytest.raises(
            RuntimeError,
            match="market-engine recovery work must be absorbed before downgrade",
        ):
            command.downgrade(config, "20260829_22")

        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260904_25"
        assert {
            "market_engine_recovery_outcomes",
            "market_engine_recovery_batches",
            "market_engine_recovery_items",
        } <= set(inspect(connection).get_table_names())
        if blocked_state == "pending_batch":
            assert connection.exec_driver_sql(
                "SELECT status FROM market_engine_recovery_batches WHERE id=1"
            ).scalar_one() == "pending"
        else:
            assert connection.exec_driver_sql(
                "SELECT status FROM market_engine_recovery_outcomes WHERE id=1"
            ).scalar_one() == blocked_state

def test_migrate_stamps_complete_legacy_database_and_preserves_data(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'legacy.db'}")
    create_unversioned_readonly_baseline(database)
    with database.engine.begin() as connection:
        now = datetime(2026, 8, 8, tzinfo=timezone.utc)
        connection.execute(
            READONLY_BASELINE_METADATA.tables["users"].insert().values(
                id=1,
                password_hash="legacy-password-hash-placeholder",
                created_at=now,
                updated_at=now,
            )
        )
        insert_readonly_strategy_fixture(
            connection,
            connection_name="Legacy Gate connection",
            strategy_name="Legacy strategy",
        )

    database.migrate()

    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )
    with database.session() as session:
        user = session.scalar(select(User))
    assert user is not None
    assert user.password_hash == "legacy-password-hash-placeholder"
    with database.session() as session:
        strategy = session.scalar(select(StrategyConfig))
        assert strategy is not None
        assert strategy.connection.name == "Legacy Gate connection"
        assert [(rule.layer_no, rule.quantity_multiple) for rule in strategy.replenishment_rules] == [
            (1, Decimal("1"))
        ]


def test_documented_settings_migration_command_upgrades_unversioned_legacy_database(tmp_path):
    database_path = tmp_path / "documented-protected-migration.db"
    database = Database(f"sqlite:///{database_path}")
    create_unversioned_readonly_baseline(database)

    backend_root = Path(__file__).resolve().parents[1]
    environment = os.environ | {
        "APP_MASTER_KEY": Fernet.generate_key().decode(),
        "DATABASE_URL": f"sqlite:///{database_path}",
        "PYTHONPATH": str(backend_root),
    }
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from app.core.config import Settings; "
                "from app.core.database import Database; "
                "settings = Settings(); "
                "Database(settings.database_url).migrate()"
            ),
        ],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260904_25"


def test_sqlite_online_backup_captures_committed_uncheckpointed_wal(tmp_path):
    source_path = tmp_path / "source.db"
    backup_path = tmp_path / "backup.db"

    with sqlite3.connect(source_path) as source:
        assert source.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        source.execute("PRAGMA wal_autocheckpoint=0")
        source.execute("CREATE TABLE backup_probe(value TEXT NOT NULL)")
        source.execute("INSERT INTO backup_probe VALUES ('committed-in-wal')")
        source.commit()
        wal_path = Path(f"{source_path}-wal")
        assert wal_path.stat().st_size > 0

        with sqlite3.connect(backup_path) as backup:
            source.backup(backup)

    with sqlite3.connect(f"file:{backup_path}?mode=ro", uri=True) as restored:
        assert restored.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert restored.execute("SELECT value FROM backup_probe").fetchone() == (
            "committed-in-wal",
        )


def test_upgrade_documentation_uses_wal_safe_backup_and_protected_migration():
    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text(
        encoding="utf-8"
    )
    local_section = readme.split("### 本地目录部署", 1)[1].split(
        "### Docker Compose 命名卷部署", 1
    )[0]
    compose_section = readme.split("### Docker Compose 命名卷部署", 1)[1].split(
        "## Gate API Key 要求", 1
    )[0]

    assert "source.backup(backup)" in readme
    assert "PRAGMA integrity_check" in readme
    assert "Database(settings.database_url)" in readme
    assert "database.migrate()" in readme
    assert "set -euo pipefail" in readme
    assert "umask 077" in readme
    assert "OFFSITE_BACKUP_DIR" in local_section
    assert "RESTORE_PROBE" in local_section
    assert "source.backup(restored)" in local_section
    assert "cmp --silent" in local_section
    assert local_section.index("source.backup(restored)") < local_section.index(
        "cmp --silent"
    ) < local_section.index("database.migrate()")
    assert "docker compose stop api" in compose_section
    assert "docker compose stop api worker" in compose_section
    assert 'chmod 600 "$HOST_BACKUP"' in compose_section
    assert "source.backup(restored)" in compose_section
    assert "cmp --silent" in compose_section
    assert "docker compose build api web" in compose_section
    assert "/api/health/ready" in compose_section
    assert 'payload.get("status") != "ready"' in compose_section
    assert compose_section.index("source.backup(restored)") < compose_section.index(
        "cmp --silent"
    )
    assert compose_section.index("cmp --silent") < compose_section.index(
        "Path(sys.argv[1]).unlink()"
    )
    assert compose_section.index("Path(sys.argv[1]).unlink()") < compose_section.index(
        "docker compose build api web"
    )
    assert "alembic upgrade head" not in readme
    assert "cp data/gate_quant.db" not in readme


def test_migrate_rejects_same_named_legacy_tables_with_bogus_columns(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'bogus-columns.db'}")
    bogus_metadata = MetaData()
    for table_name in BASELINE_TABLE_NAMES:
        Table(
            table_name,
            bogus_metadata,
            Column("id", Integer, primary_key=True),
            Column("bogus", String(32), nullable=False),
        )
    bogus_metadata.create_all(database.engine)

    with pytest.raises(RuntimeError, match="neither empty nor a supported readonly baseline"):
        database.migrate()

    assert "alembic_version" not in inspect(database.engine).get_table_names()


def test_migrate_rejects_same_named_legacy_tables_missing_required_index(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'missing-index.db'}")
    create_unversioned_readonly_baseline(database)
    with database.engine.begin() as connection:
        connection.exec_driver_sql("DROP INDEX ix_sessions_token_hash")

    with pytest.raises(RuntimeError, match="neither empty nor a supported readonly baseline"):
        database.migrate()

    assert "alembic_version" not in inspect(database.engine).get_table_names()


def test_migrate_rejects_legacy_schema_with_extra_check_constraint(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'extra-check.db'}")
    metadata = clone_legacy_metadata()
    metadata.tables["users"].append_constraint(
        CheckConstraint("length(password_hash) > 0", name="ck_users_password_hash")
    )
    metadata.create_all(database.engine)

    with pytest.raises(RuntimeError, match=r"readonly baseline \(check-constraints\)"):
        database.migrate()


def test_migrate_rejects_legacy_schema_with_partial_unique_index(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'partial-index.db'}")
    metadata = clone_legacy_metadata()
    sessions = metadata.tables["sessions"]
    sessions.indexes.remove(next(index for index in sessions.indexes if index.name == "ix_sessions_token_hash"))
    Index(
        "ix_sessions_token_hash",
        sessions.c.token_hash,
        unique=True,
        sqlite_where=text("token_hash IS NOT NULL"),
    )
    metadata.create_all(database.engine)

    with pytest.raises(RuntimeError, match=r"readonly baseline \(indexes\)"):
        database.migrate()


def test_migrate_is_idempotent(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'repeat.db'}")

    database.migrate()
    database.migrate()

    with database.engine.connect() as connection:
        revision = connection.exec_driver_sql("SELECT version_num FROM alembic_version").scalar_one()
    assert revision == "20260904_25"


def test_migrate_rejects_versioned_database_with_a_missing_baseline_table(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'versioned-missing-table.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        connection.exec_driver_sql("DROP TABLE audit_logs")

    with pytest.raises(RuntimeError, match=r"registered revision validator \(table-set\)"):
        database.migrate()


def test_migrate_rejects_versioned_database_with_extra_alembic_version_column(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'versioned-extra-column.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE alembic_version ADD COLUMN extra TEXT")

    with pytest.raises(RuntimeError, match=r"registered revision validator \(version-table\)"):
        database.migrate()


@pytest.mark.parametrize(
    "database_url",
    [
        "sqlite:///:memory:",
        "sqlite+pysqlite:///:memory:?cache=shared",
        "sqlite://?cache=shared",
        "sqlite+pysqlite:///file:memdb?mode=memory&uri=true",
        "sqlite+pysqlite:///file::memory:?uri=true",
    ],
)
def test_migrate_uses_the_database_engine_for_in_memory_sqlite(database_url):
    database = Database(database_url)

    database.migrate()

    assert set(inspect(database.engine).get_table_names()) == (
        BASELINE_TABLE_NAMES | EXECUTION_TABLE_NAMES | {"alembic_version"}
    )


@pytest.mark.parametrize(
    "database_url",
    [
        "sqlite:///:memory:",
        "sqlite+pysqlite:///:memory:?cache=shared",
        "sqlite://?cache=shared",
        "sqlite+pysqlite:///file:memdb?mode=memory&uri=true",
        "sqlite+pysqlite:///file::memory:?uri=true",
    ],
)
def test_testclient_routes_share_the_in_memory_database_initialized_by_lifespan(database_url):
    settings = Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url=database_url,
        session_secure=False,
    )
    database = Database(settings.database_url)
    app = create_app(settings=settings, database=database)

    with TestClient(app) as client:
        response = client.get("/api/auth/status")

    assert response.status_code == 200
    assert response.json() == {"initialized": False, "authenticated": False}


def test_baseline_migration_uses_a_unique_index_for_session_token_hash(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'schema.db'}")

    database.migrate()

    inspector = inspect(database.engine)
    assert inspector.get_unique_constraints("sessions") == []
    assert inspector.get_indexes("sessions") == [
        {
            "name": "ix_sessions_token_hash",
            "column_names": ["token_hash"],
            "unique": 1,
            "dialect_options": {},
        }
    ]
    with database.engine.connect() as connection:
        index_names = [
            row[1] for row in connection.exec_driver_sql("PRAGMA index_list('sessions')").all()
        ]
    assert index_names == ["ix_sessions_token_hash"]


def test_migrate_rejects_partial_legacy_schema(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'partial.db'}")
    metadata = MetaData()
    READONLY_BASELINE_METADATA.tables["users"].to_metadata(metadata)
    metadata.create_all(database.engine)

    with pytest.raises(RuntimeError, match="neither empty nor a supported readonly baseline"):
        database.migrate()

    assert "alembic_version" not in inspect(database.engine).get_table_names()


def test_sqlite_connections_enable_foreign_keys_wal_and_busy_timeout(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'pragmas.db'}")

    with database.engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1
        assert connection.exec_driver_sql("PRAGMA journal_mode").scalar_one() == "wal"
        assert connection.exec_driver_sql("PRAGMA busy_timeout").scalar_one() == 5000


def test_runtime_image_copies_alembic_migration_assets():
    dockerfile = Path(__file__).resolve().parents[1] / "Dockerfile"
    dockerfile_contents = dockerfile.read_text(encoding="utf-8")

    assert "COPY alembic.ini ./" in dockerfile_contents
    assert "COPY alembic ./alembic" in dockerfile_contents


def test_baseline_migration_matches_the_frozen_versioned_validator(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'frozen-baseline.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260806_00")
        assert readonly_baseline_schema_mismatch(connection) is None
        assert readonly_baseline_legacy_schema_mismatch(connection) == "table-set"


def test_migrate_rejects_unregistered_sqlite_trigger_and_view(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'sqlite-objects.db'}")
    create_unversioned_readonly_baseline(database)
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TRIGGER users_audit AFTER INSERT ON users BEGIN SELECT 1; END"
        )
        connection.exec_driver_sql("CREATE VIEW users_view AS SELECT id FROM users")

    with pytest.raises(RuntimeError, match=r"readonly baseline \(schema-objects\)"):
        database.migrate()


def test_registered_validator_accepts_an_ancestor_with_its_own_snapshot():
    class TwoRevisionScriptDirectory:
        def get_current_head(self):
            return "second"

        def iterate_revisions(self, upper, lower):
            assert (upper, lower) == ("second", "base")
            return [SimpleNamespace(revision="second"), SimpleNamespace(revision="first")]

    first_validator = lambda _connection: None
    second_validator = lambda _connection: None
    validators = {"first": first_validator, "second": second_validator}

    assert _registered_validator(TwoRevisionScriptDirectory(), "first", validators) is first_validator
    with pytest.raises(RuntimeError, match="no registered schema validator"):
        _registered_validator(TwoRevisionScriptDirectory(), "first", {"second": second_validator})
    with pytest.raises(RuntimeError, match="no registered schema validator"):
        _registered_validator(TwoRevisionScriptDirectory(), "second", {"second": second_validator})
    with pytest.raises(RuntimeError, match="unsupported"):
        _registered_validator(TwoRevisionScriptDirectory(), "unknown", validators)


def test_migrate_hides_alembic_command_errors_from_version_resolution(tmp_path, monkeypatch):
    database = Database(f"sqlite:///{tmp_path / 'command-error.db'}")
    database.migrate()

    def raise_command_error(_connection):
        raise CommandError("internal revision resolution details")

    monkeypatch.setattr(database_module, "_stored_revision", raise_command_error)

    with pytest.raises(RuntimeError, match="registered revision schema is invalid"):
        database.migrate()


def test_alembic_cli_uses_database_url_from_an_arbitrary_working_directory(tmp_path):
    database_path = tmp_path / "cli-target.db"
    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    environment = os.environ | {"DATABASE_URL": f"sqlite:///{database_path}"}
    environment.pop("APP_MASTER_KEY", None)

    upgrade = subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(alembic_ini), "upgrade", "head"],
        cwd=tmp_path,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    current = subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(alembic_ini), "current"],
        cwd=tmp_path,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    check = subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(alembic_ini), "check"],
        cwd=tmp_path,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )

    assert upgrade.returncode == 0
    assert "20260904_25" in current.stdout
    assert "No new upgrade operations detected." in check.stdout


def test_fill_recovery_indexes_round_trip_as_self_contained_revision(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'fill-recovery-indexes.db'}")
    config = _alembic_config(str(database.engine.url))
    with database.engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "20260808_07")
        before = {
            item["name"] for item in inspect(connection).get_indexes("managed_orders")
        }
        assert "ix_managed_orders_recovery_gate_active" not in before
        assert "ix_managed_orders_recovery_price_active" not in before
        assert "ix_managed_orders_recovery_linked_created" not in before

        command.upgrade(config, "20260808_08")
        upgraded = {
            item["name"] for item in inspect(connection).get_indexes("managed_orders")
        }
        assert {
            "ix_managed_orders_recovery_gate_active",
            "ix_managed_orders_recovery_price_active",
            "ix_managed_orders_recovery_linked_created",
        } <= upgraded

        command.downgrade(config, "20260808_07")
        downgraded = {
            item["name"] for item in inspect(connection).get_indexes("managed_orders")
        }
        assert not {
            "ix_managed_orders_recovery_gate_active",
            "ix_managed_orders_recovery_price_active",
            "ix_managed_orders_recovery_linked_created",
        } & downgraded
