from sqlalchemy import inspect, select

from app.core.database import Database
from app.models import ApiConnection, Base, User


def test_database_creates_all_approved_tables(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'test.db'}")

    database.create_all()

    assert set(inspect(database.engine).get_table_names()) == {
        "account_action_journal",
        "account_contract_execution_leases",
        "api_connections",
        "audit_logs",
        "contract_cache",
        "cross_aggregate_allocations",
        "cross_aggregate_groups",
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
        "execution_fills",
        "execution_intents",
        "execution_run_runtime",
        "execution_cycle_runtime",
        "execution_quantity_locks",
        "fill_watermarks",
        "managed_orders",
        "market_engine_recovery_batches",
        "market_engine_recovery_items",
        "market_engine_recovery_outcomes",
        "group_target_selections",
        "notification_outbox",
        "notification_settings",
        "position_audit_snapshots",
        "replenishment_rules",
        "sessions",
        "side_cycles",
        "strategy_configs",
        "strategy_group_replenishment_rules",
        "strategy_group_symbols",
        "strategy_group_take_profit_tiers",
        "strategy_groups",
        "strategy_runs",
        "take_profit_tiers",
        "users",
        "virtual_batches",
        "worker_leases",
        "worker_runtime_status",
    }


def test_database_session_persists_user_and_encrypted_connection(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'test.db'}")
    Base.metadata.create_all(database.engine)

    with database.session() as session:
        session.add(User(password_hash="$argon2id$test"))
        session.add(
            ApiConnection(
                name="Gate 只读",
                environment="testnet",
                api_key_masked="ABCD••••WXYZ",
                api_key_encrypted="encrypted-key",
                api_secret_encrypted="encrypted-secret",
                status="valid",
            )
        )
        session.commit()

    with database.session() as session:
        connection = session.scalar(select(ApiConnection))
        assert connection is not None
        assert connection.name == "Gate 只读"
        assert connection.api_secret_encrypted == "encrypted-secret"
