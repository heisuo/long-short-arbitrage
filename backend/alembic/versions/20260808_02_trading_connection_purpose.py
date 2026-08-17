"""Add trading connection identity and durable account execution state.

Revision ID: 20260808_02
Revises: 20260807_01
Create Date: 2026-08-08 02:00:00

This revision owns all of its DDL.  It deliberately imports no application
model or schema compatibility object.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260808_02"
down_revision = "20260807_01"
branch_labels = None
depends_on = None

_STRATEGY_RUN_IDENTITY_TRIGGER_NAME = (
    "trg_strategy_runs_execution_identity_immutable"
)
_STRATEGY_RUN_IDENTITY_TRIGGER_SQL = f"""
CREATE TRIGGER {_STRATEGY_RUN_IDENTITY_TRIGGER_NAME}
BEFORE UPDATE OF
    strategy_id, api_connection_id, environment, source_namespace, settle, contract
ON strategy_runs
FOR EACH ROW
WHEN OLD.strategy_id IS NOT NEW.strategy_id
    OR OLD.api_connection_id IS NOT NEW.api_connection_id
    OR OLD.environment IS NOT NEW.environment
    OR OLD.source_namespace IS NOT NEW.source_namespace
    OR OLD.settle IS NOT NEW.settle
    OR OLD.contract IS NOT NEW.contract
BEGIN
    SELECT RAISE(ABORT, 'strategy run execution identity is immutable');
END
""".strip()
_CONNECTION_IDENTITY_TRIGGER_NAME = (
    "trg_api_connections_execution_identity_immutable"
)
_CONNECTION_IDENTITY_TRIGGER_SQL = f"""
CREATE TRIGGER {_CONNECTION_IDENTITY_TRIGGER_NAME}
BEFORE UPDATE OF environment, purpose, account_identity
ON api_connections
FOR EACH ROW
WHEN (
    OLD.environment IS NOT NEW.environment
    OR OLD.purpose IS NOT NEW.purpose
    OR OLD.account_identity IS NOT NEW.account_identity
)
AND (
    EXISTS (
        SELECT 1 FROM strategy_runs WHERE api_connection_id = OLD.id
    )
    OR EXISTS (
        SELECT 1 FROM account_action_journal WHERE api_connection_id = OLD.id
    )
)
BEGIN
    SELECT RAISE(ABORT, 'referenced connection execution identity is immutable');
END
""".strip()

_UTC_SERVER_DEFAULT_SQL = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


def _utc_timestamp_sql(column: str) -> str:
    return (
        f"(length({column}) = 26 AND substr({column}, 5, 1) = '-' "
        f"AND substr({column}, 8, 1) = '-' AND substr({column}, 11, 1) = ' ' "
        f"AND substr({column}, 1, 4) BETWEEN '0001' AND '9999' "
        f"AND substr({column}, 14, 1) = ':' AND substr({column}, 17, 1) = ':' "
        f"AND substr({column}, 12, 2) BETWEEN '00' AND '23' "
        f"AND substr({column}, 15, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 18, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 21, 6) NOT GLOB '*[^0-9]*' "
        f"AND {column} NOT GLOB '*[^0-9 .:-]*' "
        f"AND julianday(substr({column}, 1, 19)) IS NOT NULL "
        f"AND strftime('%Y-%m-%d %H:%M:%S', julianday(substr({column}, 1, 19))) = substr({column}, 1, 19))"
    )


def _positive_gate_id_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 1 AND 19 AND {column} <> '0' "
        f"AND {column} NOT LIKE '0%' AND {column} NOT GLOB '*[^0-9]*' "
        f"AND (length({column}) < 19 OR {column} <= '9223372036854775807')"
    )


def _legacy_gate_id_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 1 AND 80 "
        f"AND {column} NOT GLOB '*[^!-~]*'"
    )


def _identity_hash_sql(column: str) -> str:
    return (
        f"length({column}) = 64 AND {column} NOT GLOB '*[^0-9a-f]*' "
        f"AND {column} <> '{'0' * 64}'"
    )


def _contract_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 5 AND 41 "
        f"AND instr({column}, '_') BETWEEN 3 AND 21 "
        f"AND length({column}) - instr({column}, '_') BETWEEN 2 AND 20 "
        f"AND instr(substr({column}, instr({column}, '_') + 1), '_') = 0 "
        f"AND {column} NOT GLOB '*[^A-Z0-9_]*'"
    )


def _invalid_run_backfill_exists(bind) -> bool:
    return bind.exec_driver_sql(
        "SELECT 1 FROM strategy_runs AS r "
        "WHERE (SELECT count(*) FROM strategy_configs AS s "
        "WHERE s.id = r.strategy_id AND s.api_connection_id = r.api_connection_id) <> 1 "
        "OR NOT EXISTS (SELECT 1 FROM strategy_configs AS s "
        "WHERE s.id = r.strategy_id AND s.api_connection_id = r.api_connection_id "
        "AND s.settle = 'usdt' AND "
        + _contract_sql("s.symbol")
        + ") LIMIT 1"
    ).first() is not None


def _downgrade_loss_reason(bind) -> str | None:
    for table_name, label in (
        ("account_action_journal", "account action journal is not empty"),
        ("fill_watermarks", "fill watermark state is not empty"),
        (
            "account_contract_execution_leases",
            "account contract execution lease state is not empty",
        ),
    ):
        if bind.exec_driver_sql(
            f'SELECT 1 FROM "{table_name}" LIMIT 1'
        ).first() is not None:
            return label
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders WHERE version <> 1 LIMIT 1"
    ).first() is not None:
        return "managed order version would be reset"
    if bind.exec_driver_sql(
        "SELECT 1 FROM execution_intents WHERE version <> 1 LIMIT 1"
    ).first() is not None:
        return "execution intent version would be reset"
    if bind.exec_driver_sql(
        "SELECT 1 FROM strategy_runs LIMIT 1"
    ).first() is not None:
        return "immutable run identity would be lost"
    if bind.exec_driver_sql(
        "SELECT 1 FROM api_connections "
        "WHERE purpose <> 'read_only' OR account_identity IS NOT NULL "
        "OR allowed_contracts_json <> '[]' LIMIT 1"
    ).first() is not None:
        return "connection trading identity or contract scope would be lost"
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders "
        "WHERE kind <> 'ordinary' OR gate_price_order_id IS NOT NULL LIMIT 1"
    ).first() is not None:
        return "managed order parent or kind semantics would be lost"
    if bind.exec_driver_sql(
        "SELECT 1 FROM execution_intents "
        "WHERE status IN ('dispatching', 'unknown') LIMIT 1"
    ).first() is not None:
        return "execution intent recovery state would be lost"
    return None


def upgrade() -> None:
    bind = op.get_bind()
    if _invalid_run_backfill_exists(bind):
        raise RuntimeError("immutable run identity backfill is invalid")

    op.add_column(
        "api_connections",
        sa.Column(
            "purpose",
            sa.String(16),
            sa.CheckConstraint(
                "purpose IN ('read_only', 'trading')",
                name="ck_api_connections_purpose",
            ),
            nullable=False,
            server_default=sa.text("'read_only'"),
        ),
    )

    op.add_column(
        "strategy_runs",
        sa.Column("settle", sa.String(16), nullable=True),
    )
    op.add_column(
        "strategy_runs",
        sa.Column("contract", sa.String(48), nullable=True),
    )
    bind.exec_driver_sql(
        "UPDATE strategy_runs SET "
        "settle = (SELECT s.settle FROM strategy_configs AS s "
        "WHERE s.id = strategy_runs.strategy_id "
        "AND s.api_connection_id = strategy_runs.api_connection_id), "
        "contract = (SELECT s.symbol FROM strategy_configs AS s "
        "WHERE s.id = strategy_runs.strategy_id "
        "AND s.api_connection_id = strategy_runs.api_connection_id)"
    )
    # SQLite cannot add a table-level CHECK without rebuilding this parent
    # table. A fixed guard column applies the cross-column invariant without
    # breaking child foreign keys.
    op.add_column(
        "strategy_runs",
        sa.Column(
            "execution_identity_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "execution_identity_guard = 1",
                name="ck_strategy_runs_execution_identity_guard",
            ),
            sa.CheckConstraint(
                "settle IS NOT NULL AND settle = 'usdt' "
                "AND contract IS NOT NULL AND "
                + _contract_sql("contract"),
                name="ck_strategy_runs_execution_identity",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    bind.exec_driver_sql(_STRATEGY_RUN_IDENTITY_TRIGGER_SQL)
    op.add_column(
        "api_connections",
        sa.Column(
            "account_identity",
            sa.String(64),
            sa.CheckConstraint(
                "account_identity IS NULL OR "
                + _identity_hash_sql("account_identity"),
                name="ck_api_connections_account_identity",
            ),
            sa.CheckConstraint(
                "purpose <> 'trading' OR account_identity IS NOT NULL",
                name="ck_api_connections_trading_identity",
            ),
            nullable=True,
        ),
    )
    op.add_column(
        "api_connections",
        sa.Column(
            "allowed_contracts_json",
            sa.Text(),
            sa.CheckConstraint(
                "length(allowed_contracts_json) BETWEEN 2 AND 1600",
                name="ck_api_connections_allowed_contracts_length",
            ),
            sa.CheckConstraint(
                "purpose <> 'trading' OR allowed_contracts_json <> '[]'",
                name="ck_api_connections_trading_contracts",
            ),
            nullable=False,
            server_default=sa.text("'[]'"),
        ),
    )

    op.add_column(
        "managed_orders",
        sa.Column(
            "kind",
            sa.String(24),
            sa.CheckConstraint(
                "kind IN ('ordinary', 'price_triggered')",
                name="ck_managed_orders_kind",
            ),
            nullable=False,
            server_default=sa.text("'ordinary'"),
        ),
    )
    op.add_column(
        "managed_orders",
        sa.Column(
            "gate_price_order_id",
            sa.String(80),
            sa.CheckConstraint(
                "gate_price_order_id IS NULL OR "
                + _positive_gate_id_sql("gate_price_order_id"),
                name="ck_managed_orders_gate_price_order_id",
            ),
            sa.CheckConstraint(
                "(kind = 'ordinary' AND gate_price_order_id IS NULL) OR kind = 'price_triggered'",
                name="ck_managed_orders_kind_parent",
            ),
            nullable=True,
        ),
    )
    op.add_column(
        "managed_orders",
        sa.Column(
            "version",
            sa.Integer(),
            sa.CheckConstraint("version >= 1", name="ck_managed_orders_version"),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.add_column(
        "managed_orders",
        sa.Column(
            "_gate_order_id_legacy_marker",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    bind.exec_driver_sql(
        "UPDATE managed_orders SET _gate_order_id_legacy_marker = 1 "
        "WHERE gate_order_id IS NOT NULL AND NOT ("
        + _positive_gate_id_sql("gate_order_id")
        + ")"
    )
    op.add_column(
        "managed_orders",
        sa.Column(
            "gate_order_id_format_version",
            sa.Integer(),
            sa.CheckConstraint(
                "gate_order_id_format_version IN (0, 1)",
                name="ck_managed_orders_gate_order_id_format_version",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    bind.exec_driver_sql(
        "UPDATE managed_orders SET gate_order_id_format_version = 0 "
        "WHERE _gate_order_id_legacy_marker = 1"
    )
    op.drop_column("managed_orders", "_gate_order_id_legacy_marker")
    # SQLite cannot add a table-level CHECK without rebuilding the referenced
    # parent table, so a fixed guard column owns the final cross-column check.
    op.add_column(
        "managed_orders",
        sa.Column(
            "gate_order_id_format_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "gate_order_id_format_guard = 1",
                name="ck_managed_orders_gate_order_id_format_guard",
            ),
            sa.CheckConstraint(
                "(gate_order_id IS NULL AND gate_order_id_format_version = 1) OR "
                "(gate_order_id_format_version = 0 AND "
                + _legacy_gate_id_sql("gate_order_id")
                + ") OR (gate_order_id_format_version = 1 AND "
                + _positive_gate_id_sql("gate_order_id")
                + ")",
                name="ck_managed_orders_gate_order_id_format",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.create_index(
        "uq_managed_orders_namespace_gate_order",
        "managed_orders",
        ["source_namespace", "gate_order_id"],
        unique=True,
    )
    op.create_index(
        "uq_managed_orders_namespace_gate_price_order",
        "managed_orders",
        ["source_namespace", "gate_price_order_id"],
        unique=True,
    )
    op.create_index(
        "ix_managed_orders_gate_price_order_id",
        "managed_orders",
        ["gate_price_order_id"],
    )

    op.add_column(
        "execution_intents",
        sa.Column(
            "gate_order_id_format_version",
            sa.Integer(),
            nullable=True,
        ),
    )
    bind.exec_driver_sql(
        "UPDATE execution_intents SET gate_order_id_format_version = 1 "
        "WHERE gate_order_id IS NOT NULL AND ("
        + _positive_gate_id_sql("gate_order_id")
        + ")"
    )
    bind.exec_driver_sql(
        "UPDATE execution_intents SET gate_order_id_format_version = 0 "
        "WHERE gate_order_id IS NOT NULL AND NOT ("
        + _positive_gate_id_sql("gate_order_id")
        + ")"
    )
    with op.batch_alter_table("execution_intents", recreate="always") as batch:
        batch.drop_constraint("ck_execution_intents_status", type_="check")
        batch.add_column(
            sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1"))
        )
        batch.add_column(
            sa.Column(
                "gate_order_id_format_guard",
                sa.Integer(),
                nullable=False,
                server_default=sa.text("1"),
            )
        )
        batch.create_check_constraint(
            "ck_execution_intents_status",
            "status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')",
        )
        batch.create_check_constraint("ck_execution_intents_version", "version >= 1")
        batch.create_check_constraint(
            "ck_execution_intents_prepared_metadata",
            "status <> 'prepared' OR (gate_order_id IS NULL AND "
            "gate_order_id_format_version IS NULL AND error_code IS NULL)",
        )
        batch.create_check_constraint(
            "ck_execution_intents_gate_order_id_format_version",
            "gate_order_id_format_version IS NULL OR "
            "gate_order_id_format_version IN (0, 1)",
        )
        batch.create_check_constraint(
            "ck_execution_intents_gate_order_id_format_guard",
            "gate_order_id_format_guard = 1",
        )
        batch.create_check_constraint(
            "ck_execution_intents_gate_order_id_format",
            "(gate_order_id IS NULL AND gate_order_id_format_version IS NULL) OR "
            "(gate_order_id IS NOT NULL AND "
            "gate_order_id_format_version IS NOT NULL AND (("
            "gate_order_id_format_version = 0 AND "
            + _legacy_gate_id_sql("gate_order_id")
            + ") OR (gate_order_id_format_version = 1 AND "
            + _positive_gate_id_sql("gate_order_id")
            + ")))",
        )

    op.create_table(
        "account_action_journal",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("api_connection_id", sa.Integer(), nullable=False),
        sa.Column("environment", sa.String(16), nullable=False),
        sa.Column("account_identity", sa.String(64), nullable=False),
        sa.Column("settle", sa.String(16), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("kind", sa.String(48), nullable=False),
        sa.Column("idempotency_key", sa.String(160), nullable=False),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'prepared'")),
        sa.Column("gate_result_id", sa.String(80), nullable=True),
        sa.Column("error_code", sa.String(120), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("environment", "account_identity", "settle", "idempotency_key", name="uq_account_action_scope_key"),
        sa.ForeignKeyConstraint(["api_connection_id", "environment"], ["api_connections.id", "api_connections.environment"], ondelete="RESTRICT"),
        sa.CheckConstraint("environment IN ('testnet', 'live')", name="ck_account_action_environment"),
        sa.CheckConstraint(_identity_hash_sql("account_identity"), name="ck_account_action_identity"),
        sa.CheckConstraint("settle = 'usdt'", name="ck_account_action_settle"),
        sa.CheckConstraint(_contract_sql("contract"), name="ck_account_action_contract"),
        sa.CheckConstraint("kind IN ('set_position_mode', 'set_leverage', 'preflight')", name="ck_account_action_kind"),
        sa.CheckConstraint("status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')", name="ck_account_action_status"),
        sa.CheckConstraint("version >= 1", name="ck_account_action_version"),
        sa.CheckConstraint("status <> 'prepared' OR (gate_result_id IS NULL AND error_code IS NULL)", name="ck_account_action_prepared_metadata"),
        sa.CheckConstraint("gate_result_id IS NULL OR " + _positive_gate_id_sql("gate_result_id"), name="ck_account_action_gate_result_id"),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_account_action_created_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_account_action_updated_at_utc"),
    )
    op.create_index("ix_account_action_journal_api_connection_id", "account_action_journal", ["api_connection_id"])
    op.create_index("ix_account_action_journal_account_identity", "account_action_journal", ["account_identity"])

    op.create_table(
        "fill_watermarks",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("source_namespace", sa.String(80), nullable=False),
        sa.Column("settle", sa.String(16), nullable=False),
        sa.Column("last_gate_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_gate_trade_id", sa.String(80), nullable=True),
        sa.Column("overlap_window_version", sa.Integer(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("source_namespace", "settle", name="uq_fill_watermark_source_settle"),
        sa.CheckConstraint("length(source_namespace) BETWEEN 1 AND 80 AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'", name="ck_fill_watermark_source_namespace"),
        sa.CheckConstraint("settle = 'usdt'", name="ck_fill_watermark_settle"),
        sa.CheckConstraint("last_gate_trade_id IS NULL OR " + _positive_gate_id_sql("last_gate_trade_id"), name="ck_fill_watermark_gate_trade_id"),
        sa.CheckConstraint("overlap_window_version >= 1", name="ck_fill_watermark_overlap_version"),
        sa.CheckConstraint("version >= 1", name="ck_fill_watermark_version"),
        sa.CheckConstraint(_utc_timestamp_sql("last_gate_time"), name="ck_fill_watermark_gate_time_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_fill_watermark_created_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_fill_watermark_updated_at_utc"),
    )

    op.create_table(
        "account_contract_execution_leases",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("environment", sa.String(16), nullable=False),
        sa.Column("account_identity", sa.String(64), nullable=False),
        sa.Column("settle", sa.String(16), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("holder_id", sa.String(120), nullable=False),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.UniqueConstraint("environment", "account_identity", "settle", "contract", name="uq_account_contract_execution_lease"),
        sa.CheckConstraint("environment IN ('testnet', 'live')", name="ck_execution_lease_environment"),
        sa.CheckConstraint(_identity_hash_sql("account_identity"), name="ck_execution_lease_identity"),
        sa.CheckConstraint("settle = 'usdt'", name="ck_execution_lease_settle"),
        sa.CheckConstraint(_contract_sql("contract"), name="ck_execution_lease_contract"),
        sa.CheckConstraint("expires_at > heartbeat_at", name="ck_execution_lease_expiry"),
        sa.CheckConstraint("version >= 1", name="ck_execution_lease_version"),
        sa.CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_execution_lease_heartbeat_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_execution_lease_expiry_utc"),
    )
    op.create_index("ix_account_contract_execution_leases_account_identity", "account_contract_execution_leases", ["account_identity"])
    bind.exec_driver_sql(_CONNECTION_IDENTITY_TRIGGER_SQL)


def downgrade() -> None:
    loss_reason = _downgrade_loss_reason(op.get_bind())
    if loss_reason is not None:
        raise RuntimeError(f"downgrade blocked: {loss_reason}")

    op.execute(f'DROP TRIGGER "{_CONNECTION_IDENTITY_TRIGGER_NAME}"')
    op.execute(f'DROP TRIGGER "{_STRATEGY_RUN_IDENTITY_TRIGGER_NAME}"')
    op.drop_table("account_contract_execution_leases")
    op.drop_table("fill_watermarks")
    op.drop_table("account_action_journal")

    with op.batch_alter_table("execution_intents", recreate="always") as batch:
        batch.drop_constraint(
            "ck_execution_intents_gate_order_id_format", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_intents_gate_order_id_format_guard", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_intents_gate_order_id_format_version", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_intents_prepared_metadata", type_="check"
        )
        batch.drop_constraint("ck_execution_intents_version", type_="check")
        batch.drop_constraint("ck_execution_intents_status", type_="check")
        batch.drop_column("gate_order_id_format_guard")
        batch.drop_column("version")
        batch.drop_column("gate_order_id_format_version")
        batch.create_check_constraint(
            "ck_execution_intents_status",
            "status IN ('prepared', 'submitted', 'confirmed', 'failed')",
        )

    op.drop_index("ix_managed_orders_gate_price_order_id", table_name="managed_orders")
    op.drop_index("uq_managed_orders_namespace_gate_price_order", table_name="managed_orders")
    op.drop_index("uq_managed_orders_namespace_gate_order", table_name="managed_orders")
    op.drop_column("managed_orders", "gate_order_id_format_guard")
    op.drop_column("managed_orders", "gate_order_id_format_version")
    op.drop_column("managed_orders", "version")
    op.drop_column("managed_orders", "gate_price_order_id")
    op.drop_column("managed_orders", "kind")

    op.drop_column("strategy_runs", "execution_identity_guard")
    op.drop_column("strategy_runs", "contract")
    op.drop_column("strategy_runs", "settle")

    op.drop_column("api_connections", "allowed_contracts_json")
    op.drop_column("api_connections", "account_identity")
    op.drop_column("api_connections", "purpose")
