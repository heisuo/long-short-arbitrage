"""Persist strategy execution state and fills.

Revision ID: 20260807_01
Revises: 20260806_00
Create Date: 2026-08-07 01:00:00

This revision intentionally owns a frozen copy of its DDL.  Do not import ORM
metadata here: migrations must retain their historical meaning when models
change in the future.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260807_01"
down_revision = "20260806_00"
branch_labels = None
depends_on = None

_DECIMAL_ZERO = "1000000000000000000.000000000000000000"
_PEAK_PROFIT_RATE_ZERO = "10000000000.00000000"
_UTC_SERVER_DEFAULT_SQL = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


def _canonical_decimal_sql(column: str, *, precision: int = 36, scale: int = 18) -> str:
    integer_digits = precision - scale
    negative_zero_payload = "9" * integer_digits + "." + "9" * scale
    return (
        f"length({column}) = {1 + integer_digits + 1 + scale} "
        f"AND substr({column}, 1, 1) IN ('0', '1') "
        f"AND substr({column}, {integer_digits + 2}, 1) = '.' "
        f"AND substr({column}, 2, {integer_digits}) NOT GLOB '*[^0-9]*' "
        f"AND substr({column}, {integer_digits + 3}, {scale}) NOT GLOB '*[^0-9]*' "
        f"AND (substr({column}, 1, 1) = '1' OR substr({column}, 2) <> '{negative_zero_payload}')"
    )


def _positive_decimal_sql(column: str, *, precision: int = 36, scale: int = 18) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_canonical_decimal_zero(precision, scale)}'"


def _nonnegative_decimal_sql(column: str) -> str:
    return f"substr({column}, 1, 1) = '1'"


def _canonical_decimal_zero(precision: int = 36, scale: int = 18) -> str:
    return "1" + "0" * (precision - scale) + "." + "0" * scale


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


def _frozen_execution_metadata() -> sa.MetaData:
    """Return the immutable table definitions owned by this revision."""
    metadata = sa.MetaData()
    # Stubs resolve cross-table foreign keys without recreating baseline tables.
    sa.Table("api_connections", metadata, sa.Column("id", sa.Integer()), sa.Column("environment", sa.String(16)))
    sa.Table("strategy_configs", metadata, sa.Column("id", sa.Integer()), sa.Column("api_connection_id", sa.Integer()))

    strategy_runs = sa.Table(
        "strategy_runs", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("strategy_id", sa.Integer(), nullable=False),
        sa.Column("api_connection_id", sa.Integer(), nullable=False),
        sa.Column("environment", sa.String(16), nullable=False),
        sa.Column("source_namespace", sa.String(80), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'starting'")),
        sa.Column("desired_state", sa.String(24), nullable=False, server_default=sa.text("'running'")),
        sa.Column("config_snapshot_json", sa.Text(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("stopped_at", sa.DateTime(timezone=True)),
        sa.Column("last_error_code", sa.String(120)),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.CheckConstraint("status IN ('starting', 'running', 'paused', 'stopped', 'reconciling', 'error')", name="ck_strategy_runs_status"),
        sa.CheckConstraint("desired_state IN ('running', 'paused', 'stopped')", name="ck_strategy_runs_desired_state"),
        sa.CheckConstraint("version >= 1", name="ck_strategy_runs_version"),
        sa.CheckConstraint("length(source_namespace) BETWEEN 1 AND 80 AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'", name="ck_strategy_runs_source_namespace"),
        sa.CheckConstraint(_utc_timestamp_sql("started_at"), name="ck_strategy_runs_started_at_utc"),
        sa.CheckConstraint("stopped_at IS NULL OR " + _utc_timestamp_sql("stopped_at"), name="ck_strategy_runs_stopped_at_utc"),
        sa.UniqueConstraint("id", "source_namespace", name="uq_strategy_runs_id_namespace"),
        sa.ForeignKeyConstraint(["strategy_id", "api_connection_id"], ["strategy_configs.id", "strategy_configs.api_connection_id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["api_connection_id", "environment"], ["api_connections.id", "api_connections.environment"], ondelete="RESTRICT"),
    )
    sa.Index("ix_strategy_runs_strategy_id", strategy_runs.c.strategy_id)
    sa.Index("ix_strategy_runs_api_connection_id", strategy_runs.c.api_connection_id)

    side_cycles = sa.Table(
        "side_cycles", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("run_id", sa.Integer(), nullable=False),
        sa.Column("side", sa.String(8), nullable=False),
        sa.Column("cycle_no", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'opening'")),
        sa.Column("next_layer", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("last_fill_price", sa.String(38)),
        sa.Column("armed", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("extremum_price", sa.String(38)),
        sa.Column("peak_profit_rate", sa.String(20), nullable=False, server_default=sa.text(f"'{_PEAK_PROFIT_RATE_ZERO}'")),
        sa.Column("active_tier", sa.Integer()),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("run_id", "side", "cycle_no", name="uq_run_side_cycle"),
        sa.UniqueConstraint("id", "run_id", "side", name="uq_side_cycles_id_run_side"),
        sa.ForeignKeyConstraint(["run_id"], ["strategy_runs.id"], ondelete="CASCADE"),
        sa.CheckConstraint("side IN ('long', 'short')", name="ck_side_cycles_side"),
        sa.CheckConstraint("status IN ('opening', 'running', 'paused', 'complete', 'error')", name="ck_side_cycles_status"),
        sa.CheckConstraint("cycle_no >= 1", name="ck_side_cycles_cycle_no"),
        sa.CheckConstraint("next_layer >= 1", name="ck_side_cycles_next_layer"),
        sa.CheckConstraint("version >= 1", name="ck_side_cycles_version"),
        sa.CheckConstraint("last_fill_price IS NULL OR " + _positive_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_price"),
        sa.CheckConstraint("extremum_price IS NULL OR " + _positive_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_price"),
        sa.CheckConstraint("last_fill_price IS NULL OR " + _canonical_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_canonical"),
        sa.CheckConstraint("extremum_price IS NULL OR " + _canonical_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_canonical"),
        sa.CheckConstraint(
            _canonical_decimal_sql("peak_profit_rate", precision=18, scale=8),
            name="ck_side_cycles_peak_canonical",
        ),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_side_cycles_created_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_side_cycles_updated_at_utc"),
    )

    managed_orders = sa.Table(
        "managed_orders", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("run_id", sa.Integer(), nullable=False),
        sa.Column("side_cycle_id", sa.Integer(), nullable=False),
        sa.Column("side", sa.String(8), nullable=False),
        sa.Column("source_namespace", sa.String(80), nullable=False),
        sa.Column("purpose", sa.String(32), nullable=False),
        sa.Column("client_tag", sa.String(30), nullable=False),
        sa.Column("gate_order_id", sa.String(80)),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'prepared'")),
        sa.Column("requested_quantity", sa.String(38), nullable=False),
        sa.Column("filled_quantity", sa.String(38), nullable=False, server_default=sa.text(f"'{_DECIMAL_ZERO}'")),
        sa.Column("average_fill_price", sa.String(38)),
        sa.Column("trigger_price", sa.String(38)),
        sa.Column("reduce_only", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("layer_no", sa.Integer()),
        sa.Column("attempt_no", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("gate_update_id", sa.String(80)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("client_tag", name="uq_managed_orders_client_tag"),
        sa.UniqueConstraint("id", "side_cycle_id", name="uq_managed_orders_id_cycle"),
        sa.UniqueConstraint("id", "source_namespace", name="uq_managed_orders_id_namespace"),
        sa.ForeignKeyConstraint(["run_id", "source_namespace"], ["strategy_runs.id", "strategy_runs.source_namespace"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["side_cycle_id", "run_id", "side"], ["side_cycles.id", "side_cycles.run_id", "side_cycles.side"], ondelete="CASCADE"),
        sa.CheckConstraint("side IN ('long', 'short')", name="ck_managed_orders_side"),
        sa.CheckConstraint("purpose IN ('initial', 'replenishment', 'take_profit', 'emergency_close')", name="ck_managed_orders_purpose"),
        sa.CheckConstraint("status IN ('prepared', 'submitted', 'open', 'partially_filled', 'filled', 'cancel_pending', 'canceled', 'failed', 'unknown')", name="ck_managed_orders_status"),
        sa.CheckConstraint(_positive_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_quantity"),
        sa.CheckConstraint(_nonnegative_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_quantity_nonnegative"),
        sa.CheckConstraint("filled_quantity <= requested_quantity", name="ck_managed_orders_filled_quantity_bound"),
        sa.CheckConstraint("attempt_no >= 1", name="ck_managed_orders_attempt_no"),
        sa.CheckConstraint("layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 30)", name="ck_managed_orders_layer_no"),
        sa.CheckConstraint("average_fill_price IS NULL OR " + _positive_decimal_sql("average_fill_price"), name="ck_managed_orders_average_fill_price"),
        sa.CheckConstraint("trigger_price IS NULL OR " + _positive_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_price"),
        sa.CheckConstraint(f"(filled_quantity = '{_DECIMAL_ZERO}' AND average_fill_price IS NULL) OR (filled_quantity <> '{_DECIMAL_ZERO}' AND average_fill_price IS NOT NULL)", name="ck_managed_orders_filled_average_pair"),
        sa.CheckConstraint("length(client_tag) BETWEEN 3 AND 30 AND substr(client_tag, 1, 2) = 't-' AND substr(client_tag, 3) NOT GLOB '*[^A-Za-z0-9_.-]*'", name="ck_managed_orders_client_tag"),
        sa.CheckConstraint(_canonical_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_canonical"),
        sa.CheckConstraint(_canonical_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_canonical"),
        sa.CheckConstraint("average_fill_price IS NULL OR " + _canonical_decimal_sql("average_fill_price"), name="ck_managed_orders_average_canonical"),
        sa.CheckConstraint("trigger_price IS NULL OR " + _canonical_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_canonical"),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_managed_orders_created_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_managed_orders_updated_at_utc"),
    )
    sa.Index("ix_managed_orders_run_id", managed_orders.c.run_id)
    sa.Index("ix_managed_orders_side_cycle_id", managed_orders.c.side_cycle_id)
    sa.Index("ix_managed_orders_gate_order_id", managed_orders.c.gate_order_id)

    virtual_batches = sa.Table(
        "virtual_batches", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("side_cycle_id", sa.Integer(), nullable=False),
        sa.Column("sequence_no", sa.Integer(), nullable=False),
        sa.Column("layer_no", sa.Integer(), nullable=False),
        sa.Column("source_order_id", sa.Integer(), nullable=False),
        sa.Column("original_quantity", sa.String(38), nullable=False),
        sa.Column("remaining_quantity", sa.String(38), nullable=False),
        sa.Column("average_price", sa.String(38), nullable=False),
        sa.Column("opened_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("side_cycle_id", "sequence_no", name="uq_cycle_batch_sequence"),
        sa.UniqueConstraint("source_order_id", name="uq_virtual_batches_source_order"),
        sa.ForeignKeyConstraint(["side_cycle_id"], ["side_cycles.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["source_order_id", "side_cycle_id"], ["managed_orders.id", "managed_orders.side_cycle_id"], ondelete="NO ACTION", deferrable=True, initially="DEFERRED"),
        sa.CheckConstraint("sequence_no >= 1", name="ck_virtual_batches_sequence_no"),
        sa.CheckConstraint("layer_no >= 0 AND layer_no <= 30", name="ck_virtual_batches_layer_no"),
        sa.CheckConstraint(_positive_decimal_sql("original_quantity"), name="ck_virtual_batches_original_quantity"),
        sa.CheckConstraint(_nonnegative_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_quantity_nonnegative"),
        sa.CheckConstraint("remaining_quantity <= original_quantity", name="ck_virtual_batches_remaining_quantity_bound"),
        sa.CheckConstraint(_positive_decimal_sql("average_price"), name="ck_virtual_batches_average_price"),
        sa.CheckConstraint(_canonical_decimal_sql("original_quantity"), name="ck_virtual_batches_original_canonical"),
        sa.CheckConstraint(_canonical_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_canonical"),
        sa.CheckConstraint(_canonical_decimal_sql("average_price"), name="ck_virtual_batches_average_canonical"),
        sa.CheckConstraint(_utc_timestamp_sql("opened_at"), name="ck_virtual_batches_opened_at_utc"),
    )

    execution_fills = sa.Table(
        "execution_fills", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("managed_order_id", sa.Integer(), nullable=False),
        sa.Column("source_namespace", sa.String(80), nullable=False),
        sa.Column("gate_trade_id", sa.String(96), nullable=False),
        sa.Column("quantity", sa.String(38), nullable=False),
        sa.Column("price", sa.String(38), nullable=False),
        sa.Column("fee", sa.String(38), nullable=False, server_default=sa.text(f"'{_DECIMAL_ZERO}'")),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("source_namespace", "gate_trade_id", name="uq_execution_fills_namespace_trade"),
        sa.ForeignKeyConstraint(["managed_order_id", "source_namespace"], ["managed_orders.id", "managed_orders.source_namespace"], ondelete="CASCADE"),
        sa.CheckConstraint(_positive_decimal_sql("quantity"), name="ck_execution_fills_quantity"),
        sa.CheckConstraint(_positive_decimal_sql("price"), name="ck_execution_fills_price"),
        sa.CheckConstraint("length(gate_trade_id) BETWEEN 1 AND 19 AND gate_trade_id <> '0' AND gate_trade_id NOT LIKE '0%' AND gate_trade_id NOT GLOB '*[^0-9]*' AND (length(gate_trade_id) < 19 OR gate_trade_id <= '9223372036854775807')", name="ck_execution_fills_gate_trade_id"),
        sa.CheckConstraint(_canonical_decimal_sql("quantity"), name="ck_execution_fills_quantity_canonical"),
        sa.CheckConstraint(_canonical_decimal_sql("price"), name="ck_execution_fills_price_canonical"),
        sa.CheckConstraint(_canonical_decimal_sql("fee"), name="ck_execution_fills_fee_canonical"),
        sa.CheckConstraint(_utc_timestamp_sql("occurred_at"), name="ck_execution_fills_occurred_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_fills_created_at_utc"),
    )
    sa.Index("ix_execution_fills_managed_order_id", execution_fills.c.managed_order_id)

    execution_intents = sa.Table(
        "execution_intents", metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("run_id", sa.Integer(), nullable=False),
        sa.Column("side", sa.String(8), nullable=False),
        sa.Column("kind", sa.String(48), nullable=False),
        sa.Column("idempotency_key", sa.String(160), nullable=False),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'prepared'")),
        sa.Column("gate_order_id", sa.String(80)),
        sa.Column("error_code", sa.String(120)),
        sa.Column("attempt_no", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_SERVER_DEFAULT_SQL)),
        sa.UniqueConstraint("idempotency_key", name="uq_execution_intents_idempotency_key"),
        sa.ForeignKeyConstraint(["run_id"], ["strategy_runs.id"], ondelete="CASCADE"),
        sa.CheckConstraint("side IN ('long', 'short')", name="ck_execution_intents_side"),
        sa.CheckConstraint("status IN ('prepared', 'submitted', 'confirmed', 'failed')", name="ck_execution_intents_status"),
        sa.CheckConstraint("attempt_no >= 1", name="ck_execution_intents_attempt_no"),
        sa.CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_intents_created_at_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_intents_updated_at_utc"),
    )
    sa.Index("ix_execution_intents_run_id", execution_intents.c.run_id)

    sa.Table(
        "worker_leases", metadata,
        sa.Column("name", sa.String(80), primary_key=True),
        sa.Column("holder_id", sa.String(120), nullable=False),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("expires_at > heartbeat_at", name="ck_worker_leases_expiry"),
        sa.CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_worker_leases_heartbeat_utc"),
        sa.CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_worker_leases_expiry_utc"),
    )
    return metadata


_EXECUTION_TABLE_NAMES = (
    "strategy_runs", "side_cycles", "managed_orders", "virtual_batches",
    "execution_fills", "execution_intents", "worker_leases",
)


def _create_execution_table(table: sa.Table, bind: sa.Connection) -> None:
    """Small seam for the atomic-migration regression test."""
    table.create(bind=bind)


def upgrade() -> None:
    op.create_index("uq_api_connections_id_environment", "api_connections", ["id", "environment"], unique=True)
    op.create_index("uq_strategy_configs_id_connection", "strategy_configs", ["id", "api_connection_id"], unique=True)
    metadata = _frozen_execution_metadata()
    bind = op.get_bind()
    for table_name in _EXECUTION_TABLE_NAMES:
        _create_execution_table(metadata.tables[table_name], bind)
        if op.get_context().config.attributes.get("test_fail_after_execution_table") == table_name:
            raise RuntimeError("injected migration failure")


def downgrade() -> None:
    for table_name in reversed(_EXECUTION_TABLE_NAMES):
        op.drop_table(table_name)
    op.drop_index("uq_strategy_configs_id_connection", table_name="strategy_configs")
    op.drop_index("uq_api_connections_id_environment", table_name="api_connections")
