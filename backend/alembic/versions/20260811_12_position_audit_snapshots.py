"""Add append-only event position audit snapshots.

Revision ID: 20260811_12
Revises: 20260811_11
Create Date: 2026-08-11 04:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260811_12"
down_revision = "20260811_11"
branch_labels = None
depends_on = None

_UTC_DEFAULT = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"
_ZERO = "1000000000000000000.000000000000000000"


def _utc(column: str) -> str:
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
        f"AND strftime('%Y-%m-%d %H:%M:%S', julianday(substr({column}, 1, 19))) "
        f"= substr({column}, 1, 19))"
    )


def _canonical(column: str) -> str:
    return (
        f"length({column}) = 38 AND substr({column}, 1, 1) IN ('0', '1') "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 2, 18) NOT GLOB '*[^0-9]*' "
        f"AND substr({column}, 21, 18) NOT GLOB '*[^0-9]*' "
        f"AND (substr({column}, 1, 1) = '1' OR "
        f"substr({column}, 2) <> '999999999999999999.999999999999999999')"
    )


def _nonnegative(column: str) -> str:
    return f"substr({column}, 1, 1) = '1'"


def _contract(column: str) -> str:
    return (
        f"length({column}) BETWEEN 5 AND 41 "
        f"AND instr({column}, '_') BETWEEN 3 AND 21 "
        f"AND length({column}) - instr({column}, '_') BETWEEN 2 AND 20 "
        f"AND instr(substr({column}, instr({column}, '_') + 1), '_') = 0 "
        f"AND {column} NOT GLOB '*[^A-Z0-9_]*'"
    )


def upgrade() -> None:
    decimal_columns = (
        "gate_long_size",
        "gate_long_entry_price",
        "gate_long_mark_price",
        "gate_long_margin",
        "gate_long_unrealized_pnl",
        "gate_long_liquidation_price",
        "gate_long_leverage",
        "gate_short_size",
        "gate_short_entry_price",
        "gate_short_mark_price",
        "gate_short_margin",
        "gate_short_unrealized_pnl",
        "gate_short_liquidation_price",
        "gate_short_leverage",
        "local_long_average_price",
        "local_short_average_price",
    )
    op.create_table(
        "position_audit_snapshots",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "run_id",
            sa.Integer(),
            sa.ForeignKey("strategy_runs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("strategy_id", sa.Integer(), nullable=False),
        sa.Column("api_connection_id", sa.Integer(), nullable=False),
        sa.Column("environment", sa.String(16), nullable=False),
        sa.Column("settle", sa.String(16), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reason", sa.String(32), nullable=False),
        sa.Column("consistency_status", sa.String(16), nullable=False),
        sa.Column("safe_error_code", sa.String(120), nullable=True),
        sa.Column("event_fingerprint", sa.String(64), nullable=False),
        sa.Column("gate_long_size", sa.String(38), nullable=True),
        sa.Column("gate_long_entry_price", sa.String(38), nullable=True),
        sa.Column("gate_long_mark_price", sa.String(38), nullable=True),
        sa.Column("gate_long_margin", sa.String(38), nullable=True),
        sa.Column("gate_long_unrealized_pnl", sa.String(38), nullable=True),
        sa.Column("gate_long_liquidation_price", sa.String(38), nullable=True),
        sa.Column("gate_long_leverage", sa.String(38), nullable=True),
        sa.Column("gate_short_size", sa.String(38), nullable=True),
        sa.Column("gate_short_entry_price", sa.String(38), nullable=True),
        sa.Column("gate_short_mark_price", sa.String(38), nullable=True),
        sa.Column("gate_short_margin", sa.String(38), nullable=True),
        sa.Column("gate_short_unrealized_pnl", sa.String(38), nullable=True),
        sa.Column("gate_short_liquidation_price", sa.String(38), nullable=True),
        sa.Column("gate_short_leverage", sa.String(38), nullable=True),
        sa.Column("local_long_size", sa.String(38), nullable=False),
        sa.Column("local_long_average_price", sa.String(38), nullable=True),
        sa.Column("local_short_size", sa.String(38), nullable=False),
        sa.Column("local_short_average_price", sa.String(38), nullable=True),
        sa.Column("open_ordinary_orders", sa.Integer(), nullable=False),
        sa.Column("open_condition_orders", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC_DEFAULT),
        ),
        sa.CheckConstraint(
            "environment IN ('testnet', 'live')",
            name="ck_position_audit_environment",
        ),
        sa.CheckConstraint("settle = 'usdt'", name="ck_position_audit_settle"),
        sa.CheckConstraint(_contract("contract"), name="ck_position_audit_contract"),
        sa.CheckConstraint(
            "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
            "'take_profit_fill', 'order_reconciled', 'cycle_started', "
            "'cycle_stopped', 'cycle_reset', 'position_mismatch', 'execution_error')",
            name="ck_position_audit_reason",
        ),
        sa.CheckConstraint(
            "consistency_status IN ('matched', 'mismatch', 'unavailable')",
            name="ck_position_audit_consistency",
        ),
        sa.CheckConstraint(
            "length(event_fingerprint) = 64 "
            "AND event_fingerprint NOT GLOB '*[^0-9a-f]*'",
            name="ck_position_audit_fingerprint",
        ),
        sa.CheckConstraint(
            "safe_error_code IS NULL OR (length(safe_error_code) BETWEEN 1 AND 120 "
            "AND safe_error_code NOT GLOB '*[^A-Z0-9_.:-]*')",
            name="ck_position_audit_error_code",
        ),
        sa.CheckConstraint(
            "((consistency_status = 'unavailable' AND safe_error_code IS NOT NULL "
            "AND gate_long_size IS NULL AND gate_short_size IS NULL) OR "
            "(consistency_status IN ('matched', 'mismatch') AND safe_error_code IS NULL "
            "AND gate_long_size IS NOT NULL AND gate_short_size IS NOT NULL))",
            name="ck_position_audit_availability",
        ),
        sa.CheckConstraint(
            "open_ordinary_orders BETWEEN 0 AND 10000",
            name="ck_position_audit_ordinary_count",
        ),
        sa.CheckConstraint(
            "open_condition_orders BETWEEN 0 AND 10000",
            name="ck_position_audit_condition_count",
        ),
        sa.CheckConstraint(
            _nonnegative("local_long_size"),
            name="ck_position_audit_local_long_nonnegative",
        ),
        sa.CheckConstraint(
            _nonnegative("local_short_size"),
            name="ck_position_audit_local_short_nonnegative",
        ),
        sa.CheckConstraint(
            "gate_long_size IS NULL OR " + _nonnegative("gate_long_size"),
            name="ck_position_audit_gate_long_nonnegative",
        ),
        sa.CheckConstraint(
            "gate_short_size IS NULL OR " + _nonnegative("gate_short_size"),
            name="ck_position_audit_gate_short_nonnegative",
        ),
        sa.CheckConstraint(
            f"(local_long_size = '{_ZERO}' AND local_long_average_price IS NULL) "
            f"OR (local_long_size <> '{_ZERO}' AND local_long_average_price IS NOT NULL)",
            name="ck_position_audit_local_long_average_pair",
        ),
        sa.CheckConstraint(
            f"(local_short_size = '{_ZERO}' AND local_short_average_price IS NULL) "
            f"OR (local_short_size <> '{_ZERO}' AND local_short_average_price IS NOT NULL)",
            name="ck_position_audit_local_short_average_pair",
        ),
        *(
            sa.CheckConstraint(
                f"{column} IS NULL OR " + _canonical(column),
                name=f"ck_position_audit_{column}_canonical",
            )
            for column in decimal_columns
        ),
        sa.CheckConstraint(
            _canonical("local_long_size"),
            name="ck_position_audit_local_long_size_canonical",
        ),
        sa.CheckConstraint(
            _canonical("local_short_size"),
            name="ck_position_audit_local_short_size_canonical",
        ),
        sa.CheckConstraint(
            _utc("observed_at"), name="ck_position_audit_observed_at_utc"
        ),
        sa.CheckConstraint(
            _utc("created_at"), name="ck_position_audit_created_at_utc"
        ),
    )
    op.create_index(
        "uq_position_audit_event_fingerprint",
        "position_audit_snapshots",
        ["event_fingerprint"],
        unique=True,
    )
    op.create_index(
        "ix_position_audit_run_observed",
        "position_audit_snapshots",
        ["run_id", "observed_at", "id"],
    )
    op.create_index(
        "ix_position_audit_contract_observed",
        "position_audit_snapshots",
        ["contract", "observed_at", "id"],
    )
    op.create_index(
        "ix_position_audit_status_observed",
        "position_audit_snapshots",
        ["consistency_status", "observed_at", "id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_position_audit_status_observed",
        table_name="position_audit_snapshots",
    )
    op.drop_index(
        "ix_position_audit_contract_observed",
        table_name="position_audit_snapshots",
    )
    op.drop_index(
        "ix_position_audit_run_observed",
        table_name="position_audit_snapshots",
    )
    op.drop_index(
        "uq_position_audit_event_fingerprint",
        table_name="position_audit_snapshots",
    )
    op.drop_table("position_audit_snapshots")
