"""Persist autonomous execution worker state.

Revision ID: 20260811_11
Revises: 20260810_10
Create Date: 2026-08-11 03:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260811_11"
down_revision = "20260810_10"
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


def _positive(column: str) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_ZERO}'"


def upgrade() -> None:
    op.create_table(
        "execution_run_runtime",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "run_id",
            sa.Integer(),
            sa.ForeignKey("strategy_runs.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("command_kind", sa.String(24), nullable=False, server_default=sa.text("'start'")),
        sa.Column("command_seq", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("risk_action", sa.String(24), nullable=False, server_default=sa.text("'normal'")),
        sa.Column("consecutive_rest_failures", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("last_market_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.CheckConstraint("command_kind IN ('start', 'pause', 'stop', 'emergency_close')", name="ck_execution_run_runtime_command"),
        sa.CheckConstraint("risk_action IN ('normal', 'warn', 'stop_adds', 'pause', 'critical')", name="ck_execution_run_runtime_risk_action"),
        sa.CheckConstraint("command_seq >= 1", name="ck_execution_run_runtime_command_seq"),
        sa.CheckConstraint("consecutive_rest_failures BETWEEN 0 AND 3", name="ck_execution_run_runtime_rest_failures"),
        sa.CheckConstraint("version >= 1", name="ck_execution_run_runtime_version"),
        sa.CheckConstraint("last_market_at IS NULL OR " + _utc("last_market_at"), name="ck_execution_run_runtime_market_utc"),
        sa.CheckConstraint(_utc("created_at"), name="ck_execution_run_runtime_created_at_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_execution_run_runtime_updated_at_utc"),
    )
    op.create_table(
        "execution_cycle_runtime",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "side_cycle_id",
            sa.Integer(),
            sa.ForeignKey("side_cycles.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("replenishment_armed", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("replenishment_target_price", sa.String(38), nullable=True),
        sa.Column("active_tier_snapshot", sa.Integer(), nullable=True),
        sa.Column("take_profit_target_price", sa.String(38), nullable=True),
        sa.Column("base_exit_entitlement_carry", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("last_market_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.CheckConstraint("(replenishment_armed = 0 AND replenishment_target_price IS NULL) OR (replenishment_armed = 1 AND replenishment_target_price IS NOT NULL)", name="ck_execution_cycle_runtime_replenishment_pair"),
        sa.CheckConstraint("(active_tier_snapshot IS NULL AND take_profit_target_price IS NULL) OR (active_tier_snapshot BETWEEN 1 AND 4 AND take_profit_target_price IS NOT NULL)", name="ck_execution_cycle_runtime_take_profit_pair"),
        sa.CheckConstraint("replenishment_target_price IS NULL OR " + _positive("replenishment_target_price"), name="ck_execution_cycle_runtime_replenishment_positive"),
        sa.CheckConstraint("take_profit_target_price IS NULL OR " + _positive("take_profit_target_price"), name="ck_execution_cycle_runtime_take_profit_positive"),
        sa.CheckConstraint("replenishment_target_price IS NULL OR " + _canonical("replenishment_target_price"), name="ck_execution_cycle_runtime_replenishment_canonical"),
        sa.CheckConstraint("take_profit_target_price IS NULL OR " + _canonical("take_profit_target_price"), name="ck_execution_cycle_runtime_take_profit_canonical"),
        sa.CheckConstraint("substr(base_exit_entitlement_carry, 1, 1) = '1'", name="ck_execution_cycle_runtime_base_exit_carry_nonnegative"),
        sa.CheckConstraint(_canonical("base_exit_entitlement_carry"), name="ck_execution_cycle_runtime_base_exit_carry_canonical"),
        sa.CheckConstraint("version >= 1", name="ck_execution_cycle_runtime_version"),
        sa.CheckConstraint("last_market_at IS NULL OR " + _utc("last_market_at"), name="ck_execution_cycle_runtime_market_utc"),
        sa.CheckConstraint(_utc("created_at"), name="ck_execution_cycle_runtime_created_at_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_execution_cycle_runtime_updated_at_utc"),
    )


def downgrade() -> None:
    op.drop_table("execution_cycle_runtime")
    op.drop_table("execution_run_runtime")
