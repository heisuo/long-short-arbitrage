"""Add backward-compatible multi-symbol strategy groups.

Revision ID: 20260825_18
Revises: 20260825_17
Create Date: 2026-08-25 20:00:00
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260825_18"
down_revision = "20260825_17"
branch_labels = None
depends_on = None


def _contract(column: str) -> str:
    return (
        f"length({column}) BETWEEN 5 AND 41 "
        f"AND instr({column}, '_') BETWEEN 3 AND 21 "
        f"AND length({column}) - instr({column}, '_') BETWEEN 2 AND 20 "
        f"AND instr(substr({column}, instr({column}, '_') + 1), '_') = 0 "
        f"AND {column} NOT GLOB '*[^A-Z0-9_]*'"
    )


def upgrade() -> None:
    op.create_table(
        "strategy_groups",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("name", sa.String(160), nullable=False),
        sa.Column("api_connection_id", sa.Integer(), nullable=False),
        sa.Column(
            "cross_symbol_aggregate_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "config_version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        sa.Column(
            "status",
            sa.String(24),
            nullable=False,
            server_default=sa.text("'draft'"),
        ),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["api_connection_id"], ["api_connections.id"], ondelete="RESTRICT"
        ),
        sa.CheckConstraint(
            "status IN ('draft', 'validated', 'start_requested', 'running', "
            "'paused', 'error', 'disabled')",
            name="ck_strategy_groups_status",
        ),
        sa.CheckConstraint(
            "config_version >= 1", name="ck_strategy_groups_config_version"
        ),
        sa.CheckConstraint("version >= 1", name="ck_strategy_groups_version"),
    )
    op.create_index(
        "ix_strategy_groups_api_connection_id",
        "strategy_groups",
        ["api_connection_id"],
    )
    op.create_index(
        "uq_strategy_groups_active_connection",
        "strategy_groups",
        ["api_connection_id"],
        unique=True,
        sqlite_where=sa.text(
            "status IN ('start_requested', 'running', 'paused')"
        ),
    )

    op.create_table(
        "strategy_group_symbols",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("group_id", sa.Integer(), nullable=False),
        sa.Column("strategy_id", sa.Integer(), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("leverage", sa.Numeric(18, 8), nullable=False),
        sa.Column("base_margin_usdt", sa.Numeric(24, 8), nullable=False),
        sa.Column(
            "lifecycle_state",
            sa.String(32),
            nullable=False,
            server_default=sa.text("'stopped'"),
        ),
        sa.Column(
            "replenishment_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "source_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "target_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["strategy_id"], ["strategy_configs.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("group_id", "contract", name="uq_strategy_group_contract"),
        sa.UniqueConstraint("strategy_id", name="uq_strategy_group_symbol_strategy"),
        sa.CheckConstraint(_contract("contract"), name="ck_strategy_group_symbols_contract"),
        sa.CheckConstraint("leverage > 0", name="ck_strategy_group_symbols_leverage"),
        sa.CheckConstraint(
            "base_margin_usdt > 0", name="ck_strategy_group_symbols_base_margin"
        ),
        sa.CheckConstraint(
            "lifecycle_state IN ('stopped', 'start_requested', 'running', "
            "'exit_only_requested', 'exit_only', 'close_requested', "
            "'isolated', 'error')",
            name="ck_strategy_group_symbols_lifecycle",
        ),
        sa.CheckConstraint("version >= 1", name="ck_strategy_group_symbols_version"),
    )
    op.create_index(
        "ix_strategy_group_symbols_group_id", "strategy_group_symbols", ["group_id"]
    )

    op.create_table(
        "strategy_group_replenishment_rules",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("group_id", sa.Integer(), nullable=False),
        sa.Column("layer_no", sa.Integer(), nullable=False),
        sa.Column("quantity_multiple", sa.Numeric(18, 8), nullable=False),
        sa.Column("price_gap_rate", sa.Numeric(18, 8), nullable=False),
        sa.Column("callback_rate", sa.Numeric(18, 8), nullable=False),
        sa.ForeignKeyConstraint(["group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("group_id", "layer_no", name="uq_strategy_group_layer"),
        sa.CheckConstraint(
            "layer_no BETWEEN 1 AND 30", name="ck_strategy_group_layer_no"
        ),
    )
    op.create_index(
        "ix_strategy_group_replenishment_rules_group_id",
        "strategy_group_replenishment_rules",
        ["group_id"],
    )

    op.create_table(
        "strategy_group_take_profit_tiers",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("group_id", sa.Integer(), nullable=False),
        sa.Column("tier_no", sa.Integer(), nullable=False),
        sa.Column("activation_profit_rate", sa.Numeric(18, 8), nullable=False),
        sa.Column("peak_drawdown_rate", sa.Numeric(18, 8), nullable=False),
        sa.ForeignKeyConstraint(["group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("group_id", "tier_no", name="uq_strategy_group_tier"),
        sa.CheckConstraint(
            "tier_no BETWEEN 1 AND 4", name="ck_strategy_group_tier_no"
        ),
    )
    op.create_index(
        "ix_strategy_group_take_profit_tiers_group_id",
        "strategy_group_take_profit_tiers",
        ["group_id"],
    )

    bind = op.get_bind()
    bind.exec_driver_sql(
        "INSERT INTO strategy_groups "
        "(id, name, api_connection_id, cross_symbol_aggregate_enabled, "
        "config_version, status, version, created_at, updated_at) "
        "SELECT id, name, api_connection_id, cross_first_order_aggregate_enabled, "
        "1, CASE WHEN status='draft' THEN 'draft' "
        "WHEN status='disabled' THEN 'disabled' ELSE 'validated' END, "
        "1, created_at, updated_at FROM strategy_configs"
    )
    bind.exec_driver_sql(
        "INSERT INTO strategy_group_symbols "
        "(id, group_id, strategy_id, contract, leverage, base_margin_usdt, "
        "lifecycle_state, replenishment_enabled, source_enabled, target_enabled, "
        "version, created_at, updated_at) "
        "SELECT id, id, id, symbol, leverage, base_margin_usdt, 'stopped', "
        "1, 1, 1, 1, created_at, updated_at FROM strategy_configs"
    )
    bind.exec_driver_sql(
        "INSERT INTO strategy_group_replenishment_rules "
        "(id, group_id, layer_no, quantity_multiple, price_gap_rate, callback_rate) "
        "SELECT id, strategy_id, layer_no, quantity_multiple, price_gap_rate, "
        "callback_rate FROM replenishment_rules"
    )
    bind.exec_driver_sql(
        "INSERT INTO strategy_group_take_profit_tiers "
        "(id, group_id, tier_no, activation_profit_rate, peak_drawdown_rate) "
        "SELECT id, strategy_id, tier_no, activation_profit_rate, "
        "peak_drawdown_rate FROM take_profit_tiers"
    )


def downgrade() -> None:
    op.drop_table("strategy_group_take_profit_tiers")
    op.drop_table("strategy_group_replenishment_rules")
    op.drop_table("strategy_group_symbols")
    op.drop_table("strategy_groups")
