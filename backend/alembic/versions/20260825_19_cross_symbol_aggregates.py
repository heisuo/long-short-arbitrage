"""Add durable cross-symbol aggregate tracking and quantity locks.

Revision ID: 20260825_19
Revises: 20260825_18
Create Date: 2026-08-25 22:00:00
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260825_19"
down_revision = "20260825_18"
branch_labels = None
depends_on = None

_ZERO = "1000000000000000000.000000000000000000"
_UTC = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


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


def _timestamps() -> tuple[sa.Column, sa.Column]:
    return (
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC),
        ),
    )


def upgrade() -> None:
    op.create_table(
        "group_target_selections",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("strategy_group_id", sa.Integer(), nullable=False),
        sa.Column("selected_symbol_id", sa.Integer(), nullable=False),
        sa.Column("selected_contract", sa.String(48), nullable=False),
        sa.Column("selected_side", sa.String(8), nullable=False),
        sa.Column("max_loss_layers", sa.Integer(), nullable=False),
        sa.Column("target_active_layers", sa.Integer(), nullable=False),
        sa.Column("candidate_digest", sa.String(64), nullable=False),
        sa.Column("target_reference_version", sa.Integer(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        *_timestamps(),
        sa.ForeignKeyConstraint(["strategy_group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["selected_symbol_id"], ["strategy_group_symbols.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("strategy_group_id", name="uq_group_target_selection_group"),
        sa.CheckConstraint("selected_side IN ('long', 'short')", name="ck_group_target_side"),
        sa.CheckConstraint("max_loss_layers BETWEEN 1 AND 31", name="ck_group_target_loss_layers"),
        sa.CheckConstraint(
            "target_active_layers BETWEEN max_loss_layers AND 31",
            name="ck_group_target_active_layers",
        ),
        sa.CheckConstraint(
            "length(candidate_digest) = 64 AND candidate_digest NOT GLOB '*[^0-9a-f]*'",
            name="ck_group_target_digest",
        ),
        sa.CheckConstraint("target_reference_version >= 1", name="ck_group_target_reference_version"),
        sa.CheckConstraint("version >= 1", name="ck_group_target_version"),
        sa.CheckConstraint(_contract("selected_contract"), name="ck_group_target_contract"),
        sa.CheckConstraint(_utc("created_at"), name="ck_group_target_created_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_group_target_updated_utc"),
    )
    op.create_index("ix_group_target_selections_strategy_group_id", "group_target_selections", ["strategy_group_id"])

    op.create_table(
        "cross_symbol_aggregate_groups",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("strategy_group_id", sa.Integer(), nullable=False),
        sa.Column("owner_symbol_id", sa.Integer(), nullable=False),
        sa.Column("source_symbol_id", sa.Integer(), nullable=False),
        sa.Column("target_symbol_id", sa.Integer(), nullable=False),
        sa.Column("source_run_id", sa.Integer(), nullable=False),
        sa.Column("source_cycle_id", sa.Integer(), nullable=False),
        sa.Column("source_batch_id", sa.Integer(), nullable=False),
        sa.Column("target_cycle_id", sa.Integer(), nullable=False),
        sa.Column("source_contract", sa.String(48), nullable=False),
        sa.Column("source_side", sa.String(8), nullable=False),
        sa.Column("target_contract", sa.String(48), nullable=False),
        sa.Column("target_side", sa.String(8), nullable=False),
        sa.Column("target_loss_layers", sa.Integer(), nullable=False),
        sa.Column("target_active_layers", sa.Integer(), nullable=False),
        sa.Column("target_reference_version", sa.Integer(), nullable=False),
        sa.Column("config_version", sa.Integer(), nullable=False),
        sa.Column("selection_version", sa.Integer(), nullable=False),
        *(
            sa.Column(column, sa.String(38), nullable=False)
            for column in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
            )
        ),
        sa.Column("source_projected_pnl_usdt", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("target_projected_pnl_usdt", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("combined_projected_pnl_usdt", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("current_profit_rate", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'tracking'")),
        sa.Column("active_tier", sa.Integer(), nullable=True),
        sa.Column("peak_profit_rate", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("trigger_profit_rate", sa.String(38), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        *_timestamps(),
        sa.ForeignKeyConstraint(["strategy_group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["owner_symbol_id"], ["strategy_group_symbols.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_symbol_id"], ["strategy_group_symbols.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["target_symbol_id"], ["strategy_group_symbols.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_run_id"], ["strategy_runs.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_cycle_id"], ["side_cycles.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_batch_id"], ["virtual_batches.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["target_cycle_id"], ["side_cycles.id"], ondelete="RESTRICT"),
        sa.CheckConstraint("source_side IN ('long', 'short') AND target_side IN ('long', 'short')", name="ck_cross_symbol_sides"),
        sa.CheckConstraint(
            "status IN ('tracking', 'prepared', 'submitting', 'draining', 'completed', 'canceled', 'error')",
            name="ck_cross_symbol_status",
        ),
        sa.CheckConstraint(
            "target_loss_layers BETWEEN 1 AND target_active_layers AND target_active_layers BETWEEN 1 AND 31",
            name="ck_cross_symbol_target_layers",
        ),
        sa.CheckConstraint("target_reference_version >= 1", name="ck_cross_symbol_reference_version"),
        sa.CheckConstraint("config_version >= 1", name="ck_cross_symbol_config_version"),
        sa.CheckConstraint("selection_version >= 1", name="ck_cross_symbol_selection_version"),
        sa.CheckConstraint("active_tier IS NULL OR active_tier BETWEEN 1 AND 4", name="ck_cross_symbol_active_tier"),
        sa.CheckConstraint("trigger_profit_rate IS NULL OR active_tier IS NOT NULL", name="ck_cross_symbol_tracker_pair"),
        *(
            sa.CheckConstraint(_positive(column), name=f"ck_cross_symbol_{column}_positive")
            for column in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
            )
        ),
        sa.CheckConstraint(_nonnegative("peak_profit_rate"), name="ck_cross_symbol_peak_nonnegative"),
        *(
            sa.CheckConstraint(_canonical(column), name=f"ck_cross_symbol_{column}_canonical")
            for column in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
                "peak_profit_rate",
            )
        ),
        sa.CheckConstraint("trigger_profit_rate IS NULL OR " + _canonical("trigger_profit_rate"), name="ck_cross_symbol_trigger_canonical"),
        *(
            sa.CheckConstraint(_canonical(column), name=f"ck_cross_symbol_{column}_canonical")
            for column in (
                "source_projected_pnl_usdt",
                "target_projected_pnl_usdt",
                "combined_projected_pnl_usdt",
                "current_profit_rate",
            )
        ),
        sa.CheckConstraint("version >= 1", name="ck_cross_symbol_version"),
        sa.CheckConstraint(_contract("source_contract"), name="ck_cross_symbol_source_contract"),
        sa.CheckConstraint(_contract("target_contract"), name="ck_cross_symbol_target_contract"),
        sa.CheckConstraint(_utc("created_at"), name="ck_cross_symbol_created_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_cross_symbol_updated_utc"),
    )
    for column in ("strategy_group_id", "owner_symbol_id", "source_run_id", "source_batch_id", "target_cycle_id"):
        op.create_index(f"ix_cross_symbol_aggregate_groups_{column}", "cross_symbol_aggregate_groups", [column])
    op.create_index(
        "uq_cross_symbol_active_source_batch",
        "cross_symbol_aggregate_groups",
        ["source_batch_id"],
        unique=True,
        sqlite_where=sa.text("status IN ('tracking', 'prepared', 'submitting', 'draining')"),
    )

    op.create_table(
        "cross_symbol_aggregate_legs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("aggregate_group_id", sa.Integer(), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("side", sa.String(8), nullable=False),
        sa.Column("cycle_id", sa.Integer(), nullable=False),
        sa.Column("planned_quantity", sa.String(38), nullable=False),
        sa.Column("filled_quantity", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("average_fill_price", sa.String(38), nullable=True),
        sa.Column("client_tag", sa.String(30), nullable=False),
        sa.Column("gate_order_id", sa.String(80), nullable=True),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'pending'")),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        *_timestamps(),
        sa.ForeignKeyConstraint(["aggregate_group_id"], ["cross_symbol_aggregate_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["cycle_id"], ["side_cycles.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("aggregate_group_id", "role", name="uq_cross_symbol_leg_role"),
        sa.UniqueConstraint("client_tag", name="uq_cross_symbol_leg_client_tag"),
        sa.CheckConstraint("role IN ('source', 'target')", name="ck_cross_symbol_leg_role"),
        sa.CheckConstraint("side IN ('long', 'short')", name="ck_cross_symbol_leg_side"),
        sa.CheckConstraint("status IN ('pending', 'prepared', 'submitted', 'unknown', 'partially_filled', 'filled', 'canceled', 'error')", name="ck_cross_symbol_leg_status"),
        sa.CheckConstraint(_positive("planned_quantity"), name="ck_cross_symbol_leg_planned_positive"),
        sa.CheckConstraint(_nonnegative("filled_quantity"), name="ck_cross_symbol_leg_filled_nonnegative"),
        sa.CheckConstraint("filled_quantity <= planned_quantity", name="ck_cross_symbol_leg_filled_bound"),
        sa.CheckConstraint(
            f"(filled_quantity = '{_ZERO}' AND average_fill_price IS NULL) OR "
            f"(filled_quantity <> '{_ZERO}' AND average_fill_price IS NOT NULL)",
            name="ck_cross_symbol_leg_average_pair",
        ),
        sa.CheckConstraint(_canonical("planned_quantity"), name="ck_cross_symbol_leg_planned_canonical"),
        sa.CheckConstraint(_canonical("filled_quantity"), name="ck_cross_symbol_leg_filled_canonical"),
        sa.CheckConstraint("average_fill_price IS NULL OR " + _positive("average_fill_price"), name="ck_cross_symbol_leg_average_positive"),
        sa.CheckConstraint("average_fill_price IS NULL OR " + _canonical("average_fill_price"), name="ck_cross_symbol_leg_average_canonical"),
        sa.CheckConstraint(_contract("contract"), name="ck_cross_symbol_leg_contract"),
        sa.CheckConstraint("version >= 1", name="ck_cross_symbol_leg_version"),
        sa.CheckConstraint(_utc("created_at"), name="ck_cross_symbol_leg_created_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_cross_symbol_leg_updated_utc"),
    )
    op.create_index("ix_cross_symbol_aggregate_legs_aggregate_group_id", "cross_symbol_aggregate_legs", ["aggregate_group_id"])
    op.create_index(
        "uq_cross_symbol_leg_gate_order",
        "cross_symbol_aggregate_legs",
        ["gate_order_id"],
        unique=True,
        sqlite_where=sa.text("gate_order_id IS NOT NULL"),
    )

    op.create_table(
        "execution_quantity_locks",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("strategy_group_id", sa.Integer(), nullable=False),
        sa.Column("aggregate_group_id", sa.Integer(), nullable=False),
        sa.Column("cycle_id", sa.Integer(), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("contract", sa.String(48), nullable=False),
        sa.Column("side", sa.String(8), nullable=False),
        sa.Column("quantity", sa.String(38), nullable=False),
        sa.Column("consumed_quantity", sa.String(38), nullable=False, server_default=sa.text(f"'{_ZERO}'")),
        sa.Column("status", sa.String(16), nullable=False, server_default=sa.text("'active'")),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        *_timestamps(),
        sa.ForeignKeyConstraint(["strategy_group_id"], ["strategy_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["aggregate_group_id"], ["cross_symbol_aggregate_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["cycle_id"], ["side_cycles.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("aggregate_group_id", "role", name="uq_execution_quantity_lock_group_role"),
        sa.CheckConstraint("side IN ('long', 'short')", name="ck_execution_quantity_lock_side"),
        sa.CheckConstraint("role IN ('source', 'target')", name="ck_execution_quantity_lock_role"),
        sa.CheckConstraint("status IN ('active', 'consumed', 'released', 'error')", name="ck_execution_quantity_lock_status"),
        sa.CheckConstraint(_positive("quantity"), name="ck_execution_quantity_lock_positive"),
        sa.CheckConstraint(_nonnegative("consumed_quantity"), name="ck_execution_quantity_lock_consumed_nonnegative"),
        sa.CheckConstraint("consumed_quantity <= quantity", name="ck_execution_quantity_lock_consumed_bound"),
        sa.CheckConstraint(_canonical("quantity"), name="ck_execution_quantity_lock_canonical"),
        sa.CheckConstraint(_canonical("consumed_quantity"), name="ck_execution_quantity_lock_consumed_canonical"),
        sa.CheckConstraint(_contract("contract"), name="ck_execution_quantity_lock_contract"),
        sa.CheckConstraint("version >= 1", name="ck_execution_quantity_lock_version"),
        sa.CheckConstraint(_utc("created_at"), name="ck_execution_quantity_lock_created_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_execution_quantity_lock_updated_utc"),
    )
    for column in ("strategy_group_id", "aggregate_group_id", "cycle_id"):
        op.create_index(f"ix_execution_quantity_locks_{column}", "execution_quantity_locks", [column])
    op.create_index(
        "ix_execution_quantity_locks_active_target",
        "execution_quantity_locks",
        ["strategy_group_id", "cycle_id", "status"],
    )

    op.create_table(
        "cross_symbol_batch_allocations",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("aggregate_group_id", sa.Integer(), nullable=False),
        sa.Column("leg_id", sa.Integer(), nullable=False),
        sa.Column("batch_id", sa.Integer(), nullable=False),
        sa.Column("applied_quantity", sa.String(38), nullable=False),
        sa.ForeignKeyConstraint(["aggregate_group_id"], ["cross_symbol_aggregate_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["leg_id"], ["cross_symbol_aggregate_legs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["batch_id"], ["virtual_batches.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("leg_id", "batch_id", name="uq_cross_symbol_batch_allocation"),
        sa.CheckConstraint(_positive("applied_quantity"), name="ck_cross_symbol_batch_allocation_positive"),
        sa.CheckConstraint(_canonical("applied_quantity"), name="ck_cross_symbol_batch_allocation_canonical"),
    )
    for column in ("aggregate_group_id", "leg_id", "batch_id"):
        op.create_index(f"ix_cross_symbol_batch_allocations_{column}", "cross_symbol_batch_allocations", [column])

    op.create_table(
        "cross_symbol_leg_fills",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("aggregate_group_id", sa.Integer(), nullable=False),
        sa.Column("leg_id", sa.Integer(), nullable=False),
        sa.Column("source_namespace", sa.String(80), nullable=False),
        sa.Column("fill_id", sa.String(80), nullable=False),
        sa.Column("quantity", sa.String(38), nullable=False),
        sa.Column("price", sa.String(38), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(["aggregate_group_id"], ["cross_symbol_aggregate_groups.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["leg_id"], ["cross_symbol_aggregate_legs.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("source_namespace", "fill_id", name="uq_cross_symbol_leg_fill"),
        sa.CheckConstraint(_positive("quantity"), name="ck_cross_symbol_leg_fill_quantity_positive"),
        sa.CheckConstraint(_positive("price"), name="ck_cross_symbol_leg_fill_price_positive"),
        sa.CheckConstraint(_canonical("quantity"), name="ck_cross_symbol_leg_fill_quantity_canonical"),
        sa.CheckConstraint(_canonical("price"), name="ck_cross_symbol_leg_fill_price_canonical"),
        sa.CheckConstraint(_utc("created_at"), name="ck_cross_symbol_leg_fill_created_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_cross_symbol_leg_fill_updated_utc"),
    )
    op.create_index("ix_cross_symbol_leg_fills_aggregate_group_id", "cross_symbol_leg_fills", ["aggregate_group_id"])
    op.create_index("ix_cross_symbol_leg_fills_leg_id", "cross_symbol_leg_fills", ["leg_id"])


def downgrade() -> None:
    op.drop_table("cross_symbol_leg_fills")
    op.drop_table("cross_symbol_batch_allocations")
    op.drop_table("execution_quantity_locks")
    op.drop_table("cross_symbol_aggregate_legs")
    op.drop_table("cross_symbol_aggregate_groups")
    op.drop_table("group_target_selections")
