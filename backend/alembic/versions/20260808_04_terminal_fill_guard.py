"""Enforce terminal-order and integral fill-cap invariants.

Revision ID: 20260808_04
Revises: 20260808_03
Create Date: 2026-08-08 04:00:00

This revision owns all of its DDL. It deliberately imports no application
model or schema compatibility object.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260808_04"
down_revision = "20260808_03"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders "
        "WHERE status IN ('filled', 'canceled') "
        "AND terminal_fill_quantity IS NULL LIMIT 1"
    ).first() is not None:
        raise RuntimeError(
            "terminal orders without an exchange-confirmed fill quantity require "
            "manual Gate reconciliation before upgrade"
        )
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders WHERE terminal_fill_quantity IS NOT NULL "
        "AND substr(terminal_fill_quantity, 21, 18) <> "
        "'000000000000000000' LIMIT 1"
    ).first() is not None:
        raise RuntimeError(
            "fractional terminal fill quantity requires manual Gate reconciliation "
            "before upgrade"
        )

    # SQLite cannot add a new table-level cross-column CHECK without rebuilding
    # the parent table. A fixed guard column owns the invariant safely.
    op.add_column(
        "managed_orders",
        sa.Column(
            "terminal_fill_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "terminal_fill_guard = 1",
                name="ck_managed_orders_terminal_fill_guard",
            ),
            sa.CheckConstraint(
                "((status IN ('filled', 'canceled')) AND "
                "terminal_fill_quantity IS NOT NULL) OR "
                "((status NOT IN ('filled', 'canceled')) AND "
                "terminal_fill_quantity IS NULL)",
                name="ck_managed_orders_terminal_fill_quantity_pair",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                "substr(terminal_fill_quantity, 21, 18) = "
                "'000000000000000000'",
                name="ck_managed_orders_terminal_fill_quantity_integral",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )


def downgrade() -> None:
    op.drop_column("managed_orders", "terminal_fill_guard")
