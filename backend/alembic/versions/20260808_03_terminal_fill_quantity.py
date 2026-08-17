"""Persist the exchange-confirmed terminal fill quantity cap.

Revision ID: 20260808_03
Revises: 20260808_02
Create Date: 2026-08-08 03:00:00

This revision owns all of its DDL. It deliberately imports no application
model or schema compatibility object.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260808_03"
down_revision = "20260808_02"
branch_labels = None
depends_on = None

def _canonical_decimal_sql(column: str) -> str:
    return (
        f"length({column}) = 38 "
        f"AND substr({column}, 1, 1) IN ('0', '1') "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 2, 18) NOT GLOB '*[^0-9]*' "
        f"AND substr({column}, 21, 18) NOT GLOB '*[^0-9]*' "
        f"AND (substr({column}, 1, 1) = '1' OR "
        f"substr({column}, 2) <> '999999999999999999.999999999999999999')"
    )


def upgrade() -> None:
    op.add_column(
        "managed_orders",
        sa.Column(
            "terminal_fill_quantity",
            sa.String(38),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                + _canonical_decimal_sql("terminal_fill_quantity"),
                name="ck_managed_orders_terminal_fill_quantity_canonical",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                "substr(terminal_fill_quantity, 1, 1) = '1'",
                name="ck_managed_orders_terminal_fill_quantity_nonnegative",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                "terminal_fill_quantity <= requested_quantity",
                name="ck_managed_orders_terminal_fill_quantity_requested_bound",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                "filled_quantity <= terminal_fill_quantity",
                name="ck_managed_orders_terminal_fill_quantity_filled_bound",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR "
                "status IN ('filled', 'canceled')",
                name="ck_managed_orders_terminal_fill_quantity_status",
            ),
            sa.CheckConstraint(
                "terminal_fill_quantity IS NULL OR status <> 'filled' OR "
                "terminal_fill_quantity = requested_quantity",
                name="ck_managed_orders_terminal_fill_quantity_filled_exact",
            ),
            nullable=True,
        ),
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders "
        "WHERE terminal_fill_quantity IS NOT NULL LIMIT 1"
    ).first() is not None:
        raise RuntimeError(
            "downgrade blocked: terminal fill quantity state would be lost"
        )
    op.drop_column("managed_orders", "terminal_fill_quantity")
