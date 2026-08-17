"""Persist explicitly authorized dynamic price-order full closes.

Revision ID: 20260808_05
Revises: 20260808_04
Create Date: 2026-08-08 05:00:00

This revision owns all of its DDL. It deliberately imports no application
model or schema compatibility object.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260808_05"
down_revision = "20260808_04"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "managed_orders",
        sa.Column(
            "dynamic_full_close",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.add_column(
        "managed_orders",
        sa.Column("authorized_max_quantity", sa.String(length=38), nullable=True),
    )
    # A fixed guard column installs cross-column invariants without rebuilding
    # managed_orders and its composite foreign-key/index topology.
    op.add_column(
        "managed_orders",
        sa.Column(
            "dynamic_full_close_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "dynamic_full_close_guard = 1",
                name="ck_managed_orders_dynamic_full_close_guard",
            ),
            sa.CheckConstraint(
                "dynamic_full_close IN (0, 1)",
                name="ck_managed_orders_dynamic_full_close_boolean",
            ),
            sa.CheckConstraint(
                "dynamic_full_close = 0 OR "
                "(kind = 'price_triggered' AND reduce_only = 1 AND "
                "purpose IN ('take_profit', 'emergency_close'))",
                name="ck_managed_orders_dynamic_full_close_scope",
            ),
            sa.CheckConstraint(
                "(dynamic_full_close = 0 AND authorized_max_quantity IS NULL) OR "
                "(dynamic_full_close = 1 AND authorized_max_quantity IS NOT NULL)",
                name="ck_managed_orders_dynamic_full_close_authorization_pair",
            ),
            sa.CheckConstraint(
                "authorized_max_quantity IS NULL OR "
                "substr(authorized_max_quantity, 1, 1) = '1' AND "
                "authorized_max_quantity <> "
                "'1000000000000000000.000000000000000000'",
                name="ck_managed_orders_authorized_max_quantity_positive",
            ),
            sa.CheckConstraint(
                "authorized_max_quantity IS NULL OR "
                "length(authorized_max_quantity) = 38 AND "
                "substr(authorized_max_quantity, 1, 1) IN ('0', '1') AND "
                "substr(authorized_max_quantity, 20, 1) = '.' AND "
                "substr(authorized_max_quantity, 2, 18) NOT GLOB '*[^0-9]*' AND "
                "substr(authorized_max_quantity, 21, 18) NOT GLOB '*[^0-9]*' AND "
                "(substr(authorized_max_quantity, 1, 1) = '1' OR "
                "substr(authorized_max_quantity, 2) <> "
                "'999999999999999999.999999999999999999')",
                name="ck_managed_orders_authorized_max_quantity_canonical",
            ),
            sa.CheckConstraint(
                "authorized_max_quantity IS NULL OR "
                "substr(authorized_max_quantity, 21, 18) = "
                "'000000000000000000'",
                name="ck_managed_orders_authorized_max_quantity_integral",
            ),
            sa.CheckConstraint(
                "dynamic_full_close = 0 OR "
                "((status = 'filled' AND "
                "requested_quantity <= authorized_max_quantity) OR "
                "(status <> 'filled' AND "
                "requested_quantity = authorized_max_quantity))",
                name="ck_managed_orders_dynamic_full_close_quantity",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.exec_driver_sql(
        "SELECT 1 FROM managed_orders WHERE dynamic_full_close = 1 LIMIT 1"
    ).first() is not None:
        raise RuntimeError(
            "dynamic full-close orders require manual Gate reconciliation "
            "before downgrade"
        )
    op.drop_column("managed_orders", "dynamic_full_close_guard")
    op.drop_column("managed_orders", "authorized_max_quantity")
    op.drop_column("managed_orders", "dynamic_full_close")
