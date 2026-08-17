"""Bound fill-recovery history and active-order scans.

Revision ID: 20260808_08
Revises: 20260808_07
Create Date: 2026-08-08 08:00:00

This revision is self-contained and validates linked execution identity before DDL.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260808_08"
down_revision = "20260808_07"
branch_labels = None
depends_on = None


_UNRESOLVED = (
    "'submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown'"
)


def _validate_before_ddl(bind) -> None:
    invalid = bind.exec_driver_sql(
        "SELECT o.id FROM managed_orders AS o "
        "LEFT JOIN strategy_runs AS r ON r.id=o.run_id "
        "WHERE (o.gate_order_id IS NOT NULL OR o.gate_price_order_id IS NOT NULL) "
        "AND (r.id IS NULL OR r.source_namespace<>o.source_namespace OR "
        "r.settle<>'usdt') LIMIT 1"
    ).first()
    if invalid is not None:
        raise RuntimeError("fill recovery linked order identity conflicts")


def upgrade() -> None:
    bind = op.get_bind()
    _validate_before_ddl(bind)
    op.create_index(
        "ix_managed_orders_recovery_gate_active",
        "managed_orders",
        ["source_namespace", "status", "id"],
        sqlite_where=sa.text(
            f"gate_order_id IS NOT NULL AND status IN ({_UNRESOLVED})"
        ),
    )
    op.create_index(
        "ix_managed_orders_recovery_price_active",
        "managed_orders",
        ["source_namespace", "status", "id"],
        sqlite_where=sa.text(
            f"gate_price_order_id IS NOT NULL AND status IN ({_UNRESOLVED})"
        ),
    )
    op.create_index(
        "ix_managed_orders_recovery_linked_created",
        "managed_orders",
        ["source_namespace", "created_at"],
        sqlite_where=sa.text("gate_order_id IS NOT NULL"),
    )


def downgrade() -> None:
    _validate_before_ddl(op.get_bind())
    op.drop_index(
        "ix_managed_orders_recovery_linked_created",
        table_name="managed_orders",
    )
    op.drop_index(
        "ix_managed_orders_recovery_price_active",
        table_name="managed_orders",
    )
    op.drop_index(
        "ix_managed_orders_recovery_gate_active",
        table_name="managed_orders",
    )
