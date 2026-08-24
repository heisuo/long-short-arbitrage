"""Allow cross-first-order execution audit reasons.

Revision ID: 20260822_16
Revises: 20260821_15
Create Date: 2026-08-22 13:30:00
"""
from __future__ import annotations

from alembic import op


revision = "20260822_16"
down_revision = "20260821_15"
branch_labels = None
depends_on = None

_LEGACY_REASON_CHECK = (
    "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
    "'take_profit_fill', 'order_reconciled', 'cycle_started', "
    "'cycle_stopped', 'cycle_reset', 'position_mismatch', 'execution_error')"
)
_EXECUTION_REASON_CHECK = (
    "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
    "'base_refill_fill', 'take_profit_fill', 'cross_take_profit_fill', "
    "'cross_aggregate_completed', 'order_reconciled', 'cycle_started', "
    "'cycle_stopped', 'cycle_reset', 'position_mismatch', 'execution_error')"
)


def _replace_reason_check(expression: str) -> None:
    with op.batch_alter_table(
        "position_audit_snapshots", recreate="always"
    ) as batch:
        batch.drop_constraint("ck_position_audit_reason", type_="check")
        batch.create_check_constraint("ck_position_audit_reason", expression)


def upgrade() -> None:
    _replace_reason_check(_EXECUTION_REASON_CHECK)


def downgrade() -> None:
    new_reason_count = op.get_bind().exec_driver_sql(
        "SELECT count(*) FROM position_audit_snapshots WHERE reason IN "
        "('base_refill_fill', 'cross_take_profit_fill', "
        "'cross_aggregate_completed')"
    ).scalar_one()
    if new_reason_count:
        raise RuntimeError(
            "position audit execution reasons cannot be downgraded losslessly; "
            "restore the pre-upgrade database backup"
        )
    _replace_reason_check(_LEGACY_REASON_CHECK)
