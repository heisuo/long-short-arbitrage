"""Guarantee one durable specialized cancel intent per managed order.

Revision ID: 20260808_07
Revises: 20260808_06
Create Date: 2026-08-08 07:00:00

This revision is self-contained and validates every affected row before DDL.
"""
from __future__ import annotations

import json

from alembic import op
import sqlalchemy as sa


revision = "20260808_07"
down_revision = "20260808_06"
branch_labels = None
depends_on = None


_SPECIALIZED = (
    "'create_ordinary', 'cancel_ordinary', "
    "'create_price_triggered', 'cancel_price_triggered'"
)
_CANCEL_KINDS = "'cancel_ordinary', 'cancel_price_triggered'"


def _validate_before_ddl(bind) -> None:
    invalid_link = bind.exec_driver_sql(
        "SELECT i.id FROM execution_intents AS i "
        "LEFT JOIN managed_orders AS o ON o.id=i.managed_order_id "
        f"WHERE i.kind IN ({_SPECIALIZED}) AND ("
        "i.managed_order_id IS NULL OR o.id IS NULL OR i.run_id<>o.run_id OR "
        "i.side<>o.side OR "
        "(i.kind IN ('create_ordinary', 'cancel_ordinary') AND o.kind<>'ordinary') OR "
        "(i.kind IN ('create_price_triggered', 'cancel_price_triggered') "
        "AND o.kind<>'price_triggered')) LIMIT 1"
    ).first()
    if invalid_link is not None:
        raise RuntimeError("specialized execution intent has a conflicting order link")

    linked_payloads = bind.exec_driver_sql(
        "SELECT id, managed_order_id, payload_json FROM execution_intents "
        f"WHERE kind IN ({_SPECIALIZED})"
    )
    for intent_id, managed_order_id, payload_json in linked_payloads:
        try:
            payload = json.loads(payload_json)
            payload_order_id = payload["managed_order_id"]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RuntimeError(
                f"specialized execution intent {intent_id} payload order link is invalid"
            ) from error
        if type(payload_order_id) is not int or payload_order_id != managed_order_id:
            raise RuntimeError(
                f"specialized execution intent {intent_id} payload order link conflicts"
            )

    duplicate_cancel = bind.exec_driver_sql(
        "SELECT managed_order_id FROM execution_intents "
        f"WHERE kind IN ({_CANCEL_KINDS}) GROUP BY managed_order_id "
        "HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if duplicate_cancel is not None:
        raise RuntimeError("managed order has multiple durable cancel intents")


def upgrade() -> None:
    bind = op.get_bind()
    _validate_before_ddl(bind)
    op.create_index(
        "uq_execution_intents_managed_order_cancel",
        "execution_intents",
        ["managed_order_id"],
        unique=True,
        sqlite_where=sa.text(
            "kind IN ('cancel_ordinary', 'cancel_price_triggered')"
        ),
    )


def downgrade() -> None:
    _validate_before_ddl(op.get_bind())
    op.drop_index(
        "uq_execution_intents_managed_order_cancel",
        table_name="execution_intents",
    )
