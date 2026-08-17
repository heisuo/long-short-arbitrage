"""Index durable intent/order links and guard price child provenance.

Revision ID: 20260808_06
Revises: 20260808_05
Create Date: 2026-08-08 06:00:00

This revision owns all of its DDL and backfill validation.  It deliberately
imports no application model or schema compatibility object.
"""
from __future__ import annotations

import json

from alembic import op
import sqlalchemy as sa


revision = "20260808_06"
down_revision = "20260808_05"
branch_labels = None
depends_on = None


_SPECIALIZED = {
    "create_ordinary",
    "cancel_ordinary",
    "create_price_triggered",
    "cancel_price_triggered",
}


def _validate_backfill(bind) -> None:
    rows = bind.exec_driver_sql(
        "SELECT i.id, i.run_id, i.side, i.kind, i.payload_json, "
        "o.id, o.run_id, o.side, o.kind FROM execution_intents AS i "
        "LEFT JOIN managed_orders AS o ON o.id = CASE "
        "WHEN json_valid(i.payload_json) THEN "
        "json_extract(i.payload_json, '$.managed_order_id') ELSE NULL END "
        "WHERE i.kind IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered')"
    )
    for (
        intent_id,
        run_id,
        side,
        kind,
        payload_json,
        joined_order_id,
        order_run_id,
        order_side,
        order_kind,
    ) in rows:
        try:
            payload = json.loads(payload_json)
            managed_order_id = payload["managed_order_id"]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RuntimeError(
                f"specialized execution intent {intent_id} has no durable order link"
            ) from error
        if type(managed_order_id) is not int or managed_order_id <= 0:
            raise RuntimeError(
                f"specialized execution intent {intent_id} has an invalid order link"
            )
        expected_kind = (
            "price_triggered" if kind.endswith("price_triggered") else "ordinary"
        )
        if (
            joined_order_id != managed_order_id
            or (order_run_id, order_side, order_kind)
            != (run_id, side, expected_kind)
        ):
            raise RuntimeError(
                f"specialized execution intent {intent_id} order link conflicts"
            )
    duplicate_create = bind.exec_driver_sql(
        "SELECT CAST(json_extract(payload_json, '$.managed_order_id') AS INTEGER) "
        "FROM execution_intents WHERE kind IN "
        "('create_ordinary', 'create_price_triggered') GROUP BY 1 "
        "HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if duplicate_create is not None:
        raise RuntimeError("specialized execution intents duplicate an order create link")


def _backfill_links(bind) -> None:
    bind.exec_driver_sql(
        "UPDATE execution_intents SET managed_order_id=CAST(json_extract(payload_json, '$.managed_order_id') AS INTEGER) "
        "WHERE kind IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered')"
    )


def _validate_stored_links(bind) -> None:
    invalid_link = bind.exec_driver_sql(
        "SELECT i.id FROM execution_intents AS i "
        "LEFT JOIN managed_orders AS o ON o.id=i.managed_order_id "
        "WHERE i.kind IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered') AND ("
        "i.managed_order_id IS NULL OR o.id IS NULL OR i.run_id<>o.run_id OR "
        "i.side<>o.side OR "
        "(i.kind IN ('create_ordinary', 'cancel_ordinary') AND o.kind<>'ordinary') OR "
        "(i.kind IN ('create_price_triggered', 'cancel_price_triggered') "
        "AND o.kind<>'price_triggered')) LIMIT 1"
    ).first()
    if invalid_link is not None:
        raise RuntimeError("specialized execution intent has a conflicting order link")
    rows = bind.exec_driver_sql(
        "SELECT id, managed_order_id, payload_json FROM execution_intents "
        "WHERE kind IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered')"
    )
    for intent_id, managed_order_id, payload_json in rows:
        try:
            payload_order_id = json.loads(payload_json)["managed_order_id"]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RuntimeError(
                f"specialized execution intent {intent_id} payload order link is invalid"
            ) from error
        if type(payload_order_id) is not int or payload_order_id != managed_order_id:
            raise RuntimeError(
                f"specialized execution intent {intent_id} payload order link conflicts"
            )


def upgrade() -> None:
    bind = op.get_bind()
    _validate_backfill(bind)
    duplicate_active = bind.exec_driver_sql(
        "SELECT run_id, side_cycle_id, side, purpose FROM managed_orders "
        "WHERE kind='price_triggered' AND status IN "
        "('prepared', 'submitted', 'open', 'partially_filled', "
        "'cancel_pending', 'failed', 'unknown') "
        "GROUP BY run_id, side_cycle_id, side, purpose HAVING COUNT(*) > 1 LIMIT 1"
    ).first()
    if duplicate_active is not None:
        raise RuntimeError(
            "price-order business stream has multiple active predecessors"
        )
    orphan_child = bind.exec_driver_sql(
        "SELECT id FROM managed_orders WHERE kind='price_triggered' "
        "AND gate_order_id IS NOT NULL AND gate_price_order_id IS NULL LIMIT 1"
    ).first()
    if orphan_child is not None:
        raise RuntimeError(
            "price-triggered child order has no durable parent provenance"
        )

    # SQLite supports an inline REFERENCES clause while Alembic's generic
    # add_column path incorrectly tries to add the FK as a second ALTER.
    bind.exec_driver_sql(
        "ALTER TABLE execution_intents ADD COLUMN managed_order_id INTEGER "
        "REFERENCES managed_orders(id)"
    )
    _backfill_links(bind)
    op.add_column(
        "execution_intents",
        sa.Column(
            "managed_order_link_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "managed_order_link_guard = 1",
                name="ck_execution_intents_managed_order_link_guard",
            ),
            sa.CheckConstraint(
                "(kind IN ('create_ordinary', 'cancel_ordinary', "
                "'create_price_triggered', 'cancel_price_triggered') AND "
                "managed_order_id IS NOT NULL) OR "
                "(kind NOT IN ('create_ordinary', 'cancel_ordinary', "
                "'create_price_triggered', 'cancel_price_triggered') AND "
                "managed_order_id IS NULL)",
                name="ck_execution_intents_managed_order_link_scope",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.create_index(
        "ix_execution_intents_managed_order_kind_status",
        "execution_intents",
        ["managed_order_id", "kind", "status"],
    )
    op.create_index(
        "uq_execution_intents_managed_order_create",
        "execution_intents",
        ["managed_order_id"],
        unique=True,
        sqlite_where=sa.text(
            "kind IN ('create_ordinary', 'create_price_triggered')"
        ),
    )

    op.add_column(
        "managed_orders",
        sa.Column(
            "price_child_link_guard",
            sa.Integer(),
            sa.CheckConstraint(
                "price_child_link_guard = 1",
                name="ck_managed_orders_price_child_link_guard",
            ),
            sa.CheckConstraint(
                "kind <> 'price_triggered' OR gate_order_id IS NULL OR "
                "gate_price_order_id IS NOT NULL",
                name="ck_managed_orders_price_child_requires_parent",
            ),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.create_index(
        "ix_managed_orders_price_stream_attempt",
        "managed_orders",
        ["run_id", "side_cycle_id", "side", "purpose", "kind", "layer_no", "attempt_no"],
    )
    op.create_index(
        "ix_managed_orders_price_stream_latest",
        "managed_orders",
        ["run_id", "side_cycle_id", "side", "purpose", "kind", "id"],
    )
    op.create_index(
        "uq_managed_orders_active_price_stream",
        "managed_orders",
        ["run_id", "side_cycle_id", "side", "purpose"],
        unique=True,
        sqlite_where=sa.text(
            "kind = 'price_triggered' AND status IN "
            "('prepared', 'submitted', 'open', 'partially_filled', "
            "'cancel_pending', 'failed', 'unknown')"
        ),
    )


def downgrade() -> None:
    _validate_stored_links(op.get_bind())
    op.drop_index("uq_managed_orders_active_price_stream", table_name="managed_orders")
    op.drop_index("ix_managed_orders_price_stream_latest", table_name="managed_orders")
    op.drop_index("ix_managed_orders_price_stream_attempt", table_name="managed_orders")
    op.drop_column("managed_orders", "price_child_link_guard")
    op.drop_index(
        "uq_execution_intents_managed_order_create",
        table_name="execution_intents",
    )
    op.drop_index(
        "ix_execution_intents_managed_order_kind_status",
        table_name="execution_intents",
    )
    op.drop_column("execution_intents", "managed_order_link_guard")
    op.drop_column("execution_intents", "managed_order_id")
