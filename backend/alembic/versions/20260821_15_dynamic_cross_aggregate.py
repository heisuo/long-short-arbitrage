"""Add dynamic cross-aggregate plan state.

Revision ID: 20260821_15
Revises: 20260821_14
Create Date: 2026-08-21 08:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260821_15"
down_revision = "20260821_14"
branch_labels = None
depends_on = None


def upgrade() -> None:
    connection = op.get_bind()
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups ADD COLUMN "
            "total_layer_count INTEGER NOT NULL DEFAULT 1 "
            "CONSTRAINT ck_cross_aggregate_total_layer_count "
            "CHECK (total_layer_count BETWEEN 1 AND 60)"
        )
        connection.exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups ADD COLUMN "
            "replan_requested BOOLEAN NOT NULL DEFAULT false "
            "CONSTRAINT ck_cross_aggregate_replan_requested "
            "CHECK (replan_requested IN (0, 1))"
        )
    else:
        op.add_column(
            "cross_aggregate_groups",
            sa.Column(
                "total_layer_count",
                sa.Integer(),
                nullable=False,
                server_default=sa.text("1"),
            ),
        )
        op.add_column(
            "cross_aggregate_groups",
            sa.Column(
                "replan_requested",
                sa.Boolean(),
                nullable=False,
                server_default=sa.text("false"),
            ),
        )
        op.create_check_constraint(
            "ck_cross_aggregate_total_layer_count",
            "cross_aggregate_groups",
            "total_layer_count BETWEEN 1 AND 60",
        )
        op.create_check_constraint(
            "ck_cross_aggregate_replan_requested",
            "cross_aggregate_groups",
            "replan_requested IN (0, 1)",
        )
    connection.execute(
        sa.text(
            "UPDATE cross_aggregate_groups SET total_layer_count = "
            "opposite_layer_count"
        )
    )


def downgrade() -> None:
    connection = op.get_bind()
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups DROP COLUMN replan_requested"
        )
        connection.exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups DROP COLUMN total_layer_count"
        )
    else:
        op.drop_constraint(
            "ck_cross_aggregate_replan_requested",
            "cross_aggregate_groups",
            type_="check",
        )
        op.drop_constraint(
            "ck_cross_aggregate_total_layer_count",
            "cross_aggregate_groups",
            type_="check",
        )
        op.drop_column("cross_aggregate_groups", "replan_requested")
        op.drop_column("cross_aggregate_groups", "total_layer_count")
