"""Persist cross-aggregate target reference identity.

Revision ID: 20260825_17
Revises: 20260822_16
Create Date: 2026-08-25 09:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260825_17"
down_revision = "20260822_16"
branch_labels = None
depends_on = None

_ZERO = "1000000000000000000.000000000000000000"


def _canonical(column: str) -> str:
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
    column = "opposite_reference_quantity"
    canonical = _canonical(column)
    positive = (
        f"{column} IS NULL OR "
        f"substr({column}, 1, 1) = '1' AND {column} <> '{_ZERO}'"
    )
    if op.get_bind().dialect.name == "sqlite":
        op.get_bind().exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups ADD COLUMN "
            f"{column} VARCHAR(38) "
            "CONSTRAINT ck_cross_aggregate_opposite_reference_quantity_canonical "
            f"CHECK ({canonical}) "
            "CONSTRAINT ck_cross_aggregate_opposite_quantity_positive "
            f"CHECK ({positive})"
        )
    else:
        op.add_column(
            "cross_aggregate_groups", sa.Column(column, sa.String(38), nullable=True)
        )
        op.create_check_constraint(
            "ck_cross_aggregate_opposite_reference_quantity_canonical",
            "cross_aggregate_groups",
            canonical,
        )
        op.create_check_constraint(
            "ck_cross_aggregate_opposite_quantity_positive",
            "cross_aggregate_groups",
            positive,
        )


def downgrade() -> None:
    if op.get_bind().dialect.name == "sqlite":
        op.get_bind().exec_driver_sql(
            "ALTER TABLE cross_aggregate_groups DROP COLUMN "
            "opposite_reference_quantity"
        )
    else:
        op.drop_constraint(
            "ck_cross_aggregate_opposite_quantity_positive",
            "cross_aggregate_groups",
            type_="check",
        )
        op.drop_constraint(
            "ck_cross_aggregate_opposite_reference_quantity_canonical",
            "cross_aggregate_groups",
            type_="check",
        )
        op.drop_column("cross_aggregate_groups", "opposite_reference_quantity")
