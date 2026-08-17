"""Persist the rolling aggregate base identity and fixed reference quantity.

Revision ID: 20260814_13
Revises: 20260811_12
Create Date: 2026-08-14 03:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260814_13"
down_revision = "20260811_12"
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


def _positive(column: str) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_ZERO}'"


def upgrade() -> None:
    op.execute(
        sa.text(
            "UPDATE execution_cycle_runtime "
            "SET base_exit_entitlement_carry = :zero "
            "WHERE base_exit_entitlement_carry <> :zero"
        ).bindparams(zero=_ZERO)
    )
    with op.batch_alter_table(
        "execution_cycle_runtime", recreate="always"
    ) as batch:
        batch.add_column(
            sa.Column("rolling_base_batch_id", sa.Integer(), nullable=True)
        )
        batch.add_column(
            sa.Column(
                "rolling_base_reference_quantity", sa.String(38), nullable=True
            )
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair",
            "(rolling_base_batch_id IS NULL AND "
            "rolling_base_reference_quantity IS NULL) OR "
            "(rolling_base_batch_id IS NOT NULL AND "
            "rolling_base_reference_quantity IS NOT NULL)",
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_id_positive",
            "rolling_base_batch_id IS NULL OR rolling_base_batch_id > 0",
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_quantity_positive",
            "rolling_base_reference_quantity IS NULL OR "
            + _positive("rolling_base_reference_quantity"),
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_quantity_canonical",
            "rolling_base_reference_quantity IS NULL OR "
            + _canonical("rolling_base_reference_quantity"),
        )


def downgrade() -> None:
    connection = op.get_bind()
    bound = connection.execute(
        sa.text(
            "SELECT 1 FROM execution_cycle_runtime "
            "WHERE rolling_base_batch_id IS NOT NULL "
            "OR rolling_base_reference_quantity IS NOT NULL LIMIT 1"
        )
    ).first()
    if bound is not None:
        raise RuntimeError(
            "cannot downgrade while rolling aggregate base state is bound"
        )
    with op.batch_alter_table(
        "execution_cycle_runtime", recreate="always"
    ) as batch:
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_quantity_canonical",
            type_="check",
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_quantity_positive",
            type_="check",
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_id_positive", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair", type_="check"
        )
        batch.drop_column("rolling_base_reference_quantity")
        batch.drop_column("rolling_base_batch_id")
