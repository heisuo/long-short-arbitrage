"""Persist cross-symbol allocation plans before exchange submission.

Revision ID: 20260829_22
Revises: 20260829_21
"""

from alembic import op
import sqlalchemy as sa


revision = "20260829_22"
down_revision = "20260829_21"
branch_labels = None
depends_on = None

_ZERO = "1000000000000000000.000000000000000000"


def _canonical(column: str) -> str:
    return (
        f"length({column}) = 38 AND substr({column}, 1, 1) IN ('0', '1') "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 2, 18) NOT GLOB '*[^0-9]*' "
        f"AND substr({column}, 21, 18) NOT GLOB '*[^0-9]*' "
        f"AND (substr({column}, 1, 1) = '1' OR "
        f"substr({column}, 2) <> '999999999999999999.999999999999999999')"
    )


def _positive(column: str) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_ZERO}'"


def _nonnegative(column: str) -> str:
    return f"substr({column}, 1, 1) = '1'"


def upgrade() -> None:
    with op.batch_alter_table(
        "cross_symbol_batch_allocations", recreate="always"
    ) as batch:
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_positive", type_="check"
        )
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_canonical", type_="check"
        )
        batch.add_column(
            sa.Column("planned_quantity", sa.String(38), nullable=True),
            insert_before="applied_quantity",
        )
    op.execute(
        "UPDATE cross_symbol_batch_allocations "
        "SET planned_quantity = applied_quantity"
    )
    with op.batch_alter_table(
        "cross_symbol_batch_allocations", recreate="always"
    ) as batch:
        batch.alter_column(
            "planned_quantity", existing_type=sa.String(38), nullable=False
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_planned_positive",
            _positive("planned_quantity"),
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_applied_nonnegative",
            _nonnegative("applied_quantity"),
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_applied_bound",
            "applied_quantity <= planned_quantity",
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_planned_canonical",
            _canonical("planned_quantity"),
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_canonical",
            _canonical("applied_quantity"),
        )


def downgrade() -> None:
    # Revision 21 cannot represent a prepared but unapplied allocation. Refuse
    # to erase that durable distinction during an unsafe downgrade.
    connection = op.get_bind()
    if connection.exec_driver_sql(
        "SELECT 1 FROM cross_symbol_batch_allocations "
        "WHERE planned_quantity <> applied_quantity LIMIT 1"
    ).first() is not None:
        raise RuntimeError(
            "cross-symbol allocation plans must be fully applied before downgrade"
        )
    with op.batch_alter_table(
        "cross_symbol_batch_allocations", recreate="always"
    ) as batch:
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_planned_positive", type_="check"
        )
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_applied_nonnegative", type_="check"
        )
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_applied_bound", type_="check"
        )
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_planned_canonical", type_="check"
        )
        batch.drop_constraint(
            "ck_cross_symbol_batch_allocation_canonical", type_="check"
        )
        batch.drop_column("planned_quantity")
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_positive",
            _positive("applied_quantity"),
        )
        batch.create_check_constraint(
            "ck_cross_symbol_batch_allocation_canonical",
            _canonical("applied_quantity"),
        )
