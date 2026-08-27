"""Persist deterministic cross-symbol tie selection outcome.

Revision ID: 20260828_20
Revises: 20260827_20
"""

from alembic import op
import sqlalchemy as sa


revision = "20260828_20"
down_revision = "20260827_20"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table(
        "group_target_selections", recreate="always"
    ) as batch:
        batch.add_column(
            sa.Column(
                "selection_seed",
                sa.Integer(),
                nullable=False,
                server_default=sa.text("0"),
            ),
            insert_before="target_reference_version",
        )
        batch.create_check_constraint(
            "ck_group_target_selection_seed",
            "selection_seed BETWEEN 0 AND 2147483647",
        )


def downgrade() -> None:
    with op.batch_alter_table(
        "group_target_selections", recreate="always"
    ) as batch:
        batch.drop_constraint("ck_group_target_selection_seed", type_="check")
        batch.drop_column("selection_seed")
