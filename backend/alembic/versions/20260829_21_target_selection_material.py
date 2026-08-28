"""Persist canonical target tie candidate material.

Revision ID: 20260829_21
Revises: 20260828_20
"""

from alembic import op
import sqlalchemy as sa


revision = "20260829_21"
down_revision = "20260828_20"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Existing rows cannot be reconstructed from digest/index alone.  They stay
    # nullable until the coordinator observes the live eligible set and repairs
    # them before a Rust StateSnapshot is built.
    with op.batch_alter_table("group_target_selections", recreate="always") as batch:
        batch.add_column(
            sa.Column("candidate_material", sa.Text(), nullable=True),
            insert_after="selection_seed",
        )


def downgrade() -> None:
    with op.batch_alter_table("group_target_selections", recreate="always") as batch:
        batch.drop_column("candidate_material")
