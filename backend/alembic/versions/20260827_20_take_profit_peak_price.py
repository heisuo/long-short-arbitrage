"""Add exact take-profit peak price to cycle runtime.

Revision ID: 20260827_20
Revises: 20260825_19
Create Date: 2026-08-27 12:00:00
"""

from alembic import op
import sqlalchemy as sa


revision = "20260827_20"
down_revision = "20260825_19"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "execution_cycle_runtime",
        sa.Column("take_profit_peak_price", sa.String(38), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("execution_cycle_runtime", "take_profit_peak_price")
