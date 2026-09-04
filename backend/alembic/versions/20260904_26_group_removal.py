"""Archive strategy groups while preserving historical ledger ownership."""
from alembic import op
import sqlalchemy as sa

revision = "20260904_26"
down_revision = "20260904_25"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column('strategy_groups', sa.Column('removed_at', sa.DateTime(timezone=True), nullable=True))


def downgrade():
    if op.get_bind().exec_driver_sql('SELECT 1 FROM strategy_groups WHERE removed_at IS NOT NULL LIMIT 1').first():
        raise RuntimeError('group removal migration requires explicit review before downgrade')
    op.drop_column('strategy_groups', 'removed_at')
