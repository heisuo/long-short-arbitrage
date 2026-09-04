"""Archive group symbols without removing their historical ledger ownership."""
from alembic import op
import sqlalchemy as sa

revision = "20260904_25"
down_revision = "20260831_24"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column('strategy_group_symbols', sa.Column('removed_at', sa.DateTime(timezone=True), nullable=True))


def downgrade():
    # Restoring an archived member implicitly is not a safe downgrade.
    if op.get_bind().exec_driver_sql('SELECT 1 FROM strategy_group_symbols WHERE removed_at IS NOT NULL LIMIT 1').first():
        raise RuntimeError('symbol removal migration requires an explicit restore before downgrade')
    op.drop_column('strategy_group_symbols', 'removed_at')
