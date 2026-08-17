"""Create the readonly console baseline schema.

Revision ID: 20260806_00
Revises:
Create Date: 2026-08-06 00:00:00

"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = "20260806_00"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "users",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("password_hash", sa.String(length=512), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "api_connections",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("environment", sa.String(length=16), nullable=False),
        sa.Column("api_key_masked", sa.String(length=64), nullable=False),
        sa.Column("api_key_encrypted", sa.Text(), nullable=False),
        sa.Column("api_secret_encrypted", sa.Text(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("permission_summary", sa.Text(), nullable=True),
        sa.Column("last_tested_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_code", sa.String(length=120), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
    )
    op.create_table(
        "contract_cache",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("environment", sa.String(length=16), nullable=False),
        sa.Column("settle", sa.String(length=16), nullable=False),
        sa.Column("symbol", sa.String(length=80), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("mark_price", sa.Numeric(precision=36, scale=18), nullable=True),
        sa.Column("funding_rate", sa.Numeric(precision=36, scale=18), nullable=True),
        sa.Column("quanto_multiplier", sa.Numeric(precision=36, scale=18), nullable=False),
        sa.Column("order_size_min", sa.Numeric(precision=36, scale=18), nullable=False),
        sa.Column("order_size_max", sa.Numeric(precision=36, scale=18), nullable=True),
        sa.Column("order_size_step", sa.Numeric(precision=36, scale=18), nullable=False),
        sa.Column("price_precision", sa.Integer(), nullable=False),
        sa.Column("leverage_max", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.Column("raw_version", sa.String(length=64), nullable=True),
        sa.Column("synced_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("environment", "settle", "symbol", name="uq_contract_environment"),
    )
    op.create_index("ix_contract_cache_environment", "contract_cache", ["environment"], unique=False)
    op.create_index("ix_contract_cache_symbol", "contract_cache", ["symbol"], unique=False)
    op.create_table(
        "sessions",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("user_id", sa.Integer(), nullable=False),
        sa.Column("token_hash", sa.String(length=64), nullable=False),
        sa.Column("csrf_token_hash", sa.String(length=64), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_sessions_token_hash", "sessions", ["token_hash"], unique=True)
    op.create_table(
        "strategy_configs",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("api_connection_id", sa.Integer(), nullable=False),
        sa.Column("symbol", sa.String(length=80), nullable=False),
        sa.Column("settle", sa.String(length=16), nullable=False),
        sa.Column("direction", sa.String(length=16), nullable=False),
        sa.Column("cycle_mode", sa.String(length=16), nullable=False),
        sa.Column("leverage", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.Column("base_margin_usdt", sa.Numeric(precision=24, scale=8), nullable=False),
        sa.Column("opening_double_enabled", sa.Boolean(), nullable=False),
        sa.Column("first_order_share", sa.Numeric(precision=8, scale=6), nullable=False),
        sa.Column("max_layers", sa.Integer(), nullable=False),
        sa.Column("risk_warning_layer", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["api_connection_id"], ["api_connections.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "replenishment_rules",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("strategy_id", sa.Integer(), nullable=False),
        sa.Column("layer_no", sa.Integer(), nullable=False),
        sa.Column("quantity_multiple", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.Column("price_gap_rate", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.Column("callback_rate", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.ForeignKeyConstraint(["strategy_id"], ["strategy_configs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("strategy_id", "layer_no", name="uq_strategy_layer"),
    )
    op.create_index(
        "ix_replenishment_rules_strategy_id", "replenishment_rules", ["strategy_id"], unique=False
    )
    op.create_table(
        "take_profit_tiers",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("strategy_id", sa.Integer(), nullable=False),
        sa.Column("tier_no", sa.Integer(), nullable=False),
        sa.Column("activation_profit_rate", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.Column("peak_drawdown_rate", sa.Numeric(precision=18, scale=8), nullable=False),
        sa.ForeignKeyConstraint(["strategy_id"], ["strategy_configs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("strategy_id", "tier_no", name="uq_strategy_tier"),
    )
    op.create_index(
        "ix_take_profit_tiers_strategy_id", "take_profit_tiers", ["strategy_id"], unique=False
    )
    op.create_table(
        "audit_logs",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("result", sa.String(length=24), nullable=False),
        sa.Column("actor_user_id", sa.Integer(), nullable=True),
        sa.Column("resource_type", sa.String(length=80), nullable=True),
        sa.Column("resource_id", sa.String(length=80), nullable=True),
        sa.Column("redacted_detail", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["actor_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_audit_logs_event_type", "audit_logs", ["event_type"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_audit_logs_event_type", table_name="audit_logs")
    op.drop_table("audit_logs")
    op.drop_index("ix_take_profit_tiers_strategy_id", table_name="take_profit_tiers")
    op.drop_table("take_profit_tiers")
    op.drop_index("ix_replenishment_rules_strategy_id", table_name="replenishment_rules")
    op.drop_table("replenishment_rules")
    op.drop_table("strategy_configs")
    op.drop_index("ix_sessions_token_hash", table_name="sessions")
    op.drop_table("sessions")
    op.drop_index("ix_contract_cache_symbol", table_name="contract_cache")
    op.drop_index("ix_contract_cache_environment", table_name="contract_cache")
    op.drop_table("contract_cache")
    op.drop_table("api_connections")
    op.drop_table("users")
