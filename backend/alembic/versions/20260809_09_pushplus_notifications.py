"""Persist encrypted PushPlus settings and durable notification outbox.

Revision ID: 20260809_09
Revises: 20260808_08
Create Date: 2026-08-09 09:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260809_09"
down_revision = "20260808_08"
branch_labels = None
depends_on = None

_UTC_DEFAULT = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


def _utc(column: str) -> str:
    return (
        f"(length({column}) = 26 AND substr({column}, 5, 1) = '-' "
        f"AND substr({column}, 8, 1) = '-' AND substr({column}, 11, 1) = ' ' "
        f"AND substr({column}, 1, 4) BETWEEN '0001' AND '9999' "
        f"AND substr({column}, 14, 1) = ':' AND substr({column}, 17, 1) = ':' "
        f"AND substr({column}, 12, 2) BETWEEN '00' AND '23' "
        f"AND substr({column}, 15, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 18, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 21, 6) NOT GLOB '*[^0-9]*' "
        f"AND {column} NOT GLOB '*[^0-9 .:-]*' "
        f"AND julianday(substr({column}, 1, 19)) IS NOT NULL "
        f"AND strftime('%Y-%m-%d %H:%M:%S', "
        f"julianday(substr({column}, 1, 19))) = substr({column}, 1, 19))"
    )


def upgrade() -> None:
    op.create_table(
        "notification_settings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("token_encrypted", sa.Text(), nullable=True),
        sa.Column("token_masked", sa.String(64), nullable=True),
        sa.Column("transaction_enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("network_enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("risk_enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("service_enabled", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("quiet_minutes", sa.Integer(), nullable=False, server_default=sa.text("5")),
        sa.Column("dropped_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("last_request_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_request_status", sa.String(32), nullable=True),
        sa.Column("last_message_id", sa.String(120), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.CheckConstraint("id = 1", name="ck_notification_settings_global_row"),
        sa.CheckConstraint(
            "(token_encrypted IS NULL AND token_masked IS NULL) OR "
            "(token_encrypted IS NOT NULL AND token_masked IS NOT NULL)",
            name="ck_notification_settings_token_pair",
        ),
        sa.CheckConstraint("enabled = 0 OR token_encrypted IS NOT NULL", name="ck_notification_settings_enabled_token"),
        sa.CheckConstraint(
            "enabled IN (0, 1) AND transaction_enabled IN (0, 1) AND "
            "network_enabled IN (0, 1) AND risk_enabled IN (0, 1) AND "
            "service_enabled IN (0, 1)",
            name="ck_notification_settings_booleans",
        ),
        sa.CheckConstraint("quiet_minutes BETWEEN 1 AND 60", name="ck_notification_settings_quiet_minutes"),
        sa.CheckConstraint("dropped_count >= 0", name="ck_notification_settings_dropped_count"),
        sa.CheckConstraint("version >= 1", name="ck_notification_settings_version"),
        sa.CheckConstraint("last_request_at IS NULL OR " + _utc("last_request_at"), name="ck_notification_settings_last_request_utc"),
        sa.CheckConstraint(_utc("created_at"), name="ck_notification_settings_created_at_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_notification_settings_updated_at_utc"),
    )
    op.create_table(
        "notification_outbox",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("category", sa.String(24), nullable=False),
        sa.Column("priority", sa.String(16), nullable=False, server_default=sa.text("'normal'")),
        sa.Column("dedup_key", sa.String(240), nullable=False),
        sa.Column("environment", sa.String(16), nullable=False),
        sa.Column("strategy_id", sa.Integer(), nullable=True),
        sa.Column("side", sa.String(8), nullable=True),
        sa.Column("event_code", sa.String(120), nullable=False),
        sa.Column("title", sa.String(160), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("repeat_count", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("evictable", sa.Boolean(), nullable=False, server_default=sa.text("0")),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'pending'")),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("claim_token", sa.String(120), nullable=True),
        sa.Column("pushplus_message_id", sa.String(120), nullable=True),
        sa.Column("error_code", sa.String(120), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.CheckConstraint("category IN ('transaction', 'network', 'risk', 'service')", name="ck_notification_outbox_category"),
        sa.CheckConstraint("priority IN ('normal', 'high', 'critical')", name="ck_notification_outbox_priority"),
        sa.CheckConstraint("environment IN ('testnet', 'live', 'system')", name="ck_notification_outbox_environment"),
        sa.CheckConstraint("side IS NULL OR side IN ('long', 'short')", name="ck_notification_outbox_side"),
        sa.CheckConstraint("status IN ('pending', 'dispatching', 'retry', 'accepted', 'failed', 'skipped')", name="ck_notification_outbox_status"),
        sa.CheckConstraint("attempt_count BETWEEN 0 AND 3", name="ck_notification_outbox_attempt_count"),
        sa.CheckConstraint("repeat_count >= 1", name="ck_notification_outbox_repeat_count"),
        sa.CheckConstraint(
            "evictable IN (0, 1) AND "
            "(category NOT IN ('transaction', 'risk') OR evictable = 0)",
            name="ck_notification_outbox_evictable",
        ),
        sa.CheckConstraint("length(dedup_key) BETWEEN 1 AND 240", name="ck_notification_outbox_dedup_key"),
        sa.CheckConstraint("length(event_code) BETWEEN 1 AND 120", name="ck_notification_outbox_event_code"),
        sa.CheckConstraint(_utc("occurred_at"), name="ck_notification_outbox_occurred_at_utc"),
        sa.CheckConstraint(_utc("next_attempt_at"), name="ck_notification_outbox_next_attempt_utc"),
        sa.CheckConstraint(_utc("created_at"), name="ck_notification_outbox_created_at_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_notification_outbox_updated_at_utc"),
    )
    op.create_index(
        "ix_notification_outbox_dispatch",
        "notification_outbox",
        ["status", "next_attempt_at", "priority", "id"],
    )
    op.create_index(
        "ix_notification_outbox_dedup",
        "notification_outbox",
        ["dedup_key", "occurred_at", "id"],
    )


def downgrade() -> None:
    op.drop_index("ix_notification_outbox_dedup", table_name="notification_outbox")
    op.drop_index("ix_notification_outbox_dispatch", table_name="notification_outbox")
    op.drop_table("notification_outbox")
    op.drop_table("notification_settings")
