"""Persist redacted observer worker runtime health.

Revision ID: 20260810_10
Revises: 20260809_09
Create Date: 2026-08-10 10:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260810_10"
down_revision = "20260809_09"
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
        "worker_runtime_status",
        sa.Column("name", sa.String(80), primary_key=True),
        sa.Column("holder_id", sa.String(120), nullable=True),
        sa.Column("environment", sa.String(16), nullable=False, server_default=sa.text("'testnet'")),
        sa.Column("observer_only", sa.Boolean(), nullable=False, server_default=sa.text("1")),
        sa.Column("phase", sa.String(24), nullable=False, server_default=sa.text("'stopped'")),
        sa.Column("last_heartbeat_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_ws_message_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_rest_success_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("consecutive_rest_failures", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("active_runs", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("active_contracts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("last_error_code", sa.String(120), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("1")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text(_UTC_DEFAULT)),
        sa.CheckConstraint("name = 'execution-observer'", name="ck_worker_runtime_status_singleton"),
        sa.CheckConstraint("environment = 'testnet'", name="ck_worker_runtime_status_environment"),
        sa.CheckConstraint("observer_only = 1", name="ck_worker_runtime_status_observer_only"),
        sa.CheckConstraint(
            "phase IN ('stopped', 'starting', 'reconciling', 'observing', 'paused', 'error')",
            name="ck_worker_runtime_status_phase",
        ),
        sa.CheckConstraint(
            "holder_id IS NULL OR (length(holder_id) BETWEEN 1 AND 120 AND "
            "holder_id NOT GLOB '*[^A-Za-z0-9_.:-]*')",
            name="ck_worker_runtime_status_holder",
        ),
        sa.CheckConstraint(
            "(phase = 'stopped' AND holder_id IS NULL) OR "
            "(phase <> 'stopped' AND holder_id IS NOT NULL AND last_heartbeat_at IS NOT NULL)",
            name="ck_worker_runtime_status_phase_holder",
        ),
        sa.CheckConstraint("active_runs BETWEEN 0 AND 10000", name="ck_worker_runtime_status_active_runs"),
        sa.CheckConstraint("active_contracts BETWEEN 0 AND 1000", name="ck_worker_runtime_status_active_contracts"),
        sa.CheckConstraint(
            "consecutive_rest_failures BETWEEN 0 AND 3",
            name="ck_worker_runtime_status_rest_failures",
        ),
        sa.CheckConstraint(
            "last_error_code IS NULL OR (length(last_error_code) BETWEEN 1 AND 120 "
            "AND last_error_code NOT GLOB '*[^A-Z0-9_.:-]*')",
            name="ck_worker_runtime_status_error_code",
        ),
        sa.CheckConstraint("version >= 1", name="ck_worker_runtime_status_version"),
        sa.CheckConstraint("last_heartbeat_at IS NULL OR " + _utc("last_heartbeat_at"), name="ck_worker_runtime_status_heartbeat_utc"),
        sa.CheckConstraint("last_ws_message_at IS NULL OR " + _utc("last_ws_message_at"), name="ck_worker_runtime_status_ws_utc"),
        sa.CheckConstraint("last_rest_success_at IS NULL OR " + _utc("last_rest_success_at"), name="ck_worker_runtime_status_rest_utc"),
        sa.CheckConstraint(_utc("created_at"), name="ck_worker_runtime_status_created_at_utc"),
        sa.CheckConstraint(_utc("updated_at"), name="ck_worker_runtime_status_updated_at_utc"),
    )


def downgrade() -> None:
    op.drop_table("worker_runtime_status")
