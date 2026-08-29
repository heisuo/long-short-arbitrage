"""Persist group-scoped market-engine recovery outcomes and batches.

Revision ID: 20260829_23
Revises: 20260829_22

This revision has not been deployed. Its pre-review intermediate shape is not
an upgrade source; supported upgrades start at revision 22.
"""

from alembic import op
import sqlalchemy as sa


revision = "20260829_23"
down_revision = "20260829_22"
branch_labels = None
depends_on = None

_ZERO = "1000000000000000000.000000000000000000"
_UTC_DEFAULT = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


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


def _timestamps() -> tuple[sa.Column, sa.Column]:
    return (
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC_DEFAULT),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC_DEFAULT),
        ),
    )


def upgrade() -> None:
    op.create_table(
        "market_engine_recovery_outcomes",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "strategy_group_id",
            sa.Integer(),
            sa.ForeignKey("strategy_groups.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("source_engine_generation", sa.String(128), nullable=False),
        sa.Column(
            "run_id",
            sa.Integer(),
            sa.ForeignKey("strategy_runs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "candidate_intent_id",
            sa.Integer(),
            sa.ForeignKey("execution_intents.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "managed_order_id",
            sa.Integer(),
            sa.ForeignKey("managed_orders.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("outcome_kind", sa.String(16), nullable=False),
        sa.Column("outcome_identity", sa.String(160), nullable=False),
        sa.Column("cumulative_quantity", sa.String(38), nullable=False),
        sa.Column("terminal", sa.Boolean(), nullable=False),
        sa.Column("aggregate_kind", sa.String(16), nullable=True),
        sa.Column("aggregate_group_id", sa.Integer(), nullable=True),
        sa.Column("post_position_version", sa.Integer(), nullable=False),
        sa.Column("post_state_version", sa.Integer(), nullable=False),
        sa.Column("receipt_payload_json", sa.Text(), nullable=True),
        sa.Column(
            "incremental_request_message_id", sa.String(36), nullable=True
        ),
        sa.Column(
            "status",
            sa.String(24),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        *_timestamps(),
        sa.UniqueConstraint(
            "outcome_identity", name="uq_market_engine_recovery_outcome_identity"
        ),
        sa.CheckConstraint(
            "length(source_engine_generation) BETWEEN 1 AND 128 "
            "AND source_engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_outcome_generation",
        ),
        sa.CheckConstraint(
            "outcome_kind IN ('fill', 'no_fill')",
            name="ck_market_engine_recovery_outcome_kind",
        ),
        sa.CheckConstraint(
            "length(outcome_identity) BETWEEN 1 AND 160 "
            "AND outcome_identity NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_outcome_identity",
        ),
        sa.CheckConstraint(
            "((outcome_kind = 'fill' AND "
            + _positive("cumulative_quantity")
            + ") OR (outcome_kind = 'no_fill' AND cumulative_quantity = '"
            + _ZERO
            + "'))",
            name="ck_market_engine_recovery_outcome_quantity_kind",
        ),
        sa.CheckConstraint(
            _canonical("cumulative_quantity"),
            name="ck_market_engine_recovery_outcome_quantity_canonical",
        ),
        sa.CheckConstraint(
            "terminal IN (0, 1)",
            name="ck_market_engine_recovery_outcome_terminal",
        ),
        sa.CheckConstraint(
            "((aggregate_kind IS NULL AND aggregate_group_id IS NULL) OR "
            "(aggregate_kind IN ('same_symbol', 'cross_symbol') "
            "AND aggregate_group_id IS NOT NULL AND aggregate_group_id >= 1))",
            name="ck_market_engine_recovery_outcome_aggregate",
        ),
        sa.CheckConstraint(
            "post_position_version >= 1 AND post_state_version >= 1",
            name="ck_market_engine_recovery_outcome_post_versions",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'incremental_claimed', 'incremental_applied', "
            "'batch_claimed', 'snapshot_absorbed')",
            name="ck_market_engine_recovery_outcome_status",
        ),
        sa.CheckConstraint(
            "incremental_request_message_id IS NULL OR "
            "(length(incremental_request_message_id) = 36 "
            "AND incremental_request_message_id NOT GLOB '*[^0-9A-Fa-f-]*')",
            name="ck_market_engine_recovery_outcome_incremental_request",
        ),
        sa.CheckConstraint(
            "version >= 1", name="ck_market_engine_recovery_outcome_version"
        ),
        sa.CheckConstraint(
            _utc("created_at"), name="ck_market_engine_recovery_outcome_created_utc"
        ),
        sa.CheckConstraint(
            _utc("updated_at"), name="ck_market_engine_recovery_outcome_updated_utc"
        ),
    )
    for column in (
        "strategy_group_id",
        "source_engine_generation",
        "run_id",
        "candidate_intent_id",
        "managed_order_id",
    ):
        op.create_index(
            f"ix_market_engine_recovery_outcomes_{column}",
            "market_engine_recovery_outcomes",
            [column],
        )

    op.create_table(
        "market_engine_recovery_batches",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "strategy_group_id",
            sa.Integer(),
            sa.ForeignKey("strategy_groups.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("engine_generation", sa.String(128), nullable=False),
        sa.Column("event_identity", sa.String(160), nullable=False),
        sa.Column("request_id", sa.String(128), nullable=False),
        sa.Column(
            "reason",
            sa.String(32),
            nullable=False,
            server_default=sa.text("'private_event_recovery'"),
        ),
        sa.Column("expected_config_version", sa.Integer(), nullable=False),
        sa.Column("expected_state_version", sa.Integer(), nullable=False),
        sa.Column("snapshot_engine_generation", sa.String(128), nullable=True),
        sa.Column("snapshot_config_version", sa.Integer(), nullable=True),
        sa.Column("snapshot_state_version", sa.Integer(), nullable=True),
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        *_timestamps(),
        sa.UniqueConstraint(
            "strategy_group_id",
            "engine_generation",
            "event_identity",
            name="uq_market_engine_recovery_batch_event",
        ),
        sa.UniqueConstraint(
            "request_id", name="uq_market_engine_recovery_batch_request"
        ),
        sa.CheckConstraint(
            "length(engine_generation) BETWEEN 1 AND 128 "
            "AND engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_generation",
        ),
        sa.CheckConstraint(
            "snapshot_engine_generation IS NULL OR "
            "(length(snapshot_engine_generation) BETWEEN 1 AND 128 "
            "AND snapshot_engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*')",
            name="ck_market_engine_recovery_batch_snapshot_generation",
        ),
        sa.CheckConstraint(
            "length(event_identity) BETWEEN 1 AND 160 "
            "AND event_identity NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_event_identity",
        ),
        sa.CheckConstraint(
            "length(request_id) BETWEEN 1 AND 128 "
            "AND request_id NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_request_id",
        ),
        sa.CheckConstraint(
            "reason = 'private_event_recovery'",
            name="ck_market_engine_recovery_batch_reason",
        ),
        sa.CheckConstraint(
            "expected_config_version >= 1 AND expected_state_version >= 1",
            name="ck_market_engine_recovery_batch_expected_floors",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'absorbed')",
            name="ck_market_engine_recovery_batch_status",
        ),
        sa.CheckConstraint(
            "((status = 'pending' AND snapshot_engine_generation IS NULL "
            "AND snapshot_config_version IS NULL AND snapshot_state_version IS NULL) OR "
            "(status = 'absorbed' AND snapshot_engine_generation IS NOT NULL "
            "AND snapshot_config_version IS NOT NULL "
            "AND snapshot_state_version IS NOT NULL "
            "AND snapshot_config_version >= expected_config_version "
            "AND snapshot_state_version >= expected_state_version))",
            name="ck_market_engine_recovery_batch_absorption",
        ),
        sa.CheckConstraint(
            "version >= 1", name="ck_market_engine_recovery_batch_version"
        ),
        sa.CheckConstraint(
            _utc("created_at"), name="ck_market_engine_recovery_batch_created_utc"
        ),
        sa.CheckConstraint(
            _utc("updated_at"), name="ck_market_engine_recovery_batch_updated_utc"
        ),
    )
    op.create_index(
        "ix_market_engine_recovery_batches_strategy_group_id",
        "market_engine_recovery_batches",
        ["strategy_group_id"],
    )

    op.create_table(
        "market_engine_recovery_items",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "recovery_batch_id",
            sa.Integer(),
            sa.ForeignKey("market_engine_recovery_batches.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "outcome_id",
            sa.Integer(),
            sa.ForeignKey("market_engine_recovery_outcomes.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        *_timestamps(),
        sa.UniqueConstraint(
            "recovery_batch_id",
            "outcome_id",
            name="uq_market_engine_recovery_item_pair",
        ),
        sa.UniqueConstraint(
            "outcome_id", name="uq_market_engine_recovery_item_outcome"
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'absorbed')",
            name="ck_market_engine_recovery_item_status",
        ),
        sa.CheckConstraint(
            _utc("created_at"), name="ck_market_engine_recovery_item_created_utc"
        ),
        sa.CheckConstraint(
            _utc("updated_at"), name="ck_market_engine_recovery_item_updated_utc"
        ),
    )
    op.create_index(
        "ix_market_engine_recovery_items_recovery_batch_id",
        "market_engine_recovery_items",
        ["recovery_batch_id"],
    )
    op.create_index(
        "ix_market_engine_recovery_items_outcome_id",
        "market_engine_recovery_items",
        ["outcome_id"],
    )


def downgrade() -> None:
    connection = op.get_bind()
    unabsorbed_outcome = connection.execute(
        sa.text(
            "SELECT 1 FROM market_engine_recovery_outcomes "
            "WHERE status IN ('pending', 'incremental_claimed', 'batch_claimed') "
            "LIMIT 1"
        )
    ).first()
    pending_batch = connection.execute(
        sa.text(
            "SELECT 1 FROM market_engine_recovery_batches "
            "WHERE status = 'pending' LIMIT 1"
        )
    ).first()
    if unabsorbed_outcome is not None or pending_batch is not None:
        raise RuntimeError(
            "market-engine recovery work must be absorbed before downgrade"
        )
    op.drop_table("market_engine_recovery_items")
    op.drop_table("market_engine_recovery_batches")
    op.drop_table("market_engine_recovery_outcomes")
