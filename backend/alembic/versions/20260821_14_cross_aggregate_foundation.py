"""Add cross-direction first-order aggregation persistence.

Revision ID: 20260821_14
Revises: 20260814_13
Create Date: 2026-08-21 03:00:00
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "20260821_14"
down_revision = "20260814_13"
branch_labels = None
depends_on = None

_ZERO = "1000000000000000000.000000000000000000"
_UTC = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


def _canonical(column: str) -> str:
    return (
        f"length({column}) = 38 "
        f"AND substr({column}, 1, 1) IN ('0', '1') "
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
        f"AND strftime('%Y-%m-%d %H:%M:%S', julianday(substr({column}, 1, 19))) = substr({column}, 1, 19))"
    )


def _managed_orders_copy_table() -> sa.Table:
    """Reflect managed_orders without losing revision-06 column constraints.

    SQLite's batch recreation promotes reflected column-level checks to table
    checks.  That changes the historical downgrade semantics: revision 06
    relies on DROP COLUMN also removing the two checks declared on the column.
    Keep those checks attached to the column and normalize Boolean defaults so
    the rebuilt table remains byte-for-byte compatible with the frozen schema.
    """
    metadata = sa.MetaData()
    table = sa.Table("managed_orders", metadata, autoload_with=op.get_bind())
    terminal_guard_checks = {
        "ck_managed_orders_terminal_fill_guard",
        "ck_managed_orders_terminal_fill_quantity_pair",
        "ck_managed_orders_terminal_fill_quantity_integral",
    }
    dynamic_guard_checks = {
        "ck_managed_orders_dynamic_full_close_guard",
        "ck_managed_orders_dynamic_full_close_boolean",
        "ck_managed_orders_dynamic_full_close_scope",
        "ck_managed_orders_dynamic_full_close_authorization_pair",
        "ck_managed_orders_authorized_max_quantity_positive",
        "ck_managed_orders_authorized_max_quantity_canonical",
        "ck_managed_orders_authorized_max_quantity_integral",
        "ck_managed_orders_dynamic_full_close_quantity",
    }
    price_guard_checks = {
        "ck_managed_orders_price_child_link_guard",
        "ck_managed_orders_price_child_requires_parent",
    }
    revision_two_check_owners = {
        "ck_managed_orders_kind": "kind",
        "ck_managed_orders_gate_price_order_id": "gate_price_order_id",
        "ck_managed_orders_kind_parent": "gate_price_order_id",
        "ck_managed_orders_version": "version",
        "ck_managed_orders_gate_order_id_format_version": (
            "gate_order_id_format_version"
        ),
        "ck_managed_orders_gate_order_id_format_guard": (
            "gate_order_id_format_guard"
        ),
        "ck_managed_orders_gate_order_id_format": "gate_order_id_format_guard",
    }
    column_checks: dict[str, tuple[str, sa.sql.elements.TextClause]] = {}
    for constraint in tuple(table.constraints):
        owner: str | None = None
        if constraint.name in terminal_guard_checks:
            owner = "terminal_fill_guard"
        elif constraint.name and constraint.name.startswith(
            "ck_managed_orders_terminal_fill_quantity_"
        ):
            owner = "terminal_fill_quantity"
        elif constraint.name in dynamic_guard_checks:
            owner = "dynamic_full_close_guard"
        elif constraint.name in price_guard_checks:
            owner = "price_child_link_guard"
        elif constraint.name in revision_two_check_owners:
            owner = revision_two_check_owners[constraint.name]
        if owner is not None:
            column_checks[constraint.name] = (owner, constraint.sqltext)
            table.constraints.remove(constraint)
    for name, (column_name, sqltext) in column_checks.items():
        table.c[column_name].constraints.add(
            sa.CheckConstraint(sqltext, name=name)
        )
    for column_name in ("reduce_only", "dynamic_full_close"):
        table.c[column_name].server_default = sa.DefaultClause(sa.text("false"))
    return table


def _assert_reference_prices_recoverable() -> None:
    connection = op.get_bind()
    missing = connection.execute(
        sa.text(
            "SELECT r.side_cycle_id FROM execution_cycle_runtime AS r "
            "LEFT JOIN virtual_batches AS b ON b.id = r.rolling_base_batch_id "
            "WHERE r.rolling_base_batch_id IS NOT NULL "
            "AND (b.id IS NULL OR b.average_price IS NULL) LIMIT 1"
        )
    ).first()
    if missing is not None:
        raise RuntimeError(
            "cannot migrate cross aggregate reference price without its rolling base batch"
        )


def _defer_sqlite_foreign_keys() -> None:
    """Allow a referenced table to be rebuilt inside the migration transaction."""
    connection = op.get_bind()
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql("PRAGMA defer_foreign_keys=ON")


def _backup_cascading_fill_history() -> None:
    connection = op.get_bind()
    if connection.dialect.name != "sqlite":
        return
    connection.exec_driver_sql(
        "DROP TABLE IF EXISTS temp.cross_aggregate_execution_fills_backup"
    )
    connection.exec_driver_sql(
        "CREATE TEMP TABLE cross_aggregate_execution_fills_backup AS "
        "SELECT id, managed_order_id, source_namespace, gate_trade_id, "
        "quantity, price, fee, occurred_at, created_at FROM execution_fills"
    )


def _restore_cascading_fill_history() -> None:
    connection = op.get_bind()
    if connection.dialect.name != "sqlite":
        return
    expected = connection.exec_driver_sql(
        "SELECT count(*) FROM cross_aggregate_execution_fills_backup"
    ).scalar_one()
    connection.exec_driver_sql(
        "INSERT INTO execution_fills "
        "(id, managed_order_id, source_namespace, gate_trade_id, quantity, "
        "price, fee, occurred_at, created_at) "
        "SELECT id, managed_order_id, source_namespace, gate_trade_id, "
        "quantity, price, fee, occurred_at, created_at "
        "FROM cross_aggregate_execution_fills_backup"
    )
    restored = connection.exec_driver_sql(
        "SELECT count(*) FROM execution_fills"
    ).scalar_one()
    if restored != expected:
        raise RuntimeError("cross aggregate migration did not preserve fill history")
    connection.exec_driver_sql(
        "DROP TABLE cross_aggregate_execution_fills_backup"
    )


def _finish_sqlite_foreign_key_rebuild() -> None:
    connection = op.get_bind()
    if connection.dialect.name != "sqlite":
        return
    violation = connection.exec_driver_sql("PRAGMA foreign_key_check").first()
    if violation is not None:
        raise RuntimeError("cross aggregate migration produced an invalid foreign key")
    # SQLite retains an internal deferred-violation counter after DROP+recreate
    # even when the replacement table satisfies every current reference.
    connection.exec_driver_sql("PRAGMA defer_foreign_keys=OFF")


def upgrade() -> None:
    _assert_reference_prices_recoverable()

    op.add_column(
        "strategy_configs",
        sa.Column(
            "cross_first_order_aggregate_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        )
    )

    with op.batch_alter_table("execution_run_runtime", recreate="always") as batch:
        batch.add_column(
            sa.Column(
                "cross_first_order_aggregate_status",
                sa.String(32),
                nullable=False,
                server_default=sa.text("'disabled'"),
            )
        )
        batch.create_check_constraint(
            "ck_execution_run_runtime_cross_aggregate_status",
            "cross_first_order_aggregate_status IN "
            "('disabled', 'enabled_waiting_cycle', 'enabled', 'draining')",
        )

    with op.batch_alter_table("execution_cycle_runtime", recreate="always") as batch:
        batch.add_column(
            sa.Column(
                "rolling_base_reference_average_price",
                sa.String(38),
                nullable=True,
            )
        )
        batch.add_column(
            sa.Column("rolling_base_refill_order_id", sa.Integer(), nullable=True)
        )
        batch.add_column(
            sa.Column(
                "rolling_base_reference_version",
                sa.Integer(),
                nullable=False,
                server_default=sa.text("1"),
            )
        )
        batch.create_foreign_key(
            "fk_execution_cycle_runtime_refill_order",
            "managed_orders",
            ["rolling_base_refill_order_id"],
            ["id"],
            ondelete="SET NULL",
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_price_positive",
            "rolling_base_reference_average_price IS NULL OR "
            + _positive("rolling_base_reference_average_price"),
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_price_canonical",
            "rolling_base_reference_average_price IS NULL OR "
            + _canonical("rolling_base_reference_average_price"),
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_refill_requires_base",
            "rolling_base_refill_order_id IS NULL OR "
            "rolling_base_batch_id IS NOT NULL",
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_reference_version",
            "rolling_base_reference_version >= 1",
        )

    op.execute(
        sa.text(
            "UPDATE execution_cycle_runtime "
            "SET rolling_base_reference_average_price = "
            "(SELECT average_price FROM virtual_batches "
            " WHERE virtual_batches.id = execution_cycle_runtime.rolling_base_batch_id) "
            "WHERE rolling_base_batch_id IS NOT NULL"
        )
    )

    with op.batch_alter_table("execution_cycle_runtime", recreate="always") as batch:
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair", type_="check"
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair",
            "(rolling_base_batch_id IS NULL AND "
            "rolling_base_reference_quantity IS NULL AND "
            "rolling_base_reference_average_price IS NULL) OR "
            "(rolling_base_batch_id IS NOT NULL AND "
            "rolling_base_reference_quantity IS NOT NULL AND "
            "rolling_base_reference_average_price IS NOT NULL)",
        )

    op.create_table(
        "cross_aggregate_groups",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "run_id",
            sa.Integer(),
            sa.ForeignKey("strategy_runs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "initiator_cycle_id",
            sa.Integer(),
            sa.ForeignKey("side_cycles.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "opposite_cycle_id",
            sa.Integer(),
            sa.ForeignKey("side_cycles.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("initiator_side", sa.String(8), nullable=False),
        sa.Column(
            "status",
            sa.String(24),
            nullable=False,
            server_default=sa.text("'planned'"),
        ),
        sa.Column("opposite_layer_count", sa.Integer(), nullable=False),
        sa.Column("selection_share", sa.String(38), nullable=False),
        sa.Column("initiator_quantity", sa.String(38), nullable=False),
        sa.Column("aggregate_quantity", sa.String(38), nullable=False),
        sa.Column("net_quantity", sa.String(38), nullable=False),
        sa.Column("initiator_reference_price", sa.String(38), nullable=False),
        sa.Column("opposite_reference_price", sa.String(38), nullable=False),
        sa.Column("virtual_price", sa.String(38), nullable=False),
        sa.Column("active_tier", sa.Integer(), nullable=True),
        sa.Column(
            "peak_profit_rate",
            sa.String(38),
            nullable=False,
            server_default=sa.text(f"'{_ZERO}'"),
        ),
        sa.Column("trigger_price", sa.String(38), nullable=True),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text(_UTC),
        ),
        sa.CheckConstraint(
            "initiator_cycle_id <> opposite_cycle_id",
            name="ck_cross_aggregate_distinct_cycles",
        ),
        sa.CheckConstraint(
            "initiator_side IN ('long', 'short')",
            name="ck_cross_aggregate_initiator_side",
        ),
        sa.CheckConstraint(
            "status IN ('planned', 'prepared', 'active', 'draining', "
            "'completed', 'canceled', 'error')",
            name="ck_cross_aggregate_status",
        ),
        sa.CheckConstraint(
            "opposite_layer_count BETWEEN 1 AND 30",
            name="ck_cross_aggregate_layer_count",
        ),
        sa.CheckConstraint(
            _positive("selection_share"),
            name="ck_cross_aggregate_selection_share_positive",
        ),
        sa.CheckConstraint(
            _positive("initiator_quantity"),
            name="ck_cross_aggregate_initiator_quantity_positive",
        ),
        sa.CheckConstraint(
            _positive("aggregate_quantity"),
            name="ck_cross_aggregate_quantity_positive",
        ),
        sa.CheckConstraint(
            _positive("net_quantity"),
            name="ck_cross_aggregate_net_quantity_positive",
        ),
        sa.CheckConstraint(
            "aggregate_quantity < initiator_quantity",
            name="ck_cross_aggregate_quantity_bound",
        ),
        sa.CheckConstraint(
            _positive("initiator_reference_price"),
            name="ck_cross_aggregate_initiator_price_positive",
        ),
        sa.CheckConstraint(
            _positive("opposite_reference_price"),
            name="ck_cross_aggregate_opposite_price_positive",
        ),
        sa.CheckConstraint(
            _positive("virtual_price"),
            name="ck_cross_aggregate_virtual_price_positive",
        ),
        sa.CheckConstraint(
            _nonnegative("peak_profit_rate"),
            name="ck_cross_aggregate_peak_nonnegative",
        ),
        sa.CheckConstraint(
            "(active_tier IS NULL AND trigger_price IS NULL) OR "
            "(active_tier BETWEEN 1 AND 4 AND trigger_price IS NOT NULL)",
            name="ck_cross_aggregate_tracker_pair",
        ),
        sa.CheckConstraint(
            "trigger_price IS NULL OR " + _positive("trigger_price"),
            name="ck_cross_aggregate_trigger_positive",
        ),
        *(
            sa.CheckConstraint(
                _canonical(column),
                name=f"ck_cross_aggregate_{column}_canonical",
            )
            for column in (
                "selection_share",
                "initiator_quantity",
                "aggregate_quantity",
                "net_quantity",
                "initiator_reference_price",
                "opposite_reference_price",
                "virtual_price",
                "peak_profit_rate",
            )
        ),
        sa.CheckConstraint(
            "trigger_price IS NULL OR " + _canonical("trigger_price"),
            name="ck_cross_aggregate_trigger_canonical",
        ),
        sa.CheckConstraint("version >= 1", name="ck_cross_aggregate_version"),
        sa.CheckConstraint(
            _utc("created_at"), name="ck_cross_aggregate_created_at_utc"
        ),
        sa.CheckConstraint(
            _utc("updated_at"), name="ck_cross_aggregate_updated_at_utc"
        ),
    )
    op.create_index(
        "ix_cross_aggregate_groups_run_id",
        "cross_aggregate_groups",
        ["run_id"],
    )
    op.create_index(
        "ix_cross_aggregate_groups_initiator_cycle_id",
        "cross_aggregate_groups",
        ["initiator_cycle_id"],
    )
    op.create_index(
        "ix_cross_aggregate_groups_opposite_cycle_id",
        "cross_aggregate_groups",
        ["opposite_cycle_id"],
    )
    op.create_index(
        "uq_cross_aggregate_active_initiator",
        "cross_aggregate_groups",
        ["initiator_cycle_id"],
        unique=True,
        sqlite_where=sa.text(
            "status IN ('planned', 'prepared', 'active', 'draining')"
        ),
    )

    op.create_table(
        "cross_aggregate_allocations",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "group_id",
            sa.Integer(),
            sa.ForeignKey("cross_aggregate_groups.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("leg", sa.String(16), nullable=False),
        sa.Column(
            "batch_id",
            sa.Integer(),
            sa.ForeignKey("virtual_batches.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("planned_quantity", sa.String(38), nullable=False),
        sa.Column(
            "applied_quantity",
            sa.String(38),
            nullable=False,
            server_default=sa.text(f"'{_ZERO}'"),
        ),
        sa.UniqueConstraint(
            "group_id", "leg", "batch_id", name="uq_cross_aggregate_allocation"
        ),
        sa.CheckConstraint(
            "leg IN ('initiator', 'opposite')",
            name="ck_cross_aggregate_allocation_leg",
        ),
        sa.CheckConstraint(
            _positive("planned_quantity"),
            name="ck_cross_aggregate_allocation_planned_positive",
        ),
        sa.CheckConstraint(
            _nonnegative("applied_quantity"),
            name="ck_cross_aggregate_allocation_applied_nonnegative",
        ),
        sa.CheckConstraint(
            "applied_quantity <= planned_quantity",
            name="ck_cross_aggregate_allocation_applied_bound",
        ),
        sa.CheckConstraint(
            _canonical("planned_quantity"),
            name="ck_cross_aggregate_allocation_planned_canonical",
        ),
        sa.CheckConstraint(
            _canonical("applied_quantity"),
            name="ck_cross_aggregate_allocation_applied_canonical",
        ),
    )
    op.create_index(
        "ix_cross_aggregate_allocations_group_id",
        "cross_aggregate_allocations",
        ["group_id"],
    )
    op.create_index(
        "ix_cross_aggregate_allocations_batch_id",
        "cross_aggregate_allocations",
        ["batch_id"],
    )

    _backup_cascading_fill_history()
    _defer_sqlite_foreign_keys()
    with op.batch_alter_table(
        "managed_orders",
        recreate="always",
        copy_from=_managed_orders_copy_table(),
    ) as batch:
        batch.drop_constraint("ck_managed_orders_purpose", type_="check")
        batch.add_column(
            sa.Column("cross_aggregate_group_id", sa.Integer(), nullable=True)
        )
        batch.add_column(
            sa.Column("cross_aggregate_leg", sa.String(16), nullable=True)
        )
        batch.create_foreign_key(
            "fk_managed_orders_cross_aggregate_group",
            "cross_aggregate_groups",
            ["cross_aggregate_group_id"],
            ["id"],
            ondelete="RESTRICT",
        )
        batch.create_check_constraint(
            "ck_managed_orders_purpose",
            "purpose IN ('initial', 'replenishment', 'base_refill', "
            "'take_profit', 'cross_take_profit', 'emergency_close')",
        )
        batch.create_check_constraint(
            "ck_managed_orders_cross_aggregate_binding",
            "(purpose = 'cross_take_profit' AND "
            "cross_aggregate_group_id IS NOT NULL AND "
            "cross_aggregate_leg IN ('initiator', 'opposite')) OR "
            "(purpose <> 'cross_take_profit' AND "
            "cross_aggregate_group_id IS NULL AND cross_aggregate_leg IS NULL)",
        )
        batch.create_check_constraint(
            "ck_managed_orders_cross_purpose_reduce_only",
            "(purpose = 'base_refill' AND reduce_only = 0) OR "
            "(purpose = 'cross_take_profit' AND reduce_only = 1) OR "
            "purpose NOT IN ('base_refill', 'cross_take_profit')",
        )
    _restore_cascading_fill_history()
    _finish_sqlite_foreign_key_rebuild()


def _assert_downgrade_safe() -> None:
    connection = op.get_bind()
    checks = (
        (
            "SELECT 1 FROM strategy_configs "
            "WHERE cross_first_order_aggregate_enabled <> 0 LIMIT 1",
            "enabled cross aggregate strategy",
        ),
        (
            "SELECT 1 FROM execution_run_runtime "
            "WHERE cross_first_order_aggregate_status <> 'disabled' LIMIT 1",
            "active cross aggregate runtime",
        ),
        (
            "SELECT 1 FROM execution_cycle_runtime "
            "WHERE rolling_base_refill_order_id IS NOT NULL LIMIT 1",
            "bound rolling base refill",
        ),
        (
            "SELECT 1 FROM cross_aggregate_groups LIMIT 1",
            "cross aggregate group history",
        ),
        (
            "SELECT 1 FROM managed_orders "
            "WHERE purpose IN ('base_refill', 'cross_take_profit') LIMIT 1",
            "cross aggregate managed order history",
        ),
    )
    for statement, label in checks:
        if connection.execute(sa.text(statement)).first() is not None:
            raise RuntimeError(f"cannot downgrade while {label} exists")


def downgrade() -> None:
    _assert_downgrade_safe()

    _backup_cascading_fill_history()
    _defer_sqlite_foreign_keys()
    with op.batch_alter_table(
        "managed_orders",
        recreate="always",
        copy_from=_managed_orders_copy_table(),
    ) as batch:
        batch.drop_constraint(
            "ck_managed_orders_cross_purpose_reduce_only", type_="check"
        )
        batch.drop_constraint(
            "ck_managed_orders_cross_aggregate_binding", type_="check"
        )
        batch.drop_constraint("ck_managed_orders_purpose", type_="check")
        batch.drop_constraint(
            "fk_managed_orders_cross_aggregate_group", type_="foreignkey"
        )
        batch.create_check_constraint(
            "ck_managed_orders_purpose",
            "purpose IN ('initial', 'replenishment', 'take_profit', "
            "'emergency_close')",
        )
        batch.drop_column("cross_aggregate_leg")
        batch.drop_column("cross_aggregate_group_id")
    _restore_cascading_fill_history()
    _finish_sqlite_foreign_key_rebuild()

    op.drop_index(
        "ix_cross_aggregate_allocations_batch_id",
        table_name="cross_aggregate_allocations",
    )
    op.drop_index(
        "ix_cross_aggregate_allocations_group_id",
        table_name="cross_aggregate_allocations",
    )
    op.drop_table("cross_aggregate_allocations")
    op.drop_index(
        "uq_cross_aggregate_active_initiator",
        table_name="cross_aggregate_groups",
    )
    op.drop_index(
        "ix_cross_aggregate_groups_opposite_cycle_id",
        table_name="cross_aggregate_groups",
    )
    op.drop_index(
        "ix_cross_aggregate_groups_initiator_cycle_id",
        table_name="cross_aggregate_groups",
    )
    op.drop_index(
        "ix_cross_aggregate_groups_run_id",
        table_name="cross_aggregate_groups",
    )
    op.drop_table("cross_aggregate_groups")

    with op.batch_alter_table("execution_cycle_runtime", recreate="always") as batch:
        batch.drop_constraint(
            "ck_execution_cycle_runtime_reference_version", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_refill_requires_base", type_="check"
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_price_canonical",
            type_="check",
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_price_positive",
            type_="check",
        )
        batch.drop_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair", type_="check"
        )
        batch.drop_constraint(
            "fk_execution_cycle_runtime_refill_order", type_="foreignkey"
        )
        batch.create_check_constraint(
            "ck_execution_cycle_runtime_rolling_base_pair",
            "(rolling_base_batch_id IS NULL AND "
            "rolling_base_reference_quantity IS NULL) OR "
            "(rolling_base_batch_id IS NOT NULL AND "
            "rolling_base_reference_quantity IS NOT NULL)",
        )
        batch.drop_column("rolling_base_reference_version")
        batch.drop_column("rolling_base_refill_order_id")
        batch.drop_column("rolling_base_reference_average_price")

    with op.batch_alter_table("execution_run_runtime", recreate="always") as batch:
        batch.drop_constraint(
            "ck_execution_run_runtime_cross_aggregate_status", type_="check"
        )
        batch.drop_column("cross_first_order_aggregate_status")

    op.drop_column("strategy_configs", "cross_first_order_aggregate_enabled")
