"""Allow theoretical price depth to exceed filled active layers.

Revision ID: 20260831_24
Revises: 20260829_23
"""

from contextlib import contextmanager

from alembic import op


revision = "20260831_24"
down_revision = "20260829_23"
branch_labels = None
depends_on = None


@contextmanager
def _preserve_sqlite_child_foreign_keys():
    """Keep child FK SQL bound to the public name during batch recreation."""

    connection = op.get_bind()
    if connection.dialect.name != "sqlite":
        yield
        return
    previous = int(
        connection.exec_driver_sql("PRAGMA legacy_alter_table").scalar_one()
    )
    previous_deferred = int(
        connection.exec_driver_sql("PRAGMA defer_foreign_keys").scalar_one()
    )
    foreign_keys_enabled = bool(
        connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one()
    )
    connection.exec_driver_sql("PRAGMA legacy_alter_table=ON")
    if foreign_keys_enabled:
        connection.exec_driver_sql("PRAGMA defer_foreign_keys=ON")
    try:
        yield
        if foreign_keys_enabled:
            violation = connection.exec_driver_sql("PRAGMA foreign_key_check").first()
            if violation is not None:
                raise RuntimeError(
                    "price depth migration produced an invalid foreign key"
                )
    finally:
        # DROP+recreate can retain an internal deferred violation after the
        # replacement satisfies every current FK.  Toggling OFF clears it.
        if foreign_keys_enabled:
            connection.exec_driver_sql("PRAGMA defer_foreign_keys=OFF")
            if previous_deferred:
                connection.exec_driver_sql("PRAGMA defer_foreign_keys=ON")
        connection.exec_driver_sql(
            f"PRAGMA legacy_alter_table={'ON' if previous else 'OFF'}"
        )


def upgrade() -> None:
    with _preserve_sqlite_child_foreign_keys():
        with op.batch_alter_table("managed_orders", recreate="always") as batch:
            batch.drop_constraint("ck_managed_orders_layer_no", type_="check")
            batch.create_check_constraint(
                "ck_managed_orders_layer_no",
                "layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 31)",
            )
        with op.batch_alter_table(
            "group_target_selections", recreate="always"
        ) as batch:
            batch.drop_constraint("ck_group_target_active_layers", type_="check")
            batch.create_check_constraint(
                "ck_group_target_active_layers",
                "target_active_layers BETWEEN 1 AND 31",
            )
        with op.batch_alter_table(
            "cross_symbol_aggregate_groups", recreate="always"
        ) as batch:
            batch.drop_constraint("ck_cross_symbol_target_layers", type_="check")
            batch.create_check_constraint(
                "ck_cross_symbol_target_layers",
                "target_loss_layers BETWEEN 1 AND 31 "
                "AND target_active_layers BETWEEN 1 AND 31",
            )


def downgrade() -> None:
    # A downgrade would reject valid rows whose theoretical depth is greater
    # than their number of filled layers.  Fail closed before any DDL.
    connection = op.get_bind()
    invalid_order = connection.exec_driver_sql(
        "SELECT 1 FROM managed_orders WHERE layer_no = 31 LIMIT 1"
    ).first()
    invalid_selection = connection.exec_driver_sql(
        "SELECT 1 FROM group_target_selections "
        "WHERE max_loss_layers > target_active_layers LIMIT 1"
    ).first()
    invalid_group = connection.exec_driver_sql(
        "SELECT 1 FROM cross_symbol_aggregate_groups "
        "WHERE target_loss_layers > target_active_layers LIMIT 1"
    ).first()
    if (
        invalid_order is not None
        or invalid_selection is not None
        or invalid_group is not None
    ):
        raise RuntimeError(
            "cannot downgrade theoretical price depth rows to active-layer bounds"
        )
    with _preserve_sqlite_child_foreign_keys():
        with op.batch_alter_table(
            "cross_symbol_aggregate_groups", recreate="always"
        ) as batch:
            batch.drop_constraint("ck_cross_symbol_target_layers", type_="check")
            batch.create_check_constraint(
                "ck_cross_symbol_target_layers",
                "target_loss_layers BETWEEN 1 AND target_active_layers "
                "AND target_active_layers BETWEEN 1 AND 31",
            )
        with op.batch_alter_table(
            "group_target_selections", recreate="always"
        ) as batch:
            batch.drop_constraint("ck_group_target_active_layers", type_="check")
            batch.create_check_constraint(
                "ck_group_target_active_layers",
                "target_active_layers BETWEEN max_loss_layers AND 31",
            )
        with op.batch_alter_table("managed_orders", recreate="always") as batch:
            batch.drop_constraint("ck_managed_orders_layer_no", type_="check")
            batch.create_check_constraint(
                "ck_managed_orders_layer_no",
                "layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 30)",
            )
