from __future__ import annotations

from sqlalchemy import inspect

from tests.cross_symbol_fixtures import cross_symbol_context


def test_cross_symbol_tables_and_active_lock_index_are_migrated(tmp_path) -> None:
    database, _ids = cross_symbol_context(tmp_path)
    inspector = inspect(database.engine)

    assert {
        "group_target_selections",
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "execution_quantity_locks",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
    } <= set(inspector.get_table_names())
    indexes = {
        item["name"]
        for item in inspector.get_indexes("execution_quantity_locks")
    }
    assert "ix_execution_quantity_locks_active_target" in indexes

