from datetime import datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.models import PositionAuditSnapshot


NOW = datetime(2026, 8, 11, 4, 0, tzinfo=timezone.utc)


def test_position_audit_table_has_stable_indexes_and_canonical_decimals(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'position-audit-model.db'}")
    database.migrate()

    inspector = inspect(database.engine)
    assert "position_audit_snapshots" in inspector.get_table_names()
    assert {item["name"] for item in inspector.get_indexes("position_audit_snapshots")} == {
        "ix_position_audit_contract_observed",
        "ix_position_audit_run_observed",
        "ix_position_audit_status_observed",
        "uq_position_audit_event_fingerprint",
    }

    decimal_type = PositionAuditSnapshot.__table__.c.gate_long_size.type
    assert decimal_type.process_bind_param(Decimal("7"), None) == (
        "1000000000000000007.000000000000000000"
    )
    with pytest.raises(ValueError, match="finite"):
        decimal_type.process_bind_param(Decimal("NaN"), None)


def test_position_audit_database_constraints_reject_partial_unavailable_snapshot(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'position-audit-constraints.db'}")
    database.migrate()
    with database.engine.begin() as connection:
        with pytest.raises(IntegrityError):
            connection.exec_driver_sql(
                "INSERT INTO position_audit_snapshots "
                "(run_id, strategy_id, api_connection_id, environment, settle, contract, "
                "observed_at, reason, consistency_status, safe_error_code, event_fingerprint, "
                "gate_long_size, gate_short_size, local_long_size, local_short_size, "
                "open_ordinary_orders, open_condition_orders, created_at) "
                "VALUES (1, 1, 1, 'live', 'usdt', 'SOXL_USDT', ?, 'execution_error', "
                "'unavailable', 'GATE_READ_FAILED', ?, ?, NULL, ?, ?, 0, 0, ?)",
                (
                    "2026-08-11 04:00:00.000000",
                    "a" * 64,
                    "1000000000000000007.000000000000000000",
                    "1000000000000000007.000000000000000000",
                    "1000000000000000007.000000000000000000",
                    "2026-08-11 04:00:00.000000",
                ),
            )

