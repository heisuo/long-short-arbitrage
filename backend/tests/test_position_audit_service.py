from datetime import datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.core.database import Database
from app.models import (
    ApiConnection,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)
from app.services.position_audit import AuditedGateSide, PositionAuditService


NOW = datetime(2026, 8, 11, 4, 0, tzinfo=timezone.utc)


def _audit_domain(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'position-audit.db'}")
    database.migrate()
    with database.session() as session:
        connection = ApiConnection(
            name="audit-live",
            environment="live",
            purpose="trading",
            account_identity="a" * 64,
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="MASK••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        strategy = StrategyConfig(
            name="audit-strategy",
            connection=connection,
            symbol="SOXL_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace="gate.live.audit.usdt",
            settle="usdt",
            contract="SOXL_USDT",
            config_snapshot_json="{}",
            status="running",
            started_at=NOW,
        )
        session.add(run)
        session.flush()
        cycles = {}
        for side in ("long", "short"):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle

        batch_inputs = (
            (cycles["long"], 1, 0, Decimal("2"), Decimal("100")),
            (cycles["long"], 2, 1, Decimal("1"), Decimal("106")),
            (cycles["short"], 1, 0, Decimal("3"), Decimal("105")),
        )
        for index, (cycle, sequence, layer, quantity, price) in enumerate(
            batch_inputs, start=1
        ):
            order = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=cycle.side,
                source_namespace=run.source_namespace,
                purpose="initial" if layer == 0 else "replenishment",
                kind="ordinary",
                client_tag=f"t-audit-batch-{index}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=price,
                layer_no=layer,
            )
            session.add(order)
            session.flush()
            session.add(
                VirtualBatch(
                    side_cycle_id=cycle.id,
                    sequence_no=sequence,
                    layer_no=layer,
                    source_order_id=order.id,
                    original_quantity=quantity,
                    remaining_quantity=quantity,
                    average_price=price,
                    opened_at=NOW,
                )
            )
        session.commit()
        run_id = run.id
    return database, run_id


def _gate_pair(*, long_size=Decimal("3"), short_size=Decimal("3")):
    return (
        AuditedGateSide(
            side="long",
            size=long_size,
            entry_price=Decimal("102"),
            mark_price=Decimal("103"),
            margin=Decimal("15"),
            unrealized_pnl=Decimal("3"),
            liquidation_price=Decimal("60"),
            leverage=Decimal("20"),
        ),
        AuditedGateSide(
            side="short",
            size=short_size,
            entry_price=Decimal("105"),
            mark_price=Decimal("103"),
            margin=Decimal("15"),
            unrealized_pnl=Decimal("6"),
            liquidation_price=Decimal("160"),
            leverage=Decimal("20"),
        ),
    )


def test_position_audit_records_both_sides_atomically_and_is_idempotent(tmp_path):
    database, run_id = _audit_domain(tmp_path)
    service = PositionAuditService(database, clock=lambda: NOW)

    created = service.record_event(
        run_id,
        reason="startup_reconcile",
        event_key="recovery:run-1:attempt-1",
        gate_sides=_gate_pair(),
    )
    repeated = service.record_event(
        run_id,
        reason="startup_reconcile",
        event_key="recovery:run-1:attempt-1",
        gate_sides=_gate_pair(),
    )

    assert repeated.id == created.id
    assert created.consistency_status == "matched"
    assert created.gate_long_size == Decimal("3")
    assert created.gate_short_size == Decimal("3")
    assert created.local_long_size == Decimal("3")
    assert created.local_long_average_price == Decimal("102")
    assert created.local_short_size == Decimal("3")
    assert created.local_short_average_price == Decimal("105")
    assert created.open_ordinary_orders == 0
    assert created.open_condition_orders == 0
    with database.session() as session:
        assert session.scalar(select(func.count(PositionAuditSnapshot.id))) == 1


def test_position_audit_distinguishes_mismatch_and_unavailable(tmp_path):
    database, run_id = _audit_domain(tmp_path)
    service = PositionAuditService(database, clock=lambda: NOW)

    mismatch = service.record_event(
        run_id,
        reason="position_mismatch",
        event_key="mismatch:run-1:1",
        gate_sides=_gate_pair(long_size=Decimal("4")),
    )
    unavailable = service.record_event(
        run_id,
        reason="execution_error",
        event_key="error:run-1:1",
        gate_sides=None,
        safe_error_code="GATE_READ_FAILED",
    )

    assert mismatch.consistency_status == "mismatch"
    assert mismatch.safe_error_code is None
    assert unavailable.consistency_status == "unavailable"
    assert unavailable.safe_error_code == "GATE_READ_FAILED"
    assert unavailable.gate_long_size is None
    assert unavailable.gate_short_size is None
    assert unavailable.local_long_size == Decimal("3")
    assert unavailable.local_short_size == Decimal("3")


@pytest.mark.parametrize(
    "gate_sides,safe_error_code",
    [
        ((_gate_pair()[0],), None),
        (
            (
                AuditedGateSide(side="long", size=Decimal("NaN")),
                _gate_pair()[1],
            ),
            None,
        ),
        (None, "unsafe error with spaces"),
    ],
)
def test_position_audit_rejects_incomplete_or_unsafe_inputs(
    tmp_path, gate_sides, safe_error_code
):
    database, run_id = _audit_domain(tmp_path)
    service = PositionAuditService(database, clock=lambda: NOW)

    with pytest.raises(ValueError):
        service.record_event(
            run_id,
            reason="execution_error",
            event_key="invalid-input",
            gate_sides=gate_sides,
            safe_error_code=safe_error_code,
        )

