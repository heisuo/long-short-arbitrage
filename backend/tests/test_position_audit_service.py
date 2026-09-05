from datetime import datetime, timedelta, timezone
from decimal import Decimal
import threading
import time

import pytest
from sqlalchemy import func, select

from app.core.database import Database
from app.models import (
    ApiConnection,
    AuditLog,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
    VirtualBatch,
)
from app.services.market_engine_protocol import (
    CalculationEvidence,
    EngineFrame,
    FrameHeader,
    OrderCandidate,
    decode_engine_frame,
    order_candidate,
)
from app.services.position_audit import (
    AuditedGateSide,
    MarketEngineAuditCheckpointService,
    PositionAuditService,
    QueuedMarketEngineAuditCheckpointService,
)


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


@pytest.mark.parametrize("basis_layer", ["absent", None, 1, 31])
def test_market_engine_health_checkpoint_coalesces_and_retains_latest_candidate(
    tmp_path, basis_layer,
):
    database, run_id = _audit_domain(tmp_path)
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        group = StrategyGroup(
            name="engine-audit-group",
            api_connection_id=run.api_connection_id,
            status="running",
        )
        session.add(group)
        session.flush()
        session.add(
            StrategyGroupSymbol(
                group_id=group.id,
                strategy_id=run.strategy_id,
                contract=run.contract,
                leverage=Decimal("20"),
                base_margin_usdt=Decimal("30"),
                lifecycle_state="running",
            )
        )
        session.commit()
        group_id = group.id

    clock_value = [NOW]
    service = MarketEngineAuditCheckpointService(
        database,
        strategy_group_id=group_id,
        mode="shadow",
        interval_seconds=2,
        clock=lambda: clock_value[0],
    )

    def header(message_id: str, offset_ms: int = 0) -> FrameHeader:
        return FrameHeader(
            protocol_version=1,
            engine_generation="gen-audit-service",
            strategy_group_id=group_id,
            message_id=message_id,
            sent_at=int(NOW.timestamp() * 1000) + offset_ms,
        )

    health_payload = {
        "ws_generation": 1,
        "plan_epoch": 1,
        "gate_plan_epoch": 1,
        "subscription_count": 1,
        "subscriptions": ["SOXL_USDT"],
        "last_control_frame_at": int(NOW.timestamp() * 1000),
        "last_public_frame_at": int(NOW.timestamp() * 1000),
        "last_public_receipt_at": int(NOW.timestamp() * 1000),
        "batch_count": 3,
        "batch_events": 3,
        "last_batch_at": int(NOW.timestamp() * 1000),
        "last_batch_events": 3,
        "last_batch_duration_us": 38,
        "batch_duration_us_p50": 40,
        "batch_duration_us_p99": 90,
        "batch_duration_us_max": 95,
        "buffer_depth": 0,
        "buffer_high_water": 3,
        "evaluation_mode": "event_driven",
        "market_event_count": 3,
        "evaluation_count": 3,
        "market_queue_depth": 0,
        "market_queue_high_water": 3,
        "market_queue_capacity": 16_384,
        "queue_latency_us_p50": 7,
        "queue_latency_us_p99": 11,
        "queue_latency_us_max": 13,
        "evaluation_duration_us_p50": 40,
        "evaluation_duration_us_p99": 90,
        "evaluation_duration_us_max": 95,
        "last_evaluation_at": int(NOW.timestamp() * 1000),
        "last_evaluated_sequence": 3,
        "execution_fence_open": True,
        "candidate_count": 0,
        "ready": True,
        "resnapshot_reason": None,
        "faults": [],
        "symbol_quotes": [
            {
                "contract": "SOXL_USDT",
                "bid": "99.000000000000000000",
                "ask": "100.000000000000000000",
                "received_at": int(NOW.timestamp() * 1000),
            }
        ],
        "strategy_audits": [
            {
                "contract": "SOXL_USDT",
                "side": "long",
                "dynamic_layer": 1,
                "replenishment_armed": True,
                "replenishment_peak": "94.000000000000000000",
                "replenishment_callback_price": "94.940000000000000000",
                "take_profit_tier": None,
                "take_profit_peak_rate": "0.000000000000000000",
                "take_profit_callback_price": None,
            }
        ],
        "aggregate_audits": [],
    }
    if basis_layer != "absent":
        health_payload["strategy_audits"][0]["take_profit_basis_layer"] = basis_layer
    first = EngineFrame(
        header=header("123e4567-e89b-12d3-a456-426614174100"),
        message_type="engine_health",
        payload=health_payload,
    )
    assert service.observe_frame(first) is True

    candidate = OrderCandidate(
        candidate_id="candidate-service-1",
        trigger_identity="trigger:service:1",
        purpose="take_profit",
        contract="SOXL_USDT",
        side="sell",
        quantity="1.000000000000000000",
        reduce_only=True,
        layer_no=2,
        quote_sequence=4,
        quote_received_at=int(NOW.timestamp() * 1000) + 1000,
        config_version=1,
        position_version=1,
        aggregate_group_version=1,
        calculation_evidence=CalculationEvidence(
            trigger_price="99.500000000000000000",
            bid="99.000000000000000000",
            ask="100.000000000000000000",
            interval_peak="0.010000000000000000",
            callback_price="99.500000000000000000",
            actual_layer=2,
        ),
    )
    clock_value[0] = NOW + timedelta(seconds=1)
    assert service.observe_frame(
        order_candidate(
            header("123e4567-e89b-12d3-a456-426614174101", 1000),
            candidate,
        )
    ) is False

    clock_value[0] = NOW + timedelta(seconds=2)
    second_payload = dict(health_payload)
    second_payload.update(
        batch_count=5,
        batch_events=5,
        market_event_count=5,
        evaluation_count=5,
        candidate_count=1,
        buffer_high_water=5,
        market_queue_high_water=5,
    )
    assert service.observe_frame(
        EngineFrame(
            header=header("123e4567-e89b-12d3-a456-426614174102", 2000),
            message_type="engine_health",
            payload=second_payload,
        )
    ) is True

    with database.session() as session:
        rows = list(
            session.scalars(
                select(AuditLog).where(
                    AuditLog.event_type == "market_engine.health_checkpoint"
                )
            )
        )
        assert len(rows) == 1
        assert rows[0].result == "healthy"
        import json

        detail = json.loads(rows[0].redacted_detail)
        stored_strategy_audit = detail["health"]["strategy_audits"][0]
        if basis_layer == "absent":
            assert "take_profit_basis_layer" not in stored_strategy_audit
        else:
            assert stored_strategy_audit["take_profit_basis_layer"] == basis_layer
        assert detail["health"]["batch_count"] == 5
        assert detail["health"]["buffer_high_water"] == 5
        assert detail["candidates"]["SOXL_USDT"]["candidate_id"] == (
            "candidate-service-1"
        )
        assert detail["candidates"]["SOXL_USDT"]["calculation_evidence"][
            "quantity_before_rounding"
        ] is None


@pytest.mark.parametrize("extra_fields", [
    {"take_profit_basis_layer": 0}, {"take_profit_basis_layer": -1},
    {"take_profit_basis_layer": 32}, {"take_profit_basis_layer": True},
    {"take_profit_basis_layer": 1.0}, {"take_profit_basis_layer": "1"},
    {"take_profit_basis_layer": 1, "unknown_basis_field": 1},
])
def test_health_checkpoint_rejects_invalid_basis_or_unrecognized_strategy_fields(extra_fields):
    from tests.test_market_engine_client import _health

    audit = {
        "contract": "SOXL_USDT", "side": "long", "dynamic_layer": 0,
        "replenishment_armed": False, "replenishment_peak": None,
        "replenishment_callback_price": None, "take_profit_tier": None,
        "take_profit_peak_rate": "0.000000000000000000",
        "take_profit_callback_price": None, **extra_fields,
    }
    frame = decode_engine_frame(_health(
        strategy_audits=[audit], payload_overrides={
            "subscriptions": ["SOXL_USDT"], "subscription_count": 1,
        },
        symbol_quotes=[{
            "contract": "SOXL_USDT", "bid": "100.000000000000000000",
            "ask": "100.000000000000000000", "received_at": 1786330923124,
        }],
    )[4:])
    with pytest.raises(ValueError, match="market engine strategy audit is invalid"):
        MarketEngineAuditCheckpointService._validate_health(frame.payload)


def test_market_engine_checkpoint_rejects_wrong_group_and_unknown_frames(tmp_path):
    database, _run_id = _audit_domain(tmp_path)
    service = MarketEngineAuditCheckpointService(
        database,
        strategy_group_id=7,
        mode="rust",
        clock=lambda: NOW,
    )
    wrong_group = EngineFrame(
        header=FrameHeader(
            protocol_version=1,
            engine_generation="gen-wrong",
            strategy_group_id=8,
            message_id="123e4567-e89b-12d3-a456-426614174110",
            sent_at=int(NOW.timestamp() * 1000),
        ),
        message_type="engine_health",
        payload={},
    )
    with pytest.raises(ValueError, match="strategy group"):
        service.observe_frame(wrong_group)

    unknown = EngineFrame(
        header=FrameHeader(
            protocol_version=1,
            engine_generation="gen-wrong",
            strategy_group_id=7,
            message_id="123e4567-e89b-12d3-a456-426614174111",
            sent_at=int(NOW.timestamp() * 1000),
        ),
        message_type="engine_ready",
        payload={},
    )
    with pytest.raises(ValueError, match="frame type"):
        service.observe_frame(unknown)


def test_queued_market_engine_checkpoint_never_waits_for_slow_sqlite(tmp_path):
    database, _run_id = _audit_domain(tmp_path)
    delegate = MarketEngineAuditCheckpointService(
        database,
        strategy_group_id=7,
        mode="rust",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()

    def slow_observe(_frame):
        entered.set()
        release.wait(1)

    delegate.observe_frame = slow_observe
    queued = QueuedMarketEngineAuditCheckpointService(delegate, capacity=2)
    frame = EngineFrame(
        header=FrameHeader(
            protocol_version=1,
            engine_generation="gen-queued",
            strategy_group_id=7,
            message_id="123e4567-e89b-12d3-a456-426614174120",
            sent_at=int(NOW.timestamp() * 1000),
        ),
        message_type="engine_health",
        payload={},
    )

    started = time.monotonic()
    queued.observe_frame(frame)
    elapsed = time.monotonic() - started

    assert elapsed < 0.1
    assert entered.wait(0.5)
    release.set()
    assert queued.flush(1)
    assert queued.close(1)


def test_full_queued_market_engine_checkpoint_still_exits_after_drain(tmp_path):
    database, _run_id = _audit_domain(tmp_path)
    delegate = MarketEngineAuditCheckpointService(
        database,
        strategy_group_id=7,
        mode="rust",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()

    def slow_observe(_frame):
        entered.set()
        release.wait(1)

    delegate.observe_frame = slow_observe
    queued = QueuedMarketEngineAuditCheckpointService(delegate, capacity=1)
    frame = EngineFrame(
        header=FrameHeader(
            protocol_version=1,
            engine_generation="gen-full-queue",
            strategy_group_id=7,
            message_id="123e4567-e89b-12d3-a456-426614174121",
            sent_at=int(NOW.timestamp() * 1000),
        ),
        message_type="engine_health",
        payload={},
    )
    queued.observe_frame(frame)
    assert entered.wait(0.5)
    queued.observe_frame(frame)

    assert queued.close(0.01) is False
    release.set()
    queued._worker.join(1)
    assert queued._worker.is_alive() is False


def test_failure_in_new_generation_clears_old_quotes_and_candidates(tmp_path):
    database, _run_id = _audit_domain(tmp_path)
    service = MarketEngineAuditCheckpointService(
        database,
        strategy_group_id=7,
        mode="rust",
        clock=lambda: NOW,
    )
    service._state.update(
        engine_generation="gen-old",
        health={"symbol_quotes": [{"contract": "SOXL_USDT"}], "faults": []},
        candidates={"SOXL_USDT": {"candidate_id": "old"}},
    )

    service.record_failure(
        "MARKET_ENGINE_READ_FAILED", engine_generation="gen-new"
    )

    assert service._state["engine_generation"] == "gen-new"
    assert service._state["candidates"] == {}
    assert service._state["health"]["symbol_quotes"] == []
    assert service._state["health"]["strategy_audits"] == []
    assert service._state["health"]["aggregate_audits"] == []
    assert service._state["health"]["faults"] == ["MARKET_ENGINE_READ_FAILED"]

