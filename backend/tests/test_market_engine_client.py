from __future__ import annotations

import asyncio
from dataclasses import replace
import json

import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError

from app.core.config import Settings
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.market_engine_client import (
    MarketEngineClient,
    MarketEngineClientFailure,
    _valid_aggregate_audit,
    _valid_strategy_audit,
    _valid_symbol_quote,
)
from app.services.live_group_runtime import LiveGroupExecutionWorker
from app.services.market_engine_protocol import (
    AggregateRootExpectation,
    CandidatePrepared,
    CandidatePreparedAccepted,
    CalculationEvidence,
    ClientFrame,
    EngineFrame,
    FillAccepted,
    FrameHeader,
    OrderCandidate,
    RecoveryRequired,
    ResnapshotRequest,
    StateSnapshot,
    encode_frame,
    fill_accepted,
    order_candidate,
    candidate_prepared_accepted,
    resnapshot_required,
)


def _settings(**overrides: object) -> Settings:
    values = {
        "app_master_key": Fernet.generate_key().decode(),
        "execution_runtime_mode": "group_websocket",
    }
    values.update(overrides)
    return Settings(**values)


@pytest.mark.parametrize(
    ("bid", "ask"),
    (
        ("0.000000000000000000", "1.000000000000000000"),
        ("-1.000000000000000000", "1.000000000000000000"),
        ("2.000000000000000000", "1.000000000000000000"),
    ),
)
def test_symbol_quote_audit_requires_positive_ordered_bbo(bid: str, ask: str) -> None:
    assert not _valid_symbol_quote(
        {
            "contract": "SOXL_USDT",
            "bid": bid,
            "ask": ask,
            "received_at": 1_786_330_923_100,
        },
        ["SOXL_USDT"],
    )


def test_symbol_quote_audit_accepts_exact_subscribed_bbo() -> None:
    assert _valid_symbol_quote(
        {
            "contract": "SOXL_USDT",
            "bid": "100.000000000000000000",
            "ask": "101.000000000000000000",
            "received_at": 1_786_330_923_100,
        },
        ["SOXL_USDT"],
    )


@pytest.mark.parametrize("basis_layer", ["absent", None, 1, 31])
def test_strategy_audit_validation_requires_consistent_live_trackers(basis_layer) -> None:
    audit = {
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
    if basis_layer != "absent":
        audit["take_profit_basis_layer"] = basis_layer
    assert _valid_strategy_audit(audit, ["SOXL_USDT"])
    assert not _valid_strategy_audit(
        {**audit, "replenishment_armed": False}, ["SOXL_USDT"]
    )
    assert not _valid_strategy_audit(
        {
            **audit,
            "replenishment_armed": False,
            "replenishment_peak": None,
            "replenishment_callback_price": None,
            "take_profit_tier": 4,
            "take_profit_peak_rate": "5.000000000000000000",
            "take_profit_callback_price": None,
        },
        ["SOXL_USDT"],
    )


@pytest.mark.parametrize("extra_fields", [
    {"take_profit_basis_layer": 0}, {"take_profit_basis_layer": -1},
    {"take_profit_basis_layer": 32}, {"take_profit_basis_layer": True},
    {"take_profit_basis_layer": 1.0}, {"take_profit_basis_layer": "1"},
    {"take_profit_basis_layer": 1, "unknown_basis_field": 1},
])
def test_strategy_audit_rejects_invalid_basis_layer_or_unrecognized_fields(extra_fields):
    audit = {
        "contract": "SOXL_USDT", "side": "long", "dynamic_layer": 0,
        "replenishment_armed": False, "replenishment_peak": None,
        "replenishment_callback_price": None, "take_profit_tier": None,
        "take_profit_peak_rate": "0.000000000000000000",
        "take_profit_callback_price": None, **extra_fields,
    }
    assert not _valid_strategy_audit(audit, ["SOXL_USDT"])


def test_aggregate_audit_validation_distinguishes_price_and_rate_callbacks() -> None:
    cross = {
        "kind": "cross_symbol",
        "aggregate_group_id": 9,
        "source_contract": "SOXL_USDT",
        "source_side": "long",
        "target_contract": "BTC_USDT",
        "target_side": "short",
        "current_rate": "-1.250000000000000000",
        "dynamic_layer": 7,
        "selection_share": "0.050000000000000000",
        "active_tier": 1,
        "peak_rate": "2.000000000000000000",
        "trigger_rate": "1.700000000000000000",
        "callback_price": None,
    }
    subscriptions = ["BTC_USDT", "SOXL_USDT"]
    assert _valid_aggregate_audit(cross, subscriptions)
    assert not _valid_aggregate_audit(
        {**cross, "callback_price": "100.000000000000000000"}, subscriptions
    )
    same = {
        **cross,
        "kind": "same_symbol",
        "target_contract": "SOXL_USDT",
        "target_side": "short",
        "callback_price": "104.500000000000000000",
    }
    assert _valid_aggregate_audit(same, ["SOXL_USDT"])


def test_market_engine_settings_are_strict_and_python_is_the_default() -> None:
    settings = _settings()
    assert settings.market_engine_mode == "python"
    assert settings.market_engine_socket_path == "/run/gate-quant/market-engine.sock"
    assert settings.market_engine_candidate_freshness_seconds == 0.2
    assert settings.market_engine_write_queue_capacity == 128

    for overrides in (
        {"market_engine_mode": "fallback"},
        {"market_engine_socket_path": "relative.sock"},
        {"market_engine_handshake_timeout_seconds": 0},
        {"market_engine_candidate_freshness_seconds": 5.1},
        {"market_engine_health_timeout_seconds": float("nan")},
        {"market_engine_write_queue_capacity": 0},
        {"market_engine_write_queue_capacity": 100_001},
        {
            "market_engine_mode": "rust",
            "execution_runtime_mode": "legacy_polling",
        },
    ):
        with pytest.raises(ValidationError):
            _settings(**overrides)


class _Writer:
    def __init__(self) -> None:
        self.data = bytearray()
        self.closed = False
        self._writing = False
        self.overlapped = False

    def write(self, value: bytes) -> None:
        if self._writing:
            self.overlapped = True
        self._writing = True
        self.data.extend(value)

    async def drain(self) -> None:
        await asyncio.sleep(0)
        self._writing = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class _HangingWriter(_Writer):
    def __init__(self, *, block_on_drain: int) -> None:
        super().__init__()
        self._block_on_drain = block_on_drain
        self._drain_count = 0
        self.drain_entered = asyncio.Event()
        self.release = asyncio.Event()

    async def drain(self) -> None:
        self._drain_count += 1
        if self._drain_count == self._block_on_drain:
            self.drain_entered.set()
            await self.release.wait()
        await super().drain()


def _snapshot(generation: str = "gen-1") -> StateSnapshot:
    return StateSnapshot(
        engine_generation=generation,
        strategy_group_id=7,
        config_version=4,
        state_version=9,
        group_status="running",
        cross_symbol_aggregate_enabled=False,
        desired_contracts=(),
        replenishment_rules=(),
        take_profit_tiers=(),
        symbols=(),
        contracts=(),
        runs=(),
        cycles=(),
        run_trackers=(),
        cycle_trackers=(),
        positions=(),
        virtual_batches=(),
        pending_order_locks=(),
        same_symbol_aggregate_groups=(),
        same_symbol_allocations=(),
        target_selections=(),
        cross_symbol_aggregate_groups=(),
        cross_symbol_legs=(),
        cross_symbol_allocations=(),
        quantity_locks=(),
        aggregate_dependencies=(),
    )


def _header(
    message_id: str,
    *,
    generation: str = "gen-1",
    sent_at: int = 1_786_330_923_123,
) -> FrameHeader:
    return FrameHeader(
        protocol_version=1,
        engine_generation=generation,
        strategy_group_id=7,
        message_id=message_id,
        sent_at=sent_at,
    )


def _ready(
    *,
    generation: str = "gen-1",
    message_id: str = "123e4567-e89b-12d3-a456-426614174001",
    sent_at: int = 1_786_330_923_123,
    config_version: int = 4,
    state_version: int = 9,
    ws_generation: int = 1,
) -> bytes:
    return encode_frame(
        EngineFrame(
            header=_header(
                message_id,
                generation=generation,
                sent_at=sent_at,
            ),
            message_type="engine_ready",
            payload={
                "config_version": config_version,
                "state_version": state_version,
                "ws_generation": ws_generation,
                "desired_contracts": [],
            },
        )
    )


def _health(
    *,
    ready: bool = True,
    faults: list[str] | None = None,
    message_id: str = "123e4567-e89b-12d3-a456-426614174002",
    sent_at: int = 1_786_330_923_124,
    resnapshot_reason: str | None = None,
    ws_generation: int = 1,
    plan_epoch: int = 1,
    gate_plan_epoch: int = 1,
    symbol_quotes: list[dict[str, object]] | None = None,
    strategy_audits: list[dict[str, object]] | None = None,
    aggregate_audits: list[dict[str, object]] | None = None,
    payload_overrides: dict[str, object] | None = None,
) -> bytes:
    payload = {
        "ws_generation": ws_generation,
        "plan_epoch": plan_epoch,
        "gate_plan_epoch": gate_plan_epoch,
        "subscription_count": 0,
        "subscriptions": [],
        "last_control_frame_at": 1_786_330_923_120,
        "last_public_frame_at": None,
        "last_public_receipt_at": None,
        "batch_count": 0,
        "batch_events": 0,
        "last_batch_at": None,
        "last_batch_events": 0,
        "last_batch_duration_us": 0,
        "batch_duration_us_p50": 0,
        "batch_duration_us_p99": 0,
        "batch_duration_us_max": 0,
        "buffer_depth": 0,
        "buffer_high_water": 0,
        "evaluation_mode": "event_driven",
        "market_event_count": 0,
        "evaluation_count": 0,
        "market_queue_depth": 0,
        "market_queue_high_water": 0,
        "market_queue_capacity": 16_384,
        "queue_latency_us_p50": 0,
        "queue_latency_us_p99": 0,
        "queue_latency_us_max": 0,
        "evaluation_duration_us_p50": 0,
        "evaluation_duration_us_p99": 0,
        "evaluation_duration_us_max": 0,
        "last_evaluation_at": None,
        "last_evaluated_sequence": None,
        "execution_fence_open": ready,
        "candidate_count": 0,
        "ready": ready,
        "resnapshot_reason": resnapshot_reason,
        "faults": [] if faults is None else faults,
        "symbol_quotes": [] if symbol_quotes is None else symbol_quotes,
        "strategy_audits": [] if strategy_audits is None else strategy_audits,
        "aggregate_audits": [] if aggregate_audits is None else aggregate_audits,
    }
    if payload_overrides is not None:
        payload.update(payload_overrides)
    return encode_frame(
        EngineFrame(
            header=_header(message_id, sent_at=sent_at),
            message_type="engine_health",
            payload=payload,
        )
    )


def _legacy_health(**kwargs: object) -> bytes:
    framed = _health(**kwargs)
    wire = json.loads(framed[4:])
    payload = wire["payload"]
    for field in (
        "evaluation_mode",
        "market_event_count",
        "evaluation_count",
        "market_queue_depth",
        "market_queue_high_water",
        "market_queue_capacity",
        "queue_latency_us_p50",
        "queue_latency_us_p99",
        "queue_latency_us_max",
        "evaluation_duration_us_p50",
        "evaluation_duration_us_p99",
        "evaluation_duration_us_max",
        "last_evaluation_at",
        "last_evaluated_sequence",
        "execution_fence_open",
    ):
        del payload[field]
    body = json.dumps(wire, separators=(",", ":"), sort_keys=True).encode()
    return len(body).to_bytes(4, "big") + body


def _frames(value: bytes) -> list[dict[str, object]]:
    result = []
    offset = 0
    while offset < len(value):
        size = int.from_bytes(value[offset : offset + 4], "big")
        offset += 4
        result.append(json.loads(value[offset : offset + size]))
        offset += size
    return result


def _fill(candidate_id: str = "cand-7") -> dict[str, object]:
    return {
        "candidate_id": candidate_id,
        "intent_id": "intent-7",
        "position_id": 1,
        "position_version": 10,
        "state_version": 11,
        "terminal": False,
        "position": None,
        "cycles": [],
        "cycle_trackers": [],
        "virtual_batches": [],
        "same_symbol_aggregate_groups": [],
        "same_symbol_allocations": [],
        "cross_symbol_aggregate_groups": [],
        "cross_symbol_legs": [],
        "cross_symbol_allocations": [],
        "quantity_locks": [],
        "aggregate_dependencies": [],
        "aggregate_transition": None,
    }


def _candidate(
    candidate_id: str = "cand-claim-1",
    *,
    config_version: int = 4,
    quote_received_at: int = 1_786_330_923_100,
) -> OrderCandidate:
    return OrderCandidate(
        candidate_id=candidate_id,
        trigger_identity=f"trigger-{candidate_id}",
        purpose="entry",
        contract="BTC_USDT",
        side="buy",
        quantity="1.000000000000000000",
        reduce_only=False,
        layer_no=1,
        quote_sequence=1,
        quote_received_at=quote_received_at,
        config_version=config_version,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
        ),
    )


async def _connected_client(
    *,
    health_timeout: float = 1.0,
    handshake_timeout: float = 0.5,
    now_ms=lambda: 1_786_330_923_150,
    writer: _Writer | None = None,
    ws_generation: int = 1,
    write_queue_capacity: int = 128,
):
    reader = asyncio.StreamReader()
    writer = writer or _Writer()
    fence = ExecutionFence()

    async def connector(_path: str):
        return reader, writer

    client = MarketEngineClient(
        strategy_group_id=7,
        engine_generation="gen-1",
        execution_fence=fence,
        socket_path="/run/gate-quant/market-engine.sock",
        handshake_timeout_seconds=handshake_timeout,
        candidate_freshness_seconds=0.2,
        health_timeout_seconds=health_timeout,
        write_queue_capacity=write_queue_capacity,
        connector=connector,
        wall_clock_ms=now_ms,
    )
    await client.connect()
    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(_ready(ws_generation=ws_generation))
    await install
    return client, reader, writer, fence


@pytest.mark.asyncio
async def test_connect_and_install_snapshot_write_strict_frames_and_one_reader() -> None:
    client, _reader, writer, fence = await _connected_client()

    frames = _frames(bytes(writer.data))
    assert [item["type"] for item in frames] == ["hello", "state_snapshot"]
    assert all(item["engine_generation"] == "gen-1" for item in frames)
    assert all(item["strategy_group_id"] == 7 for item in frames)
    assert client.ready is True
    fence.assert_open()

    with pytest.raises(MarketEngineClientFailure, match="already connected"):
        await client.connect()
    await client.aclose()


@pytest.mark.asyncio
async def test_hello_write_timeout_fails_generation_without_reconnect() -> None:
    reader = asyncio.StreamReader()
    writer = _HangingWriter(block_on_drain=1)
    fence = ExecutionFence()
    connect_count = 0

    async def connector(_path: str):
        nonlocal connect_count
        connect_count += 1
        return reader, writer

    client = MarketEngineClient(
        strategy_group_id=7,
        engine_generation="gen-1",
        execution_fence=fence,
        socket_path="/run/gate-quant/market-engine.sock",
        handshake_timeout_seconds=0.02,
        candidate_freshness_seconds=0.2,
        health_timeout_seconds=1,
        connector=connector,
        wall_clock_ms=lambda: 1_786_330_923_150,
    )
    try:
        with pytest.raises(
            MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_TIMEOUT"
        ):
            await asyncio.wait_for(client.connect(), timeout=0.2)
        with pytest.raises(MarketEngineClientFailure, match="failed generation"):
            await client.connect()
        with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_WRITE_TIMEOUT"):
            fence.assert_open()
        assert writer.closed is True
        assert connect_count == 1
    finally:
        writer.release.set()
        await client.aclose()


@pytest.mark.asyncio
async def test_post_ready_write_timeout_fails_closed() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, _reader, _writer, fence = await _connected_client(
        handshake_timeout=0.2,
        writer=writer,
    )
    assert writer._drain_count == 2
    client._handshake_timeout = 0.02
    try:
        with pytest.raises(
            MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_TIMEOUT"
        ):
            await asyncio.wait_for(client.apply_fill(_fill()), timeout=0.2)
        with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_WRITE_TIMEOUT"):
            fence.assert_open()
        assert writer.closed is True
    finally:
        writer.release.set()
        await client.aclose()


@pytest.mark.asyncio
async def test_incremental_fill_waits_for_exact_fill_accepted_before_returning() -> None:
    client, reader, writer, fence = await _connected_client()
    payload = _fill("cand-fill-accepted")
    payload["terminal"] = True
    payload["outcome_identity"] = "order:51:cumulative:3"
    request_message_id = "123e4567-e89b-12d3-a456-426614174071"

    task = asyncio.create_task(
        client.apply_fill_accepted(
            payload,
            request_message_id=request_message_id,
        )
    )
    for _ in range(20):
        await asyncio.sleep(0)
        requests = [
            item
            for item in _frames(bytes(writer.data))
            if item["type"] == "apply_fill"
            and item["payload"].get("outcome_identity")
            == "order:51:cumulative:3"
        ]
        if requests:
            break
    assert len(requests) == 1
    assert requests[0]["message_id"] == request_message_id
    assert not task.done()
    accepted = FillAccepted(
        request_message_id=request_message_id,
        candidate_id="cand-fill-accepted",
        intent_id="intent-7",
        outcome_identity="order:51:cumulative:3",
        post_position_version=10,
        post_state_version=11,
    )
    reader.feed_data(
        encode_frame(
            fill_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174072",
                    sent_at=1_786_330_923_160,
                ),
                accepted,
            )
        )
    )

    assert await task == accepted
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_incremental_fill_mismatched_ack_poisons_and_never_accepts() -> None:
    client, reader, writer, fence = await _connected_client()
    payload = _fill("cand-fill-mismatch")
    payload["terminal"] = True
    payload["outcome_identity"] = "order:52:cumulative:1"
    request_message_id = "123e4567-e89b-12d3-a456-426614174073"
    task = asyncio.create_task(
        client.apply_fill_accepted(
            payload,
            request_message_id=request_message_id,
        )
    )
    for _ in range(20):
        await asyncio.sleep(0)
        if any(
            item["type"] == "apply_fill"
            and item["message_id"] == request_message_id
            for item in _frames(bytes(writer.data))
        ):
            break
    reader.feed_data(
        encode_frame(
            fill_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174074",
                    sent_at=1_786_330_923_160,
                ),
                FillAccepted(
                    request_message_id=request_message_id,
                    candidate_id="cand-fill-mismatch",
                    intent_id="intent-7",
                    outcome_identity="order:52:cumulative:1",
                    post_position_version=10,
                    post_state_version=12,
                ),
            )
        )
    )

    with pytest.raises(
        MarketEngineClientFailure,
        match="MARKET_ENGINE_FILL_ACK_MISMATCH",
    ):
        await task
    with pytest.raises(
        ExecutionFenceClosed, match="MARKET_ENGINE_FILL_ACK_MISMATCH"
    ):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_disconnect_closes_execution_fence_before_events_reports_failure() -> None:
    client, reader, _writer, fence = await _connected_client()

    reader.feed_eof()
    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_EOF"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_EOF"):
        fence.assert_open()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["malformed", "generation", "rust_fault"])
async def test_protocol_or_rust_fault_closes_fence_before_propagation(failure: str) -> None:
    client, reader, _writer, fence = await _connected_client()
    if failure == "malformed":
        reader.feed_data((2).to_bytes(4, "big") + b"{}")
        code = "MARKET_ENGINE_PROTOCOL"
    elif failure == "generation":
        reader.feed_data(_ready(generation="gen-2"))
        code = "MARKET_ENGINE_GENERATION"
    else:
        reader.feed_data(_health(ready=False, faults=["GateProtocol"]))
        code = "MARKET_ENGINE_RUST_FAULT"

    with pytest.raises(MarketEngineClientFailure, match=code):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match=code):
        fence.assert_open()


@pytest.mark.asyncio
async def test_health_timeout_closes_fence_without_reconnecting() -> None:
    connect_count = 0
    reader = asyncio.StreamReader()
    writer = _Writer()
    fence = ExecutionFence()

    async def connector(_path: str):
        nonlocal connect_count
        connect_count += 1
        return reader, writer

    client = MarketEngineClient(
        strategy_group_id=7,
        engine_generation="gen-1",
        execution_fence=fence,
        socket_path="/run/gate-quant/market-engine.sock",
        handshake_timeout_seconds=0.5,
        candidate_freshness_seconds=0.2,
        health_timeout_seconds=0.03,
        connector=connector,
        wall_clock_ms=lambda: 1_786_330_923_150,
    )
    await client.connect()
    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(_ready())
    await install

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_HEALTH_TIMEOUT"):
        await asyncio.wait_for(anext(client.events()), timeout=0.2)
    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()
    assert connect_count == 1
    with pytest.raises(MarketEngineClientFailure, match="cannot reconnect"):
        await client.connect()
    assert connect_count == 1


@pytest.mark.asyncio
async def test_stale_candidate_fails_closed_before_it_can_be_consumed() -> None:
    client, reader, _writer, fence = await _connected_client(
        now_ms=lambda: 1_786_330_924_000
    )
    candidate = OrderCandidate(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        purpose="entry",
        contract="BTC_USDT",
        side="buy",
        quantity="1.000000000000000000",
        reduce_only=False,
        layer_no=1,
        quote_sequence=1,
        quote_received_at=1_786_330_923_000,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
        ),
    )
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174003"), candidate
            )
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_STALE_CANDIDATE"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()


@pytest.mark.asyncio
async def test_candidates_from_distinct_positions_do_not_share_version_tracker() -> None:
    client, reader, _writer, fence = await _connected_client()
    events = client.events()
    for index, position_version in ((1, 10), (2, 3)):
        candidate = OrderCandidate(
            candidate_id=f"cand-{index}",
            trigger_identity=f"trigger-{index}",
            purpose="entry",
            contract="BTC_USDT" if index == 1 else "ETH_USDT",
            side="buy",
            quantity="1.000000000000000000",
            reduce_only=False,
            layer_no=1,
            quote_sequence=index,
            quote_received_at=1_786_330_923_100 + index,
            config_version=4,
            position_version=position_version,
            aggregate_group_version=1,
            calculation_evidence=CalculationEvidence(
                trigger_price="101.000000000000000000",
                bid="100.000000000000000000",
                ask="101.000000000000000000",
            ),
        )
        reader.feed_data(
            encode_frame(
                order_candidate(
                    _header(
                        f"123e4567-e89b-12d3-a456-42661417401{index}",
                        sent_at=1_786_330_923_130 + index,
                    ),
                    candidate,
                )
            )
        )
        assert (await anext(events)).candidate_id == f"cand-{index}"

    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_candidate_claim_requires_exact_frame_and_is_consumed_once() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174050"),
                _candidate(),
            )
        )
    )
    event = await anext(client.events())
    wrong_frame = replace(
        event,
        header=replace(
            event.header,
            message_id="123e4567-e89b-12d3-a456-426614174051",
        ),
    )

    assert client.consume_candidate_claim(wrong_frame) is False
    assert client.consume_candidate_claim(event) is True
    assert client.consume_candidate_claim(event) is False
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_public_ws_resnapshot_accepts_candidate_sequence_restart() -> None:
    client, reader, _writer, fence = await _connected_client()
    events = client.events()
    before = replace(_candidate("cand-before-ws-reconnect"), quote_sequence=100)
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174060"),
                before,
            )
        )
    )
    assert (await anext(events)).order_candidate == before

    request = ResnapshotRequest(
        request_id="rs:public-ws-sequence-restart:1",
        reason="public_ws_reconnect",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174061",
                    sent_at=1_786_330_923_124,
                ),
                request,
            )
        )
    )
    assert (await anext(events)).resnapshot_request == request

    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _health(
            ready=False,
            resnapshot_reason=None,
            message_id="123e4567-e89b-12d3-a456-426614174062",
            sent_at=1_786_330_923_125,
            ws_generation=2,
            plan_epoch=2,
            gate_plan_epoch=2,
        )
    )
    assert (await anext(events)).message_type == "engine_health"
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174063",
            sent_at=1_786_330_923_126,
            ws_generation=2,
        )
    )
    await install

    after = _candidate("cand-after-ws-reconnect")
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header(
                    "123e4567-e89b-12d3-a456-426614174064",
                    sent_at=1_786_330_923_127,
                ),
                after,
            )
        )
    )

    assert (await anext(events)).order_candidate == after
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_same_ws_generation_resnapshot_still_rejects_candidate_sequence_regression() -> None:
    client, reader, _writer, fence = await _connected_client()
    events = client.events()
    before = replace(_candidate("cand-before-version-resnapshot"), quote_sequence=100)
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174065"),
                before,
            )
        )
    )
    assert (await anext(events)).order_candidate == before

    request = ResnapshotRequest(
        request_id="rs:same-ws-sequence-regression:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174066",
                    sent_at=1_786_330_923_124,
                ),
                request,
            )
        )
    )
    assert (await anext(events)).resnapshot_request == request

    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174067",
            sent_at=1_786_330_923_125,
            ws_generation=1,
        )
    )
    await install
    after = _candidate("cand-after-version-resnapshot")
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header(
                    "123e4567-e89b-12d3-a456-426614174068",
                    sent_at=1_786_330_923_126,
                ),
                after,
            )
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_PROTOCOL"):
        await anext(events)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_PROTOCOL"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_candidate_prepared_waits_for_exact_ack_not_socket_drain() -> None:
    client, reader, writer, fence = await _connected_client()
    prepared = CandidatePrepared(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        intent_id="intent-7",
        aggregate_allocations=(),
    )

    wait_for_ack = asyncio.create_task(client.prepare_candidate(prepared))
    for _ in range(20):
        await asyncio.sleep(0)
        frames = _frames(bytes(writer.data))
        requests = [item for item in frames if item["type"] == "candidate_prepared"]
        if requests:
            break
    assert len(requests) == 1
    assert wait_for_ack.done() is False
    request_message_id = requests[0]["message_id"]

    reader.feed_data(
        encode_frame(
            candidate_prepared_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174058",
                    sent_at=1_786_330_923_133,
                ),
                CandidatePreparedAccepted(
                    request_message_id=request_message_id,
                    candidate_id="cand-7",
                    trigger_identity="trigger-7",
                    intent_id="intent-7",
                    aggregate_allocations=(),
                ),
            )
        )
    )

    await wait_for_ack
    assert client.ready is True
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_mismatched_candidate_prepared_ack_fails_closed() -> None:
    client, reader, writer, fence = await _connected_client()
    prepared = CandidatePrepared(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        intent_id="intent-7",
        aggregate_allocations=(),
    )
    wait_for_ack = asyncio.create_task(client.prepare_candidate(prepared))
    for _ in range(20):
        await asyncio.sleep(0)
        requests = [
            item
            for item in _frames(bytes(writer.data))
            if item["type"] == "candidate_prepared"
        ]
        if requests:
            break
    request_message_id = requests[0]["message_id"]
    reader.feed_data(
        encode_frame(
            candidate_prepared_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174059",
                    sent_at=1_786_330_923_134,
                ),
                CandidatePreparedAccepted(
                    request_message_id=request_message_id,
                    candidate_id="cand-other",
                    trigger_identity="trigger-7",
                    intent_id="intent-7",
                    aggregate_allocations=(),
                ),
            )
        )
    )

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_CANDIDATE_ACK_MISMATCH"
    ):
        await wait_for_ack
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_CANDIDATE_ACK_MISMATCH"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_missing_candidate_prepared_ack_times_out_and_poisons_generation() -> None:
    client, _reader, writer, fence = await _connected_client()
    # Keep the deliberately tiny timeout scoped to the missing candidate ack.
    # Reusing it for the setup snapshot makes this test depend on scheduler
    # latency before it reaches the behavior under test.
    client._handshake_timeout = 0.02
    prepared = CandidatePrepared(
        candidate_id="cand-timeout",
        trigger_identity="trigger-timeout",
        intent_id="intent-timeout",
        aggregate_allocations=(),
    )

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_CANDIDATE_ACK_TIMEOUT"
    ):
        await client.prepare_candidate(prepared)

    assert any(
        item["type"] == "candidate_prepared"
        for item in _frames(bytes(writer.data))
    )
    with pytest.raises(
        ExecutionFenceClosed, match="MARKET_ENGINE_CANDIDATE_ACK_TIMEOUT"
    ):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_socket_loss_while_waiting_for_candidate_ack_never_accepts() -> None:
    client, reader, writer, fence = await _connected_client()
    task = asyncio.create_task(
        client.prepare_candidate(
            CandidatePrepared(
                candidate_id="cand-loss",
                trigger_identity="trigger-loss",
                intent_id="intent-loss",
                aggregate_allocations=(),
            )
        )
    )
    for _ in range(20):
        await asyncio.sleep(0)
        if any(
            item["type"] == "candidate_prepared"
            for item in _frames(bytes(writer.data))
        ):
            break
    reader.feed_eof()

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_EOF"):
        await task
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_EOF"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_unsolicited_candidate_ack_is_not_an_event_and_fails_closed() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        encode_frame(
            candidate_prepared_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174060",
                    sent_at=1_786_330_923_135,
                ),
                CandidatePreparedAccepted(
                    request_message_id="123e4567-e89b-12d3-a456-426614174061",
                    candidate_id="cand-unsolicited",
                    trigger_identity="trigger-unsolicited",
                    intent_id="intent-unsolicited",
                    aggregate_allocations=(),
                ),
            )
        )
    )

    with pytest.raises(
        MarketEngineClientFailure,
        match="MARKET_ENGINE_CANDIDATE_ACK_UNSOLICITED",
    ):
        await anext(client.events())
    with pytest.raises(
        ExecutionFenceClosed,
        match="MARKET_ENGINE_CANDIDATE_ACK_UNSOLICITED",
    ):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_duplicate_candidate_ack_after_acceptance_fails_generation() -> None:
    client, reader, writer, fence = await _connected_client()
    prepared = CandidatePrepared(
        candidate_id="cand-duplicate",
        trigger_identity="trigger-duplicate",
        intent_id="intent-duplicate",
        aggregate_allocations=(),
    )
    task = asyncio.create_task(client.prepare_candidate(prepared))
    for _ in range(20):
        await asyncio.sleep(0)
        requests = [
            item
            for item in _frames(bytes(writer.data))
            if item["type"] == "candidate_prepared"
        ]
        if requests:
            break
    accepted = CandidatePreparedAccepted(
        request_message_id=requests[0]["message_id"],
        candidate_id=prepared.candidate_id,
        trigger_identity=prepared.trigger_identity,
        intent_id=prepared.intent_id,
        aggregate_allocations=(),
    )
    reader.feed_data(
        encode_frame(
            candidate_prepared_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174062",
                    sent_at=1_786_330_923_136,
                ),
                accepted,
            )
        )
    )
    await task
    reader.feed_data(
        encode_frame(
            candidate_prepared_accepted(
                _header(
                    "123e4567-e89b-12d3-a456-426614174063",
                    sent_at=1_786_330_923_137,
                ),
                accepted,
            )
        )
    )

    with pytest.raises(
        MarketEngineClientFailure,
        match="MARKET_ENGINE_CANDIDATE_ACK_DUPLICATE",
    ):
        await anext(client.events())
    with pytest.raises(
        ExecutionFenceClosed,
        match="MARKET_ENGINE_CANDIDATE_ACK_DUPLICATE",
    ):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_dispatch_control_results_are_typed_and_ordered() -> None:
    client, _reader, writer, fence = await _connected_client()

    await client.reject_candidate("cand-rejected")
    await client.report_dispatch_result(
        "cand-7", "intent:41", "unknown"
    )

    for _ in range(20):
        await asyncio.sleep(0)
        frames = _frames(bytes(writer.data))
        controls = [
            item
            for item in frames
            if item["type"] in {"candidate_rejected", "order_dispatch_result"}
        ]
        if len(controls) == 2:
            break
    assert [item["type"] for item in controls] == [
        "candidate_rejected",
        "order_dispatch_result",
    ]
    assert controls[0]["payload"] == {
        "candidate_id": "cand-rejected",
        "intent_id": None,
    }
    assert controls[1]["payload"] == {
        "candidate_id": "cand-7",
        "intent_id": "intent:41",
        "outcome": "unknown",
    }
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_successful_reload_drops_candidate_waiting_inside_worker_barrier() -> None:
    client, reader, _writer, fence = await _connected_client()
    runtime = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    runtime._market_engine_shadow_observer = None
    runtime._market_engine_candidate_handler = handled.append
    private_ready = asyncio.Event()
    private_ready.set()
    local_stop = asyncio.Event()
    barrier = asyncio.Lock()
    await barrier.acquire()
    candidate_waiting = asyncio.Event()
    candidate_checked = asyncio.Event()

    async def candidate_guard(callback):
        candidate_waiting.set()
        async with barrier:
            await callback()
        candidate_checked.set()

    consume = asyncio.create_task(
        runtime._consume_market_engine(
            client=client,
            mode="rust",
            local_stop=local_stop,
            execution_fence=fence,
            candidate_guard=candidate_guard,
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
        )
    )
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174052"),
                _candidate("cand-before-reload"),
            )
        )
    )
    await candidate_waiting.wait()

    replacement = replace(_snapshot(), config_version=5, state_version=10)
    reload_task = asyncio.create_task(client.replace_config(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174053",
            sent_at=1_786_330_923_130,
            config_version=5,
            state_version=10,
        )
    )
    await reload_task
    barrier.release()
    await candidate_checked.wait()
    local_stop.set()
    await consume

    assert handled == []
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_same_config_resnapshot_invalidates_accepted_candidate_claim() -> None:
    client, reader, _writer, fence = await _connected_client()
    events = client.events()
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174054"),
                _candidate("cand-before-resnapshot"),
            )
        )
    )
    candidate = await anext(events)
    request = ResnapshotRequest(
        request_id="rs:same-config:1",
        reason="public_ws_reconnect",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174055",
                    sent_at=1_786_330_923_131,
                ),
                request,
            )
        )
    )
    assert (await anext(events)).resnapshot_request == request
    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174056",
            sent_at=1_786_330_923_132,
        )
    )
    await install

    assert client.consume_candidate_claim(candidate) is False
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_shadow_runtime_consumes_candidate_claim_after_observation() -> None:
    client, reader, _writer, fence = await _connected_client()
    runtime = object.__new__(LiveGroupExecutionWorker)
    observed: list[object] = []
    local_stop = asyncio.Event()

    def observe(event: object) -> None:
        observed.append(event)
        local_stop.set()

    runtime._market_engine_shadow_observer = observe
    runtime._market_engine_candidate_handler = None
    consume = asyncio.create_task(
        runtime._consume_market_engine(
            client=client,
            mode="shadow",
            local_stop=local_stop,
            execution_fence=fence,
        )
    )
    reader.feed_data(
        encode_frame(
            order_candidate(
                _header("123e4567-e89b-12d3-a456-426614174057"),
                _candidate("cand-shadow"),
            )
        )
    )
    await consume

    assert len(observed) == 1
    assert client.consume_candidate_claim(observed[0]) is False
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_typed_resnapshot_latches_then_reopens_on_matching_full_snapshot() -> None:
    client, reader, writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:version:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174005",
                    sent_at=1_786_330_923_126,
                ),
                request,
            )
        )
    )
    event = await anext(client.events())

    assert event.resnapshot_request == request
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RESNAPSHOT_REQUIRED"):
        fence.assert_open()

    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174006",
            sent_at=1_786_330_923_127,
        )
    )
    await install

    fence.assert_open()
    assert client.ready is True
    assert [item["type"] for item in _frames(bytes(writer.data))] == [
        "hello",
        "state_snapshot",
        "state_snapshot",
    ]
    await client.aclose()


@pytest.mark.asyncio
async def test_resnapshot_install_accepts_pre_ready_health_after_server_clears_reason() -> None:
    client, reader, _writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:domain-fault:1",
        reason="domain_fault",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174090",
                    sent_at=1_786_330_923_190,
                ),
                request,
            )
        )
    )
    events = client.events()
    assert (await anext(events)).resnapshot_request == request

    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _health(
            ready=False,
            resnapshot_reason=None,
            plan_epoch=2,
            gate_plan_epoch=2,
            message_id="123e4567-e89b-12d3-a456-426614174091",
            sent_at=1_786_330_923_191,
        )
    )
    health = await anext(events)

    assert health.message_type == "engine_health"
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RESNAPSHOT_REQUIRED"):
        fence.assert_open()
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174092",
            sent_at=1_786_330_923_192,
        )
    )
    await install
    assert client.ready is True
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_pending_resnapshot_rejects_cleared_reason_before_install_starts() -> None:
    client, reader, _writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:domain-fault:pre-install",
        reason="domain_fault",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174093",
                    sent_at=1_786_330_923_193,
                ),
                request,
            )
        )
    )
    events = client.events()
    assert (await anext(events)).resnapshot_request == request
    reader.feed_data(
        _health(
            ready=False,
            resnapshot_reason=None,
            message_id="123e4567-e89b-12d3-a456-426614174094",
            sent_at=1_786_330_923_194,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await anext(events)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_resnapshot_recovery_accepts_health_with_historical_faults() -> None:
    client, reader, _writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:public-ws:1",
        reason="public_ws_reconnect",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174020",
                    sent_at=1_786_330_923_140,
                ),
                request,
            )
        )
    )
    events = client.events()
    assert (await anext(events)).resnapshot_request == request

    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174021",
            sent_at=1_786_330_923_141,
        )
    )
    await install
    reader.feed_data(
        _health(
            faults=["PUBLIC_WS_RECONNECT"],
            message_id="123e4567-e89b-12d3-a456-426614174022",
            sent_at=1_786_330_923_142,
        )
    )

    health = await anext(events)
    assert health.message_type == "engine_health"
    assert client.ready is True
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_resnapshot_ready_rejects_ws_generation_regression() -> None:
    client, reader, _writer, fence = await _connected_client(ws_generation=2)
    request = ResnapshotRequest(
        request_id="rs:ws-regression:1",
        reason="public_ws_reconnect",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174040",
                    sent_at=1_786_330_923_160,
                ),
                request,
            )
        )
    )
    assert (await anext(client.events())).resnapshot_request == request
    install = asyncio.create_task(client.install_snapshot(_snapshot()))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174041",
            sent_at=1_786_330_923_161,
            ws_generation=1,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await install
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
@pytest.mark.parametrize("health_ws_generation", (0, 1, 3))
async def test_ready_health_requires_exact_nonzero_ws_generation(
    health_ws_generation: int,
) -> None:
    client, reader, _writer, fence = await _connected_client(ws_generation=2)
    reader.feed_data(
        _health(
            ws_generation=health_ws_generation,
            message_id="123e4567-e89b-12d3-a456-426614174042",
            sent_at=1_786_330_923_162,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_ready_health_requires_positive_plan_epochs() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        _health(
            plan_epoch=0,
            gate_plan_epoch=0,
            message_id="123e4567-e89b-12d3-a456-426614174058",
            sent_at=1_786_330_923_165,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_health_rejects_symbol_quote_outside_subscription_plan() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        _health(
            symbol_quotes=[
                {
                    "contract": "SOXL_USDT",
                    "bid": "100.000000000000000000",
                    "ask": "101.000000000000000000",
                    "received_at": 1_786_330_923_165,
                }
            ],
            message_id="123e4567-e89b-12d3-a456-426614174059",
            sent_at=1_786_330_923_166,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_PROTOCOL"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_PROTOCOL"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_health_rejects_negative_event_queue_latency() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        _health(
            payload_overrides={"queue_latency_us_p99": -1},
            message_id="123e4567-e89b-12d3-a456-426614174060",
            sent_at=1_786_330_923_167,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_PROTOCOL"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_PROTOCOL"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_transitional_client_accepts_and_normalizes_legacy_health_for_rust_rollback() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(_legacy_health())

    health = await anext(client.events())

    assert health.payload["evaluation_mode"] == "micro_batch"
    assert health.payload["market_queue_depth"] == health.payload["buffer_depth"]
    assert health.payload["evaluation_duration_us_p99"] == health.payload["batch_duration_us_p99"]
    assert health.payload["execution_fence_open"] is True
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_health_plan_epochs_never_regress() -> None:
    client, reader, _writer, fence = await _connected_client()
    events = client.events()
    reader.feed_data(
        _health(
            plan_epoch=3,
            gate_plan_epoch=3,
            message_id="123e4567-e89b-12d3-a456-426614174043",
            sent_at=1_786_330_923_163,
        )
    )
    assert (await anext(events)).message_type == "engine_health"
    reader.feed_data(
        _health(
            plan_epoch=2,
            gate_plan_epoch=2,
            message_id="123e4567-e89b-12d3-a456-426614174044",
            sent_at=1_786_330_923_164,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await anext(events)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_non_ready_health_without_pending_resnapshot_fails_closed() -> None:
    client, reader, _writer, fence = await _connected_client()
    reader.feed_data(
        _health(
            ready=False,
            faults=["PUBLIC_WS_RECONNECT"],
            message_id="123e4567-e89b-12d3-a456-426614174023",
            sent_at=1_786_330_923_143,
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_RUST_FAULT"):
        await anext(client.events())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RUST_FAULT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_resnapshot_rejects_snapshot_behind_requested_versions() -> None:
    client, reader, _writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:version:2",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=5,
        expected_state_version=10,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174007",
                    sent_at=1_786_330_923_128,
                ),
                request,
            )
        )
    )
    await anext(client.events())

    with pytest.raises(ValueError, match="behind requested versions"):
        await client.install_snapshot(_snapshot())
    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_health_watchdog_remains_active_while_resnapshot_is_latched() -> None:
    client, reader, _writer, fence = await _connected_client(health_timeout=0.03)
    request = ResnapshotRequest(
        request_id="rs:health:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174008",
                    sent_at=1_786_330_923_129,
                ),
                request,
            )
        )
    )
    events = client.events()
    assert (await anext(events)).resnapshot_request == request

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_HEALTH_TIMEOUT"
    ):
        await asyncio.wait_for(anext(events), timeout=0.2)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_HEALTH_TIMEOUT"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_resnapshot_latch_wins_race_with_waiting_apply_fill_write() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, reader, _writer, fence = await _connected_client(
        writer=writer,
        write_queue_capacity=2,
    )
    request = ResnapshotRequest(
        request_id="rs:write-race:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    first = asyncio.create_task(client.apply_fill(_fill("cand-first")))
    await writer.drain_entered.wait()
    second = asyncio.create_task(client.apply_fill(_fill("cand-stale")))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174025",
                    sent_at=1_786_330_923_145,
                ),
                request,
            )
        )
    )
    assert (await anext(client.events())).resnapshot_request == request
    writer.release.set()

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_FAILED"):
        await second
    await first
    assert [
        item["payload"]["candidate_id"]
        for item in _frames(bytes(writer.data))
        if item["type"] == "apply_fill"
    ] == ["cand-first"]
    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()


@pytest.mark.asyncio
async def test_permanent_poison_wins_race_with_waiting_apply_fill_write() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, _reader, _writer, fence = await _connected_client(
        writer=writer,
        write_queue_capacity=2,
    )
    first = asyncio.create_task(client.apply_fill(_fill("cand-first")))
    await writer.drain_entered.wait()
    apply_task = asyncio.create_task(client.apply_fill(_fill("cand-poisoned")))
    await asyncio.sleep(0)
    fence.poison("PRIVATE_STREAM_FAILED")
    writer.release.set()

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_FAILED"):
        await apply_task
    await first
    assert [
        item["payload"]["candidate_id"]
        for item in _frames(bytes(writer.data))
        if item["type"] == "apply_fill"
    ] == ["cand-first"]
    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_bounded_writer_queue_overflow_fails_all_pending_requests() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, _reader, _writer, fence = await _connected_client(
        writer=writer,
        write_queue_capacity=1,
    )
    first = asyncio.create_task(client.apply_fill(_fill("cand-first")))
    await writer.drain_entered.wait()
    second = asyncio.create_task(client.apply_fill(_fill("cand-second")))
    await asyncio.sleep(0)

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_BACKPRESSURE"
    ):
        await client.apply_fill(_fill("cand-overflow"))
    for pending in (first, second):
        with pytest.raises(
            MarketEngineClientFailure, match="MARKET_ENGINE_WRITE_BACKPRESSURE"
        ):
            await pending
    with pytest.raises(
        ExecutionFenceClosed, match="MARKET_ENGINE_WRITE_BACKPRESSURE"
    ):
        fence.assert_open()
    assert writer.closed is True
    writer.release.set()


@pytest.mark.asyncio
async def test_terminal_disconnect_cancels_active_and_queued_writes() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, reader, _writer, fence = await _connected_client(
        writer=writer,
        write_queue_capacity=2,
    )
    first = asyncio.create_task(client.apply_fill(_fill("cand-first")))
    await writer.drain_entered.wait()
    second = asyncio.create_task(client.apply_fill(_fill("cand-second")))
    await asyncio.sleep(0)
    reader.feed_eof()

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_EOF"):
        await anext(client.events())
    for pending in (first, second):
        with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_EOF"):
            await pending
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_EOF"):
        fence.assert_open()
    assert writer.closed is True
    writer.release.set()


@pytest.mark.asyncio
async def test_replace_config_and_apply_fill_are_serialized() -> None:
    client, reader, writer, _fence = await _connected_client()
    replacement = replace(_snapshot(), config_version=5, state_version=10)

    replace_task = asyncio.create_task(client.replace_config(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            EngineFrame(
                header=_header(
                    "123e4567-e89b-12d3-a456-426614174004",
                    sent_at=1_786_330_923_125,
                ),
                message_type="engine_ready",
                payload={
                    "config_version": 5,
                    "state_version": 10,
                    "ws_generation": 1,
                    "desired_contracts": [],
                },
            )
        )
    )
    await replace_task
    await client.apply_fill(_fill())

    assert writer.overlapped is False
    assert [item["type"] for item in _frames(bytes(writer.data))] == [
        "hello",
        "state_snapshot",
        "replace_config",
        "apply_fill",
    ]
    await client.aclose()


@pytest.mark.asyncio
async def test_bounded_writer_queue_preserves_concurrent_burst_order() -> None:
    client, _reader, writer, fence = await _connected_client(
        write_queue_capacity=16
    )
    candidate_ids = [f"cand-burst-{index}" for index in range(10)]

    tasks = [
        asyncio.create_task(client.apply_fill(_fill(candidate_id)))
        for candidate_id in candidate_ids
    ]
    await asyncio.gather(*tasks)

    assert [
        item["payload"]["candidate_id"]
        for item in _frames(bytes(writer.data))
        if item["type"] == "apply_fill"
    ] == candidate_ids
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_aggregate_apply_fill_waits_for_and_claims_exact_recovery_request() -> None:
    client, reader, _writer, fence = await _connected_client()
    payload = _fill("cand-aggregate-fill")
    payload["aggregate_transition"] = {
        "kind": "cross_symbol",
        "aggregate_group_id": 31,
    }
    request = ResnapshotRequest(
        request_id="rs:aggregate-fill:1",
        reason="aggregate_recovery",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=AggregateRootExpectation(
            kind="cross_symbol", id=31, version=2, status="draining"
        ),
        transition=None,
    )

    apply_task = asyncio.create_task(client.apply_fill(payload))
    await asyncio.sleep(0)
    assert not apply_task.done()
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174081",
                    sent_at=1_786_330_923_181,
                ),
                request,
            )
        )
    )

    assert await asyncio.wait_for(apply_task, timeout=0.1) == request
    assert client._events.empty()
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RESNAPSHOT_REQUIRED"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_private_recovery_waiter_is_registered_before_send_and_claims_exact_echo() -> None:
    client, reader, writer, fence = await _connected_client()
    assert client.snapshot_floor == (4, 9)
    request = ResnapshotRequest(
        request_id="recovery:batch-7",
        reason="private_event_recovery",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )

    task = asyncio.create_task(
        client.request_private_event_recovery(
            request_id=request.request_id,
            expected_config_version=4,
            expected_state_version=9,
        )
    )
    recovery_frames = []
    for _ in range(20):
        await asyncio.sleep(0)
        recovery_frames = [
            item
            for item in _frames(bytes(writer.data))
            if item["type"] == "recovery_required"
        ]
        if recovery_frames:
            break
    assert recovery_frames == [
        {
            "protocol_version": 1,
            "engine_generation": "gen-1",
            "strategy_group_id": 7,
            "message_id": recovery_frames[0]["message_id"],
            "sent_at": recovery_frames[0]["sent_at"],
            "type": "recovery_required",
            "payload": {
                "request_id": "recovery:batch-7",
                "reason": "private_event_recovery",
                "engine_generation": "gen-1",
                "strategy_group_id": 7,
                "expected_config_version": 4,
                "expected_state_version": 9,
            },
        }
    ]
    assert client._private_recovery_waiter is not None
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174085",
                    sent_at=1_786_330_923_185,
                ),
                request,
            )
        )
    )

    assert await asyncio.wait_for(task, timeout=0.1) == request
    assert client._events.empty()
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RESNAPSHOT_REQUIRED"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mismatch", ("request_id", "reason", "floor"))
async def test_private_recovery_rejects_nonexact_echo_and_poison_fence(mismatch) -> None:
    client, reader, _writer, fence = await _connected_client()
    task = asyncio.create_task(
        client.request_private_event_recovery(
            request_id="recovery:batch-8",
            expected_config_version=4,
            expected_state_version=9,
        )
    )
    await asyncio.sleep(0)
    request = ResnapshotRequest(
        request_id=(
            "recovery:other" if mismatch == "request_id" else "recovery:batch-8"
        ),
        reason=("version_gap" if mismatch == "reason" else "private_event_recovery"),
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=(10 if mismatch == "floor" else 9),
        aggregate=None,
        transition=None,
    )
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    f"123e4567-e89b-12d3-a456-42661417408{6 + ('request_id', 'reason', 'floor').index(mismatch)}",
                    sent_at=1_786_330_923_186
                    + ("request_id", "reason", "floor").index(mismatch),
                ),
                request,
            )
        )
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_PROTOCOL"):
        await asyncio.wait_for(task, timeout=0.1)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_PROTOCOL"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_aggregate_canceled_zero_reconciliation_waits_for_exact_recovery() -> None:
    client, reader, writer, fence = await _connected_client()
    request = ResnapshotRequest(
        request_id="rs:aggregate-zero:1",
        reason="aggregate_recovery",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=AggregateRootExpectation(
            kind="cross_symbol", id=31, version=2, status="draining"
        ),
        transition=None,
    )
    task = asyncio.create_task(
        client.reconcile_candidate_no_fill(
            "cand-zero",
            "intent:42",
            aggregate_kind="cross_symbol",
            aggregate_group_id=31,
        )
    )
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174082",
                    sent_at=1_786_330_923_182,
                ),
                request,
            )
        )
    )

    assert await asyncio.wait_for(task, timeout=0.1) == request
    assert [item["payload"]["outcome"] for item in _frames(bytes(writer.data)) if item["type"] == "order_dispatch_result"] == [
        "reconciled_no_fill"
    ]
    assert client._events.empty()
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_RESNAPSHOT_REQUIRED"):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_aggregate_apply_fill_timeout_permanently_poisons_generation() -> None:
    client, _reader, _writer, fence = await _connected_client()
    client._handshake_timeout = 0.1
    payload = _fill("cand-aggregate-timeout")
    payload["aggregate_transition"] = {
        "kind": "cross_symbol",
        "aggregate_group_id": 31,
    }

    with pytest.raises(
        MarketEngineClientFailure,
        match="MARKET_ENGINE_AGGREGATE_RESNAPSHOT_TIMEOUT",
    ):
        await client.apply_fill(payload)
    with pytest.raises(
        ExecutionFenceClosed,
        match="MARKET_ENGINE_AGGREGATE_RESNAPSHOT_TIMEOUT",
    ):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mismatch", ("reason", "generation"))
async def test_aggregate_apply_fill_rejects_mismatched_recovery_fail_closed(
    mismatch,
) -> None:
    client, reader, _writer, fence = await _connected_client()
    payload = _fill(f"cand-aggregate-{mismatch}")
    payload["aggregate_transition"] = {
        "kind": "cross_symbol",
        "aggregate_group_id": 31,
    }
    request = ResnapshotRequest(
        request_id=f"rs:aggregate-{mismatch}:1",
        reason=("version_gap" if mismatch == "reason" else "aggregate_recovery"),
        engine_generation=("gen-stale" if mismatch == "generation" else "gen-1"),
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=(
            None
            if mismatch == "reason"
            else AggregateRootExpectation(
                kind="cross_symbol", id=31, version=2, status="draining"
            )
        ),
        transition=None,
    )
    task = asyncio.create_task(client.apply_fill(payload))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                replace(
                    _header(
                        f"123e4567-e89b-12d3-a456-42661417408{3 if mismatch == 'reason' else 4}",
                        sent_at=(
                            1_786_330_923_183
                            if mismatch == "reason"
                            else 1_786_330_923_184
                        ),
                    ),
                    engine_generation=(
                        "gen-stale" if mismatch == "generation" else "gen-1"
                    ),
                ),
                request,
            )
        )
    )

    expected_code = (
        "MARKET_ENGINE_GENERATION"
        if mismatch == "generation"
        else "MARKET_ENGINE_PROTOCOL"
    )
    with pytest.raises(MarketEngineClientFailure, match=expected_code):
        await asyncio.wait_for(task, timeout=0.1)
    with pytest.raises(ExecutionFenceClosed, match=expected_code):
        fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_replace_config_hands_typed_resnapshot_to_config_owner() -> None:
    client, reader, writer, fence = await _connected_client()
    replacement = replace(_snapshot(), config_version=5, state_version=10)
    request = ResnapshotRequest(
        request_id="rs:replace-config:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )

    replace_task = asyncio.create_task(client.replace_config(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174030",
                    sent_at=1_786_330_923_150,
                ),
                request,
            )
        )
    )

    assert await asyncio.wait_for(replace_task, timeout=0.1) == request
    assert client._events.empty()
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_CONFIG_RELOAD"):
        fence.assert_open()

    install_task = asyncio.create_task(client.install_snapshot(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174031",
            sent_at=1_786_330_923_151,
            config_version=5,
            state_version=10,
        )
    )
    await install_task

    fence.assert_open()
    assert client.ready is True
    assert [item["type"] for item in _frames(bytes(writer.data))] == [
        "hello",
        "state_snapshot",
        "replace_config",
        "state_snapshot",
    ]
    await client.aclose()


@pytest.mark.asyncio
async def test_queued_replace_config_survives_prior_resnapshot_and_folds_floor() -> None:
    writer = _HangingWriter(block_on_drain=3)
    client, reader, _writer, fence = await _connected_client(
        writer=writer,
        write_queue_capacity=2,
    )
    replacement = replace(_snapshot(), config_version=5, state_version=10)
    request = ResnapshotRequest(
        request_id="rs:queued-replace:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )

    apply_task = asyncio.create_task(client.apply_fill(_fill("cand-version-gap")))
    await writer.drain_entered.wait()
    replace_task = asyncio.create_task(client.replace_config(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174059",
                    sent_at=1_786_330_923_166,
                ),
                request,
            )
        )
    )
    await asyncio.sleep(0)
    assert client._events.empty()
    writer.release.set()

    await apply_task
    assert await replace_task == request
    assert [item["type"] for item in _frames(bytes(writer.data))] == [
        "hello",
        "state_snapshot",
        "apply_fill",
        "replace_config",
    ]
    with pytest.raises(ValueError, match="behind requested versions"):
        await client.install_snapshot(_snapshot())
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_CONFIG_RELOAD"):
        fence.assert_open()

    install_task = asyncio.create_task(client.install_snapshot(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        _ready(
            message_id="123e4567-e89b-12d3-a456-426614174060",
            sent_at=1_786_330_923_167,
            config_version=5,
            state_version=10,
        )
    )
    await install_task

    assert client._events.empty()
    assert [item["type"] for item in _frames(bytes(writer.data))] == [
        "hello",
        "state_snapshot",
        "apply_fill",
        "replace_config",
        "state_snapshot",
    ]
    fence.assert_open()
    await client.aclose()


@pytest.mark.asyncio
async def test_replace_config_resnapshot_keeps_health_watchdog_active() -> None:
    client, reader, _writer, fence = await _connected_client(health_timeout=0.03)
    replacement = replace(_snapshot(), config_version=5, state_version=10)
    request = ResnapshotRequest(
        request_id="rs:replace-health:1",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )
    replace_task = asyncio.create_task(client.replace_config(replacement))
    await asyncio.sleep(0)
    reader.feed_data(
        encode_frame(
            resnapshot_required(
                _header(
                    "123e4567-e89b-12d3-a456-426614174032",
                    sent_at=1_786_330_923_152,
                ),
                request,
            )
        )
    )
    assert await replace_task == request

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_HEALTH_TIMEOUT"
    ):
        await asyncio.wait_for(anext(client.events()), timeout=0.2)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_HEALTH_TIMEOUT"):
        fence.assert_open()
