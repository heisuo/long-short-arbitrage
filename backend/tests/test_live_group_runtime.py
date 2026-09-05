from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from types import SimpleNamespace

from cryptography.fernet import Fernet
import pytest
from sqlalchemy import select

from app.core.config import Settings
from app.models import (
    ApiConnection,
    ContractCache,
    ExecutionIntent,
    GroupTargetSelection,
    NotificationOutbox,
    NotificationSetting,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
)
from app.services.execution_authority import build_execution_authority
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.gate_client import GateApiError
from app.services.gate_stream_client import GateStreamFailure
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_execution_worker import MarketEnginePrivateLaneStage
from app.services.live_group_runtime import LiveGroupExecutionWorker
from app.services.market_engine_client import MarketEngineClientFailure
from app.services.market_engine_shadow import (
    DatabaseShadowSink,
    MarketEngineShadowRuntime,
    QueuedShadowSink,
)
from app.services.live_market_hub import LiveMarketHub
from tests.cross_symbol_fixtures import cross_symbol_context
import app.services.live_group_runtime as live_group_runtime_module


def _settings(database_url: str, group_id: int, runtime_mode: str) -> Settings:
    return Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url=database_url,
        notification_dispatch_enabled=False,
        execution_worker_enabled=True,
        execution_mode="live",
        execution_runtime_mode=runtime_mode,
        live_trading_ack="GATE_LIVE_REAL_FUNDS",
        live_allowed_contracts="BTC_USDT,ETH_USDT",
        live_max_leverage=Decimal("100"),
        live_max_base_margin_usdt=Decimal("100"),
        live_max_order_contracts=100_000,
        live_max_strategy_margin_usdt=Decimal("1000000"),
        live_group_id=group_id,
    )


def _prepare_live_group(tmp_path, runtime_mode: str):
    database, ids = cross_symbol_context(
        tmp_path,
        environment="live",
        allowed_contracts_json='["BTC_USDT","ETH_USDT","SOL_USDT"]',
    )
    with database.session() as session:
        connection = session.get(ApiConnection, ids["connection"])
        for contract, multiplier in (("ETH_USDT", "0.01"), ("BTC_USDT", "0.001")):
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=datetime.now(timezone.utc),
                )
            )
        group = session.get(StrategyGroup, ids["group"])
        stopped_strategy = StrategyConfig(
            name="SOL_USDT",
            connection=connection,
            symbol="SOL_USDT",
            settle="usdt",
            direction="both",
            cycle_mode="cycle",
            leverage=Decimal("10"),
            base_margin_usdt=Decimal("1"),
            status="validated",
        )
        session.add(
            StrategyGroupSymbol(
                group=group,
                strategy=stopped_strategy,
                contract="SOL_USDT",
                leverage=Decimal("10"),
                base_margin_usdt=Decimal("1"),
                lifecycle_state="stopped",
            )
        )
        session.commit()
    settings = _settings(str(database.engine.url), ids["group"], runtime_mode)
    return database, ids, settings


@pytest.mark.asyncio
async def test_market_engine_private_barrier_audits_all_lanes_then_recovers_and_absorbs_once(
    tmp_path,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    events = []

    class LaneWorker:
        def __init__(self, contract):
            self.contract = contract
            self._market_engine_cross_fill_receipts = [object()]

        async def audit_group_private_stage(self, stage):
            events.append(("audit", stage.contract))

        def invalidate_group_market_state(self):
            events.append(("invalidate", self.contract))

    btc = LaneWorker("BTC_USDT")
    eth = LaneWorker("ETH_USDT")
    stages = (
        MarketEnginePrivateLaneStage(btc, ids["BTC_USDT:run"], "BTC_USDT"),
        MarketEnginePrivateLaneStage(eth, ids["ETH_USDT:run"], "ETH_USDT"),
    )
    outcomes = (
        SimpleNamespace(outcome_identity="order:11:cumulative:3"),
        SimpleNamespace(outcome_identity="order:22:cumulative:0"),
    )
    batch = SimpleNamespace(
        id=71,
        request_id="recovery:batch-71",
        expected_config_version=4,
        expected_state_version=9,
    )

    class Repository:
        def pending_market_engine_recovery_outcomes(self, group, generation):
            events.append(("collect", group, generation))
            return outcomes

        def claim_singleton_market_engine_incremental_fill(self, *args, **kwargs):
            events.append(("incremental", args, kwargs))
            return None

        def prepare_market_engine_recovery_batch(self, *args, **kwargs):
            events.append(("prepare", args, kwargs))
            return batch

        def pending_market_engine_recovery_batches(self, group, generation):
            events.append(("pending", group, generation))
            return (batch,)

        def mark_market_engine_recovery_absorbed(self, batch_id, **kwargs):
            events.append(("absorbed", batch_id, kwargs))

    class Client:
        snapshot_floor = (4, 9)

        async def request_private_event_recovery(self, **kwargs):
            events.append(("request", kwargs))
            return SimpleNamespace(
                request_id=kwargs["request_id"],
                reason="private_event_recovery",
                engine_generation="gen-private",
                strategy_group_id=ids["group"],
                expected_config_version=kwargs["expected_config_version"],
                expected_state_version=kwargs["expected_state_version"],
            )

        async def install_snapshot(self, snapshot):
            events.append(("install", snapshot.state_version))

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )
    worker._repository = Repository()
    snapshot = SimpleNamespace(
        strategy_group_id=ids["group"],
        engine_generation="gen-private",
        config_version=4,
        state_version=11,
        positions=(
            SimpleNamespace(id=ids["BTC_USDT:run"], position_version=2),
            SimpleNamespace(id=ids["ETH_USDT:run"], position_version=3),
        ),
    )

    async def resnapshot(request):
        events.append(("snapshot", request.request_id))
        return snapshot

    worker._authoritative_resnapshot = resnapshot
    event = GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=datetime(2026, 8, 29, 1, 2, 3, tzinfo=timezone.utc),
        identifier="99101",
    )

    await worker._audit_market_engine_private_stages(stages)
    await worker._finalize_market_engine_private_stages(
        event,
        stages,
        client=Client(),
        generation="gen-private",
    )

    assert [item for item in events if item[0] == "audit"] == [
        ("audit", "BTC_USDT"),
        ("audit", "ETH_USDT"),
    ]
    ordered_kinds = [item[0] for item in events]
    assert ordered_kinds.index("audit") < ordered_kinds.index("collect")
    assert ordered_kinds.index("collect") < ordered_kinds.index("request")
    assert ordered_kinds.index("request") < ordered_kinds.index("snapshot")
    assert ordered_kinds.index("snapshot") < ordered_kinds.index("install")
    assert ordered_kinds.index("install") < ordered_kinds.index("absorbed")
    assert ordered_kinds[-2:] == ["invalidate", "invalidate"]
    assert btc._market_engine_cross_fill_receipts == []
    assert eth._market_engine_cross_fill_receipts == []


@pytest.mark.asyncio
async def test_market_engine_private_recovery_failure_keeps_durable_and_memory_receipts() -> None:
    events = []

    class LaneWorker:
        _market_engine_cross_fill_receipts = ["receipt"]

        def invalidate_group_market_state(self):
            events.append("invalidated")

    stage = MarketEnginePrivateLaneStage(LaneWorker(), 11, "BTC_USDT")
    outcome = SimpleNamespace(outcome_identity="order:11:cumulative:3")
    batch = SimpleNamespace(
        id=71,
        request_id="recovery:batch-71",
        expected_config_version=4,
        expected_state_version=9,
    )

    class Repository:
        def pending_market_engine_recovery_outcomes(self, *_args):
            return (outcome,)

        def claim_singleton_market_engine_incremental_fill(self, *args, **kwargs):
            return None

        def prepare_market_engine_recovery_batch(self, *_args, **_kwargs):
            return batch

        def pending_market_engine_recovery_batches(self, *_args):
            return (batch,)

        def mark_market_engine_recovery_absorbed(self, *_args, **_kwargs):
            events.append("absorbed")

    class Client:
        snapshot_floor = (4, 9)

        async def request_private_event_recovery(self, **kwargs):
            return SimpleNamespace(request_id=kwargs["request_id"])

        async def install_snapshot(self, _snapshot):
            raise MarketEngineClientFailure("MARKET_ENGINE_HANDSHAKE_TIMEOUT")

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    worker._repository = Repository()
    worker._authoritative_resnapshot = lambda _request: asyncio.sleep(
        0,
        result=SimpleNamespace(
            strategy_group_id=7,
            engine_generation="gen-private",
            config_version=4,
            state_version=9,
            positions=(SimpleNamespace(id=11, position_version=2),),
        ),
    )
    event = GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        identifier="99101",
    )

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_HANDSHAKE_TIMEOUT"
    ):
        await worker._finalize_market_engine_private_stages(
            event,
            (stage,),
            client=Client(),
            generation="gen-private",
        )

    assert events == []
    assert stage.worker._market_engine_cross_fill_receipts == ["receipt"]


@pytest.mark.asyncio
async def test_singleton_direct_terminal_outcome_uses_exact_ack_fastpath() -> None:
    events = []
    receipt = {
        "candidate_id": "cand-fast",
        "intent_id": "intent:41",
        "outcome_identity": "order:51:cumulative:3",
        "position_version": 2,
        "state_version": 2,
        "terminal": True,
        "aggregate_transition": None,
    }
    outcome = SimpleNamespace(
        id=81,
        outcome_identity=receipt["outcome_identity"],
        receipt_payload_json=json.dumps(receipt),
    )

    class LaneWorker:
        _market_engine_cross_fill_receipts = []

        def invalidate_group_market_state(self):
            events.append("invalidate")

    class Repository:
        def pending_market_engine_recovery_outcomes(self, group, generation):
            events.append(("pending", group, generation))
            return (outcome,)

        def claim_singleton_market_engine_incremental_fill(
            self, group, generation, *, request_message_id
        ):
            events.append(("claim", group, generation, request_message_id))
            return outcome

        def mark_market_engine_incremental_fill_applied(self, identity, **kwargs):
            events.append(("applied", identity, kwargs))

        def prepare_market_engine_recovery_batch(self, *_args, **_kwargs):
            raise AssertionError("singleton fastpath must not prepare a batch")

        def pending_market_engine_recovery_batches(self, *_args, **_kwargs):
            raise AssertionError("singleton fastpath must not scan batches")

    class Client:
        async def apply_fill_accepted(self, payload, *, request_message_id):
            events.append(("send", payload, request_message_id))
            return SimpleNamespace(
                request_message_id=request_message_id,
                candidate_id="cand-fast",
                intent_id="intent:41",
                outcome_identity="order:51:cumulative:3",
                post_position_version=2,
                post_state_version=2,
            )

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    worker._repository = Repository()
    stage = MarketEnginePrivateLaneStage(LaneWorker(), 11, "BTC_USDT")
    event = GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        identifier="99102",
    )

    await worker._finalize_market_engine_private_stages(
        event,
        (stage,),
        client=Client(),
        generation="gen-private",
    )

    kinds = [item[0] if isinstance(item, tuple) else item for item in events]
    assert kinds == ["pending", "claim", "send", "applied", "invalidate"]
    request_id = events[1][3]
    assert events[2][2] == request_id
    assert events[3][2]["request_message_id"] == request_id


@pytest.mark.asyncio
async def test_singleton_ack_failure_keeps_claimed_outcome_for_new_generation() -> None:
    events = []
    outcome = SimpleNamespace(
        id=82,
        outcome_identity="order:52:cumulative:1",
        receipt_payload_json=json.dumps(
            {
                "candidate_id": "cand-timeout",
                "intent_id": "intent:42",
                "outcome_identity": "order:52:cumulative:1",
                "position_version": 2,
                "state_version": 2,
                "terminal": True,
                "aggregate_transition": None,
            }
        ),
    )

    class LaneWorker:
        _market_engine_cross_fill_receipts = []

        def invalidate_group_market_state(self):
            events.append("invalidate")

    class Repository:
        def pending_market_engine_recovery_outcomes(self, *_args):
            return (outcome,)

        def claim_singleton_market_engine_incremental_fill(self, *args, **kwargs):
            events.append(("claimed", args, kwargs))
            return outcome

        def mark_market_engine_incremental_fill_applied(self, *_args, **_kwargs):
            events.append("applied")

    class Client:
        async def apply_fill_accepted(self, *_args, **_kwargs):
            raise MarketEngineClientFailure("MARKET_ENGINE_FILL_ACK_TIMEOUT")

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    worker._repository = Repository()
    stage = MarketEnginePrivateLaneStage(LaneWorker(), 11, "BTC_USDT")
    event = GateStreamEvent(
        kind="private",
        channel="futures.orders",
        event="update",
        occurred_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        identifier="99103",
    )

    with pytest.raises(
        MarketEngineClientFailure, match="MARKET_ENGINE_FILL_ACK_TIMEOUT"
    ):
        await worker._finalize_market_engine_private_stages(
            event,
            (stage,),
            client=Client(),
            generation="gen-private",
        )
    assert len(events) == 1
    assert events[0][0] == "claimed"


@pytest.mark.asyncio
async def test_new_generation_ready_snapshot_absorbs_prior_pending_recovery(
    tmp_path,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    events = []
    pending = SimpleNamespace(
        id=91,
        engine_generation="gen-old",
        expected_config_version=1,
        expected_state_version=1,
    )
    snapshot = SimpleNamespace(
        strategy_group_id=ids["group"],
        engine_generation="gen-new",
        config_version=4,
        state_version=8,
        positions=(
            SimpleNamespace(id=ids["BTC_USDT:run"], position_version=2),
            SimpleNamespace(id=ids["ETH_USDT:run"], position_version=2),
        ),
    )

    class Client:
        async def connect(self):
            events.append("connect")

        async def install_snapshot(self, value):
            assert value is snapshot
            events.append("ready")

        async def aclose(self):
            events.append("close")

    class Repository:
        def expire_prepared_market_engine_candidates(self, group, generation):
            events.append(("expire", group, generation))
            return (3678,)

        def pending_market_engine_recovery_outcomes(self, group, generation):
            events.append(("outcomes", group, generation))
            return ()

        def pending_market_engine_recovery_batches(self, group, generation):
            events.append(("pending", group, generation))
            return (pending,)

        def mark_market_engine_recovery_absorbed(self, batch_id, **kwargs):
            events.append(("absorbed", batch_id, kwargs))

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        market_engine_client_factory=lambda **_kwargs: Client(),
        market_engine_snapshot_builder=SimpleNamespace(
            build=lambda group, generation: snapshot
        ),
    )
    worker._repository = Repository()

    connected = await worker._connect_market_engine(
        execution_fence=ExecutionFence(), generation="gen-new"
    )

    assert isinstance(connected, Client)
    assert events[0:5] == [
        "connect",
        ("expire", ids["group"], "gen-new"),
        "ready",
        ("outcomes", ids["group"], None),
        ("pending", ids["group"], None),
    ]
    assert events[5] == (
        "absorbed",
        91,
        {
            "engine_generation": "gen-old",
            "snapshot_engine_generation": "gen-new",
            "snapshot_config_version": 4,
            "snapshot_state_version": 8,
            "snapshot_position_versions": (
                (ids["ETH_USDT:run"], 2),
                (ids["BTC_USDT:run"], 2),
            ),
        },
    )


def test_shadow_mode_creates_durable_comparator_without_rust_dispatcher(
    tmp_path,
) -> None:
    database, _ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    settings = settings.model_copy(update={"market_engine_mode": "shadow"})

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )

    assert isinstance(worker._market_engine_shadow_runtime, MarketEngineShadowRuntime)
    queued = worker._market_engine_shadow_runtime.comparator._sink
    assert isinstance(queued, QueuedShadowSink)
    assert isinstance(queued._delegate, DatabaseShadowSink)
    assert worker._market_engine_shadow_lifecycle.pair_timeout_seconds == (
        settings.execution_worker_ack_timeout_seconds
        + settings.market_engine_health_timeout_seconds
    )
    assert worker._market_engine_candidate_handler is None
    worker._market_engine_shadow_runtime.finalize()
    assert queued.worker_alive is False


@pytest.mark.asyncio
async def test_connect_installs_identical_snapshot_into_rust_and_shadow_runtime(
    tmp_path,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    settings = settings.model_copy(update={"market_engine_mode": "shadow"})
    installed: list[tuple[str, object]] = []
    startup: list[str] = []
    snapshot = SimpleNamespace(
        strategy_group_id=ids["group"],
        engine_generation="gen-exact",
        config_version=3,
        state_version=5,
        positions=(),
    )

    class Client:
        async def connect(self):
            return None

        async def install_snapshot(self, value):
            installed.append(("rust", value))

        async def aclose(self):
            return None

    class ShadowRuntime:
        def install_snapshot(self, value):
            installed.append(("shadow", value))

        def disqualify(self, reason):
            raise AssertionError(reason)

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        market_engine_client_factory=lambda **_kwargs: Client(),
        market_engine_snapshot_builder=SimpleNamespace(
            build=lambda _group, _generation: (startup.append("build"), snapshot)[1]
        ),
    )
    worker._aggregation = SimpleNamespace(
        repair_legacy_target_selection=lambda _group: startup.append("repair")
    )
    worker._market_engine_shadow_runtime = ShadowRuntime()
    worker._repository = SimpleNamespace(
        expire_prepared_market_engine_candidates=lambda *_args: (),
        pending_market_engine_recovery_outcomes=lambda *_args: (),
        pending_market_engine_recovery_batches=lambda *_args: (),
    )

    await worker._connect_market_engine(
        execution_fence=ExecutionFence(), generation="gen-exact"
    )

    assert installed == [("rust", snapshot), ("shadow", snapshot)]
    assert installed[0][1] is installed[1][1]
    assert startup == ["repair", "build"]


@pytest.mark.asyncio
async def test_group_account_uses_futures_identity_without_account_permission(
    tmp_path, monkeypatch
):
    database, ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    user_id = "58862725"

    class FuturesOnlyClient:
        def __init__(self, *_args, **_kwargs):
            pass

        async def get_account(self, settle):
            assert settle == "usdt"
            return {
                "user": int(user_id),
                "margin_mode": 0,
                "enable_credit": False,
                "position_mode": "dual",
            }

        async def aclose(self):
            return None

    monkeypatch.setattr(
        live_group_runtime_module, "GateReadOnlyClient", FuturesOnlyClient
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "gate_account_identity_hash",
        lambda _box, value: "a" * 64 if value == user_id else "b" * 64,
    )
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )
    worker._box = type(
        "Box",
        (),
        {"decrypt": lambda _self, value: (
            "fixture-key" if value == "encrypted-key" else "fixture-secret"
        )},
    )()
    _group, connection, _symbols = worker._records()

    account = await worker._account(connection, ("BTC_USDT", "ETH_USDT"))

    assert account == (user_id, "fixture-key", "fixture-secret")


@pytest.mark.asyncio
async def test_group_account_rejects_futures_user_identity_change(
    tmp_path, monkeypatch
):
    database, ids, settings = _prepare_live_group(tmp_path, "group_shadow")

    class DifferentAccountClient:
        def __init__(self, *_args, **_kwargs):
            pass

        async def get_account(self, _settle):
            return {
                "user": 58862726,
                "margin_mode": 0,
                "enable_credit": False,
                "position_mode": "dual",
            }

        async def aclose(self):
            return None

    monkeypatch.setattr(
        live_group_runtime_module, "GateReadOnlyClient", DifferentAccountClient
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "gate_account_identity_hash",
        lambda _box, value: "a" * 64 if value == "58862725" else "b" * 64,
    )
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )
    worker._box = type(
        "Box",
        (),
        {"decrypt": lambda _self, value: (
            "fixture-key" if value == "encrypted-key" else "fixture-secret"
        )},
    )()
    _group, connection, _symbols = worker._records()

    with pytest.raises(Exception, match="group_account_identity_conflicts"):
        await worker._account(connection, ("ETH_USDT",))


def _event(kind: str, contract: str, now: datetime) -> GateStreamEvent:
    return GateStreamEvent(
        kind=kind,
        channel="futures.trades" if kind == "trade" else "futures.book_ticker",
        event="update",
        occurred_at=now,
        contract=contract,
        price=Decimal("90") if kind == "trade" else None,
        identifier=f"{kind}-{contract}",
        payload=(
            {}
            if kind == "trade"
            else {
                "bid": Decimal("89"),
                "bid_size": Decimal("1"),
                "ask": Decimal("90"),
                "ask_size": Decimal("1"),
            }
        ),
    )


class _Stream:
    public_channel_modes: list[bool] = []
    public_event_count = 0

    def __init__(self, global_stop: asyncio.Event):
        self._global_stop = global_stop

    async def observe(
        self,
        *,
        contracts,
        on_ready,
        on_message,
        on_event,
        stop,
        include_public_channels=True,
        **_kwargs,
    ):
        type(self).public_channel_modes.append(include_public_channels)
        on_ready()
        now = datetime.now(timezone.utc)
        if include_public_channels:
            for contract in contracts:
                for kind in ("trade", "book_ticker"):
                    type(self).public_event_count += 1
                    await on_event(_event(kind, contract, now))
                    on_message(now)
                    await asyncio.sleep(0)
        self._global_stop.set()
        stop.set()


@pytest.mark.asyncio
async def test_group_stream_persists_local_receipt_time_when_gate_clock_is_ahead() -> None:
    gate_time = datetime.now(timezone.utc) + timedelta(minutes=1)
    local_stop = asyncio.Event()

    class Runtime:
        seen: list[datetime] = []

        def transition(self, *_args, **_kwargs):
            return None

        def heartbeat(self, _holder, *, last_ws_message_at):
            self.seen.append(last_ws_message_at)

    class FutureClockStream:
        async def observe(self, *, on_ready, on_message, stop, **_kwargs):
            on_ready()
            on_message(gate_time)
            stop.set()

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._stream_factory = FutureClockStream
    worker._runtime = Runtime()
    worker._holder = "future-clock-test"

    await worker._observe(
        contracts=("BTC_USDT",),
        account=("1", "key", "secret"),
        hub=object(),
        on_event=lambda _event: None,
        local_stop=local_stop,
    )

    assert len(worker._runtime.seen) == 1
    persisted = worker._runtime.seen[0]
    assert persisted < gate_time
    assert datetime.now(timezone.utc) - persisted < timedelta(seconds=2)


@pytest.mark.asyncio
async def test_private_stream_exit_clears_readiness_and_poison_fence() -> None:
    private_ready = asyncio.Event()
    fence = ExecutionFence()

    class Runtime:
        def transition(self, *_args, **_kwargs):
            return None

        def heartbeat(self, *_args, **_kwargs):
            return None

    class AckThenStopStream:
        async def observe(self, *, on_ready, **_kwargs):
            on_ready()
            assert private_ready.is_set()

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._stream_factory = AckThenStopStream
    worker._runtime = Runtime()
    worker._holder = "private-ready-test"

    await worker._observe(
        contracts=("BTC_USDT",),
        account=("1", "key", "secret"),
        hub=object(),
        on_event=lambda _event: None,
        local_stop=asyncio.Event(),
        ready=private_ready,
        execution_fence=fence,
    )

    assert private_ready.is_set() is False
    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_STOPPED"):
        fence.assert_open()


class _Dispatcher:
    async def submit(self, *_args, **_kwargs):
        raise AssertionError("tracking must not submit during wiring test")


class _Lane:
    steps: list[tuple[str, bool, bool]] = []
    holders: list[str] = []
    managed_scopes: list[tuple[str, frozenset[str]]] = []

    def __init__(self, **kwargs):
        self._database = kwargs["database"]
        self._strategy_id = kwargs["strategy_id"]
        self.holders.append(kwargs["holder_id"])

    async def prepare_group_lane(self, *, managed_position_contracts=frozenset()):
        with self._database.session() as session:
            run = session.scalar(
                select(StrategyRun).where(StrategyRun.strategy_id == self._strategy_id)
            )
            session.expunge(run)
            self.managed_scopes.append((run.contract, managed_position_contracts))
            return run

    async def step_group_quote(
        self,
        run,
        quote,
        *,
        blocked_source_batch_ids,
        blocked_cycle_sides,
        allow_new_positions,
        allow_replenishment,
        freshness_guard,
        decision_observer=None,
        decision_completed_observer=None,
    ):
        freshness_guard()
        assert blocked_cycle_sides == frozenset()
        self.steps.append((run.contract, allow_new_positions, allow_replenishment))

    async def apply_group_private_event(self, _run, _event):
        return None

    def group_quote_requires_review(self, _quote):
        return False

    async def close_group_lane(self, _run):
        return None

    def group_cross_symbol_dispatcher(self):
        return _Dispatcher()

    async def aclose(self):
        return None

    def renew_group_lane(self, _run):
        return None


@pytest.mark.asyncio
async def test_group_runtime_fans_one_ws_into_active_symbols_and_ignores_stopped_future_symbol(
    tmp_path,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    stop = asyncio.Event()
    _Lane.steps = []
    _Lane.holders = []
    _Lane.managed_scopes = []
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-runtime-test",
        stream_factory=lambda: _Stream(stop),
        lane_factory=lambda **kwargs: _Lane(**kwargs),
    )

    async def account(_connection, contracts):
        assert contracts == ("BTC_USDT", "ETH_USDT")
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert sorted(item[0] for item in _Lane.steps) == ["BTC_USDT", "ETH_USDT"]
    assert sorted(_Lane.holders) == sorted(
        [
            f"live-strategy-{ids['BTC_USDT:strategy']}",
            f"live-strategy-{ids['ETH_USDT:strategy']}",
        ]
    )
    assert all(item[1:] == (True, True) for item in _Lane.steps)
    first_contract, first_scope = _Lane.managed_scopes[0]
    second_contract, second_scope = _Lane.managed_scopes[1]
    assert {first_contract, second_contract} == {"BTC_USDT", "ETH_USDT"}
    assert first_scope == frozenset()
    assert second_scope == frozenset({first_contract})
    with database.session() as session:
        assert session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "create_price_triggered"
            )
        ) is None


class _EngineSnapshotBuilder:
    generations: list[str] = []

    def __init__(self, _database):
        pass

    def build(self, group_id: int, generation: str):
        type(self).generations.append(generation)
        return SimpleNamespace(
            strategy_group_id=group_id,
            engine_generation=generation,
            config_version=1,
            state_version=1,
            positions=(),
        )


class _EngineClient:
    instances: list["_EngineClient"] = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.connected = False
        self.snapshot = None
        self.closed = False
        type(self).instances.append(self)

    async def connect(self):
        self.connected = True

    async def install_snapshot(self, snapshot):
        self.snapshot = snapshot

    async def events(self):
        yield SimpleNamespace(message_type="order_candidate")
        await asyncio.Event().wait()

    def consume_candidate_claim(self, _event):
        return True

    async def aclose(self):
        self.closed = True


class _CandidateThenWaitClient:
    def __init__(self, before_candidate=None):
        self.before_candidate = before_candidate

    async def events(self):
        if self.before_candidate is not None:
            self.before_candidate()
        yield SimpleNamespace(message_type="order_candidate")
        await asyncio.Event().wait()

    def consume_candidate_claim(self, _event):
        return True


def test_shadow_lifecycle_pairs_exact_identity_in_either_arrival_order() -> None:
    coordinator = live_group_runtime_module._ShadowLifecycleCoordinator()

    coordinator.authoritative_completed(("trigger:first",))
    assert coordinator.ready is False
    coordinator.rust_candidate("trigger:first")
    assert coordinator.ready is True
    coordinator.acknowledge()

    coordinator.rust_candidate("trigger:second")
    assert coordinator.ready is False
    coordinator.authoritative_completed(("trigger:second",))
    assert coordinator.ready is True
    coordinator.acknowledge()

    assert coordinator.ready is False


def test_shadow_lifecycle_mismatch_and_one_sided_timeout_still_request_resnapshot() -> None:
    now = [0.0]
    coordinator = live_group_runtime_module._ShadowLifecycleCoordinator(
        pair_timeout_seconds=0.1,
        clock=lambda: now[0],
    )

    coordinator.authoritative_completed(("trigger:python",))
    coordinator.rust_candidate("trigger:rust")
    assert coordinator.ready is False
    now[0] = 0.101
    coordinator.expire()
    assert coordinator.ready is True
    assert coordinator.failure_reason == "shadow_lifecycle_identity_mismatch"
    assert coordinator.failure_identities == (
        ("trigger:python",),
        ("trigger:rust",),
    )
    coordinator.acknowledge()

    coordinator.rust_candidate("trigger:orphan")
    now[0] = 0.202
    coordinator.expire()
    assert coordinator.ready is True
    assert coordinator.failure_reason == "shadow_lifecycle_pair_timeout"


def test_shadow_lifecycle_does_not_misclassify_crossed_concurrent_arrivals() -> None:
    coordinator = live_group_runtime_module._ShadowLifecycleCoordinator()

    coordinator.authoritative_completed(("trigger:a",))
    coordinator.rust_candidate("trigger:b")
    assert coordinator.ready is False
    coordinator.authoritative_completed(("trigger:b",))
    assert coordinator.ready is False
    coordinator.rust_candidate("trigger:a")

    assert coordinator.ready is True
    assert coordinator.failure_reason is None
    coordinator.acknowledge()
    assert coordinator.ready is False


def test_shadow_lifecycle_does_not_expire_before_execution_ack_budget() -> None:
    now = [0.0]
    coordinator = live_group_runtime_module._ShadowLifecycleCoordinator(
        pair_timeout_seconds=8.0,
        clock=lambda: now[0],
    )
    coordinator.rust_candidate("trigger:waiting-for-gate")

    now[0] = 0.3
    coordinator.expire()
    assert coordinator.ready is False
    now[0] = 7.999
    coordinator.expire()
    assert coordinator.ready is False
    now[0] = 8.001
    coordinator.expire()
    assert coordinator.ready is True
    assert coordinator.failure_reason == "shadow_lifecycle_pair_timeout"


@pytest.mark.asyncio
async def test_shadow_candidate_only_observes_and_external_failure_disqualifies() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    stop = asyncio.Event()
    frame = SimpleNamespace(message_type="order_candidate")
    observed: list[object] = []
    disqualified: list[str] = []
    dispatched: list[object] = []

    class Runtime:
        def observe_rust_frame(self, event):
            observed.append(event)

        def disqualify(self, reason):
            disqualified.append(reason)

    class Client:
        async def events(self):
            yield frame
            await asyncio.Event().wait()

        def consume_candidate_claim(self, event):
            assert event is frame
            return True

    def broken_external(event):
        assert event is frame
        stop.set()
        raise RuntimeError("observer failed")

    worker._market_engine_shadow_runtime = Runtime()
    worker._market_engine_shadow_observer = broken_external
    worker._market_engine_candidate_handler = dispatched.append

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=Client(),
            mode="shadow",
            local_stop=stop,
            execution_fence=ExecutionFence(),
        ),
        timeout=0.1,
    )

    assert observed == [frame]
    assert disqualified == ["external_rust_observer"]
    assert dispatched == []


@pytest.mark.asyncio
async def test_shadow_runtime_finalizes_unmatched_observations_on_normal_exit() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    finalized: list[bool] = []

    class Runtime:
        def finalize(self):
            finalized.append(True)
            return False

    class GroupWorker:
        async def run(self, _stop):
            return None

        async def synchronize_market_engine(self, callback):
            return await callback()

    async def consume(**_kwargs):
        await asyncio.Event().wait()

    owner._market_engine_shadow_runtime = Runtime()
    owner._consume_market_engine = consume

    await owner._run_group_with_market_engine(
        worker=GroupWorker(),
        client=SimpleNamespace(),
        mode="shadow",
        local_stop=asyncio.Event(),
        execution_fence=ExecutionFence(),
        private_execution_ready=asyncio.Event(),
        stop_events=(),
    )

    assert finalized == [True]


@pytest.mark.asyncio
async def test_planned_group_restart_does_not_escape_market_engine_attempt() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    local_stop = asyncio.Event()
    fence = ExecutionFence()

    class GroupWorker:
        async def run(self, _stop):
            fence.poison("GROUP_CONFIG_RESTART_REQUIRED")
            local_stop.set()
            raise ExecutionFenceClosed("GROUP_CONFIG_RESTART_REQUIRED")

        async def synchronize_market_engine(self, callback):
            return await callback()

    async def consume(**_kwargs):
        await asyncio.Event().wait()

    owner._consume_market_engine = consume

    await owner._run_group_with_market_engine(
        worker=GroupWorker(),
        client=SimpleNamespace(),
        mode="rust",
        local_stop=local_stop,
        execution_fence=fence,
        private_execution_ready=asyncio.Event(),
        stop_events=(),
    )


@pytest.mark.asyncio
async def test_market_engine_consumer_cancellation_reaps_pending_event_task() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    started = asyncio.Event()
    finalized = asyncio.Event()

    class Client:
        async def events(self):
            try:
                started.set()
                await asyncio.Event().wait()
                yield SimpleNamespace(message_type="health")
            finally:
                finalized.set()

    task = asyncio.create_task(
        owner._consume_market_engine(
            client=Client(),
            mode="rust",
            local_stop=asyncio.Event(),
            execution_fence=ExecutionFence(),
        )
    )
    await asyncio.wait_for(started.wait(), timeout=0.1)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    await asyncio.wait_for(finalized.wait(), timeout=0.1)


@pytest.mark.asyncio
async def test_shadow_authoritative_resnapshot_releases_candidate_for_a_second_match() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    local_stop = asyncio.Event()
    first_install = asyncio.Event()
    second_install = asyncio.Event()
    second_candidate = asyncio.Event()
    observed = []
    installed = []
    barrier_calls = []
    dispatched = []

    class Runtime:
        def observe_rust_frame(self, frame):
            observed.append(("rust", frame.order_candidate.trigger_identity))

        def observe_python_batch(self, batch):
            observed.append(("python", batch))

        def python_trigger_identities(self, batch):
            return (batch,)

        def install_snapshot(self, snapshot):
            installed.append(("shadow", snapshot.state_version))

        def disqualify(self, reason):
            raise AssertionError(reason)

        def finalize(self):
            return True

    class Builder:
        version = 10

        def build(self, group_id, generation):
            type(self).version += 1
            return SimpleNamespace(
                strategy_group_id=group_id,
                engine_generation=generation,
                state_version=type(self).version,
            )

    class Client:
        engine_generation = "gen-shadow"

        async def events(self):
            yield SimpleNamespace(
                message_type="order_candidate",
                order_candidate=SimpleNamespace(trigger_identity="trigger:first"),
            )
            await first_install.wait()
            yield SimpleNamespace(
                message_type="order_candidate",
                order_candidate=SimpleNamespace(trigger_identity="trigger:second"),
            )
            second_candidate.set()
            await second_install.wait()
            local_stop.set()

        def consume_candidate_claim(self, _frame):
            return True

        async def install_snapshot(self, snapshot):
            installed.append(("rust", snapshot.state_version))
            if len([item for item in installed if item[0] == "rust"]) == 1:
                first_install.set()
            else:
                second_install.set()

    class GroupWorker:
        async def run(self, _stop):
            owner._observe_python_shadow_decision("trigger:first")
            owner._complete_python_shadow_decision("trigger:first")
            await first_install.wait()
            await second_candidate.wait()
            owner._observe_python_shadow_decision("trigger:second")
            owner._complete_python_shadow_decision("trigger:second")
            await second_install.wait()

        async def synchronize_market_engine(self, callback):
            barrier_calls.append("barrier")
            return await callback()

    owner._group_id = 7
    owner._market_engine_shadow_runtime = Runtime()
    owner._market_engine_shadow_lifecycle = (
        live_group_runtime_module._ShadowLifecycleCoordinator()
    )
    owner._market_engine_shadow_observer = None
    owner._market_engine_candidate_handler = dispatched.append
    owner._market_engine_snapshot_builder = Builder()

    await asyncio.wait_for(
        owner._run_group_with_market_engine(
            worker=GroupWorker(),
            client=Client(),
            mode="shadow",
            local_stop=local_stop,
            execution_fence=ExecutionFence(),
            private_execution_ready=asyncio.Event(),
            stop_events=(),
        ),
        timeout=0.5,
    )

    assert barrier_calls == ["barrier", "barrier"]
    assert installed == [
        ("rust", 11),
        ("shadow", 11),
        ("rust", 12),
        ("shadow", 12),
    ]
    assert observed == [
        ("python", "trigger:first"),
        ("rust", "trigger:first"),
        ("rust", "trigger:second"),
        ("python", "trigger:second"),
    ]
    assert dispatched == []


@pytest.mark.asyncio
async def test_shadow_resnapshot_install_failure_retries_without_blocking_python() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    stop = asyncio.Event()
    reasons = []
    installs = []
    lifecycle = live_group_runtime_module._ShadowLifecycleCoordinator()
    lifecycle.authoritative_completed(("trigger:one",))
    lifecycle.rust_candidate("trigger:one")

    class Runtime:
        def disqualify(self, reason):
            reasons.append(reason)

        def install_snapshot(self, snapshot):
            installs.append(("shadow", snapshot.engine_generation))

    class Client:
        engine_generation = "gen-shadow"

        async def install_snapshot(self, snapshot):
            installs.append(("rust", snapshot.engine_generation))
            if len([item for item in installs if item[0] == "rust"]) == 1:
                raise RuntimeError("socket write failed")
            stop.set()

    class GroupWorker:
        async def synchronize_market_engine(self, callback):
            return await callback()

    owner._group_id = 7
    owner._market_engine_shadow_runtime = Runtime()
    owner._market_engine_shadow_lifecycle = lifecycle
    owner._market_engine_snapshot_builder = SimpleNamespace(
        build=lambda group_id, generation: SimpleNamespace(
            strategy_group_id=group_id,
            engine_generation=generation,
        )
    )

    await owner._run_shadow_lifecycle_resnapshots(
        worker=GroupWorker(),
        client=Client(),
        local_stop=stop,
        stop_events=(),
    )

    assert reasons == ["shadow_authoritative_resnapshot"]
    assert installs == [
        ("rust", "gen-shadow"),
        ("rust", "gen-shadow"),
        ("shadow", "gen-shadow"),
    ]
    assert lifecycle.ready is False


@pytest.mark.asyncio
async def test_shadow_lifecycle_task_failure_disqualifies_but_group_keeps_running() -> None:
    owner = object.__new__(LiveGroupExecutionWorker)
    local_stop = asyncio.Event()
    failed = asyncio.Event()
    group_progress = []
    reasons = []

    class Runtime:
        def disqualify(self, reason):
            reasons.append(reason)
            failed.set()

        def finalize(self):
            return False

    class GroupWorker:
        async def run(self, _stop):
            await failed.wait()
            group_progress.append("python-still-running")
            local_stop.set()

        async def synchronize_market_engine(self, callback):
            return await callback()

    class Client:
        async def events(self):
            if False:
                yield None
            await asyncio.Event().wait()

    async def broken_lifecycle(**_kwargs):
        raise RuntimeError("unexpected coordinator failure")

    owner._market_engine_shadow_runtime = Runtime()
    owner._market_engine_shadow_lifecycle = (
        live_group_runtime_module._ShadowLifecycleCoordinator()
    )
    owner._market_engine_shadow_observer = None
    owner._run_shadow_lifecycle_resnapshots = broken_lifecycle

    await owner._run_group_with_market_engine(
        worker=GroupWorker(),
        client=Client(),
        mode="shadow",
        local_stop=local_stop,
        execution_fence=ExecutionFence(),
        private_execution_ready=asyncio.Event(),
        stop_events=(),
    )

    assert group_progress == ["python-still-running"]
    assert reasons[0] == "shadow_lifecycle_task"


class _RoutedLaneWorker:
    def __init__(self, name: str):
        self.name = name
        self.repository = SimpleNamespace(name=f"repo-{name}")
        self.coordinator = SimpleNamespace(name=f"ordinary-{name}")
        self.price_coordinator = SimpleNamespace(name=f"price-{name}")

    def market_engine_dispatch_dependencies(self):
        return (
            self.repository,
            self.coordinator,
            self.price_coordinator,
            f"holder-{self.name}",
            self.recover_market_engine_base_refill_cancel,
        )

    async def recover_market_engine_base_refill_cancel(self, managed_order_id):
        self.recovered_cancel_order_id = managed_order_id

    def bind_market_engine_dispatcher(
        self, dispatcher, *, strategy_group_id, engine_generation
    ):
        self.bound = (dispatcher, strategy_group_id, engine_generation)


class _RoutedDispatcher:
    instances = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.frames = []
        type(self).instances.append(self)

    async def handle(self, frame):
        self.frames.append(frame)


class _RoutedClient:
    def __init__(self):
        self.rejected = []

    async def reject_candidate(self, candidate_id):
        self.rejected.append(candidate_id)


@pytest.mark.asyncio
async def test_production_candidate_router_uses_only_exact_current_running_contract(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        live_group_runtime_module, "MarketEngineDispatcher", _RoutedDispatcher
    )
    _RoutedDispatcher.instances = []
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    lanes = (
        SimpleNamespace(
            contract="BTC_USDT",
            lifecycle_state="running",
            worker=_RoutedLaneWorker("btc"),
        ),
        SimpleNamespace(
            contract="ETH_USDT",
            lifecycle_state="stopped",
            worker=_RoutedLaneWorker("eth"),
        ),
    )
    client = SimpleNamespace()
    fence = ExecutionFence()
    ready = asyncio.Event()
    ready.set()

    handler = worker._build_market_engine_candidate_handler(
        lanes=lanes,
        client=client,
        generation="gen-route",
        execution_fence=fence,
        private_execution_ready=ready,
    )
    frame = SimpleNamespace(
        header=SimpleNamespace(
            strategy_group_id=7,
            engine_generation="gen-route",
        ),
        order_candidate=SimpleNamespace(contract="BTC_USDT"),
    )
    await handler(frame)

    assert len(_RoutedDispatcher.instances) == 1
    routed = _RoutedDispatcher.instances[0]
    assert routed.kwargs["repository"].name == "repo-btc"
    assert routed.kwargs["ordinary_coordinator"].name == "ordinary-btc"
    assert routed.kwargs["price_order_coordinator"].name == "price-btc"
    assert routed.kwargs["holder_id"] == "holder-btc"
    assert routed.frames == [frame]

    for rejected in (
        SimpleNamespace(
            header=frame.header,
            order_candidate=SimpleNamespace(contract="ETH_USDT"),
        ),
        SimpleNamespace(
            header=frame.header,
            order_candidate=SimpleNamespace(contract="SOL_USDT"),
        ),
        SimpleNamespace(
            order_candidate=frame.order_candidate,
            header=SimpleNamespace(
                strategy_group_id=8,
                engine_generation="gen-route",
            ),
        ),
        SimpleNamespace(
            order_candidate=frame.order_candidate,
            header=SimpleNamespace(
                strategy_group_id=7,
                engine_generation="gen-stale",
            ),
        ),
    ):
        with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_CANDIDATE_ROUTE"):
            await handler(rejected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lifecycle_state",
    ("exit_only_requested", "exit_only", "close_requested"),
)
async def test_production_candidate_router_allows_only_reduce_only_work_on_active_nonrunning_lane(
    monkeypatch, lifecycle_state
) -> None:
    monkeypatch.setattr(
        live_group_runtime_module, "MarketEngineDispatcher", _RoutedDispatcher
    )
    _RoutedDispatcher.instances = []
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    lane = _RoutedLaneWorker("btc")
    client = _RoutedClient()
    handler = worker._build_market_engine_candidate_handler(
        lanes=(
            SimpleNamespace(
                contract="BTC_USDT",
                lifecycle_state=lifecycle_state,
                worker=lane,
            ),
        ),
        client=client,
        generation="gen-route",
        execution_fence=ExecutionFence(),
        private_execution_ready=asyncio.Event(),
    )
    header = SimpleNamespace(
        strategy_group_id=7,
        engine_generation="gen-route",
    )
    reduce_only = SimpleNamespace(
        candidate_id="candidate-close",
        contract="BTC_USDT",
        purpose="take_profit",
        reduce_only=True,
    )
    await handler(SimpleNamespace(header=header, order_candidate=reduce_only))

    dispatcher = _RoutedDispatcher.instances[0]
    assert [frame.order_candidate for frame in dispatcher.frames] == [reduce_only]
    assert client.rejected == []

    for purpose, flag in (("entry", False), ("base_refill", False), ("entry", True)):
        candidate = SimpleNamespace(
            candidate_id=f"candidate-{purpose}-{flag}",
            contract="BTC_USDT",
            purpose=purpose,
            reduce_only=flag,
        )
        await handler(SimpleNamespace(header=header, order_candidate=candidate))

    assert [frame.order_candidate for frame in dispatcher.frames] == [reduce_only]
    assert client.rejected == [
        "candidate-entry-False",
        "candidate-base_refill-False",
        "candidate-entry-True",
    ]


def test_production_candidate_router_rejects_duplicate_running_contract(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        live_group_runtime_module, "MarketEngineDispatcher", _RoutedDispatcher
    )
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    lanes = tuple(
        SimpleNamespace(
            contract="BTC_USDT",
            lifecycle_state="running",
            worker=_RoutedLaneWorker(str(index)),
        )
        for index in range(2)
    )

    with pytest.raises(MarketEngineClientFailure, match="MARKET_ENGINE_CANDIDATE_ROUTE"):
        worker._build_market_engine_candidate_handler(
            lanes=lanes,
            client=SimpleNamespace(),
            generation="gen-route",
            execution_fence=ExecutionFence(),
            private_execution_ready=asyncio.Event(),
        )


class _ResnapshotClient:
    def __init__(self, request, stop: asyncio.Event):
        self.request = request
        self.stop = stop
        self.installed = []

    async def events(self):
        yield SimpleNamespace(
            message_type="resnapshot_required",
            resnapshot_request=self.request,
        )
        await asyncio.Event().wait()

    async def install_snapshot(self, snapshot):
        self.installed.append(snapshot)
        self.stop.set()


@pytest.mark.asyncio
async def test_runtime_answers_resnapshot_with_full_authoritative_snapshot() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = None
    worker._market_engine_resnapshot_provider = None
    worker._market_engine_snapshot_builder = _EngineSnapshotBuilder(None)
    worker._group_id = 7
    request = SimpleNamespace(
        reason="version_gap",
        engine_generation="engine-resnapshot",
        transition=None,
    )
    stop = asyncio.Event()
    client = _ResnapshotClient(request, stop)
    fence = ExecutionFence()

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=client,
            mode="shadow",
            local_stop=stop,
            execution_fence=fence,
        ),
        timeout=0.1,
    )

    assert len(client.installed) == 1
    assert client.installed[0].engine_generation == "engine-resnapshot"


@pytest.mark.asyncio
async def test_transition_resnapshot_without_persistence_provider_fails_closed() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = None
    worker._market_engine_resnapshot_provider = None
    worker._market_engine_snapshot_builder = _EngineSnapshotBuilder(None)
    worker._group_id = 7
    request = SimpleNamespace(
        reason="cross_symbol_transition",
        engine_generation="engine-transition",
        transition=object(),
    )
    stop = asyncio.Event()
    fence = ExecutionFence()

    with pytest.raises(
        GateStreamFailure,
        match="MARKET_ENGINE_RESNAPSHOT_COORDINATION_UNAVAILABLE",
    ):
        await asyncio.wait_for(
            worker._consume_market_engine(
                client=_ResnapshotClient(request, stop),
                mode="rust",
                local_stop=stop,
                execution_fence=fence,
            ),
            timeout=0.1,
        )

    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()


@pytest.mark.asyncio
async def test_transition_resnapshot_uses_persistence_provider_before_snapshot() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = None
    worker._market_engine_snapshot_builder = _EngineSnapshotBuilder(None)
    worker._group_id = 7
    coordinated: list[object] = []

    async def provider(request):
        coordinated.append(request)
        return None

    worker._market_engine_resnapshot_provider = provider
    request = SimpleNamespace(
        reason="cross_symbol_transition",
        engine_generation="engine-transition",
        transition=object(),
    )
    stop = asyncio.Event()
    client = _ResnapshotClient(request, stop)

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=client,
            mode="rust",
            local_stop=stop,
            execution_fence=ExecutionFence(),
        ),
        timeout=0.1,
    )

    assert coordinated == [request]
    assert client.installed[0].engine_generation == "engine-transition"


@pytest.mark.asyncio
async def test_rust_candidate_without_dispatcher_fails_closed() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = None
    fence = ExecutionFence()
    stop = asyncio.Event()

    with pytest.raises(GateStreamFailure, match="MARKET_ENGINE_DISPATCH_UNAVAILABLE"):
        await asyncio.wait_for(
            worker._consume_market_engine(
                client=_EngineClient(),
                mode="rust",
                local_stop=stop,
                execution_fence=fence,
            ),
            timeout=0.1,
        )

    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_DISPATCH_UNAVAILABLE"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_rust_candidate_waits_for_current_private_stream_ready() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = handled.append
    private_ready = asyncio.Event()
    local_stop = asyncio.Event()
    fence = ExecutionFence()

    task = asyncio.create_task(
        worker._consume_market_engine(
            client=_CandidateThenWaitClient(),
            mode="rust",
            local_stop=local_stop,
            execution_fence=fence,
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
        )
    )
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert handled == []

    local_stop.set()
    await asyncio.wait_for(task, timeout=0.1)
    assert handled == []


@pytest.mark.asyncio
async def test_stop_set_by_same_candidate_frame_wins_dispatch_tie() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = handled.append
    private_ready = asyncio.Event()
    private_ready.set()
    local_stop = asyncio.Event()

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=_CandidateThenWaitClient(before_candidate=local_stop.set),
            mode="rust",
            local_stop=local_stop,
            execution_fence=ExecutionFence(),
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
        ),
        timeout=0.1,
    )

    assert handled == []


@pytest.mark.asyncio
async def test_rust_candidate_dispatches_after_current_private_stream_ready() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    local_stop = asyncio.Event()

    def handle(event: object) -> None:
        handled.append(event)
        local_stop.set()

    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = handle
    private_ready = asyncio.Event()
    private_ready.set()

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=_CandidateThenWaitClient(),
            mode="rust",
            local_stop=local_stop,
            execution_fence=ExecutionFence(),
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
        ),
        timeout=0.1,
    )

    assert len(handled) == 1


@pytest.mark.asyncio
async def test_rust_candidate_audit_failure_never_delays_or_blocks_dispatch() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    local_stop = asyncio.Event()

    class FailedAudit:
        def observe_frame(self, _event):
            raise RuntimeError("audit unavailable")

    def handle(event: object) -> None:
        handled.append(event)
        local_stop.set()

    worker._settings = SimpleNamespace(market_engine_mode="rust")
    worker._market_engine_audit = FailedAudit()
    worker._market_engine_shadow_runtime = None
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = handle
    private_ready = asyncio.Event()
    private_ready.set()
    fence = ExecutionFence()

    await asyncio.wait_for(
        worker._consume_market_engine(
            client=_CandidateThenWaitClient(),
            mode="rust",
            local_stop=local_stop,
            execution_fence=fence,
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
        ),
        timeout=0.1,
    )

    assert len(handled) == 1
    fence.assert_open()


@pytest.mark.asyncio
async def test_candidate_waiting_on_worker_barrier_is_discarded_after_reload_suspend() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    handled: list[object] = []
    worker._market_engine_shadow_observer = None
    worker._market_engine_candidate_handler = handled.append
    private_ready = asyncio.Event()
    private_ready.set()
    local_stop = asyncio.Event()
    fence = ExecutionFence()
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
        worker._consume_market_engine(
            client=_CandidateThenWaitClient(),
            mode="rust",
            local_stop=local_stop,
            execution_fence=fence,
            private_execution_ready=private_ready,
            stop_events=(local_stop,),
            candidate_guard=candidate_guard,
        )
    )
    await candidate_waiting.wait()
    fence.suspend("MARKET_ENGINE_CONFIG_RELOAD")
    barrier.release()
    await candidate_checked.wait()
    local_stop.set()

    await consume
    assert handled == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("engine_mode", "python_steps", "shadow_candidates", "rust_candidates"),
    (("shadow", True, 0, 0), ("rust", False, 0, 0)),
)
async def test_market_engine_modes_keep_one_decision_owner_and_private_runtime(
    tmp_path,
    engine_mode,
    python_steps,
    shadow_candidates,
    rust_candidates,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    settings = settings.model_copy(update={"market_engine_mode": engine_mode})
    stop = asyncio.Event()
    _Lane.steps = []
    _EngineClient.instances = []
    _EngineSnapshotBuilder.generations = []
    _Stream.public_channel_modes = []
    _Stream.public_event_count = 0
    shadow_events: list[object] = []
    rust_events: list[object] = []
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id=f"market-engine-{engine_mode}-test",
        stream_factory=lambda: _Stream(stop),
        lane_factory=lambda **kwargs: _Lane(**kwargs),
        market_engine_client_factory=lambda **kwargs: _EngineClient(**kwargs),
        market_engine_snapshot_builder=_EngineSnapshotBuilder(database),
        market_engine_shadow_observer=lambda event: shadow_events.append(event),
        market_engine_candidate_handler=lambda event: rust_events.append(event),
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert bool(_Lane.steps) is python_steps
    assert len(shadow_events) == shadow_candidates
    assert len(rust_events) == rust_candidates
    assert len(_EngineClient.instances) == 1
    assert _Stream.public_channel_modes == [engine_mode == "shadow"]
    assert _Stream.public_event_count == (4 if engine_mode == "shadow" else 0)
    client = _EngineClient.instances[0]
    assert client.connected is True
    assert client.closed is True
    assert client.snapshot.engine_generation == _EngineSnapshotBuilder.generations[0]
    assert client.kwargs["execution_fence"].reason is not None
    assert client.kwargs["strategy_group_id"] == ids["group"]


@pytest.mark.asyncio
async def test_shadow_runtime_steps_python_lane_from_book_without_trade(tmp_path) -> None:
    database, _ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    settings = settings.model_copy(update={"market_engine_mode": "shadow"})
    stop = asyncio.Event()
    _Lane.steps = []

    class BookOnlyStream:
        def __init__(self, global_stop: asyncio.Event):
            self._global_stop = global_stop

        async def observe(
            self,
            *,
            contracts,
            on_ready,
            on_message,
            on_event,
            stop: asyncio.Event,
            include_public_channels,
            **_kwargs,
        ):
            assert include_public_channels is True
            on_ready()
            now = datetime.now(timezone.utc)
            for contract in contracts:
                await on_event(_event("book_ticker", contract, now))
                on_message(now)
                await asyncio.sleep(0)
            self._global_stop.set()
            stop.set()

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="shadow-book-only-test",
        stream_factory=lambda: BookOnlyStream(stop),
        lane_factory=lambda **kwargs: _Lane(**kwargs),
        market_engine_client_factory=lambda **kwargs: _EngineClient(**kwargs),
        market_engine_snapshot_builder=_EngineSnapshotBuilder(database),
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert sorted(contract for contract, _new, _add in _Lane.steps) == [
        "BTC_USDT",
        "ETH_USDT",
    ]


@pytest.mark.asyncio
async def test_quote_decision_blocks_sources_active_before_or_after_refresh(
    tmp_path, monkeypatch
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")

    class ChangingCoordinator:
        instances = []

        def __init__(self, **_kwargs):
            self.refreshed = False
            self.refresh_count = 0
            type(self).instances.append(self)

        def refresh(self):
            self.refreshed = True
            self.refresh_count += 1
            return ()

        def active_source_batch_ids(self):
            return frozenset({222 if self.refreshed else 111})

        def locked_cycle_sides(self, _run_id):
            return frozenset()

    class CapturingLane(_Lane):
        blocked_sources: list[frozenset[int]] = []

        async def step_group_quote(
            self, *args, blocked_source_batch_ids, freshness_guard, **kwargs
        ):
            freshness_guard()
            type(self).blocked_sources.append(blocked_source_batch_ids)

    monkeypatch.setattr(
        live_group_runtime_module,
        "GroupCrossSymbolCoordinator",
        ChangingCoordinator,
    )
    CapturingLane.blocked_sources = []
    ChangingCoordinator.instances = []
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: CapturingLane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    now = datetime.now(timezone.utc)
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: now,
    )
    await hub.publish(_event("trade", "ETH_USDT", now))
    quote = await hub.publish(_event("book_ticker", "ETH_USDT", now))
    assert quote is not None
    lanes = await worker._build_lanes(symbols, hub)
    eth = next(item for item in lanes if item.contract == "ETH_USDT")

    await eth.executor.on_quote(quote)
    await eth.executor.on_cross_quote(quote)

    assert CapturingLane.blocked_sources == [frozenset({111, 222})]
    assert ChangingCoordinator.instances[0].refresh_count == 1


@pytest.mark.asyncio
async def test_cross_quote_wakes_only_aggregate_groups_dependent_on_contract(
    tmp_path, monkeypatch
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    groups = (
        SimpleNamespace(
            id=701,
            owner_symbol_id=ids["BTC_USDT:symbol"],
            source_run_id=ids["BTC_USDT:run"],
            source_contract="BTC_USDT",
            target_contract="ETH_USDT",
        ),
        SimpleNamespace(
            id=702,
            owner_symbol_id=ids["ETH_USDT:symbol"],
            source_run_id=ids["ETH_USDT:run"],
            source_contract="ETH_USDT",
            target_contract="SOL_USDT",
        ),
    )

    class Coordinator:
        def __init__(self, **_kwargs):
            pass

        def refresh(self):
            return groups

        def active_source_batch_ids(self):
            return frozenset()

        def locked_cycle_sides(self, _run_id):
            return frozenset()

    class CapturingCrossExecutor:
        calls: list[tuple[int, int, int, object, int, int, datetime]] = []

        def __init__(self, *, owner_symbol_id, **_kwargs):
            self.owner_symbol_id = owner_symbol_id

        async def on_market_change(
            self,
            group_id,
            source_run_id,
            *,
            group_snapshot=None,
            quote_sequence=-1,
            decision_receive_sequence=-1,
            observed_at=None,
        ):
            type(self).calls.append(
                (
                    self.owner_symbol_id,
                    group_id,
                    source_run_id,
                    group_snapshot,
                    quote_sequence,
                    decision_receive_sequence,
                    observed_at,
                )
            )
            return "completed"

    real_cache = live_group_runtime_module.GroupMarketFrameCache

    class TrackingFrameCache(real_cache):
        instances = []

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.invalidations = 0
            type(self).instances.append(self)

        def invalidate(self):
            self.invalidations += 1
            super().invalidate()

    monkeypatch.setattr(
        live_group_runtime_module,
        "GroupCrossSymbolCoordinator",
        Coordinator,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "CrossSymbolExecutor",
        CapturingCrossExecutor,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "GroupMarketFrameCache",
        TrackingFrameCache,
    )
    CapturingCrossExecutor.calls = []
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: _Lane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    now = datetime.now(timezone.utc)
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: now,
    )
    await hub.publish(_event("trade", "BTC_USDT", now))
    quote = await hub.publish(_event("book_ticker", "BTC_USDT", now))
    assert quote is not None
    lanes = await worker._build_lanes(symbols, hub)

    for lane in lanes:
        await lane.executor.on_cross_quote(quote)

    assert CapturingCrossExecutor.calls == [
        (
            ids["BTC_USDT:symbol"],
            701,
            ids["BTC_USDT:run"],
            groups[0],
            quote.sequence,
            quote.bbo_sequence,
            quote.received_at,
        )
    ]
    assert TrackingFrameCache.instances[0].invalidations == 1


def test_group_runtime_signature_changes_with_group_config_version(tmp_path) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )
    before = worker._signature()

    with database.session() as session:
        session.get(StrategyGroup, ids["group"]).config_version += 1
        session.commit()

    assert worker._signature() != before


@pytest.mark.asyncio
async def test_private_fill_invalidates_shared_group_market_frame(
    tmp_path, monkeypatch
) -> None:
    database, _ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    real_cache = live_group_runtime_module.GroupMarketFrameCache

    class TrackingFrameCache(real_cache):
        instances = []

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.invalidations = 0
            type(self).instances.append(self)

        def invalidate(self):
            self.invalidations += 1
            super().invalidate()

    monkeypatch.setattr(
        live_group_runtime_module,
        "GroupMarketFrameCache",
        TrackingFrameCache,
    )
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: _Lane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
    )
    lanes = await worker._build_lanes(symbols, hub)
    eth = next(item for item in lanes if item.contract == "ETH_USDT")

    await eth.executor.on_private_event(
        GateStreamEvent(
            kind="private",
            channel="futures.positions",
            event="update",
            occurred_at=datetime.now(timezone.utc),
            contract="ETH_USDT",
        )
    )

    assert TrackingFrameCache.instances[0].invalidations == 1


@pytest.mark.asyncio
async def test_rust_private_lane_returns_stage_without_individual_audit_or_invalidation(
    tmp_path,
) -> None:
    database, _ids, base_settings = _prepare_live_group(
        tmp_path, "group_websocket"
    )
    settings = base_settings.model_copy(update={"market_engine_mode": "rust"})

    class StagingLane(_Lane):
        staged = []

        async def stage_group_private_event(self, run, event):
            type(self).staged.append((run.contract, event.identifier))
            return MarketEnginePrivateLaneStage(self, run.id, run.contract)

        async def apply_group_private_event(self, _run, _event):
            pytest.fail("Rust group mode must defer audit/finalize to the group barrier")

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: StagingLane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
    )
    lanes = await worker._build_lanes(symbols, hub)
    eth = next(item for item in lanes if item.contract == "ETH_USDT")
    result = await eth.executor.on_private_event(
        GateStreamEvent(
            kind="private",
            channel="futures.positions",
            event="update",
            occurred_at=datetime.now(timezone.utc),
            contract="ETH_USDT",
            identifier="private-stage-eth",
        )
    )

    assert isinstance(result, MarketEnginePrivateLaneStage)
    assert result.contract == "ETH_USDT"
    assert StagingLane.staged == [("ETH_USDT", "private-stage-eth")]


@pytest.mark.asyncio
async def test_group_runtime_prepares_later_existing_run_before_earlier_new_symbol(
    tmp_path,
) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    with database.session() as session:
        earlier = session.get(StrategyGroupSymbol, ids["ETH_USDT:symbol"])
        earlier.lifecycle_state = "start_requested"
        earlier_run = session.get(StrategyRun, ids["ETH_USDT:run"])
        earlier_run.status = "stopped"
        earlier_run.desired_state = "stopped"
        session.commit()

    class ReverseOrderLane(_Lane):
        managed_scopes: list[tuple[str, frozenset[str]]] = []

        async def prepare_group_lane(self, *, managed_position_contracts=frozenset()):
            with self._database.session() as session:
                strategy = session.get(StrategyConfig, self._strategy_id)
                protected = session.scalar(
                    select(StrategyRun).where(
                        StrategyRun.strategy_id == self._strategy_id,
                        StrategyRun.status.in_(
                            ("starting", "running", "paused", "reconciling", "error")
                        ),
                    )
                )
                run = protected or SimpleNamespace(
                    id=10_000 + self._strategy_id,
                    contract=strategy.symbol,
                )
                if protected is not None:
                    session.expunge(protected)
            type(self).managed_scopes.append(
                (run.contract, managed_position_contracts)
            )
            return run

    ReverseOrderLane.managed_scopes = []
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: ReverseOrderLane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
    )

    await worker._build_lanes(symbols, hub)

    assert ReverseOrderLane.managed_scopes == [
        ("BTC_USDT", frozenset()),
        ("ETH_USDT", frozenset({"BTC_USDT"})),
    ]


@pytest.mark.asyncio
async def test_group_shadow_computes_selection_without_opening_execution_lanes(tmp_path):
    database, ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        group = session.get(StrategyGroup, ids["group"])
        group.status = "start_requested"
        for symbol in session.scalars(
            select(StrategyGroupSymbol).where(
                StrategyGroupSymbol.group_id == ids["group"],
                StrategyGroupSymbol.lifecycle_state == "running",
            )
        ):
            symbol.lifecycle_state = "start_requested"
        session.commit()
    stop = asyncio.Event()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-shadow-test",
        stream_factory=lambda: _Stream(stop),
        lane_factory=lambda **_kwargs: (_ for _ in ()).throw(
            AssertionError("shadow mode must not open execution lanes")
        ),
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    with database.session() as session:
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
    assert selection is not None
    assert selection.selected_contract == "BTC_USDT"


@pytest.mark.asyncio
@pytest.mark.parametrize("error_code", [
    "STREAM_PROTOCOL", "PRIVATE_EVENT_CONSUMER",
    "MARKET_ENGINE_PROTOCOL", "MARKET_ENGINE_FILL_ACK_TIMEOUT",
])
async def test_group_runtime_notifies_when_live_stream_pauses(tmp_path, error_code):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()

    class FailingStream:
        async def observe(self, *, on_ready, **_kwargs):
            on_ready()
            raise GateStreamFailure(error_code)

    class Notifications:
        failures: list[str] = []

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)
            stop.set()

    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-stream-notification-test",
        stream_factory=FailingStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert notifications.failures == [error_code]


@pytest.mark.asyncio
async def test_group_runtime_resets_reconnect_backoff_after_stream_is_ready(
    tmp_path, monkeypatch
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0
    reconnect_attempts: list[int] = []

    class FailingStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            if generations >= 2:
                on_ready()
            if generations == 3:
                stop.set()
            raise GateStreamFailure("STREAM_DISCONNECTED")

    class Notifications:
        def emit_failure(
            self, _error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            return None

    def fast_reconnect(attempt: int) -> float:
        reconnect_attempts.append(attempt)
        return 0.001

    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", fast_reconnect
    )
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-reconnect-reset-test",
        stream_factory=FailingStream,
        notification_sink=Notifications(),
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert generations == 3
    assert reconnect_attempts == [0, 0]


@pytest.mark.asyncio
async def test_group_runtime_resets_trailing_trackers_only_once_across_reconnects(
    tmp_path, monkeypatch
) -> None:
    database, _ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    stop = asyncio.Event()
    attempts = 0

    class ReconnectingStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal attempts
            attempts += 1
            on_ready()
            if attempts == 2:
                stop.set()
            raise GateStreamFailure("STREAM_DISCONNECTED")

    class Notifications:
        def emit_failure(
            self, _error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            return None

    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.001
    )
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-tracker-reset-once-test",
        stream_factory=ReconnectingStream,
        lane_factory=lambda **kwargs: _Lane(**kwargs),
        notification_sink=Notifications(),
    )
    reset_calls = 0
    reset = worker._repository.reset_group_trailing_trackers

    def count_reset(group_id: int) -> int:
        nonlocal reset_calls
        reset_calls += 1
        return reset(group_id)

    worker._repository.reset_group_trailing_trackers = count_reset

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert attempts == 2
    assert reset_calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "label"), [
    (502, "NETWORK_ERROR"), (502, "HTTP_502"), (503, "SERVICE_UNAVAILABLE"),
    (504, "HTTP_504"), (500, "INTERNAL_SERVER_ERROR"),
    (408, "HTTP_408"), (429, "TOO_MANY_REQUESTS"),
])
async def test_group_runtime_retries_transient_account_errors_before_opening_stream(
    tmp_path, monkeypatch, status, label,
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(NotificationSetting(
            id=1, enabled=True, token_encrypted="encrypted-fixture-token",
            token_masked="fixture", network_enabled=True,
        ))
        session.commit()
    stop = asyncio.Event()
    account_calls = 0
    stream_calls = 0

    class Stream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal stream_calls
            assert account_calls == 2
            stream_calls += 1
            on_ready()
            stop.set()

    monkeypatch.setattr(live_group_runtime_module, "reconnect_delay", lambda _: 0.001)
    worker = LiveGroupExecutionWorker(
        settings=settings, database=database,
        authority=build_execution_authority(settings), stream_factory=Stream,
    )

    async def account(_connection, _contracts):
        nonlocal account_calls
        account_calls += 1
        if account_calls == 1:
            raise GateApiError(status, label, "fixture account request failed")
        return "1", "fixture-key", "fixture-secret"

    worker._account = account
    await worker.run(stop)

    assert account_calls == 2
    assert stream_calls == 1
    with database.session() as session:
        assert session.scalar(select(ExecutionIntent)) is None
        assert session.scalar(select(NotificationOutbox)) is None


@pytest.mark.asyncio
async def test_group_runtime_account_retry_preserves_initialized_trackers(
    tmp_path, monkeypatch,
):
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    with database.session() as session:
        session.add(NotificationSetting(
            id=1, enabled=True, token_encrypted="encrypted-fixture-token",
            token_masked="fixture", network_enabled=True,
        ))
        session.commit()
    stop = asyncio.Event()
    checkpoint = object()
    account_calls = 0
    stream_calls = 0

    class Stream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal stream_calls
            stream_calls += 1
            on_ready()
            if stream_calls == 1:
                worker._market_engine_tracker_checkpoint = checkpoint
                with database.session() as session:
                    cycle = session.scalar(select(SideCycle).where(
                        SideCycle.run_id == ids["BTC_USDT:run"], SideCycle.side == "long",
                    ))
                    cycle.armed = True
                    cycle.extremum_price = Decimal("90")
                    session.commit()
                raise GateStreamFailure("STREAM_STALE")
            assert worker._market_engine_tracker_checkpoint is checkpoint
            with database.session() as session:
                cycle = session.scalar(select(SideCycle).where(
                    SideCycle.run_id == ids["BTC_USDT:run"], SideCycle.side == "long",
                ))
                assert cycle.armed is True
                assert cycle.extremum_price == Decimal("90")
            await asyncio.sleep(0.03)
            stop.set()

    monkeypatch.setattr(live_group_runtime_module, "reconnect_delay", lambda _: 0.001)
    monkeypatch.setattr(live_group_runtime_module, "_STREAM_STABLE_RECOVERY_SECONDS", 0.01)
    worker = LiveGroupExecutionWorker(
        settings=settings, database=database,
        authority=build_execution_authority(settings), stream_factory=Stream,
        lane_factory=lambda **kwargs: _Lane(**kwargs),
    )

    async def account(_connection, _contracts):
        nonlocal account_calls
        account_calls += 1
        if account_calls == 2:
            raise GateApiError(502, "NETWORK_ERROR", "fixture account request failed")
        return "1", "fixture-key", "fixture-secret"

    worker._account = account
    await worker.run(stop)

    assert account_calls == 3
    assert stream_calls == 2
    with database.session() as session:
        assert session.scalar(select(NotificationOutbox)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    GateApiError(401, "INVALID_KEY", "fixture invalid key"),
    GateApiError(403, "FORBIDDEN", "fixture forbidden"),
    GateApiError(400, "INVALID_PARAM_VALUE", "fixture invalid request"),
    GateApiError(502, "INVALID_RESPONSE", "fixture malformed account payload"),
    live_group_runtime_module.LiveExecutionError("group_account_identity_conflicts"),
    RuntimeError("fixture fatal error"),
])
async def test_group_runtime_does_not_retry_fatal_account_errors(
    tmp_path, monkeypatch, failure,
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    account_calls = 0

    class Stream:
        async def observe(self, **_kwargs):
            pytest.fail("an unverified account must not open a stream")

    monkeypatch.setattr(live_group_runtime_module, "reconnect_delay", lambda _: 0.001)
    worker = LiveGroupExecutionWorker(
        settings=settings, database=database,
        authority=build_execution_authority(settings), stream_factory=Stream,
    )

    async def account(_connection, _contracts):
        nonlocal account_calls
        account_calls += 1
        if account_calls > 1:
            stop.set()
        raise failure

    worker._account = account
    with pytest.raises(type(failure)) as caught:
        await worker.run(stop)
    assert caught.value is failure
    assert account_calls == 1
    assert worker._repository.acquire_lease("execution-observer", "next-owner", 30)
    worker._repository.release_lease("execution-observer", "next-owner")


@pytest.mark.asyncio
async def test_group_runtime_account_outage_uses_delayed_failure_and_stable_recovery(
    tmp_path, monkeypatch,
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    alerted = asyncio.Event()
    notifications = []
    account_calls = 0

    class Notifications:
        def emit_failure(self, error_code, _diagnostic_code=None):
            notifications.append(("failure", error_code))
            alerted.set()

        def emit_recovered(self):
            notifications.append(("recovered", None))
            stop.set()

    class Stream:
        async def observe(self, *, on_ready, **_kwargs):
            on_ready()
            await stop.wait()

    monkeypatch.setattr(live_group_runtime_module, "reconnect_delay", lambda _: 0.001)
    monkeypatch.setattr(live_group_runtime_module, "_STREAM_INCIDENT_ALERT_SECONDS", 0.02)
    monkeypatch.setattr(live_group_runtime_module, "_STREAM_STABLE_RECOVERY_SECONDS", 0.01)
    worker = LiveGroupExecutionWorker(
        settings=settings, database=database,
        authority=build_execution_authority(settings), stream_factory=Stream,
        notification_sink=Notifications(),
    )

    async def account(_connection, _contracts):
        nonlocal account_calls
        account_calls += 1
        if account_calls == 1:
            assert notifications == []
            raise GateApiError(502, "NETWORK_ERROR", "fixture account request failed")
        await asyncio.wait_for(alerted.wait(), timeout=1)
        return "1", "fixture-key", "fixture-secret"

    worker._account = account
    await asyncio.wait_for(worker.run(stop), timeout=2)

    assert account_calls == 2
    assert notifications == [("failure", "ACCOUNT_REST_FAILED"), ("recovered", None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("error_code", [
    "STREAM_DISCONNECTED", "STREAM_STALE",
    "MARKET_ENGINE_CONNECT_FAILED", "MARKET_ENGINE_CONNECT_TIMEOUT",
    "MARKET_ENGINE_HANDSHAKE_TIMEOUT", "MARKET_ENGINE_EOF",
    "MARKET_ENGINE_READ_FAILED", "MARKET_ENGINE_WRITE_FAILED",
    "MARKET_ENGINE_WRITE_TIMEOUT", "MARKET_ENGINE_HEALTH_TIMEOUT",
])
async def test_group_runtime_suppresses_failure_when_disconnect_recovers_stably(
    tmp_path, monkeypatch, caplog, error_code
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0

    class RecoveringStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            on_ready()
            if generations == 1:
                raise GateStreamFailure(error_code)
            await asyncio.sleep(0.3)
            stop.set()

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []
            self.recoveries = 0

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            self.recoveries += 1

    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_INCIDENT_ALERT_SECONDS",
        0.2,
        raising=False,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_STABLE_RECOVERY_SECONDS",
        0.2,
        raising=False,
    )
    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.001
    )
    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-stable-recovery-test",
        stream_factory=RecoveringStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert generations == 2
    assert notifications.failures == []
    assert notifications.recoveries == 0
    assert error_code in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("error_code", ["STREAM_DISCONNECTED", "MARKET_ENGINE_HANDSHAKE_TIMEOUT"])
async def test_group_runtime_emits_one_failure_for_sustained_stream_flapping(
    tmp_path, monkeypatch, error_code
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0

    class FlappingStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            on_ready()
            await asyncio.sleep(0.006)
            if generations >= 5:
                stop.set()
            raise GateStreamFailure(error_code)

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []
            self.recoveries = 0

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            self.recoveries += 1

    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_INCIDENT_ALERT_SECONDS",
        0.015,
        raising=False,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_STABLE_RECOVERY_SECONDS",
        0.02,
        raising=False,
    )
    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.001
    )
    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-stream-flapping-test",
        stream_factory=FlappingStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert generations == 5
    assert notifications.failures == [error_code]
    assert notifications.recoveries == 0


@pytest.mark.asyncio
async def test_group_runtime_emits_recovery_after_notified_incident_is_stable(
    tmp_path, monkeypatch
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0

    class RecoveringStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            if generations == 1:
                raise GateStreamFailure("STREAM_DISCONNECTED")
            on_ready()
            await asyncio.sleep(0.06)
            stop.set()

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []
            self.recoveries = 0

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            self.recoveries += 1

    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_INCIDENT_ALERT_SECONDS",
        0.01,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_STABLE_RECOVERY_SECONDS",
        0.03,
    )
    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.02
    )
    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-notified-recovery-test",
        stream_factory=RecoveringStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert generations == 2
    assert notifications.failures == ["STREAM_DISCONNECTED"]
    assert notifications.recoveries == 1


@pytest.mark.asyncio
async def test_group_runtime_cancels_pending_incident_notifications_on_shutdown(
    tmp_path, monkeypatch
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0

    class StoppingStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            on_ready()
            if generations == 1:
                raise GateStreamFailure("STREAM_DISCONNECTED")
            await asyncio.sleep(0.005)
            stop.set()

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []
            self.recoveries = 0

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            self.recoveries += 1

    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_INCIDENT_ALERT_SECONDS",
        0.05,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_STABLE_RECOVERY_SECONDS",
        0.05,
    )
    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.001
    )
    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-incident-shutdown-test",
        stream_factory=StoppingStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)
    await asyncio.sleep(0.06)

    assert generations == 2
    assert notifications.failures == []
    assert notifications.recoveries == 0


@pytest.mark.asyncio
async def test_group_runtime_cancels_pending_recovery_after_notified_shutdown(
    tmp_path, monkeypatch
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()
    generations = 0

    class StoppingStream:
        async def observe(self, *, on_ready, **_kwargs):
            nonlocal generations
            generations += 1
            if generations == 1:
                raise GateStreamFailure("STREAM_DISCONNECTED")
            on_ready()
            await asyncio.sleep(0.005)
            stop.set()

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []
            self.recoveries = 0

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            self.recoveries += 1

    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_INCIDENT_ALERT_SECONDS",
        0.005,
    )
    monkeypatch.setattr(
        live_group_runtime_module,
        "_STREAM_STABLE_RECOVERY_SECONDS",
        0.05,
    )
    monkeypatch.setattr(
        live_group_runtime_module, "reconnect_delay", lambda _attempt: 0.01
    )
    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-notified-recovery-shutdown-test",
        stream_factory=StoppingStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)
    await asyncio.sleep(0.06)

    assert generations == 2
    assert notifications.failures == ["STREAM_DISCONNECTED"]
    assert notifications.recoveries == 0


@pytest.mark.asyncio
async def test_group_runtime_suppresses_callback_failure_during_planned_shutdown(
    tmp_path,
):
    database, _ids, settings = _prepare_live_group(tmp_path, "group_shadow")
    stop = asyncio.Event()

    class StoppingStream:
        async def observe(self, *, on_ready, **_kwargs):
            on_ready()
            stop.set()
            raise GateStreamFailure(
                "STREAM_CALLBACK", diagnostic_code="EXECUTION_FENCE_CLOSED"
            )

    class Notifications:
        def __init__(self) -> None:
            self.failures: list[str] = []

        def emit_failure(
            self, error_code: str, _diagnostic_code: str | None = None
        ) -> None:
            self.failures.append(error_code)

        def emit_recovered(self) -> None:
            raise AssertionError("planned shutdown must not emit recovery")

    notifications = Notifications()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        holder_id="group-planned-shutdown-test",
        stream_factory=StoppingStream,
        notification_sink=notifications,
    )

    async def account(_connection, _contracts):
        return "1", "key", "secret"

    worker._account = account
    await worker.run(stop)

    assert notifications.failures == []


@pytest.mark.parametrize("error_code", [
    "STREAM_PROTOCOL", "MARKET_ENGINE_HANDSHAKE_TIMEOUT", "ACCOUNT_REST_FAILED",
])
def test_live_group_notification_sink_persists_formal_stream_failure(tmp_path, error_code):
    database, _ids, _settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••test",
                network_enabled=True,
            )
        )
        session.commit()

    sink = live_group_runtime_module.LiveGroupNotificationSink(database)
    sink.emit_failure(error_code)

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))

    assert event is not None
    assert event.category == "network"
    assert event.environment == "live"
    assert event.event_code == "live_group_stream_disconnected"
    assert error_code in event.body
    assert event.status == "pending"
    if error_code in {"MARKET_ENGINE_HANDSHAKE_TIMEOUT", "ACCOUNT_REST_FAILED"}:
        assert "持续未恢复" in event.title
        assert "60秒" in event.body


def test_live_group_notification_sink_persists_stable_stream_recovery(tmp_path):
    database, _ids, _settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••test",
                network_enabled=True,
            )
        )
        session.commit()

    sink = live_group_runtime_module.LiveGroupNotificationSink(database)
    sink.emit_recovered()

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))

    assert event is not None
    assert event.category == "network"
    assert event.environment == "live"
    assert event.event_code == "live_group_stream_recovered"
    assert "已稳定恢复" in event.body
    assert event.status == "pending"


def test_live_group_notification_persists_only_sanitized_diagnostic_code(tmp_path):
    database, _ids, _settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••test",
                network_enabled=True,
            )
        )
        session.commit()

    sink = live_group_runtime_module.LiveGroupNotificationSink(database)
    sink.emit_failure("STREAM_DISCONNECTED", "CONNECTION_ERROR_1006")

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))

    assert event is not None
    assert "CONNECTION ERROR 1006" in event.body
    assert "remote secret" not in event.body


def test_live_group_notification_classifies_callback_failure_as_service(tmp_path):
    database, _ids, _settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••test",
                service_enabled=True,
            )
        )
        session.commit()
    sink = live_group_runtime_module.LiveGroupNotificationSink(database)

    sink.emit_failure("STREAM_CALLBACK")

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))

    assert event is not None
    assert event.category == "service"
    assert event.event_code == "live_group_stream_callback_failed"
    assert "STREAM_CALLBACK" in event.body
    assert "连接异常" not in event.body


def test_live_group_notification_classifies_consumer_failure_as_service(tmp_path):
    database, _ids, _settings = _prepare_live_group(tmp_path, "group_shadow")
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture-token",
                token_masked="••••test",
                service_enabled=True,
            )
        )
        session.commit()
    sink = live_group_runtime_module.LiveGroupNotificationSink(database)

    sink.emit_failure("PUBLIC_EVENT_CONSUMER")

    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
    assert event.category == "service"
    assert event.event_code == "live_group_stream_callback_failed"
    assert "PUBLIC_EVENT_CONSUMER" in event.body


@pytest.mark.asyncio
async def test_control_watcher_stops_stream_immediately_when_global_lease_is_lost() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._signature = lambda: ((1, "running", 1),)
    local_stop = asyncio.Event()
    global_stop = asyncio.Event()
    lost = asyncio.Event()
    fence = ExecutionFence()
    task = asyncio.create_task(
        worker._watch_control(
            ((1, "running", 1),),
            local_stop,
            global_stop,
            lost,
            execution_fence=fence,
        )
    )

    lost.set()
    await asyncio.wait_for(task, timeout=0.2)

    assert local_stop.is_set()
    with pytest.raises(ExecutionFenceClosed, match="GROUP_LEASE_LOST"):
        fence.assert_open()


def test_market_engine_config_change_classifier_allows_only_group_version_advance() -> None:
    previous = (
        (-7, "running", 4, 9),
        (1, "running", 3),
        (2, "exit_only", 8),
    )

    assert LiveGroupExecutionWorker._classify_market_engine_change(
        previous,
        (
            (-7, "running", 5, 10),
            (1, "running", 3),
            (2, "exit_only", 8),
        ),
    ) == "replace_config"
    for restart_required in (
        ((-7, "paused", 5, 10), *previous[1:]),
        ((-7, "running", 4, 10), *previous[1:]),
        ((-7, "running", 5, 9), *previous[1:]),
        ((-7, "running", 5, 10), (1, "exit_only", 4), previous[2]),
        ((-7, "running", 5, 10), *previous[1:], (3, "running", 1)),
    ):
        assert LiveGroupExecutionWorker._classify_market_engine_change(
            previous, restart_required
        ) == "restart"


@pytest.mark.asyncio
async def test_control_watcher_routes_same_generation_config_change_before_poison() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    previous = ((-7, "running", 4, 9), (1, "running", 3))
    current = ((-7, "running", 5, 10), (1, "running", 3))
    worker._signature = lambda: current
    local_stop = asyncio.Event()
    handled: list[tuple[object, object]] = []
    fence = ExecutionFence()

    async def handle(old, new):
        handled.append((old, new))
        local_stop.set()
        return True

    await asyncio.wait_for(
        worker._watch_control(
            previous,
            local_stop,
            asyncio.Event(),
            asyncio.Event(),
            execution_fence=fence,
            on_signature_change=handle,
            poll_interval_seconds=0.01,
        ),
        timeout=0.1,
    )

    assert handled == [(previous, current)]
    fence.assert_open()


@pytest.mark.asyncio
async def test_control_watcher_poison_restart_required_change_before_stop() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    previous = ((-7, "running", 4, 9), (1, "running", 3))
    current = ((-7, "running", 5, 10), (1, "exit_only", 4))
    worker._signature = lambda: current
    local_stop = asyncio.Event()
    fence = ExecutionFence()

    await asyncio.wait_for(
        worker._watch_control(
            previous,
            local_stop,
            asyncio.Event(),
            asyncio.Event(),
            execution_fence=fence,
            on_signature_change=lambda _old, _new: False,
            poll_interval_seconds=0.01,
        ),
        timeout=0.1,
    )

    assert local_stop.is_set()
    with pytest.raises(ExecutionFenceClosed, match="GROUP_CONFIG_RESTART_REQUIRED"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_global_stop_cancels_inflight_same_generation_reload() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    previous = ((-7, "running", 4, 9), (1, "running", 3))
    current = ((-7, "running", 5, 10), (1, "running", 3))
    worker._signature = lambda: current
    local_stop = asyncio.Event()
    global_stop = asyncio.Event()
    fence = ExecutionFence()
    reload_started = asyncio.Event()
    reload_cancelled = asyncio.Event()

    async def handle(_old, _new):
        reload_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            reload_cancelled.set()

    task = asyncio.create_task(
        worker._watch_control(
            previous,
            local_stop,
            global_stop,
            asyncio.Event(),
            execution_fence=fence,
            on_signature_change=handle,
            poll_interval_seconds=0.01,
        )
    )
    await reload_started.wait()
    global_stop.set()
    await asyncio.wait_for(task, timeout=0.1)

    assert reload_cancelled.is_set()
    assert local_stop.is_set()
    with pytest.raises(ExecutionFenceClosed, match="GROUP_GLOBAL_STOP"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_same_generation_reload_uses_worker_barrier_and_full_resnapshot() -> None:
    worker = object.__new__(LiveGroupExecutionWorker)
    worker._group_id = 7
    generation = "engine-config-reload"
    snapshots: list[object] = []

    class Builder:
        def build(self, group_id, engine_generation):
            snapshot = SimpleNamespace(
                strategy_group_id=group_id,
                engine_generation=engine_generation,
                sequence=len(snapshots) + 1,
            )
            snapshots.append(snapshot)
            return snapshot

    class Client:
        def __init__(self):
            self.replaced = []
            self.installed = []

        async def replace_config(self, snapshot):
            self.replaced.append(snapshot)
            return SimpleNamespace(
                reason="version_gap",
                engine_generation=generation,
                transition=None,
            )

        async def install_snapshot(self, snapshot):
            self.installed.append(snapshot)

    class GroupWorker:
        def __init__(self):
            self.inside_barrier = False
            self.calls = 0

        async def synchronize_market_engine(self, recovery):
            self.calls += 1
            self.inside_barrier = True
            try:
                await recovery()
            finally:
                self.inside_barrier = False

    group_worker = GroupWorker()
    client = Client()
    worker._market_engine_snapshot_builder = Builder()
    worker._market_engine_resnapshot_provider = None

    result = await worker._handle_market_engine_signature_change(
        ((-7, "running", 4, 9), (1, "running", 3)),
        ((-7, "running", 5, 10), (1, "running", 3)),
        worker=group_worker,
        client=client,
        generation=generation,
    )

    assert result is True
    assert group_worker.calls == 1
    assert [item.sequence for item in client.replaced] == [1]
    assert [item.sequence for item in client.installed] == [2]
    assert all(item.engine_generation == generation for item in snapshots)


@pytest.mark.asyncio
async def test_group_runtime_releases_global_lease_when_runtime_claim_fails() -> None:
    released = []

    class Repository:
        def acquire_lease(self, _name, _holder, _ttl):
            return True

        def release_lease(self, name, holder):
            released.append((name, holder))
            return True

    class Runtime:
        def claim_holder_for_lease(
            self, _holder, *, lease_name, allow_error_takeover
        ):
            assert lease_name == "execution-observer"
            assert allow_error_takeover is True
            raise RuntimeError("claim failed")

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._repository = Repository()
    worker._runtime = Runtime()
    worker._holder = "group-claim-failure"
    worker._settings = SimpleNamespace(execution_worker_lease_ttl_seconds=10)

    with pytest.raises(RuntimeError, match="claim failed"):
        await worker.run(asyncio.Event())

    assert released == [("execution-observer", "group-claim-failure")]


@pytest.mark.asyncio
async def test_lane_lease_failure_stops_the_shared_stream() -> None:
    class FailedWorker:
        def renew_group_lane(self, _run):
            raise RuntimeError("lease lost")

    worker = object.__new__(LiveGroupExecutionWorker)
    worker._settings = type(
        "Settings",
        (),
        {"execution_worker_renew_interval_seconds": 0.01},
    )()
    local_stop = asyncio.Event()
    failed = asyncio.Event()
    fence = ExecutionFence()
    lane = type("Lane", (), {"worker": FailedWorker(), "run": object()})()

    await asyncio.wait_for(
        worker._renew_lane_leases(
            (lane,), local_stop, failed, execution_fence=fence
        ),
        timeout=0.2,
    )

    assert failed.is_set()
    assert local_stop.is_set()
    with pytest.raises(ExecutionFenceClosed, match="GROUP_LANE_LEASE_LOST"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_lane_close_still_releases_worker_when_metric_flush_fails() -> None:
    closed = []

    class FailingCross:
        def flush_metrics(self):
            raise RuntimeError("metric flush failed")

    class ClosingWorker:
        async def aclose(self):
            closed.append(True)

    worker = object.__new__(LiveGroupExecutionWorker)
    lane = SimpleNamespace(
        cross_executor=FailingCross(),
        worker=ClosingWorker(),
    )

    with pytest.raises(RuntimeError, match="metric flush failed"):
        await worker._close_lanes((lane,))

    assert closed == [True]


def test_group_returns_to_validated_after_last_active_symbol_stops(tmp_path) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )
    with database.session() as session:
        symbols = list(
            session.scalars(
                select(StrategyGroupSymbol).where(
                    StrategyGroupSymbol.group_id == ids["group"],
                    StrategyGroupSymbol.lifecycle_state == "running",
                )
            )
        )
    for symbol in symbols:
        worker._set_symbol_state(symbol.id, "stopped")

    with database.session() as session:
        group = session.get(StrategyGroup, ids["group"])
        assert group.status == "validated"


def test_group_runtime_rejects_mismatched_compatibility_strategy(tmp_path) -> None:
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    with database.session() as session:
        strategy = session.get(StrategyConfig, ids["ETH_USDT:strategy"])
        strategy.symbol = "SOL_USDT"
        session.commit()
    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
    )

    with pytest.raises(Exception, match="group_configuration_conflicts"):
        worker._records()


@pytest.mark.asyncio
async def test_exit_only_settlement_ignores_events_before_watcher_rebuild(tmp_path):
    database, ids, settings = _prepare_live_group(tmp_path, "group_websocket")
    with database.session() as session:
        session.get(StrategyGroup, ids["group"]).cross_symbol_aggregate_enabled = False
        session.get(
            StrategyGroupSymbol, ids["ETH_USDT:symbol"]
        ).lifecycle_state = "exit_only"
        session.get(
            StrategyGroupSymbol, ids["BTC_USDT:symbol"]
        ).lifecycle_state = "stopped"
        session.commit()

    class ExitLane(_Lane):
        step_count = 0
        close_count = 0
        private_count = 0

        async def step_group_quote(self, *args, freshness_guard, **kwargs):
            freshness_guard()
            type(self).step_count += 1

        def group_lane_is_locally_flat(self, _run_id):
            return True

        async def close_group_lane(self, _run):
            type(self).close_count += 1

        async def apply_group_private_event(self, _run, _event):
            type(self).private_count += 1

    worker = LiveGroupExecutionWorker(
        settings=settings,
        database=database,
        authority=build_execution_authority(settings),
        lane_factory=lambda **kwargs: ExitLane(**kwargs),
    )
    _group, _connection, symbols = worker._records()
    now = datetime.now(timezone.utc)
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: now,
    )
    await hub.publish(_event("trade", "ETH_USDT", now))
    first = await hub.publish(_event("book_ticker", "ETH_USDT", now))
    assert first is not None
    lanes = await worker._build_lanes(symbols, hub)
    eth = next(item for item in lanes if item.contract == "ETH_USDT")

    await eth.executor.on_quote(first)
    await eth.executor.on_quote(replace(first, sequence=first.sequence + 1))
    await eth.executor.on_private_event(
        GateStreamEvent(
            kind="private",
            channel="futures.positions",
            event="update",
            occurred_at=now,
            contract="ETH_USDT",
        )
    )
    await eth.executor.on_cross_quote(first)

    assert ExitLane.step_count == 1
    assert ExitLane.close_count == 1
    assert ExitLane.private_count == 0
    with database.session() as session:
        assert session.get(
            StrategyGroupSymbol, ids["ETH_USDT:symbol"]
        ).lifecycle_state == "stopped"
