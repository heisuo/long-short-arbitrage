from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal

from cryptography.fernet import Fernet
import pytest

from app.core.config import Settings
from app.services.gate_stream_client import GateStreamFailure
from app.services.observer_recovery import (
    ObserverAccount,
    ObserverRecoveryError,
    ObserverRecoveryResult,
)
from app import worker as worker_module
from app.worker import ObserverWorker


def _settings(**changes: object) -> Settings:
    values: dict[str, object] = {
        "app_master_key": Fernet.generate_key().decode(),
        "database_url": "sqlite:///:memory:",
        "notification_dispatch_enabled": False,
        "execution_worker_enabled": True,
        "execution_worker_lease_ttl_seconds": 5,
        "execution_worker_renew_interval_seconds": 0.01,
        "execution_worker_stale_seconds": 0.05,
        "execution_worker_ack_timeout_seconds": 0.05,
        "execution_worker_ping_interval_seconds": 0.1,
        "execution_worker_recovery_poll_seconds": 0.01,
    }
    values.update(changes)
    return Settings(**values)


@pytest.mark.asyncio
async def test_run_worker_dispatches_live_mode_and_closes_client(
    tmp_path, monkeypatch
) -> None:
    calls: list[tuple[object, ...]] = []

    class FakeLiveStrategyWorker:
        def __init__(self, *, settings, database, authority) -> None:
            calls.append(("init", settings.execution_mode, authority.mode))

        async def run(self, stop: asyncio.Event) -> None:
            calls.append(("run", stop.is_set()))

        async def aclose(self) -> None:
            calls.append(("close",))

    monkeypatch.setattr(
        worker_module, "LiveStrategyWorker", FakeLiveStrategyWorker, raising=False
    )
    settings = _settings(
        database_url=f"sqlite:///{tmp_path / 'worker.db'}",
        execution_mode="live",
        live_trading_ack="GATE_LIVE_REAL_FUNDS",
        live_allowed_contracts="SOXL_USDT",
        live_max_leverage=Decimal("20"),
        live_max_base_margin_usdt=Decimal("0.5"),
        live_max_order_contracts=42,
        live_max_strategy_margin_usdt=Decimal("210"),
        live_strategy_id=1,
    )

    assert await worker_module.run_worker(settings) == 0
    assert calls == [("init", "live", "live"), ("run", False), ("close",)]


def _result() -> ObserverRecoveryResult:
    return ObserverRecoveryResult(
        accounts=(
            ObserverAccount(
                connection_id=7,
                user_id="20011",
                api_key="fixture_key_1234",
                api_secret="fixture_secret_5678",
                contracts=("BTC_USDT",),
                run_ids=(11,),
            ),
        ),
        active_runs=1,
        active_contracts=1,
    )


class FakeLeaseRepository:
    def __init__(
        self,
        *,
        acquire: list[bool] | None = None,
        renew: list[bool] | None = None,
    ) -> None:
        self.acquire_results = acquire or [True]
        self.renew_results = renew or [True]
        self.calls: list[tuple[object, ...]] = []

    def acquire_lease(self, name: str, holder: str, ttl: int) -> bool:
        self.calls.append(("acquire", name, holder, ttl))
        return self.acquire_results.pop(0) if self.acquire_results else False

    def renew_lease(self, name: str, holder: str, ttl: int) -> bool:
        self.calls.append(("renew", name, holder, ttl))
        return self.renew_results.pop(0) if self.renew_results else True

    def release_lease(self, name: str, holder: str) -> bool:
        self.calls.append(("release", name, holder))
        return True


class FakeRuntimeRepository:
    def __init__(self) -> None:
        self.calls: list[tuple[object, ...]] = []

    def claim_holder(self, holder: str) -> None:
        self.calls.append(("claim", holder))

    def heartbeat(self, holder: str, *, last_ws_message_at=None) -> None:
        self.calls.append(("heartbeat", holder, last_ws_message_at))

    def transition(self, holder: str, phase: str, **kwargs: object) -> None:
        self.calls.append(("transition", holder, phase, kwargs))

    def release_holder(self, holder: str) -> None:
        self.calls.append(("release", holder))


class FakeRecovery:
    def __init__(
        self,
        outcomes: list[ObserverRecoveryResult | Exception],
        *,
        stop_after: int | None = None,
        stop: asyncio.Event | None = None,
    ) -> None:
        self.outcomes = outcomes
        self.calls = 0
        self.stop_after = stop_after
        self.stop = stop

    async def recover(self) -> ObserverRecoveryResult:
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if self.stop_after == self.calls and self.stop is not None:
            self.stop.set()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class FakeStream:
    def __init__(
        self,
        calls: list[tuple[object, ...]],
        *,
        failure: GateStreamFailure | None = None,
        stop_on_message: bool = False,
    ) -> None:
        self.calls = calls
        self.failure = failure
        self.stop_on_message = stop_on_message

    async def observe(self, **kwargs: object) -> None:
        self.calls.append(("observe", kwargs["user_id"], kwargs["contracts"]))
        kwargs["on_ready"]()
        if self.failure is not None:
            raise self.failure
        kwargs["on_message"](datetime(2026, 8, 10, tzinfo=timezone.utc))
        if self.stop_on_message:
            kwargs["stop"].set()
        await kwargs["stop"].wait()


class NotificationCollector:
    def __init__(self) -> None:
        self.codes: list[str] = []

    def emit(self, event_code: str) -> None:
        self.codes.append(event_code)


async def _instant_sleep(_seconds: float) -> None:
    await asyncio.sleep(0)


def _worker(
    *,
    settings: Settings,
    lease: FakeLeaseRepository,
    runtime: FakeRuntimeRepository,
    recovery: FakeRecovery,
    streams: list[FakeStream],
    notifications: NotificationCollector,
    sleep=_instant_sleep,
) -> ObserverWorker:
    def stream_factory() -> FakeStream:
        return streams.pop(0)

    return ObserverWorker(
        settings=settings,
        lease_repository=lease,
        runtime_repository=runtime,
        recovery_service=recovery,
        stream_client_factory=stream_factory,
        notification_sink=notifications,
        holder_id="worker-fixture",
        sleep=sleep,
    )


def test_worker_settings_are_disabled_by_default_and_fail_closed() -> None:
    settings = Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url="sqlite:///:memory:",
    )
    assert settings.execution_worker_enabled is False
    assert settings.execution_runtime_mode == "legacy_polling"
    assert settings.live_group_id == 0
    assert settings.execution_worker_quote_stale_seconds == 3.0
    assert settings.execution_worker_private_queue_size == 4_096
    for changes in (
        {"execution_worker_lease_ttl_seconds": 4},
        {"execution_worker_renew_interval_seconds": 0},
        {
            "execution_worker_lease_ttl_seconds": 5,
            "execution_worker_renew_interval_seconds": 3,
        },
        {"execution_worker_stale_seconds": 0},
        {"execution_worker_ack_timeout_seconds": 31},
        {"execution_worker_quote_stale_seconds": 0},
        {"execution_worker_private_queue_size": 0},
        {"execution_worker_private_queue_size": 100_001},
        {"execution_runtime_mode": "invalid"},
    ):
        with pytest.raises(ValueError):
            _settings(**changes)


def test_live_runtime_mode_environment_alias_is_supported(monkeypatch) -> None:
    monkeypatch.setenv("LIVE_RUNTIME_MODE", "group_shadow")

    settings = Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url="sqlite:///:memory:",
    )

    assert settings.execution_runtime_mode == "group_shadow"


@pytest.mark.asyncio
async def test_disabled_worker_does_not_acquire_lease_or_recover() -> None:
    lease = FakeLeaseRepository()
    runtime = FakeRuntimeRepository()
    recovery = FakeRecovery([_result()])
    worker = _worker(
        settings=_settings(execution_worker_enabled=False),
        lease=lease,
        runtime=runtime,
        recovery=recovery,
        streams=[],
        notifications=NotificationCollector(),
    )
    await worker.run(asyncio.Event())
    assert lease.calls == []
    assert runtime.calls == []
    assert recovery.calls == 0


@pytest.mark.asyncio
async def test_no_gate_work_occurs_without_lease_ownership() -> None:
    stop = asyncio.Event()

    async def stop_sleep(_seconds: float) -> None:
        stop.set()

    lease = FakeLeaseRepository(acquire=[False])
    recovery = FakeRecovery([_result()])
    worker = _worker(
        settings=_settings(),
        lease=lease,
        runtime=FakeRuntimeRepository(),
        recovery=recovery,
        streams=[],
        notifications=NotificationCollector(),
        sleep=stop_sleep,
    )
    await worker.run(stop)
    assert recovery.calls == 0
    assert [call[0] for call in lease.calls] == ["acquire"]


@pytest.mark.asyncio
async def test_recovery_precedes_stream_and_normal_stop_releases_ownership() -> None:
    stop = asyncio.Event()
    lease = FakeLeaseRepository()
    runtime = FakeRuntimeRepository()
    recovery = FakeRecovery([_result()])
    stream_calls: list[tuple[object, ...]] = []
    notifications = NotificationCollector()
    worker = _worker(
        settings=_settings(),
        lease=lease,
        runtime=runtime,
        recovery=recovery,
        streams=[FakeStream(stream_calls, stop_on_message=True)],
        notifications=notifications,
    )

    await asyncio.wait_for(worker.run(stop), timeout=1)

    phases = [call[2] for call in runtime.calls if call[0] == "transition"]
    assert phases[:2] == ["reconciling", "reconciling"]
    assert phases[2] == "observing"
    assert recovery.calls == 1
    assert stream_calls == [("observe", "20011", ("BTC_USDT",))]
    assert any(call[0] == "release" for call in lease.calls)
    assert runtime.calls[-1][0] == "release"
    assert "observer_worker_recovered" in notifications.codes


@pytest.mark.asyncio
async def test_stream_failure_forces_fresh_recovery_before_reconnect() -> None:
    stop = asyncio.Event()
    recovery = FakeRecovery([_result(), _result()])
    stream_calls: list[tuple[object, ...]] = []
    notifications = NotificationCollector()
    worker = _worker(
        settings=_settings(),
        lease=FakeLeaseRepository(),
        runtime=FakeRuntimeRepository(),
        recovery=recovery,
        streams=[
            FakeStream(stream_calls, failure=GateStreamFailure("STREAM_STALE")),
            FakeStream(stream_calls, stop_on_message=True),
        ],
        notifications=notifications,
    )
    await asyncio.wait_for(worker.run(stop), timeout=1)
    assert recovery.calls == 2
    assert len(stream_calls) == 2
    assert "observer_stream_disconnected" in notifications.codes
    assert "observer_stream_recovered" in notifications.codes


@pytest.mark.asyncio
async def test_three_recovery_failures_pause_and_notify_once() -> None:
    stop = asyncio.Event()
    recovery = FakeRecovery(
        [
            ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED"),
            ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED"),
            ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED"),
        ],
        stop_after=3,
        stop=stop,
    )
    runtime = FakeRuntimeRepository()
    notifications = NotificationCollector()
    worker = _worker(
        settings=_settings(),
        lease=FakeLeaseRepository(),
        runtime=runtime,
        recovery=recovery,
        streams=[],
        notifications=notifications,
    )
    await asyncio.wait_for(worker.run(stop), timeout=1)
    paused = [call for call in runtime.calls if call[:3] == ("transition", "worker-fixture", "paused")]
    assert [call[3]["rest_failures"] for call in paused] == [1, 2, 3]
    assert notifications.codes.count("observer_rest_failed") == 1


@pytest.mark.asyncio
async def test_lease_loss_cancels_stream_without_releasing_stolen_lease() -> None:
    stop = asyncio.Event()
    stream_calls: list[tuple[object, ...]] = []
    lease = FakeLeaseRepository(renew=[False])
    notifications = NotificationCollector()
    worker = _worker(
        settings=_settings(),
        lease=lease,
        runtime=FakeRuntimeRepository(),
        recovery=FakeRecovery([_result()]),
        streams=[FakeStream(stream_calls)],
        notifications=notifications,
    )
    await asyncio.wait_for(worker.run(stop), timeout=1)
    assert "observer_lease_lost" in notifications.codes
    assert not any(call[0] == "release" for call in lease.calls)


@pytest.mark.asyncio
async def test_lease_loss_during_recovery_never_starts_stream() -> None:
    class SlowRecovery:
        calls = 0

        async def recover(self) -> ObserverRecoveryResult:
            self.calls += 1
            await asyncio.sleep(0.02)
            return _result()

    stream_calls: list[tuple[object, ...]] = []
    worker = _worker(
        settings=_settings(),
        lease=FakeLeaseRepository(renew=[False]),
        runtime=FakeRuntimeRepository(),
        recovery=SlowRecovery(),
        streams=[FakeStream(stream_calls)],
        notifications=NotificationCollector(),
    )
    await asyncio.wait_for(worker.run(asyncio.Event()), timeout=1)
    assert stream_calls == []


@pytest.mark.asyncio
async def test_identity_mismatch_notifies_immediately_without_raw_detail() -> None:
    stop = asyncio.Event()
    recovery = FakeRecovery(
        [ObserverRecoveryError("ACCOUNT_IDENTITY_MISMATCH")],
        stop_after=1,
        stop=stop,
    )
    notifications = NotificationCollector()
    worker = _worker(
        settings=_settings(),
        lease=FakeLeaseRepository(),
        runtime=FakeRuntimeRepository(),
        recovery=recovery,
        streams=[],
        notifications=notifications,
    )
    await asyncio.wait_for(worker.run(stop), timeout=1)
    assert notifications.codes == ["observer_recovery_blocked"]


def test_worker_module_has_no_order_coordinator_authority() -> None:
    from pathlib import Path
    import app.worker as worker_module

    source = Path(worker_module.__file__).read_text(encoding="utf-8")
    assert "OrderCoordinator" not in source
    assert "create_ordinary_order" not in source
    assert "create_price_order" not in source
