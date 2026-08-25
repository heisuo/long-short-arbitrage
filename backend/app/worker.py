"""Single-owner Gate observer or explicitly authorized live strategy daemon."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
import signal
from typing import Any, Protocol
from uuid import uuid4

from app.core.config import Settings, get_settings
from app.core.database import Database
from app.core.security import SecretBox
from app.services.execution_repository import ExecutionRepository
from app.services.execution_authority import build_execution_authority
from app.services.gate_stream_client import (
    GateStreamClient,
    GateStreamFailure,
    reconnect_delay,
)
from app.services.gate_stream_protocol import MarketSnapshotStore
from app.services.notifications import (
    NotificationEvent,
    enqueue_notification,
)
from app.services.live_execution_worker import LiveStrategyWorker
from app.services.live_group_runtime import LiveGroupExecutionWorker
from app.services.observer_recovery import (
    ObserverAccount,
    ObserverRecoveryError,
    ObserverRecoveryResult,
    ObserverRecoveryService,
)
from app.services.worker_runtime import WorkerRuntimeRepository


_LEASE_NAME = "execution-observer"
_NOTIFICATION_CONTENT = {
    "observer_worker_recovered": (
        "service",
        "观察进程已完成恢复并进入健康状态",
        "继续观察模拟盘运行状态",
    ),
    "observer_stream_disconnected": (
        "network",
        "Gate 模拟盘行情连接中断或失去时效",
        "系统将先重新执行 REST 恢复，再重新订阅",
    ),
    "observer_stream_recovered": (
        "network",
        "Gate 模拟盘行情连接已恢复",
        "继续观察运行状态",
    ),
    "observer_rest_failed": (
        "network",
        "Gate 模拟盘只读恢复连续失败三次",
        "检查网络、API 权限和 Gate 服务状态",
    ),
    "observer_lease_lost": (
        "service",
        "观察进程失去单实例租约",
        "检查是否启动了重复 Worker 或数据库不可用",
    ),
    "observer_recovery_blocked": (
        "service",
        "Gate 模拟盘恢复被账户身份、权限或安全状态阻止",
        "检查 API 连接、账户模式和合约白名单",
    ),
}
_BLOCKING_RECOVERY_CODES = frozenset(
    {
        "ACCOUNT_IDENTITY_MISMATCH",
        "ACCOUNT_SCOPE_MISMATCH",
        "ACTIVE_RUN_NOT_TESTNET_TRADING",
        "ACTIVE_CONTRACT_OUTSIDE_SCOPE",
        "PERSISTED_SCOPE_INVALID",
        "RECOVERY_SNAPSHOT_UNSAFE",
    }
)


class _LeaseRepository(Protocol):
    def acquire_lease(self, name: str, holder_id: str, ttl_seconds: int) -> bool: ...
    def renew_lease(self, name: str, holder_id: str, ttl_seconds: int) -> bool: ...
    def release_lease(self, name: str, holder_id: str) -> bool: ...


class _RuntimeRepository(Protocol):
    def claim_holder(self, holder_id: str) -> object: ...
    def heartbeat(
        self, holder_id: str, *, last_ws_message_at: datetime | None = None
    ) -> object: ...
    def transition(self, holder_id: str, phase: str, **kwargs: object) -> object: ...
    def release_holder(self, holder_id: str) -> object: ...


class _RecoveryService(Protocol):
    async def recover(self) -> ObserverRecoveryResult: ...


class _StreamClient(Protocol):
    async def observe(self, **kwargs: object) -> None: ...


class _NotificationSink(Protocol):
    def emit(self, event_code: str) -> None: ...


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


async def _cancel(task: asyncio.Task[Any]) -> None:
    if not task.done():
        task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):
        pass


class ObserverNotificationSink:
    def __init__(
        self,
        database: Database,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        if not isinstance(database, Database) or not callable(clock):
            raise ValueError("observer notification dependencies are invalid")
        self._database = database
        self._clock = clock

    def emit(self, event_code: str) -> None:
        try:
            category, summary, action = _NOTIFICATION_CONTENT[event_code]
        except (KeyError, TypeError):
            raise ValueError("observer notification event is invalid") from None
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise ValueError("observer notification clock must be timezone-aware")
        with self._database.session() as session:
            enqueue_notification(
                session,
                NotificationEvent(
                    category=category,
                    notification_type=category,
                    environment="testnet",
                    event_code=event_code,
                    summary=summary,
                    action=action,
                    evictable=category in {"network", "service"},
                ),
                now=now.astimezone(timezone.utc),
            )
            session.commit()


class ObserverWorker:
    def __init__(
        self,
        *,
        settings: Settings,
        lease_repository: _LeaseRepository,
        runtime_repository: _RuntimeRepository,
        recovery_service: _RecoveryService,
        stream_client_factory: Callable[[], _StreamClient],
        notification_sink: _NotificationSink,
        holder_id: str | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        if not isinstance(settings, Settings):
            raise ValueError("worker settings are invalid")
        if not callable(stream_client_factory) or not callable(sleep) or not callable(clock):
            raise ValueError("worker dependencies are invalid")
        self._settings = settings
        self._leases = lease_repository
        self._runtime = runtime_repository
        self._recovery = recovery_service
        self._stream_factory = stream_client_factory
        self._notifications = notification_sink
        self._holder_id = holder_id or f"worker-{uuid4().hex}"
        self._sleep = sleep
        self._clock = clock

    async def _pause(self, seconds: float, *events: asyncio.Event) -> bool:
        sleep_task = asyncio.create_task(self._sleep(seconds))
        event_tasks = [asyncio.create_task(event.wait()) for event in events]
        done, _pending = await asyncio.wait(
            {sleep_task, *event_tasks}, return_when=asyncio.FIRST_COMPLETED
        )
        interrupted = any(task in done and task.result() for task in event_tasks)
        await _cancel(sleep_task)
        for task in event_tasks:
            await _cancel(task)
        return interrupted

    async def _acquire(self, stop: asyncio.Event) -> bool:
        attempt = 0
        while not stop.is_set():
            try:
                owned = self._leases.acquire_lease(
                    _LEASE_NAME,
                    self._holder_id,
                    self._settings.execution_worker_lease_ttl_seconds,
                )
            except Exception:
                owned = False
            if owned:
                return True
            interrupted = await self._pause(reconnect_delay(attempt), stop)
            if interrupted:
                return False
            attempt += 1
        return False

    async def _renew(
        self,
        stop: asyncio.Event,
        lease_lost: asyncio.Event,
        latest_ws: dict[str, datetime | None],
    ) -> None:
        while not stop.is_set() and not lease_lost.is_set():
            interrupted = await self._pause(
                self._settings.execution_worker_renew_interval_seconds,
                stop,
                lease_lost,
            )
            if interrupted:
                return
            try:
                renewed = self._leases.renew_lease(
                    _LEASE_NAME,
                    self._holder_id,
                    self._settings.execution_worker_lease_ttl_seconds,
                )
                if not renewed:
                    raise RuntimeError("lease renewal failed")
                self._runtime.heartbeat(
                    self._holder_id,
                    last_ws_message_at=latest_ws["at"],
                )
            except Exception:
                try:
                    self._runtime.transition(
                        self._holder_id,
                        "error",
                        error_code="LEASE_LOST",
                    )
                except Exception:
                    pass
                try:
                    self._notifications.emit("observer_lease_lost")
                except Exception:
                    pass
                lease_lost.set()
                return

    def _transition(self, phase: str, **kwargs: object) -> None:
        self._runtime.transition(self._holder_id, phase, **kwargs)

    def _emit(self, code: str) -> None:
        try:
            self._notifications.emit(code)
        except Exception:
            pass

    async def _run_streams(
        self,
        result: ObserverRecoveryResult,
        *,
        stop: asyncio.Event,
        lease_lost: asyncio.Event,
        latest_ws: dict[str, datetime | None],
        recovered_after_failure: bool,
        first_observation: bool,
    ) -> str | None:
        ready: set[int] = set()
        all_connection_ids = {account.connection_id for account in result.accounts}

        def ready_callback(connection_id: int) -> None:
            ready.add(connection_id)
            if ready == all_connection_ids:
                self._transition(
                    "observing",
                    active_runs=result.active_runs,
                    active_contracts=result.active_contracts,
                    rest_failures=0,
                )
                if recovered_after_failure:
                    self._emit("observer_stream_recovered")
                elif first_observation:
                    self._emit("observer_worker_recovered")

        def message_callback(at: datetime) -> None:
            previous = latest_ws["at"]
            if previous is None or at > previous:
                latest_ws["at"] = at

        tasks: list[asyncio.Task[None]] = []
        for account in result.accounts:
            client = self._stream_factory()
            store = MarketSnapshotStore(frozenset(account.contracts))
            tasks.append(
                asyncio.create_task(
                    client.observe(
                        user_id=account.user_id,
                        api_key=account.api_key,
                        api_secret=account.api_secret,
                        contracts=account.contracts,
                        store=store,
                        on_ready=lambda account_id=account.connection_id: ready_callback(
                            account_id
                        ),
                        on_message=message_callback,
                        stop=stop,
                    )
                )
            )
        stop_task = asyncio.create_task(stop.wait())
        lease_task = asyncio.create_task(lease_lost.wait())
        done, _pending = await asyncio.wait(
            {*tasks, stop_task, lease_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if stop_task in done and stop_task.result():
            outcome = None
        elif lease_task in done and lease_task.result():
            outcome = None
        else:
            outcome = "STREAM_DISCONNECTED"
            for task in tasks:
                if task in done:
                    try:
                        task.result()
                    except GateStreamFailure as error:
                        outcome = error.code
                    except Exception:
                        outcome = "STREAM_DISCONNECTED"
                    break
        for task in tasks:
            await _cancel(task)
        await _cancel(stop_task)
        await _cancel(lease_task)
        return outcome

    async def run(self, stop: asyncio.Event) -> None:
        if not isinstance(stop, asyncio.Event):
            raise ValueError("worker stop event is invalid")
        if not self._settings.execution_worker_enabled:
            return
        if not await self._acquire(stop):
            return

        lease_lost = asyncio.Event()
        latest_ws: dict[str, datetime | None] = {"at": None}
        renewal_task: asyncio.Task[None] | None = None
        normal_release = True
        try:
            self._runtime.claim_holder(self._holder_id)
            renewal_task = asyncio.create_task(
                self._renew(stop, lease_lost, latest_ws)
            )
            rest_failures = 0
            reconnect_attempt = 0
            had_stream_failure = False
            observed_once = False
            while not stop.is_set() and not lease_lost.is_set():
                self._transition(
                    "reconciling", rest_failures=rest_failures
                )
                try:
                    result = await self._recovery.recover()
                except ObserverRecoveryError as error:
                    if error.code in _BLOCKING_RECOVERY_CODES:
                        self._emit("observer_recovery_blocked")
                    rest_failures = min(3, rest_failures + 1)
                    self._transition(
                        "paused",
                        rest_failures=rest_failures,
                        error_code=error.code,
                    )
                    if rest_failures == 3:
                        self._emit("observer_rest_failed")
                    if stop.is_set() or lease_lost.is_set():
                        break
                    interrupted = await self._pause(
                        reconnect_delay(reconnect_attempt), stop, lease_lost
                    )
                    reconnect_attempt += 1
                    if interrupted:
                        break
                    continue

                if stop.is_set() or lease_lost.is_set():
                    break
                rest_failures = 0
                recovered_at = self._clock()
                if not isinstance(recovered_at, datetime) or recovered_at.tzinfo is None:
                    raise RuntimeError("worker clock is invalid")
                self._transition(
                    "reconciling",
                    active_runs=result.active_runs,
                    active_contracts=result.active_contracts,
                    rest_failures=0,
                    last_rest_success_at=recovered_at.astimezone(timezone.utc),
                )
                if not result.accounts:
                    self._transition(
                        "observing",
                        active_runs=0,
                        active_contracts=0,
                        rest_failures=0,
                    )
                    if not observed_once:
                        self._emit("observer_worker_recovered")
                        observed_once = True
                    reconnect_attempt = 0
                    if await self._pause(
                        self._settings.execution_worker_recovery_poll_seconds,
                        stop,
                        lease_lost,
                    ):
                        break
                    continue

                failure_code = await self._run_streams(
                    result,
                    stop=stop,
                    lease_lost=lease_lost,
                    latest_ws=latest_ws,
                    recovered_after_failure=had_stream_failure,
                    first_observation=not observed_once,
                )
                observed_once = True
                if stop.is_set() or lease_lost.is_set():
                    break
                if failure_code is None:
                    break
                self._transition(
                    "paused",
                    active_runs=result.active_runs,
                    active_contracts=result.active_contracts,
                    rest_failures=0,
                    error_code=failure_code,
                )
                self._emit("observer_stream_disconnected")
                had_stream_failure = True
                if latest_ws["at"] is not None:
                    reconnect_attempt = 0
                if await self._pause(
                    reconnect_delay(reconnect_attempt), stop, lease_lost
                ):
                    break
                reconnect_attempt += 1
            normal_release = not lease_lost.is_set()
        finally:
            if renewal_task is not None:
                await _cancel(renewal_task)
            if normal_release:
                try:
                    self._leases.release_lease(_LEASE_NAME, self._holder_id)
                finally:
                    try:
                        self._runtime.release_holder(self._holder_id)
                    except Exception:
                        pass


def _default_worker(settings: Settings, database: Database) -> ObserverWorker:
    repository = ExecutionRepository(database)
    secret_box = SecretBox(settings.app_master_key)
    return ObserverWorker(
        settings=settings,
        lease_repository=repository,
        runtime_repository=WorkerRuntimeRepository(database),
        recovery_service=ObserverRecoveryService(
            database,
            secret_box,
            timeout_seconds=settings.gate_timeout_seconds,
        ),
        stream_client_factory=lambda: GateStreamClient(
            acknowledgement_timeout_seconds=(
                settings.execution_worker_ack_timeout_seconds
            ),
            stale_after_seconds=settings.execution_worker_stale_seconds,
            application_ping_interval_seconds=(
                settings.execution_worker_ping_interval_seconds
            ),
        ),
        notification_sink=ObserverNotificationSink(database),
    )


async def run_worker(settings: Settings | None = None) -> int:
    configured = settings or get_settings()
    if not configured.execution_worker_enabled:
        return 0
    database = Database(configured.database_url)
    database.migrate()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_name, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    if configured.execution_mode == "live":
        worker = (
            LiveStrategyWorker(
                settings=configured,
                database=database,
                authority=build_execution_authority(configured),
            )
            if configured.execution_runtime_mode == "legacy_polling"
            else LiveGroupExecutionWorker(
                settings=configured,
                database=database,
                authority=build_execution_authority(configured),
            )
        )
        try:
            await worker.run(stop)
        finally:
            await worker.aclose()
    else:
        await _default_worker(configured, database).run(stop)
    return 0


def main() -> int:
    return asyncio.run(run_worker())


if __name__ == "__main__":
    raise SystemExit(main())
