"""Event-driven coordinator for one account-scoped multi-symbol strategy group."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
import inspect
from typing import Literal

from app.services.gate_stream_client import (
    GateStreamFailure,
    exception_diagnostic_code,
)
from app.services.gate_stream_protocol import GateStreamEvent
from app.services.execution_fence import ExecutionFence
from app.services.live_market_hub import LiveMarketHub, MarketDataUnavailable
from app.services.live_symbol_executor import LiveSymbolExecutor
from app.services.market_event_pump import MarketEventPump


GroupLifecycle = Literal["starting", "running", "paused", "stopped"]


class LiveGroupCleanupTimeout(RuntimeError):
    """A prior stream generation still owns tasks and must not reconnect."""


async def _await_result(value: object) -> object:
    if inspect.isawaitable(value):
        return await value
    return value


class LiveGroupWorker:
    def __init__(
        self,
        *,
        group_id: int,
        hub: LiveMarketHub,
        executors: Iterable[LiveSymbolExecutor],
        reconcile: Callable[[], object] | None = None,
        observe: Callable[
            [Callable[[GateStreamEvent], Awaitable[None]], asyncio.Event],
            object,
        ]
        | None = None,
        contracts_changed: Callable[[frozenset[str]], object] | None = None,
        private_event_capacity: int = 4_096,
        private_drain_timeout_seconds: float = 5.0,
        execution_fence: ExecutionFence | None = None,
        public_decisions_enabled: bool = True,
        bbo_decisions_only: bool = False,
        private_stage_audit: Callable[[tuple[object, ...]], object] | None = None,
        private_stage_finalize: Callable[
            [GateStreamEvent, tuple[object, ...]], object
        ]
        | None = None,
    ) -> None:
        if type(group_id) is not int or group_id <= 0:
            raise ValueError("live group identity is invalid")
        if not isinstance(hub, LiveMarketHub):
            raise ValueError("live group market hub is invalid")
        rows = tuple(executors)
        if any(not isinstance(item, LiveSymbolExecutor) for item in rows):
            raise ValueError("live group executor is invalid")
        contracts = [item.contract for item in rows]
        if len(set(contracts)) != len(contracts) or any(
            item not in hub.contracts for item in contracts
        ):
            raise ValueError("live group executor contracts are invalid")
        if reconcile is not None and not callable(reconcile):
            raise ValueError("live group reconciliation is invalid")
        if observe is not None and not callable(observe):
            raise ValueError("live group stream runner is invalid")
        if contracts_changed is not None and not callable(contracts_changed):
            raise ValueError("live group contract-change handler is invalid")
        if (
            type(private_event_capacity) is not int
            or not 1 <= private_event_capacity <= 100_000
        ):
            raise ValueError("live group private event capacity is invalid")
        if (
            not isinstance(private_drain_timeout_seconds, (int, float))
            or isinstance(private_drain_timeout_seconds, bool)
            or not 0.01 <= float(private_drain_timeout_seconds) <= 60
        ):
            raise ValueError("live group private drain timeout is invalid")
        if execution_fence is not None and not isinstance(
            execution_fence, ExecutionFence
        ):
            raise ValueError("live group execution fence is invalid")
        if (
            type(public_decisions_enabled) is not bool
            or type(bbo_decisions_only) is not bool
        ):
            raise ValueError("live group public decision mode is invalid")
        if (private_stage_audit is None) != (private_stage_finalize is None) or (
            private_stage_audit is not None
            and (
                not callable(private_stage_audit)
                or not callable(private_stage_finalize)
            )
        ):
            raise ValueError("live group private stage coordination is invalid")
        self.group_id = group_id
        self._hub = hub
        self._executors = {item.contract: item for item in rows}
        self._reconcile = reconcile
        self._observe = observe
        self._contracts_changed = contracts_changed
        self._private_event_capacity = private_event_capacity
        self._private_drain_timeout_seconds = float(
            private_drain_timeout_seconds
        )
        self._lock = asyncio.Lock()
        self._execution_barrier = asyncio.Lock()
        self._lifecycle_state: GroupLifecycle = "stopped"
        self._pause_reason: str | None = None
        self._private_task: asyncio.Task[None] | None = None
        self._public_task: asyncio.Task[None] | None = None
        self._private_ingress_task: asyncio.Task[None] | None = None
        self._poison_reason: str | None = None
        self._execution_fence = execution_fence or ExecutionFence()
        self._public_decisions_enabled = public_decisions_enabled
        self._bbo_decisions_only = bbo_decisions_only
        self._private_stage_audit = private_stage_audit
        self._private_stage_finalize = private_stage_finalize
        self._shutdown_pending_tasks: set[asyncio.Task[object]] = set()

    @property
    def lifecycle_state(self) -> GroupLifecycle:
        return self._lifecycle_state

    @property
    def pause_reason(self) -> str | None:
        return self._pause_reason

    async def add_symbol(self, executor: LiveSymbolExecutor) -> None:
        if not isinstance(executor, LiveSymbolExecutor):
            raise ValueError("live group executor is invalid")
        async with self._lock:
            if executor.contract in self._executors:
                raise ValueError("live group contract already exists")
            if executor.lifecycle_state != "stopped":
                raise ValueError("new live group symbol must be stopped")
            self._hub.add_contract(executor.contract)
            self._executors[executor.contract] = executor
            if self._contracts_changed is not None:
                await _await_result(self._contracts_changed(self._hub.contracts))

    async def start_symbol(self, contract: str) -> None:
        async with self._lock:
            try:
                executor = self._executors[contract]
            except KeyError:
                raise ValueError("live group symbol does not exist") from None
        await executor.start()

    async def synchronize_market_engine(self, recovery: Callable[[], object]) -> None:
        """Freeze public/private execution callbacks through a Rust resnapshot."""

        if not callable(recovery):
            raise ValueError("market engine recovery callback is invalid")
        async with self._execution_barrier:
            await _await_result(recovery())

    async def handle_event(self, event: GateStreamEvent) -> None:
        result = await self._hub.publish(event)
        if event.kind == "private":
            return
        if (
            result is None
            or not self._public_decisions_enabled
            or (self._bbo_decisions_only and event.kind != "book_ticker")
        ):
            return
        try:
            self._hub.assert_fresh((result.contract,))
            executor = self._executors.get(result.contract)
            if executor is not None:
                await executor.on_quote(result)
            for source_executor in tuple(self._executors.values()):
                await source_executor.on_cross_quote(result)
        except MarketDataUnavailable:
            # A thinly traded contract can have a fresh BBO while its latest
            # trade is older than the execution window (or become stale while
            # a decision is being built).  That is a skipped tick, not a WS or
            # private-account stream failure.
            return

    async def _dispatch_private(self) -> None:
        while True:
            if self._poison_reason is not None:
                raise GateStreamFailure(self._poison_reason)
            event = await self._hub.next_account_event()
            try:
                if event.channel == "futures.balances":
                    continue
                async with self._execution_barrier:
                    try:
                        if event.contract is None:
                            targets = tuple(self._executors.values())
                        else:
                            executor = self._executors.get(event.contract)
                            targets = () if executor is None else (executor,)
                        stages = tuple(
                            [
                                await target.on_private_event(event)
                                for target in targets
                            ]
                        )
                        if self._private_stage_audit is not None:
                            if not stages or any(stage is None for stage in stages):
                                raise RuntimeError(
                                    "private event stage result is incomplete"
                                )
                            await _await_result(
                                self._private_stage_audit(stages)
                            )
                            await _await_result(
                                self._private_stage_finalize(event, stages)
                            )
                    except asyncio.CancelledError:
                        raise
                    except GateStreamFailure as error:
                        self._poison(error.code)
                        raise
                    except Exception as error:
                        self._poison("PRIVATE_EVENT_CONSUMER")
                        raise GateStreamFailure(
                            "PRIVATE_EVENT_CONSUMER",
                            diagnostic_code=exception_diagnostic_code(error),
                        ) from None
            finally:
                self._hub.account_event_done()
            if self._poison_reason is not None:
                raise GateStreamFailure(self._poison_reason)

    async def _dispatch_public(self, pump: MarketEventPump) -> None:
        while True:
            event = await pump.next_public()
            try:
                await pump.join_private()
                await self._hub.join_account_events()
                async with self._execution_barrier:
                    if self._poison_reason is not None:
                        raise GateStreamFailure(self._poison_reason)
                    await self.handle_event(event)
            finally:
                pump.public_done()

    async def _forward_private(self, pump: MarketEventPump) -> None:
        while True:
            event = await pump.next_private()
            try:
                try:
                    await self._hub.publish(event)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._poison("PRIVATE_INGRESS_CONSUMER")
                    raise
            finally:
                pump.private_done()

    async def _drain_private(self, pump: MarketEventPump) -> None:
        if self._public_task is not None:
            await self._cancel_tasks_bounded((self._public_task,))
        await pump.join_private()
        await self._hub.join_account_events()

    def _poison(self, reason: str) -> None:
        if self._poison_reason is None:
            self._poison_reason = reason
        self._execution_fence.poison(reason)

    def _retain_pending_tasks(
        self, tasks: tuple[asyncio.Task[object], ...]
    ) -> None:
        def consume(task: asyncio.Task[object]) -> None:
            self._shutdown_pending_tasks.discard(task)
            if not task.cancelled():
                task.exception()

        for task in tasks:
            self._shutdown_pending_tasks.add(task)
            task.add_done_callback(consume)

    async def _cancel_tasks_bounded(
        self, tasks: tuple[asyncio.Task[object], ...]
    ) -> tuple[asyncio.Task[object], ...]:
        if not tasks:
            return ()
        for task in tasks:
            task.cancel()
        done, pending = await asyncio.wait(
            tasks, timeout=self._private_drain_timeout_seconds
        )
        if pending:
            for task in pending:
                task.cancel()
            second_done, pending = await asyncio.wait(
                pending, timeout=self._private_drain_timeout_seconds
            )
            done.update(second_done)
        for task in done:
            if not task.cancelled():
                task.exception()
        return tuple(task for task in tasks if task in pending)

    async def fail_account_private_stream(self, reason: str) -> None:
        if not isinstance(reason, str) or not reason:
            raise ValueError("private stream failure reason is invalid")
        self._poison(reason)
        self._hub.mark_disconnected()
        self._pause_reason = reason
        self._lifecycle_state = "paused"
        for executor in tuple(self._executors.values()):
            executor.emergency_isolate()

    async def run(self, stop: asyncio.Event) -> None:
        if not isinstance(stop, asyncio.Event):
            raise ValueError("live group stop event is invalid")
        if self._reconcile is None or self._observe is None:
            raise RuntimeError("live group runtime dependencies are unavailable")
        if self._shutdown_pending_tasks or any(
            task is not None
            for task in (
                self._private_task,
                self._public_task,
                self._private_ingress_task,
            )
        ):
            raise LiveGroupCleanupTimeout("prior live group tasks are still active")
        self._execution_fence.assert_open()
        self._lifecycle_state = "starting"
        self._poison_reason = None
        await _await_result(self._reconcile())
        self._hub.mark_connected()
        pump = MarketEventPump(private_capacity=self._private_event_capacity)
        self._private_task = asyncio.create_task(self._dispatch_private())
        self._public_task = asyncio.create_task(self._dispatch_public(pump))
        self._private_ingress_task = asyncio.create_task(
            self._forward_private(pump)
        )
        observe_task = asyncio.create_task(
            _await_result(self._observe(pump.offer, stop))
        )
        self._lifecycle_state = "running"
        failed = False
        drain_task: asyncio.Task[None] | None = None
        try:
            done, _pending = await asyncio.wait(
                (
                    observe_task,
                    self._private_task,
                    self._public_task,
                    self._private_ingress_task,
                ),
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task, code in (
                (self._private_task, "PRIVATE_EVENT_CONSUMER"),
                (self._public_task, "PUBLIC_EVENT_CONSUMER"),
                (self._private_ingress_task, "PRIVATE_INGRESS_CONSUMER"),
            ):
                if task in done:
                    error = task.exception()
                    if error is not None:
                        if isinstance(error, GateStreamFailure):
                            raise error
                        raise GateStreamFailure(
                            code,
                            diagnostic_code=exception_diagnostic_code(error),
                        ) from None
                    raise GateStreamFailure(code)
            try:
                await observe_task
            except GateStreamFailure:
                raise
            except Exception as error:
                raise GateStreamFailure(
                    "STREAM_CALLBACK",
                    diagnostic_code=exception_diagnostic_code(error),
                ) from None
            await self._drain_private(pump)
        except asyncio.CancelledError:
            await self._cancel_tasks_bounded((observe_task,))
            drain_task = asyncio.create_task(self._drain_private(pump))
            try:
                await asyncio.shield(
                    asyncio.wait_for(
                        drain_task,
                        timeout=self._private_drain_timeout_seconds,
                    )
                )
            except TimeoutError:
                failed = True
                await self.fail_account_private_stream("PRIVATE_DRAIN_TIMEOUT")
            raise
        except GateStreamFailure as error:
            failed = True
            await self.fail_account_private_stream(error.code)
            raise
        except Exception as error:
            failed = True
            await self.fail_account_private_stream("GROUP_EVENT_CONSUMER")
            raise GateStreamFailure(
                "GROUP_EVENT_CONSUMER",
                diagnostic_code=exception_diagnostic_code(error),
            ) from None
        finally:
            self._poison(self._poison_reason or "GROUP_STOPPED")
            consumers = tuple(
                task
                for task in (
                    self._private_task,
                    self._public_task,
                    self._private_ingress_task,
                )
                if task is not None
            )
            cleanup_tasks = (
                observe_task,
                *consumers,
                *((drain_task,) if drain_task is not None else ()),
            )
            pending = await self._cancel_tasks_bounded(cleanup_tasks)
            if pending:
                failed = True
                await self.fail_account_private_stream("GROUP_CLEANUP_TIMEOUT")
                self._retain_pending_tasks(pending)
            else:
                self._private_task = None
                self._public_task = None
                self._private_ingress_task = None
            if not failed:
                self._hub.mark_disconnected()
                self._lifecycle_state = "stopped"
            if pending:
                raise LiveGroupCleanupTimeout(
                    "live group cleanup exceeded its bounded deadline"
                )


__all__ = ["LiveGroupCleanupTimeout", "LiveGroupWorker"]
