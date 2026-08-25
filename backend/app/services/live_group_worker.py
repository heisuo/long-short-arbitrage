"""Event-driven coordinator for one account-scoped multi-symbol strategy group."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
import inspect
from typing import Literal

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_market_hub import LiveMarketHub, MarketDataUnavailable
from app.services.live_symbol_executor import LiveSymbolExecutor


GroupLifecycle = Literal["starting", "running", "paused", "stopped"]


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
        self.group_id = group_id
        self._hub = hub
        self._executors = {item.contract: item for item in rows}
        self._reconcile = reconcile
        self._observe = observe
        self._contracts_changed = contracts_changed
        self._lock = asyncio.Lock()
        self._lifecycle_state: GroupLifecycle = "stopped"
        self._pause_reason: str | None = None
        self._private_task: asyncio.Task[None] | None = None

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

    async def handle_event(self, event: GateStreamEvent) -> None:
        result = await self._hub.publish(event)
        if event.kind == "private":
            return
        if result is None:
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
        stream = self._hub.account_events()
        try:
            async for event in stream:
                if event.contract is None:
                    targets = tuple(self._executors.values())
                else:
                    executor = self._executors.get(event.contract)
                    targets = () if executor is None else (executor,)
                for target in targets:
                    await target.on_private_event(event)
        finally:
            await stream.aclose()

    async def fail_account_private_stream(self, reason: str) -> None:
        if not isinstance(reason, str) or not reason:
            raise ValueError("private stream failure reason is invalid")
        self._hub.mark_disconnected()
        self._pause_reason = reason
        self._lifecycle_state = "paused"
        for executor in tuple(self._executors.values()):
            await executor.isolate()

    async def run(self, stop: asyncio.Event) -> None:
        if not isinstance(stop, asyncio.Event):
            raise ValueError("live group stop event is invalid")
        if self._reconcile is None or self._observe is None:
            raise RuntimeError("live group runtime dependencies are unavailable")
        self._lifecycle_state = "starting"
        await _await_result(self._reconcile())
        self._hub.mark_connected()
        self._private_task = asyncio.create_task(self._dispatch_private())
        observe_task = asyncio.create_task(
            _await_result(self._observe(self.handle_event, stop))
        )
        self._lifecycle_state = "running"
        failed = False
        try:
            done, _pending = await asyncio.wait(
                (observe_task, self._private_task),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if self._private_task in done:
                error = self._private_task.exception()
                if error is not None:
                    raise error
                raise RuntimeError("private account stream consumer stopped")
            await observe_task
        except asyncio.CancelledError:
            raise
        except Exception:
            failed = True
            await self.fail_account_private_stream("private_stream_disconnected")
            raise
        finally:
            observe_task.cancel()
            if self._private_task is not None:
                self._private_task.cancel()
                await asyncio.gather(
                    observe_task, self._private_task, return_exceptions=True
                )
                self._private_task = None
            else:
                await asyncio.gather(observe_task, return_exceptions=True)
            if not failed:
                self._hub.mark_disconnected()
                self._lifecycle_state = "stopped"


__all__ = ["LiveGroupWorker"]
