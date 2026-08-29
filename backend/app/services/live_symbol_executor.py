"""One serial execution lane for one contract in a live strategy group."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
import inspect
import re
import time
from typing import Literal

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import MarketSignal


SymbolLifecycle = Literal["stopped", "running", "exit_only", "isolated"]
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")


async def _await_result(value: object) -> object:
    if inspect.isawaitable(value):
        return await value
    return value


class LiveSymbolExecutor:
    def __init__(
        self,
        *,
        contract: str,
        decide: Callable[
            [ExecutableQuote], Iterable[MarketSignal] | Awaitable[Iterable[MarketSignal]]
        ],
        submit_market: Callable[[MarketSignal], object],
        apply_private: Callable[[GateStreamEvent], object] | None = None,
        cross_market_change: Callable[[ExecutableQuote], object] | None = None,
        startup: Callable[[], object] | None = None,
        close_all: Callable[[], object] | None = None,
        is_settled: Callable[[], bool] | None = None,
        should_review: Callable[[ExecutableQuote], object] | None = None,
        review_clock: Callable[[], float] | None = None,
        safety_review_seconds: float = 0.1,
    ) -> None:
        if not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None:
            raise ValueError("symbol executor contract is invalid")
        if not callable(decide) or not callable(submit_market):
            raise ValueError("symbol executor dependencies are invalid")
        if apply_private is not None and not callable(apply_private):
            raise ValueError("symbol private handler is invalid")
        if cross_market_change is not None and not callable(cross_market_change):
            raise ValueError("cross-symbol market handler is invalid")
        if startup is not None and not callable(startup):
            raise ValueError("symbol startup handler is invalid")
        if close_all is not None and not callable(close_all):
            raise ValueError("symbol close handler is invalid")
        if is_settled is not None and not callable(is_settled):
            raise ValueError("symbol settlement predicate is invalid")
        if should_review is not None and not callable(should_review):
            raise ValueError("symbol review candidate is invalid")
        if review_clock is not None and not callable(review_clock):
            raise ValueError("symbol review clock is invalid")
        if (
            not isinstance(safety_review_seconds, (int, float))
            or isinstance(safety_review_seconds, bool)
            or not 0.01 <= float(safety_review_seconds) <= 60
        ):
            raise ValueError("symbol safety review interval is invalid")
        self.contract = contract
        self._decide = decide
        self._submit_market = submit_market
        self._apply_private = apply_private
        self._cross_market_change = cross_market_change
        self._startup = startup
        self._close_all = close_all
        self._is_settled = is_settled
        self._should_review = should_review
        self._review_clock = review_clock or time.monotonic
        self._safety_review_seconds = float(safety_review_seconds)
        self._lock = asyncio.Lock()
        self._lifecycle_state: SymbolLifecycle = "stopped"
        self._last_quote_sequence = 0
        self._quote_sequences: list[int] = []
        self._last_review_at: float | None = None

    @property
    def lifecycle_state(self) -> SymbolLifecycle:
        return self._lifecycle_state

    @property
    def quote_sequences(self) -> list[int]:
        return list(self._quote_sequences)

    async def start(self) -> None:
        async with self._lock:
            if self._lifecycle_state == "running":
                return
            if self._startup is not None:
                await _await_result(self._startup())
            self._lifecycle_state = "running"

    async def request_exit_only(self) -> None:
        async with self._lock:
            if self._lifecycle_state not in {"running", "exit_only"}:
                raise RuntimeError("symbol is not running")
            self._lifecycle_state = "exit_only"

    async def request_close(self) -> None:
        async with self._lock:
            if self._lifecycle_state == "stopped":
                return
            if self._close_all is None:
                raise RuntimeError("symbol close handler is unavailable")
            self._lifecycle_state = "isolated"
            await _await_result(self._close_all())
            self._lifecycle_state = "stopped"

    async def isolate(self) -> None:
        async with self._lock:
            self._lifecycle_state = "isolated"

    def emergency_isolate(self) -> None:
        """Latch isolation without waiting behind a failed in-flight handler."""

        self._lifecycle_state = "isolated"

    async def on_quote(self, quote: ExecutableQuote) -> None:
        if not isinstance(quote, ExecutableQuote) or quote.contract != self.contract:
            raise ValueError("symbol quote does not match executor")
        async with self._lock:
            if self._settled():
                return
            if self._lifecycle_state not in {"running", "exit_only"}:
                return
            if quote.sequence <= self._last_quote_sequence:
                return
            if self._should_review is not None:
                review = await _await_result(self._should_review(quote))
                if type(review) is not bool:
                    raise RuntimeError("symbol review candidate must be a boolean")
                now = self._review_clock()
                if not isinstance(now, (int, float)) or isinstance(now, bool):
                    raise RuntimeError("symbol review clock is invalid")
                now = float(now)
                if self._last_review_at is not None and now < self._last_review_at:
                    raise RuntimeError("symbol review clock moved backwards")
                due = (
                    self._last_review_at is None
                    or now - self._last_review_at >= self._safety_review_seconds
                )
                if not review and not due:
                    self._last_quote_sequence = quote.sequence
                    self._quote_sequences.append(quote.sequence)
                    return
            result = await _await_result(self._decide(quote))
            if not isinstance(result, Iterable):
                raise RuntimeError("symbol decision result is invalid")
            signals = tuple(result)
            if any(not isinstance(item, MarketSignal) for item in signals):
                raise RuntimeError("symbol decision contains invalid signal")
            if (
                self._settled()
                or self._lifecycle_state not in {"running", "exit_only"}
            ):
                self._last_quote_sequence = quote.sequence
                self._quote_sequences.append(quote.sequence)
                return
            for item in signals:
                if self._lifecycle_state not in {"running", "exit_only"}:
                    break
                if self._lifecycle_state == "exit_only" and not item.reduce_only:
                    continue
                await _await_result(self._submit_market(item))
            if self._should_review is not None:
                self._last_review_at = now
            self._last_quote_sequence = quote.sequence
            self._quote_sequences.append(quote.sequence)

    async def on_private_event(self, event: GateStreamEvent) -> object:
        if (
            not isinstance(event, GateStreamEvent)
            or event.kind != "private"
            or event.contract not in {None, self.contract}
        ):
            raise ValueError("private event does not match executor")
        async with self._lock:
            if self._settled():
                return None
            if self._apply_private is not None:
                return await _await_result(self._apply_private(event))
            return None

    async def on_cross_quote(self, quote: ExecutableQuote) -> None:
        if not isinstance(quote, ExecutableQuote):
            raise ValueError("cross-symbol quote is invalid")
        async with self._lock:
            if (
                not self._settled()
                and self._lifecycle_state in {"running", "exit_only"}
                and self._cross_market_change is not None
            ):
                await _await_result(self._cross_market_change(quote))

    def _settled(self) -> bool:
        if self._is_settled is None:
            return False
        value = self._is_settled()
        if type(value) is not bool:
            raise RuntimeError("symbol settlement predicate is invalid")
        return value


__all__ = ["LiveSymbolExecutor", "SymbolLifecycle"]
