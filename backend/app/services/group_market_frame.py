"""One durable group-state refresh shared by every consumer of a quote."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from app.models import CrossSymbolAggregateGroup
from app.services.live_market_hub import ExecutableQuote, MarketDataUnavailable


class _Coordinator(Protocol):
    refresh: Callable[[], tuple[CrossSymbolAggregateGroup, ...]]
    active_source_batch_ids: Callable[[], frozenset[int]]


@dataclass(frozen=True, slots=True)
class GroupMarketFrame:
    sequence: int
    groups: tuple[CrossSymbolAggregateGroup, ...]
    blocked_before: frozenset[int]
    blocked_after: frozenset[int]


class GroupMarketFrameCache:
    def __init__(self, coordinator: _Coordinator) -> None:
        if not callable(getattr(coordinator, "refresh", None)) or not callable(
            getattr(coordinator, "active_source_batch_ids", None)
        ):
            raise ValueError("group market frame coordinator is invalid")
        self._coordinator = coordinator
        self._sequence = -1
        self._frame: GroupMarketFrame | None = None

    def for_quote(self, quote: ExecutableQuote) -> GroupMarketFrame:
        if not isinstance(quote, ExecutableQuote):
            raise ValueError("group market frame quote is invalid")
        if quote.sequence < self._sequence:
            raise MarketDataUnavailable("quote sequence moved backwards")
        if quote.sequence != self._sequence:
            before = self._coordinator.active_source_batch_ids()
            groups = self._coordinator.refresh()
            after = self._coordinator.active_source_batch_ids()
            self._frame = GroupMarketFrame(
                quote.sequence,
                groups,
                before,
                after,
            )
            self._sequence = quote.sequence
        assert self._frame is not None
        return self._frame
