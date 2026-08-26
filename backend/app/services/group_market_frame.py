"""One durable group-state refresh shared by every consumer of a quote."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Protocol

from app.models import CrossSymbolAggregateGroup
from app.services.cross_symbol_price_index import CrossSymbolPriceIndex
from app.services.live_market_hub import ExecutableQuote, MarketDataUnavailable


class _Coordinator(Protocol):
    refresh: Callable[[], tuple[CrossSymbolAggregateGroup, ...]]
    active_source_batch_ids: Callable[[], frozenset[int]]


PriceBoundaries = Mapping[str, tuple[tuple[str, Decimal], ...]]


@dataclass(frozen=True, slots=True)
class GroupMarketFrame:
    sequence: int
    groups: tuple[CrossSymbolAggregateGroup, ...]
    blocked_before: frozenset[int]
    blocked_after: frozenset[int]


class GroupMarketFrameCache:
    def __init__(
        self,
        coordinator: _Coordinator,
        *,
        price_index: CrossSymbolPriceIndex | None = None,
        refresh_interval: timedelta = timedelta(0),
    ) -> None:
        if not callable(getattr(coordinator, "refresh", None)) or not callable(
            getattr(coordinator, "active_source_batch_ids", None)
        ):
            raise ValueError("group market frame coordinator is invalid")
        self._coordinator = coordinator
        self._price_index = price_index
        if not isinstance(refresh_interval, timedelta) or not (
            timedelta(0) <= refresh_interval <= timedelta(seconds=60)
        ):
            raise ValueError("group market frame refresh interval is invalid")
        self._refresh_interval = refresh_interval
        self._sequence = -1
        self._frame: GroupMarketFrame | None = None
        self._last_refresh_at: datetime | None = None
        self._boundaries: dict[str, tuple[tuple[str, Decimal], ...]] = {}
        self._last_close_prices: dict[tuple[str, str], Decimal] = {}
        self._invalidated = False

    @staticmethod
    def _close_price(quote: ExecutableQuote, side: str) -> Decimal:
        if side == "long":
            return quote.bid
        if side == "short":
            return quote.ask
        raise ValueError("group market boundary side is invalid")

    def _crossed_boundary(self, quote: ExecutableQuote) -> bool:
        crossed = False
        for side, boundary in self._boundaries.get(quote.contract, ()):
            current = self._close_price(quote, side)
            prior = self._last_close_prices.get((quote.contract, side))
            if prior is not None:
                prior_losing = prior < boundary if side == "long" else prior > boundary
                current_losing = (
                    current < boundary if side == "long" else current > boundary
                )
                crossed = crossed or prior_losing != current_losing
            self._last_close_prices[(quote.contract, side)] = current
        return crossed

    def _load_boundaries(self) -> None:
        provider = getattr(self._coordinator, "price_boundaries", None)
        raw = {} if not callable(provider) else provider()
        if not isinstance(raw, Mapping):
            raise ValueError("group market price boundaries are invalid")
        loaded: dict[str, tuple[tuple[str, Decimal], ...]] = {}
        for contract, rows in raw.items():
            if not isinstance(contract, str) or not isinstance(rows, tuple):
                raise ValueError("group market price boundaries are invalid")
            normalized: list[tuple[str, Decimal]] = []
            for row in rows:
                if (
                    not isinstance(row, tuple)
                    or len(row) != 2
                    or row[0] not in {"long", "short"}
                    or not isinstance(row[1], Decimal)
                    or not row[1].is_finite()
                    or row[1] <= 0
                ):
                    raise ValueError("group market price boundary is invalid")
                normalized.append((row[0], row[1]))
            loaded[contract] = tuple(normalized)
        self._boundaries = loaded

    def _load_boundary_prices(self) -> None:
        provider = getattr(self._coordinator, "boundary_close_prices", None)
        raw = {} if not callable(provider) else provider()
        if not isinstance(raw, Mapping):
            raise ValueError("group market boundary prices are invalid")
        loaded: dict[tuple[str, str], Decimal] = {}
        for key, price in raw.items():
            if (
                not isinstance(key, tuple)
                or len(key) != 2
                or not isinstance(key[0], str)
                or key[1] not in {"long", "short"}
                or not isinstance(price, Decimal)
                or not price.is_finite()
                or price <= 0
            ):
                raise ValueError("group market boundary price is invalid")
            loaded[(key[0], key[1])] = price
        self._last_close_prices = loaded

    @staticmethod
    def _event_received_at(quote: ExecutableQuote) -> datetime:
        value = quote.updated_received_at or quote.received_at
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise MarketDataUnavailable("quote receipt time is invalid")
        return value

    def invalidate(self) -> None:
        self._invalidated = True

    def for_quote(self, quote: ExecutableQuote) -> GroupMarketFrame:
        if not isinstance(quote, ExecutableQuote):
            raise ValueError("group market frame quote is invalid")
        if quote.sequence < self._sequence:
            raise MarketDataUnavailable("quote sequence moved backwards")
        if quote.sequence != self._sequence:
            event_received_at = self._event_received_at(quote)
            if (
                self._last_refresh_at is not None
                and event_received_at < self._last_refresh_at
            ):
                raise MarketDataUnavailable("quote receipt time moved backwards")
            boundary_crossed = self._crossed_boundary(quote)
            refresh_due = (
                self._invalidated
                or boundary_crossed
                or self._frame is None
                or self._last_refresh_at is None
                or self._refresh_interval == timedelta(0)
                or event_received_at - self._last_refresh_at
                >= self._refresh_interval
            )
            if not refresh_due:
                self._sequence = quote.sequence
                assert self._frame is not None
                return self._frame
            before = self._coordinator.active_source_batch_ids()
            groups = self._coordinator.refresh()
            after = self._coordinator.active_source_batch_ids()
            if self._price_index is not None:
                self._price_index.replace(groups)
            self._load_boundaries()
            self._load_boundary_prices()
            self._crossed_boundary(quote)
            self._frame = GroupMarketFrame(
                quote.sequence,
                groups,
                before,
                after,
            )
            self._sequence = quote.sequence
            self._last_refresh_at = event_received_at
            self._invalidated = False
        assert self._frame is not None
        return self._frame
