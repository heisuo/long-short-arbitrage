"""Lossless private-event and coalescing public-quote hub for one Gate account."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import re

from app.services.gate_stream_protocol import GateStreamEvent


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")


class MarketDataUnavailable(RuntimeError):
    """A quote cannot safely be used for an execution decision."""


@dataclass(frozen=True, slots=True)
class ExecutableQuote:
    contract: str
    last: Decimal
    bid: Decimal
    ask: Decimal
    exchange_at: datetime
    received_at: datetime
    sequence: int
    bbo_sequence: int = 0
    trade_exchange_at: datetime | None = None
    book_exchange_at: datetime | None = None
    trade_received_at: datetime | None = None
    book_received_at: datetime | None = None
    updated_received_at: datetime | None = None


@dataclass(slots=True)
class _QuoteState:
    last: Decimal | None = None
    bid: Decimal | None = None
    ask: Decimal | None = None
    trade_exchange_at: datetime | None = None
    book_exchange_at: datetime | None = None
    trade_received_at: datetime | None = None
    book_received_at: datetime | None = None
    updated_received_at: datetime | None = None
    sequence: int = 0
    bbo_sequence: int = 0


def _utc_now() -> datetime:
    return datetime.now(tz=timezone.utc)


class LiveMarketHub:
    """Fan in strict stream events and fan out safe per-contract quote snapshots."""

    def __init__(
        self,
        contracts: set[str] | frozenset[str],
        *,
        stale_after: timedelta,
        private_queue_size: int = 4_096,
        clock: Callable[[], datetime] = _utc_now,
        bbo_decision_source: bool = False,
    ) -> None:
        if (
            not isinstance(contracts, (set, frozenset))
            or not 1 <= len(contracts) <= 1_000
            or any(
                not isinstance(item, str) or _CONTRACT_RE.fullmatch(item) is None
                for item in contracts
            )
        ):
            raise ValueError("market hub contracts are invalid")
        if (
            not isinstance(stale_after, timedelta)
            or not timedelta(0) < stale_after <= timedelta(seconds=60)
        ):
            raise ValueError("market hub stale interval is invalid")
        if type(private_queue_size) is not int or not 1 <= private_queue_size <= 100_000:
            raise ValueError("market hub private queue size is invalid")
        if not callable(clock):
            raise ValueError("market hub clock is invalid")
        if type(bbo_decision_source) is not bool:
            raise ValueError("market hub decision source is invalid")
        self._contracts = frozenset(contracts)
        self._stale_after = stale_after
        self._clock = clock
        self._bbo_decision_source = bbo_decision_source
        self._states = {item: _QuoteState() for item in self._contracts}
        self._conditions = {item: asyncio.Condition() for item in self._contracts}
        self._private: asyncio.Queue[GateStreamEvent] = asyncio.Queue(
            maxsize=private_queue_size
        )
        self._sequence = 0
        self._bbo_sequence = 0
        self._connected = True

    @property
    def contracts(self) -> frozenset[str]:
        return self._contracts

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def private_queue_capacity(self) -> int:
        return self._private.maxsize

    @property
    def private_queue_depth(self) -> int:
        return self._private.qsize()

    @property
    def latest_sequence(self) -> int:
        return self._sequence

    @property
    def latest_bbo_sequence(self) -> int:
        return self._bbo_sequence

    def add_contract(self, contract: str) -> None:
        if not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None:
            raise ValueError("market hub contract is invalid")
        if contract in self._contracts:
            return
        if len(self._contracts) >= 1_000:
            raise ValueError("market hub contract limit is reached")
        self._contracts = self._contracts | {contract}
        self._states[contract] = _QuoteState()
        self._conditions[contract] = asyncio.Condition()

    def _contract(self, contract: str | None) -> str:
        if contract is None or contract not in self._contracts:
            raise MarketDataUnavailable("event contract is not subscribed")
        return contract

    def _now(self) -> datetime:
        result = self._clock()
        if not isinstance(result, datetime) or result.tzinfo is None:
            raise MarketDataUnavailable("market clock is invalid")
        return result.astimezone(timezone.utc)

    def _quote(self, contract: str, state: _QuoteState) -> ExecutableQuote | None:
        if (
            state.bid is None
            or state.ask is None
            or state.book_exchange_at is None
            or state.book_received_at is None
        ):
            return None
        if self._bbo_decision_source:
            last = (state.bid + state.ask) / Decimal("2")
            exchange_at = state.book_exchange_at
            received_at = state.book_received_at
            updated_received_at = state.book_received_at
        else:
            if (
                state.last is None
                or state.trade_exchange_at is None
                or state.trade_received_at is None
            ):
                return None
            last = state.last
            # The conservative combined timestamp prevents either component
            # from making a half-stale quote look newer than it is.  Keep the
            # component proofs as well so execution gates can validate both.
            exchange_at = min(state.trade_exchange_at, state.book_exchange_at)
            received_at = min(state.trade_received_at, state.book_received_at)
            updated_received_at = state.updated_received_at
        return ExecutableQuote(
            contract=contract,
            last=last,
            bid=state.bid,
            ask=state.ask,
            exchange_at=exchange_at,
            received_at=received_at,
            sequence=state.sequence,
            trade_exchange_at=state.trade_exchange_at,
            book_exchange_at=state.book_exchange_at,
            trade_received_at=state.trade_received_at,
            book_received_at=state.book_received_at,
            updated_received_at=updated_received_at,
            bbo_sequence=state.bbo_sequence,
        )

    async def publish(self, event: GateStreamEvent) -> ExecutableQuote | None:
        if not isinstance(event, GateStreamEvent):
            raise MarketDataUnavailable("stream event is invalid")
        if event.kind == "private":
            if event.contract is not None:
                self._contract(event.contract)
            await self._private.put(event)
            return None
        if event.kind not in {"trade", "book_ticker"}:
            return None

        contract = self._contract(event.contract)
        condition = self._conditions[contract]
        async with condition:
            state = self._states[contract]
            received_at = event.received_at or self._now()
            if not isinstance(received_at, datetime) or received_at.tzinfo is None:
                raise MarketDataUnavailable("event receipt time is invalid")
            received_at = received_at.astimezone(timezone.utc)
            if event.kind == "trade":
                if event.price is None or event.price <= 0:
                    raise MarketDataUnavailable("trade event is not executable")
                if (
                    state.trade_exchange_at is not None
                    and event.occurred_at < state.trade_exchange_at
                ):
                    return None
                if (
                    state.trade_exchange_at is not None
                    and event.occurred_at == state.trade_exchange_at
                    and event.price == state.last
                ):
                    return None
                state.last = event.price
                state.trade_exchange_at = event.occurred_at
                state.trade_received_at = received_at
                state.updated_received_at = received_at
                if self._bbo_decision_source:
                    return None
            else:
                try:
                    bid = event.payload["bid"]
                    ask = event.payload["ask"]
                except KeyError:
                    raise MarketDataUnavailable("book event is incomplete") from None
                if (
                    not isinstance(bid, Decimal)
                    or not isinstance(ask, Decimal)
                    or bid <= 0
                    or ask <= 0
                    or bid > ask
                ):
                    raise MarketDataUnavailable("book event is not executable")
                if (
                    state.book_exchange_at is not None
                    and event.occurred_at < state.book_exchange_at
                ):
                    return None
                # This is the canonical decision sequence shared with the Rust
                # Gate decoder.  Every valid, subscribed BBO advances it, even
                # when the business quote is an exact duplicate and is later
                # coalesced away by this hub.
                self._bbo_sequence += 1
                state.bbo_sequence = self._bbo_sequence
                if (
                    state.book_exchange_at is not None
                    and event.occurred_at == state.book_exchange_at
                    and bid == state.bid
                    and ask == state.ask
                ):
                    return None
                state.bid = bid
                state.ask = ask
                state.book_exchange_at = event.occurred_at
                state.book_received_at = received_at
                state.updated_received_at = received_at
            self._sequence += 1
            state.sequence = self._sequence
            result = self._quote(contract, state)
            condition.notify_all()
            return result

    def quote(self, contract: str) -> ExecutableQuote | None:
        canonical = self._contract(contract)
        return self._quote(canonical, self._states[canonical])

    async def wait_for_contract(
        self, contract: str, after_sequence: int
    ) -> ExecutableQuote:
        canonical = self._contract(contract)
        if type(after_sequence) is not int or after_sequence < 0:
            raise ValueError("quote sequence is invalid")
        condition = self._conditions[canonical]
        async with condition:
            while True:
                quote = self._quote(canonical, self._states[canonical])
                if quote is not None and quote.sequence > after_sequence:
                    return quote
                await condition.wait()

    async def account_events(self) -> AsyncIterator[GateStreamEvent]:
        while True:
            yield await self._private.get()

    async def next_account_event(self) -> GateStreamEvent:
        return await self._private.get()

    def account_event_done(self) -> None:
        self._private.task_done()

    async def join_account_events(self) -> None:
        await self._private.join()

    def mark_connected(self) -> None:
        self._connected = True

    def mark_disconnected(self) -> None:
        self._connected = False

    def assert_fresh(
        self, contracts: Iterable[str], *, now: datetime | None = None
    ) -> None:
        if not self._connected:
            raise MarketDataUnavailable("market stream is disconnected")
        checked_at = self._now() if now is None else now
        if not isinstance(checked_at, datetime) or checked_at.tzinfo is None:
            raise ValueError("freshness timestamp is invalid")
        checked_at = checked_at.astimezone(timezone.utc)
        requested = tuple(contracts)
        if not requested:
            raise ValueError("freshness contract set is empty")
        cutoff = checked_at - self._stale_after
        for item in requested:
            contract = self._contract(item)
            state = self._states[contract]
            if self._quote(contract, state) is None:
                raise MarketDataUnavailable(f"market quote is incomplete for {contract}")
            if state.book_received_at is None or state.book_received_at < cutoff:
                raise MarketDataUnavailable(f"market quote is stale for {contract}")
            if (
                not self._bbo_decision_source
                and (
                    state.trade_received_at is None
                    or state.trade_received_at < cutoff
                )
            ):
                raise MarketDataUnavailable(f"market quote is stale for {contract}")
