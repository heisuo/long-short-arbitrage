"""Pure local crossing logic that converts tracked thresholds into market signals."""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Literal

from app.domain.execution.types import Side
from app.services.live_market_hub import ExecutableQuote


TriggerRule = Literal["gte", "lte"]


@dataclass(frozen=True, slots=True)
class MarketSignal:
    purpose: str
    side: Side
    quantity: Decimal
    reduce_only: bool
    layer_no: int
    entitlement_carry_after_fill: Decimal | None = None
    allocation_mode: str | None = None
    base_allocation_quantity: Decimal | None = None
    reference_version: int | None = None
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    cross_aggregate_group_version: int | None = None

    def __post_init__(self) -> None:
        if self.purpose not in {
            "initial",
            "replenishment",
            "base_refill",
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }:
            raise ValueError("market signal purpose is invalid")
        if not isinstance(self.side, Side):
            raise TypeError("market signal side is invalid")
        if (
            not isinstance(self.quantity, Decimal)
            or not self.quantity.is_finite()
            or self.quantity <= 0
        ):
            raise ValueError("market signal quantity is invalid")
        if type(self.reduce_only) is not bool:
            raise TypeError("market signal reduce-only flag is invalid")
        if type(self.layer_no) is not int or self.layer_no < 0:
            raise ValueError("market signal layer is invalid")
        if self.purpose in {
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        } and not self.reduce_only:
            raise ValueError("market close signal must be reduce-only")
        if self.purpose in {"initial", "replenishment", "base_refill"} and self.reduce_only:
            raise ValueError("market open signal cannot be reduce-only")


@dataclass(frozen=True, slots=True)
class LocalTriggerState:
    trigger_price: Decimal
    trigger_rule: TriggerRule
    signal: MarketSignal
    waiting_for_recross: bool = False
    recross_ready: bool = False
    triggered: bool = False

    def __post_init__(self) -> None:
        if (
            not isinstance(self.trigger_price, Decimal)
            or not self.trigger_price.is_finite()
            or self.trigger_price <= 0
        ):
            raise ValueError("local trigger price is invalid")
        if self.trigger_rule not in {"gte", "lte"}:
            raise ValueError("local trigger rule is invalid")
        if not isinstance(self.signal, MarketSignal):
            raise TypeError("local trigger signal is invalid")
        if any(
            type(item) is not bool
            for item in (
                self.waiting_for_recross,
                self.recross_ready,
                self.triggered,
            )
        ):
            raise TypeError("local trigger flags are invalid")
        if self.recross_ready and not self.waiting_for_recross:
            raise ValueError("recross-ready trigger must be waiting")


@dataclass(frozen=True, slots=True)
class LocalTriggerDecision:
    state: LocalTriggerState
    market_signal: MarketSignal | None = None
    price_order: None = None

    @property
    def waiting_for_recross(self) -> bool:
        return self.state.waiting_for_recross


class LocalTriggerEngine:
    def __init__(
        self,
        *,
        max_reconnect_overshoot: Decimal = Decimal("0.01"),
        max_execution_slippage: Decimal = Decimal("0.01"),
        side_aware_open_prices: bool = False,
    ) -> None:
        if (
            not isinstance(max_reconnect_overshoot, Decimal)
            or not max_reconnect_overshoot.is_finite()
            or not Decimal("0") <= max_reconnect_overshoot <= Decimal("0.25")
        ):
            raise ValueError("reconnect overshoot is invalid")
        if (
            not isinstance(max_execution_slippage, Decimal)
            or not max_execution_slippage.is_finite()
            or not Decimal("0") <= max_execution_slippage <= Decimal("0.05")
            or type(side_aware_open_prices) is not bool
        ):
            raise ValueError("local trigger configuration is invalid")
        self._max_reconnect_overshoot = max_reconnect_overshoot
        self._max_execution_slippage = max_execution_slippage
        self._side_aware_open_prices = side_aware_open_prices

    def _price(self, state: LocalTriggerState, quote: ExecutableQuote) -> Decimal:
        if not isinstance(quote, ExecutableQuote):
            raise TypeError("local trigger quote is invalid")
        if not state.signal.reduce_only:
            if self._side_aware_open_prices:
                return quote.ask if state.signal.side is Side.LONG else quote.bid
            return quote.last
        return quote.bid if state.signal.side is Side.LONG else quote.ask

    @staticmethod
    def _qualified(state: LocalTriggerState, price: Decimal) -> bool:
        if state.trigger_rule == "gte":
            return price >= state.trigger_price
        return price <= state.trigger_price

    @staticmethod
    def _overshoot(state: LocalTriggerState, price: Decimal) -> Decimal:
        distance = (
            price - state.trigger_price
            if state.trigger_rule == "gte"
            else state.trigger_price - price
        )
        return max(Decimal("0"), distance / state.trigger_price)

    def _slippage_safe(
        self, state: LocalTriggerState, quote: ExecutableQuote
    ) -> bool:
        if state.signal.side is Side.LONG:
            executable = quote.bid if state.signal.reduce_only else quote.ask
        else:
            executable = quote.ask if state.signal.reduce_only else quote.bid
        reference = (
            self._price(state, quote)
            if self._side_aware_open_prices
            else quote.last
        )
        deviation = abs(executable - reference) / reference
        return deviation <= self._max_execution_slippage

    def _chase_safe(
        self, state: LocalTriggerState, quote: ExecutableQuote
    ) -> bool:
        if state.signal.reduce_only:
            return True
        executable = quote.ask if state.signal.side is Side.LONG else quote.bid
        return self._qualified(state, executable) and self._overshoot(
            state, executable
        ) <= self._max_reconnect_overshoot

    @staticmethod
    def _fire(state: LocalTriggerState) -> LocalTriggerDecision:
        fired = replace(
            state,
            waiting_for_recross=False,
            recross_ready=False,
            triggered=True,
        )
        return LocalTriggerDecision(fired, state.signal)

    def advance(
        self, state: LocalTriggerState, quote: ExecutableQuote
    ) -> LocalTriggerDecision:
        if not isinstance(state, LocalTriggerState):
            raise TypeError("local trigger state is invalid")
        if state.triggered:
            return LocalTriggerDecision(state)
        price = self._price(state, quote)
        qualified = self._qualified(state, price)
        if state.waiting_for_recross:
            if not state.recross_ready:
                if qualified:
                    return LocalTriggerDecision(state)
                return LocalTriggerDecision(replace(state, recross_ready=True))
            if (
                qualified
                and self._slippage_safe(state, quote)
                and self._chase_safe(state, quote)
            ):
                return self._fire(state)
            return LocalTriggerDecision(state)
        if (
            qualified
            and self._slippage_safe(state, quote)
            and self._chase_safe(state, quote)
        ):
            return self._fire(state)
        return LocalTriggerDecision(state)

    def restore(
        self, state: LocalTriggerState, quote: ExecutableQuote
    ) -> LocalTriggerDecision:
        if not isinstance(state, LocalTriggerState):
            raise TypeError("local trigger state is invalid")
        if state.triggered:
            return LocalTriggerDecision(state)
        price = self._price(state, quote)
        if not self._qualified(state, price):
            return LocalTriggerDecision(
                replace(state, waiting_for_recross=False, recross_ready=False)
            )
        if state.signal.purpose == "replenishment" and self._overshoot(
            state, price
        ) > self._max_reconnect_overshoot:
            return LocalTriggerDecision(
                replace(state, waiting_for_recross=True, recross_ready=False)
            )
        if not self._slippage_safe(state, quote) or not self._chase_safe(state, quote):
            return LocalTriggerDecision(state)
        return self._fire(state)


__all__ = [
    "LocalTriggerDecision",
    "LocalTriggerEngine",
    "LocalTriggerState",
    "MarketSignal",
]
