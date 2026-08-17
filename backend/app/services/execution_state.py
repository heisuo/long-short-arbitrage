"""Immutable values consumed and projected by the execution decision engine."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal

from app.domain.execution.types import (
    Side,
    TakeProfitTracker,
    VirtualBatchView,
)
from app.domain.execution.take_profit import DEFAULT_TIERS, TakeProfitTiers


@dataclass(frozen=True)
class ContractRules:
    quanto_multiplier: Decimal
    size_step: Decimal
    size_min: Decimal
    size_max: Decimal | None
    price_tick: Decimal


@dataclass(frozen=True)
class MarketState:
    last_price: Decimal
    mark_price: Decimal
    occurred_at: datetime


@dataclass(frozen=True)
class ReplenishmentRule:
    layer_no: int
    quantity_multiple: Decimal
    gap_rate: Decimal
    callback_rate: Decimal


@dataclass(frozen=True)
class ActivePriceOrder:
    managed_order_id: int
    purpose: str
    trigger_price: Decimal
    quantity: Decimal


@dataclass(frozen=True)
class SideExecutionState:
    side: Side
    cycle_no: int = 1
    status: str = "running"
    next_layer: int = 1
    last_fill_price: Decimal | None = None
    base_contract_quantity: Decimal | None = None
    replenishment_armed: bool = False
    replenishment_extremum: Decimal | None = None
    take_profit_tracker: TakeProfitTracker | None = None
    base_exit_entitlement_carry: Decimal = Decimal("0")
    rolling_base_batch_id: int | None = None
    rolling_base_reference_quantity: Decimal | None = None
    batches: tuple[VirtualBatchView, ...] = ()
    active_price_orders: tuple[ActivePriceOrder, ...] = ()
    opening_pending: bool = False

    def active_batches(self) -> tuple[VirtualBatchView, ...]:
        return tuple(batch for batch in self.batches if batch.remaining_quantity > 0)


@dataclass(frozen=True)
class ExecutionState:
    run_id: int
    contract: str
    leverage: Decimal
    base_margin_usdt: Decimal
    opening_double_enabled: bool
    cycle_mode: str
    market: MarketState
    now: datetime
    contract_rules: ContractRules
    replenishment_rules: tuple[ReplenishmentRule, ...]
    sides: tuple[SideExecutionState, ...]
    take_profit_tiers: TakeProfitTiers = DEFAULT_TIERS

    def with_market(self, price: Decimal, occurred_at: datetime) -> "ExecutionState":
        return replace(
            self,
            market=MarketState(price, price, occurred_at),
            now=occurred_at,
        )

    def with_now(self, now: datetime) -> "ExecutionState":
        return replace(self, now=now)

    def with_sides(self, *sides: SideExecutionState) -> "ExecutionState":
        return replace(self, sides=tuple(sides))

    def with_side(self, side_state: SideExecutionState) -> "ExecutionState":
        replaced = tuple(
            side_state if item.side is side_state.side else item for item in self.sides
        )
        if not any(item.side is side_state.side for item in self.sides):
            replaced += (side_state,)
        return replace(self, sides=replaced)
