"""Immutable values consumed and projected by the execution decision engine."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal

from app.domain.execution.types import (
    Side,
    TakeProfitAllocationMode,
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
    bid_price: Decimal | None = None
    ask_price: Decimal | None = None

    def operation_price(self, side: Side, *, reduce_only: bool) -> Decimal:
        if not isinstance(side, Side) or type(reduce_only) is not bool:
            raise ValueError("market operation identity is invalid")
        if self.bid_price is None and self.ask_price is None:
            return self.last_price
        if (
            not isinstance(self.bid_price, Decimal)
            or not isinstance(self.ask_price, Decimal)
            or not self.bid_price.is_finite()
            or not self.ask_price.is_finite()
            or self.bid_price <= 0
            or self.ask_price <= 0
            or self.bid_price > self.ask_price
        ):
            raise ValueError("market BBO is invalid")
        if (side is Side.LONG and not reduce_only) or (
            side is Side.SHORT and reduce_only
        ):
            return self.ask_price
        return self.bid_price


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
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    is_triggered_child: bool = False
    is_unknown: bool = False
    allocation_mode: TakeProfitAllocationMode | None = None
    base_allocation_quantity: Decimal | None = None
    allocation_metadata_valid: bool = False


@dataclass(frozen=True)
class CrossAggregateAllocationView:
    batch_id: int
    planned_quantity: Decimal
    applied_quantity: Decimal
    allocation_id: int | None = None


@dataclass(frozen=True)
class ActiveCrossAggregateGroup:
    id: int
    version: int
    status: str
    initiator_side: Side
    opposite_side: Side
    opposite_layer_count: int
    total_layer_count: int
    replan_requested: bool
    selection_share: Decimal
    initiator_quantity: Decimal
    aggregate_quantity: Decimal
    net_quantity: Decimal
    initiator_reference_price: Decimal
    opposite_reference_price: Decimal
    virtual_price: Decimal
    active_tier: int | None
    peak_profit_rate: Decimal
    trigger_price: Decimal | None
    initiator_allocations: tuple[CrossAggregateAllocationView, ...]
    opposite_allocations: tuple[CrossAggregateAllocationView, ...]
    opposite_reference_quantity: Decimal | None = None
    has_nonzero_parent_fill: bool = False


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
    take_profit_peak_price: Decimal | None = None
    base_exit_entitlement_carry: Decimal = Decimal("0")
    rolling_base_batch_id: int | None = None
    rolling_base_reference_quantity: Decimal | None = None
    rolling_base_reference_average_price: Decimal | None = None
    rolling_base_refill_order_id: int | None = None
    rolling_base_reference_version: int = 1
    batches: tuple[VirtualBatchView, ...] = ()
    active_price_orders: tuple[ActivePriceOrder, ...] = ()
    opening_pending: bool = False
    cross_aggregate_group: ActiveCrossAggregateGroup | None = None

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
    cross_first_order_aggregate_enabled: bool = False
    cross_first_order_aggregate_status: str = "enabled"
    group_target_contract: str | None = None
    group_target_side: Side | None = None
    group_target_depth: int | None = None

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
