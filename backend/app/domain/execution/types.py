from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Literal, TypeAlias


TakeProfitAllocationMode: TypeAlias = Literal["aggregate", "tail_only"]


class Side(str, Enum):
    LONG = "long"
    SHORT = "short"


class RunStatus(str, Enum):
    STARTING = "starting"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    RECONCILING = "reconciling"
    ERROR = "error"


class DesiredState(str, Enum):
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"


class CycleStatus(str, Enum):
    OPENING = "opening"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETE = "complete"
    ERROR = "error"


class OrderPurpose(str, Enum):
    INITIAL = "initial"
    REPLENISHMENT = "replenishment"
    BASE_REFILL = "base_refill"
    TAKE_PROFIT = "take_profit"
    CROSS_TAKE_PROFIT = "cross_take_profit"
    EMERGENCY_CLOSE = "emergency_close"


class OrderStatus(str, Enum):
    PREPARED = "prepared"
    SUBMITTED = "submitted"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCEL_PENDING = "cancel_pending"
    CANCELED = "canceled"
    FAILED = "failed"
    UNKNOWN = "unknown"


class IntentStatus(str, Enum):
    PREPARED = "prepared"
    SUBMITTED = "submitted"
    CONFIRMED = "confirmed"
    FAILED = "failed"


@dataclass(frozen=True)
class ClientTag:
    value: str

    def __post_init__(self) -> None:
        encoded = self.value.encode("ascii", "strict")
        if not (3 <= len(encoded) <= 30 and self.value.startswith("t-")):
            raise ValueError("client tag must be t- prefixed and 3..30 ASCII bytes")
        if any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-." for character in self.value[2:]):
            raise ValueError("client tag contains unsupported characters")


@dataclass(frozen=True)
class ReplenishmentTracker:
    armed: bool = False
    extremum_price: Decimal | None = None
    target_price: Decimal | None = None


@dataclass(frozen=True)
class TakeProfitTracker:
    active_tier: int | None = None
    peak_rate: Decimal = Decimal("0")
    trigger_rate: Decimal | None = None
    rules_key: str | None = None


@dataclass(frozen=True)
class VirtualBatchView:
    id: int
    sequence_no: int
    original_quantity: Decimal
    remaining_quantity: Decimal
    average_price: Decimal


@dataclass(frozen=True)
class AggregateSlice:
    base_batch_id: int
    tail_batch_id: int
    base_quantity: Decimal
    tail_quantity: Decimal
    quantity: Decimal
    average_price: Decimal
    selection_share: Decimal | None = None


@dataclass(frozen=True)
class AggregateExitPlan:
    rolling_base_batch_id: int
    tail_batch_id: int
    tail_layer: int
    base_reference_quantity: Decimal
    raw_base_quantity: Decimal
    planned_base_quantity: Decimal
    virtual_quantity: Decimal
    virtual_average_price: Decimal
    actual_base_quantity: Decimal
    base_allocations: tuple[tuple[int, Decimal], ...]
    tail_quantity: Decimal
    actual_quantity: Decimal


@dataclass(frozen=True)
class CrossAggregatePlan:
    initiator_side: Side
    target_layer_count: int
    selection_share: Decimal
    initiator_quantity: Decimal
    raw_aggregate_quantity: Decimal
    aggregate_quantity: Decimal
    net_quantity: Decimal
    initiator_reference_price: Decimal
    opposite_reference_quantity: Decimal
    opposite_reference_price: Decimal
    virtual_price: Decimal

    @property
    def total_layer_count(self) -> int:
        """Backward-compatible name for consumers migrated after the planner."""
        return self.target_layer_count


@dataclass(frozen=True)
class BaseRefillPlan:
    side: Side
    reference_quantity: Decimal
    remaining_quantity: Decimal
    quantity: Decimal
    trigger_price: Decimal
    trigger_direction: str
    market_already_crossed: bool


@dataclass(frozen=True)
class RebuiltBaseReference:
    quantity: Decimal
    average_price: Decimal
