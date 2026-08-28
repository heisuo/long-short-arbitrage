from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
import hashlib
import re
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
class BatchQuote:
    batch_id: int
    remaining_quantity: Decimal
    average_price: Decimal

    def __post_init__(self) -> None:
        if type(self.batch_id) is not int or self.batch_id <= 0:
            raise ValueError("batch_id must be a positive integer")
        if (
            not isinstance(self.remaining_quantity, Decimal)
            or not self.remaining_quantity.is_finite()
            or self.remaining_quantity < 0
        ):
            raise ValueError("remaining_quantity must be finite and nonnegative")
        if (
            not isinstance(self.average_price, Decimal)
            or not self.average_price.is_finite()
            or self.average_price <= 0
        ):
            raise ValueError("average_price must be positive and finite")


@dataclass(frozen=True)
class TargetCandidate:
    symbol: str
    side: Side
    loss_layers: int
    active_layers: int

    def __post_init__(self) -> None:
        if not isinstance(self.side, Side):
            raise TypeError("side must be a Side")
        if type(self.active_layers) is not int or not 1 <= self.active_layers <= 31:
            raise ValueError("active_layers must be from 1 to 31")
        if (
            type(self.loss_layers) is not int
            or not 0 <= self.loss_layers <= self.active_layers
        ):
            raise ValueError("loss_layers must be from 0 to active_layers")


@dataclass(frozen=True)
class TargetSelection:
    symbol: str
    side: Side
    loss_layers: int
    candidate_digest: str
    selection_seed: int
    candidate_material: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.side, Side):
            raise TypeError("side must be a Side")
        if type(self.loss_layers) is not int or not 1 <= self.loss_layers <= 31:
            raise ValueError("loss_layers must be from 1 to 31")
        if (
            not isinstance(self.candidate_digest, str)
            or len(self.candidate_digest) != 64
            or any(character not in "0123456789abcdef" for character in self.candidate_digest)
        ):
            raise ValueError("candidate_digest must be lowercase sha256")
        if (
            type(self.selection_seed) is not int
            or not 0 <= self.selection_seed <= 2_147_483_647
        ):
            raise ValueError("selection_seed must be a database-safe integer")
        if self.candidate_material is not None:
            identities = self.candidate_material.split("|")
            parsed: list[tuple[str, str]] = []
            for identity in identities:
                parts = identity.split(":")
                if (
                    len(parts) != 2
                    or re.fullmatch(
                        r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}", parts[0]
                    )
                    is None
                    or parts[1] not in {"long", "short"}
                ):
                    raise ValueError("candidate material is invalid")
                parsed.append((parts[0], parts[1]))
            if (
                not parsed
                or parsed != sorted(parsed)
                or len(set(parsed)) != len(parsed)
                or hashlib.sha256(self.candidate_material.encode("ascii")).hexdigest()
                != self.candidate_digest
                or self.selection_seed >= len(parsed)
                or parsed[self.selection_seed] != (self.symbol, self.side.value)
            ):
                raise ValueError("candidate material is inconsistent")


@dataclass(frozen=True)
class CrossSymbolQuantityPlan:
    real_target_layer: int
    selection_share: Decimal
    raw_target_quantity: Decimal
    target_quantity: Decimal


@dataclass(frozen=True)
class PnlLeg:
    side: Side
    quantity: Decimal
    contract_multiplier: Decimal
    entry_price: Decimal
    close_price: Decimal


@dataclass(frozen=True)
class CombinedProfitRate:
    source_pnl_usdt: Decimal
    target_pnl_usdt: Decimal
    combined_pnl_usdt: Decimal
    source_notional_usdt: Decimal
    rate: Decimal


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
