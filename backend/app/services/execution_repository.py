"""Transactional persistence boundary for deterministic strategy execution state.

This module deliberately contains no exchange calls.  It serializes the small set
of SQLite writes whose idempotency is required before a trading adapter can be
enabled.
"""

from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_EVEN
from fractions import Fraction
import hashlib
import json
import math
import re
import threading
from typing import Callable, Generator, TypeVar
from weakref import WeakKeyDictionary

from sqlalchemy import delete, func, or_, select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.database import Database
from app.domain.execution.ledger import (
    BASE_SHARE,
    MAX_ACTIVE_BATCHES,
    effective_aggregate_tail_layer,
    plan_rounded_aggregate_exit,
    select_aggregate_slice,
)
from app.domain.execution.base_refill import rebuild_reference
from app.domain.execution.cross_aggregate import plan_cross_aggregate
from app.domain.execution.pricing import round_trigger_price, validated_execution_decimal
from app.domain.execution.take_profit import (
    advance_take_profit,
    profit_rate,
    tiers_from_snapshot,
    trigger_price,
)
from app.domain.execution.types import Side, VirtualBatchView
from app.models import (
    AccountActionJournal,
    AccountContractExecutionLease,
    ApiConnection,
    AuditLog,
    ContractCache,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
    CrossSymbolBatchAllocation,
    CrossSymbolLegFill,
    ExecutionFill,
    ExecutionQuantityLock,
    ExecutionCycleRuntime,
    ExecutionIntent,
    ExecutionRunRuntime,
    FillWatermark,
    ManagedOrder,
    MarketEngineRecoveryBatch,
    MarketEngineRecoveryItem,
    MarketEngineRecoveryOutcomeRecord,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
    VirtualBatch,
    WorkerLease,
)
from app.services.connections import (
    ConnectionVerificationError,
    execution_source_namespace,
    parse_allowed_contracts,
)
from app.services.execution_authority import (
    ExecutionAuthority,
    ExecutionAuthorityDenied,
)


MAX_JSON_BYTES = 65_536
MAX_JSON_DEPTH = 32
MAX_JSON_ITEMS = 10_000
MAX_JSON_STRING_CHARS = 65_536
MAX_JSON_KEY_CHARS = 256
MAX_INTEGER_DIGITS = 100
MAX_LEASE_TTL_SECONDS = 86_400
# A normal Gate market order is expected to be far below this bound.  Reaching
# it pauses accounting for reconciliation/manual recovery instead of allowing
# unbounded raw-fill scans to become quadratic over an order's lifetime.
MAX_FILLS_PER_ORDER = 1_000
# Batch recovery refuses to materialize more historical fill facts than this.
# Exact quantity/value aggregation remains in Python to avoid SQLite's numeric
# coercion changing canonical Decimal arithmetic.
MAX_BATCH_PRIOR_FILL_ROWS = 20_000
MAX_INT64 = 9_223_372_036_854_775_807
SQLITE_IN_CHUNK = 500
# A verified connection can allow at most 30 contracts.  Reading one extra
# lease proves that no possible connection allowlist can cover the registry.
MAX_ACCOUNT_CONTRACT_REGISTRY_READ = 31
ZERO = Decimal("0")
INTERNAL_IDEMPOTENCY_PREFIX = "repo-"
_NAMESPACE_RE = re.compile(r"[A-Za-z0-9_.:-]{1,80}\Z")
_LEASE_NAME_RE = re.compile(r"[A-Za-z0-9_.:-]{1,80}\Z")
_HOLDER_ID_RE = re.compile(r"[A-Za-z0-9_.:-]{1,120}\Z")
_IDENTITY_HASH_RE = re.compile(r"[0-9a-f]{64}\Z")
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_CLIENT_TAG_RE = re.compile(r"t-[A-Za-z0-9_.-]{1,28}\Z")
_MARKET_ENGINE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_MARKET_ENGINE_EVENT_RE = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}\Z"
)
_MARKET_ENGINE_MESSAGE_ID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_PROTECTED_RUN_STATUSES = frozenset(
    {"starting", "running", "paused", "reconciling", "error"}
)
_UNRESOLVED_MANAGED_ORDER_SQL = (
    "managed_orders.status IN "
    "('submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown')"
)
_TERMINAL_FILL_DEFICIT_SQL = (
    "managed_orders.status IN ('filled', 'canceled') "
    "AND managed_orders.terminal_fill_quantity IS NOT NULL "
    "AND managed_orders.filled_quantity < managed_orders.terminal_fill_quantity"
)
_ACCOUNT_ACTION_KINDS = frozenset(
    {"set_position_mode", "set_leverage", "preflight"}
)
_ORDINARY_OPERATIONS = {
    "long_open": ("long", False, 1),
    "short_open": ("short", False, -1),
    "long_close": ("long", True, -1),
    "short_close": ("short", True, 1),
}
_PRICE_OPERATIONS = {
    "long_replenishment": ("long", "replenishment", False, 1, 1),
    "short_replenishment": ("short", "replenishment", False, -1, 2),
    "long_base_refill": ("long", "base_refill", False, 1, 1),
    "short_base_refill": ("short", "base_refill", False, -1, 2),
    "long_take_profit": ("long", "take_profit", True, -1, 2),
    "short_take_profit": ("short", "take_profit", True, 1, 1),
    "long_cross_take_profit_lte": ("long", "cross_take_profit", True, -1, 2),
    "long_cross_take_profit_gte": ("long", "cross_take_profit", True, -1, 1),
    "short_cross_take_profit_lte": ("short", "cross_take_profit", True, 1, 2),
    "short_cross_take_profit_gte": ("short", "cross_take_profit", True, 1, 1),
}
PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR = "price_trigger_crossed_before_send"
PRICE_PARENT_FAILED_UNTRIGGERED_ERROR = (
    "gate_price_parent_failed_untriggered"
)
_SPECIALIZED_INTENT_KINDS = frozenset(
    {
        "create_ordinary",
        "cancel_ordinary",
        "create_price_triggered",
        "cancel_price_triggered",
    }
)
_ACTION_TRANSITIONS = {
    "prepared": frozenset({"dispatching"}),
    "dispatching": frozenset({"submitted", "confirmed", "failed", "unknown"}),
    "submitted": frozenset({"confirmed", "failed", "unknown"}),
    "unknown": frozenset({"submitted", "confirmed", "failed"}),
    "confirmed": frozenset(),
    "failed": frozenset(),
}
_INTENT_TRANSITIONS = _ACTION_TRANSITIONS
_ORDER_TRANSITIONS = {
    "prepared": frozenset({"submitted", "open", "partially_filled", "filled", "failed", "unknown"}),
    "submitted": frozenset({"open", "partially_filled", "filled", "cancel_pending", "failed", "unknown"}),
    "open": frozenset({"partially_filled", "filled", "cancel_pending", "canceled", "failed", "unknown"}),
    "partially_filled": frozenset({"filled", "cancel_pending", "canceled", "failed", "unknown"}),
    "cancel_pending": frozenset({"open", "partially_filled", "filled", "canceled", "failed", "unknown"}),
    "unknown": frozenset({"submitted", "open", "partially_filled", "filled", "cancel_pending", "canceled", "failed"}),
    "filled": frozenset(),
    "canceled": frozenset(),
    "failed": frozenset(),
}
_EXIT_RECEIPT_DECIMAL_FIELDS = frozenset(
    {
        "base_authorized_quantity",
        "tail_authorized_quantity",
        "requested_quantity",
        "allocated_quantity",
        "base_original_quantity",
        "tail_original_quantity",
        "base_remaining_before",
        "tail_remaining_before",
        "base_average_price",
        "tail_average_price",
    }
)
_EXIT_RECEIPT_KEYS = _EXIT_RECEIPT_DECIMAL_FIELDS | {
    "version",
    "side_cycle_id",
    "managed_order_id",
    "base_batch_id",
    "tail_batch_id",
}


class ExecutionRepositoryError(RuntimeError):
    """Base class for stable repository failures."""


class RepositoryValidationError(ExecutionRepositoryError, ValueError):
    """A caller supplied a value outside the repository contract."""


class RepositoryNotFound(ExecutionRepositoryError, LookupError):
    """A requested execution record does not exist."""


class StateConflict(ExecutionRepositoryError):
    """Persisted ownership or lifecycle state conflicts with the request."""


class IdempotencyConflict(StateConflict):
    """An idempotency key was reused for different content."""


class FillConflict(StateConflict):
    """A fill identity was reused or would violate order accounting."""


class AllocationConflict(StateConflict):
    """A reduce-only batch allocation cannot be safely applied."""


class CrossAggregateReplanUnsafeStateConflict(StateConflict):
    """A replan barrier observed a parent state that requires recovery."""


@dataclass(frozen=True)
class UpdatedCycleTrackers:
    cycle: SideCycle
    runtime: ExecutionCycleRuntime


@dataclass(frozen=True)
class ExecutableExitAllocation:
    cycle: SideCycle
    runtime: ExecutionCycleRuntime
    batches: tuple[VirtualBatch, ...]


@dataclass(frozen=True)
class FrozenSameSymbolAllocation:
    allocation_id: int
    batch_id: int
    planned_quantity: Decimal
    applied_quantity: Decimal


@dataclass(frozen=True)
class CommittedSameSymbolAllocationFill:
    allocation_id: int
    batch_id: int
    applied_quantity_before: Decimal
    applied_quantity_after: Decimal


@dataclass(frozen=True)
class CommittedSameSymbolBatchFill:
    batch_id: int
    cycle_id: int
    sequence_no: int
    remaining_quantity_before: Decimal
    remaining_quantity_after: Decimal
    average_price: Decimal


@dataclass(frozen=True)
class CommittedSameSymbolFill:
    aggregate_group_id: int
    frozen_group_version: int
    candidate_namespace: str
    group_version_before: int
    terminal: bool
    role: str
    cycle_id: int
    cycle_version_before: int
    cycle_version_after: int
    position_size_before: Decimal
    position_size_after: Decimal
    position_average_price_before: Decimal | None
    position_average_price_after: Decimal | None
    allocation_fills: tuple[CommittedSameSymbolAllocationFill, ...]
    batch_fills: tuple[CommittedSameSymbolBatchFill, ...]


@dataclass(frozen=True, slots=True)
class MarketEngineRecoveryOutcome:
    id: int
    strategy_group_id: int
    source_engine_generation: str
    run_id: int
    candidate_intent_id: int
    managed_order_id: int
    outcome_kind: str
    outcome_identity: str
    cumulative_quantity: Decimal
    terminal: bool
    aggregate_kind: str | None
    aggregate_group_id: int | None
    post_position_version: int
    post_state_version: int
    receipt_payload_json: str | None
    incremental_request_message_id: str | None
    status: str
    version: int


@dataclass(frozen=True, slots=True)
class MarketEngineRecoveryBatchReceipt:
    id: int
    strategy_group_id: int
    engine_generation: str
    event_identity: str
    request_id: str
    expected_config_version: int
    expected_state_version: int
    snapshot_engine_generation: str | None
    snapshot_config_version: int | None
    snapshot_state_version: int | None
    status: str
    version: int
    outcomes: tuple[MarketEngineRecoveryOutcome, ...]


# These capabilities prevent accidental or module-API-level authority bypasses in a
# trusted worker process.  Arbitrary same-process reflection or memory mutation is
# equivalent to code execution and is intentionally outside this boundary.
_CAPABILITY_CONSTRUCTOR_TOKEN = object()


class AccountActionDispatchPermit:
    """Opaque in-process authority for one fresh account-action send flow."""

    __slots__ = ("__opaque_id", "__weakref__")

    def __init__(self, token: object, opaque_id: object) -> None:
        if token is not _CAPABILITY_CONSTRUCTOR_TOKEN:
            raise TypeError("AccountActionDispatchPermit cannot be constructed directly")
        self.__opaque_id = opaque_id


class ConsumedAccountActionDispatch:
    """Opaque authority for exactly one low-level Gate POST."""

    __slots__ = ("__opaque_id", "__weakref__")

    def __init__(self, token: object, opaque_id: object) -> None:
        if token is not _CAPABILITY_CONSTRUCTOR_TOKEN:
            raise TypeError("ConsumedAccountActionDispatch cannot be constructed directly")
        self.__opaque_id = opaque_id


class ValidatedPreflightProof:
    """Opaque, single-use proof that Gate startup state was fully validated."""

    __slots__ = ("__opaque_id", "__weakref__")

    def __init__(self, token: object, opaque_id: object) -> None:
        if token is not _CAPABILITY_CONSTRUCTOR_TOKEN:
            raise TypeError("ValidatedPreflightProof cannot be constructed directly")
        self.__opaque_id = opaque_id


@dataclass(frozen=True)
class _DispatchCapabilityState:
    action_id: int
    action_version: int
    api_connection_id: int
    environment: str
    account_identity: str
    settle: str
    contract: str
    kind: str
    payload_json: str
    holder_id: str
    lease_version: int


@dataclass(frozen=True)
class AccountActionDispatchBinding:
    action_id: int
    action_version: int
    api_connection_id: int
    environment: str
    account_identity: str
    settle: str
    contract: str
    kind: str
    holder_id: str


@dataclass(frozen=True)
class AccountActionReconcileBinding:
    action_id: int
    action_version: int
    api_connection_id: int
    environment: str
    account_identity: str
    settle: str
    contract: str
    kind: str


@dataclass(frozen=True)
class AccountActionReconcileRoute:
    action_id: int
    status: str
    kind: str


@dataclass(frozen=True)
class PreparedOrdinaryOrder:
    order: ManagedOrder
    intent: ExecutionIntent


@dataclass(frozen=True)
class PreparedPriceOrder:
    order: ManagedOrder
    intent: ExecutionIntent


@dataclass(frozen=True)
class CrossPriceOrderPreparation:
    run_id: int
    side_cycle_id: int
    expected_run_version: int
    operation: str
    purpose: str
    client_tag: str
    requested_quantity: Decimal
    trigger_price: Decimal
    expiration: int
    max_trade_age_seconds: int
    full_close: bool
    idempotency_key: str
    layer_no: int | None
    attempt_no: int
    cross_aggregate_group_id: int
    cross_aggregate_leg: str
    cross_aggregate_group_version: int


@dataclass(frozen=True)
class PreparedCrossPriceOrderPair:
    orders: tuple[PreparedPriceOrder, PreparedPriceOrder]
    group: CrossAggregateGroup


@dataclass(frozen=True)
class IntentDispatchBinding:
    intent_id: int
    intent_version: int
    managed_order_id: int
    managed_order_version: int
    run_id: int
    run_version: int
    api_connection_id: int
    environment: str
    account_identity: str
    source_namespace: str
    settle: str
    contract: str
    side: str
    kind: str
    payload_json: str
    client_tag: str
    operation: str
    holder_id: str


@dataclass(frozen=True)
class PriceOrderReconcileBinding:
    intent_id: int
    intent_version: int
    managed_order_id: int
    managed_order_version: int
    settle: str
    contract: str
    gate_price_order_id: str
    payload_json: str


@dataclass(frozen=True)
class UnknownPriceParentRecoveryBinding:
    intent_id: int
    intent_version: int
    managed_order_id: int
    managed_order_version: int
    run_id: int
    api_connection_id: int
    environment: str
    account_identity: str
    source_namespace: str
    settle: str
    contract: str
    side: str
    payload_json: str
    client_tag: str
    created_at: datetime
    unknown_at: datetime


@dataclass(frozen=True)
class OrderReconcileRoute:
    intent_id: int
    managed_order_id: int
    managed_order_version: int
    kind: str
    intent_status: str
    intent_error_code: str | None
    order_status: str
    gate_order_id: str | None
    gate_price_order_id: str | None
    replacement_allowed: bool


@dataclass(frozen=True)
class ManagedFillOrderBinding:
    managed_order_id: int
    managed_order_version: int
    side_cycle_id: int
    source_namespace: str
    settle: str
    contract: str
    gate_order_id: str | None
    gate_price_order_id: str | None
    client_tag: str
    kind: str
    side: str
    purpose: str
    reduce_only: bool
    layer_no: int
    requested_quantity: Decimal
    signed_size: int
    status: str
    created_at: datetime
    create_intent_id: int
    create_intent_version: int
    create_intent_status: str
    create_intent_gate_order_id: str


@dataclass(frozen=True)
class FillRecoveryInspection:
    source_namespace: str
    settle: str
    allowed_contracts: tuple[str, ...]
    watermark: FillWatermark | None
    orders: tuple[ManagedFillOrderBinding, ...]
    earliest_linked_order_at: datetime | None


@dataclass
class _FillOrderAggregate:
    fill_count: int
    quantity: Fraction
    weighted_value: Fraction


@dataclass
class _FillBatchContext:
    orders_by_id: dict[int, ManagedOrder]
    cycles_by_id: dict[int, SideCycle]
    intents_by_order: dict[int, list[ExecutionIntent]]
    existing_by_trade_id: dict[str, ExecutionFill]
    batches_by_order: dict[int, VirtualBatch]
    cycle_batches: dict[int, list[VirtualBatch]]
    aggregates_by_order: dict[int, _FillOrderAggregate]
    resequence_cycle_ids: set[int]


def _active_virtual_batch_count(batches: list[VirtualBatch]) -> int:
    return sum(
        batch.remaining_quantity > Decimal("0")
        for batch in batches
    )


def _bind_optional_metadata(
    persisted: str | None, supplied: str | None, conflict_message: str
) -> tuple[str | None, bool]:
    if supplied is None:
        return persisted, False
    if persisted is None:
        return supplied, True
    if persisted != supplied:
        raise IdempotencyConflict(conflict_message)
    return persisted, False


ModelT = TypeVar("ModelT")


def _positive_int(name: str, value: object) -> int:
    if type(value) is not int or value <= 0 or value > MAX_INT64:
        raise RepositoryValidationError(f"{name} must be a positive int64 integer")
    return value


def _bounded_text(
    name: str,
    value: object,
    *,
    maximum: int,
    allow_empty: bool = False,
) -> str:
    if not isinstance(value, str):
        raise RepositoryValidationError(f"{name} must be a string")
    if (not allow_empty and not value) or len(value) > maximum:
        raise RepositoryValidationError(f"{name} has invalid length")
    return value


def _side(value: object) -> str:
    if value not in {"long", "short"}:
        raise RepositoryValidationError("side must be long or short")
    return str(value)


def _source_namespace(value: object) -> str:
    if not isinstance(value, str) or _NAMESPACE_RE.fullmatch(value) is None:
        raise RepositoryValidationError("source_namespace is not trusted canonical text")
    return value


def _environment(value: object) -> str:
    if value not in {"testnet", "live"}:
        raise RepositoryValidationError("environment must be testnet or live")
    return str(value)


def _settle(value: object) -> str:
    if not isinstance(value, str) or value.lower() != "usdt":
        raise RepositoryValidationError("settle must be usdt")
    return "usdt"


def _contract(value: object) -> str:
    if not isinstance(value, str) or _CONTRACT_RE.fullmatch(value) is None:
        raise RepositoryValidationError("contract is not canonical")
    return value


def _account_identity(value: object) -> str:
    if (
        not isinstance(value, str)
        or _IDENTITY_HASH_RE.fullmatch(value) is None
        or value == "0" * 64
    ):
        raise RepositoryValidationError("account_identity is not a valid stable hash")
    return value


def _connection_allows_contract(connection: ApiConnection, contract: str) -> None:
    try:
        allowed = parse_allowed_contracts(connection.allowed_contracts_json)
    except ConnectionVerificationError as error:
        raise StateConflict("API connection contract allowlist is invalid") from error
    if contract not in allowed:
        raise StateConflict("contract is outside the API connection allowlist")


def _expected_version(value: object) -> int:
    return _positive_int("expected_version", value)


def _gate_order_id(name: str, value: object) -> str:
    try:
        return _gate_trade_id(value)
    except RepositoryValidationError as error:
        raise RepositoryValidationError(f"{name} must be a canonical positive int64 string") from error


def _ordinary_quantity(value: object) -> Decimal:
    quantity = _canonical_positive_decimal("requested_quantity", value)
    if quantity != quantity.to_integral_value() or quantity > MAX_INT64:
        raise RepositoryValidationError(
            "requested_quantity must be a positive integral int64 quantity"
        )
    return Decimal(int(quantity))


def _ordinary_operation(
    operation: object,
    *,
    side: str,
    purpose: str,
    reduce_only: bool,
) -> int:
    if not isinstance(operation, str) or operation not in _ORDINARY_OPERATIONS:
        raise RepositoryValidationError("ordinary order operation is unsupported")
    expected_side, expected_reduce_only, sign = _ORDINARY_OPERATIONS[operation]
    opening_purpose = purpose in {"initial", "replenishment", "base_refill"}
    closing_purpose = purpose in {
        "take_profit",
        "cross_take_profit",
        "emergency_close",
    }
    if (
        side != expected_side
        or reduce_only != expected_reduce_only
        or (expected_reduce_only and not closing_purpose)
        or (not expected_reduce_only and not opening_purpose)
    ):
        raise RepositoryValidationError(
            "ordinary order operation conflicts with side, purpose, or reduce_only"
        )
    return sign


def _price_operation(
    operation: object,
    *,
    side: str,
    purpose: str,
    reduce_only: bool,
) -> tuple[int, int]:
    if not isinstance(operation, str) or operation not in _PRICE_OPERATIONS:
        raise RepositoryValidationError("price order operation is unsupported")
    expected_side, expected_purpose, expected_reduce_only, sign, rule = (
        _PRICE_OPERATIONS[operation]
    )
    if (
        side != expected_side
        or purpose != expected_purpose
        or reduce_only != expected_reduce_only
    ):
        raise RepositoryValidationError(
            "price order operation conflicts with side, purpose, or reduce_only"
        )
    return sign, rule


def _price_cancel_create_operation(
    *, side: str, purpose: str, reduce_only: bool, rule: object
) -> str:
    """Recover the unique create operation frozen into a cancel payload."""

    operations = [
        candidate
        for candidate, (
            expected_side,
            expected_purpose,
            expected_reduce_only,
            _sign,
            expected_rule,
        ) in _PRICE_OPERATIONS.items()
        if (
            expected_side == side
            and expected_purpose == purpose
            and expected_reduce_only == reduce_only
            and expected_rule == rule
        )
    ]
    if len(operations) != 1:
        raise RepositoryValidationError(
            "price cancel create operation is ambiguous"
        )
    return operations[0]


def _price_expiration(value: object) -> int:
    if type(value) is not int or not 1 <= value <= 2_147_483_647:
        raise RepositoryValidationError(
            "expiration must be a positive protocol-bounded integer"
        )
    return value


def _max_trade_age(value: object) -> int:
    if type(value) is not int or not 1 <= value <= 300:
        raise RepositoryValidationError(
            "max_trade_age_seconds must be an integer from 1 to 300"
        )
    return value


def _expected_specialized_intent_payload(
    run: StrategyRun, order: ManagedOrder, intent: ExecutionIntent
) -> str:
    """Rebuild every specialized order payload from durable provenance."""

    try:
        payload = json.loads(intent.payload_json)
    except (TypeError, ValueError):
        raise StateConflict("order reconcile payload is invalid") from None
    if not isinstance(payload, dict):
        raise StateConflict("order reconcile payload is invalid")
    quantity = _ordinary_quantity(order.requested_quantity)
    common = {
        "client_tag": order.client_tag,
        "contract": _contract(run.contract),
        "managed_order_id": order.id,
        "purpose": order.purpose,
        "settle": _settle(run.settle),
        "side": order.side,
        "source_namespace": _source_namespace(run.source_namespace),
    }
    if "market_engine_binding" in payload:
        common["market_engine_binding"] = _market_engine_binding(
            payload["market_engine_binding"]
        )
    allocation_mode = payload.get("allocation_mode")
    base_allocation_text = payload.get("base_allocation_quantity")
    if allocation_mode is not None or base_allocation_text is not None:
        if (
            not intent.kind.startswith("create_")
            or order.purpose != "take_profit"
            or allocation_mode not in {"aggregate", "tail_only"}
            or not isinstance(base_allocation_text, str)
        ):
            raise RepositoryValidationError(
                "take-profit allocation payload conflicts"
            )
        try:
            base_allocation = _canonical_nonnegative_decimal(
                "base_allocation_quantity",
                Decimal(base_allocation_text),
            )
        except (ArithmeticError, RepositoryValidationError, ValueError):
            raise RepositoryValidationError(
                "take-profit allocation payload conflicts"
            ) from None
        if (
            (allocation_mode == "aggregate" and base_allocation <= ZERO)
            or (allocation_mode == "tail_only" and base_allocation != ZERO)
            or base_allocation > quantity
        ):
            raise RepositoryValidationError(
                "take-profit allocation payload conflicts"
            )
        common.update(
            {
                "allocation_mode": allocation_mode,
                "base_allocation_quantity": str(base_allocation),
            }
        )
    if intent.kind in {"create_ordinary", "cancel_ordinary"}:
        operation = payload.get("operation")
        if intent.kind == "cancel_ordinary":
            operation = {
                ("long", False): "long_open",
                ("short", False): "short_open",
                ("long", True): "long_close",
                ("short", True): "short_close",
            }[(order.side, order.reduce_only)]
        sign = _ordinary_operation(
            operation,
            side=order.side,
            purpose=order.purpose,
            reduce_only=order.reduce_only,
        )
        expected = {
            **common,
            "operation": operation if intent.kind == "create_ordinary" else "cancel",
            "order_kind": "ordinary",
            "quantity": str(quantity),
            "reduce_only": order.reduce_only,
            "signed_size": str(int(quantity) * sign),
        }
        if intent.kind == "create_ordinary":
            if "price" in payload or "tif" in payload:
                raw_price = payload.get("price")
                tif = payload.get("tif")
                if not isinstance(raw_price, str) or tif not in {"ioc", "gtc"}:
                    raise RepositoryValidationError(
                        "ordinary price and time-in-force payload conflicts"
                    )
                try:
                    price = Decimal(raw_price)
                except (ArithmeticError, ValueError):
                    raise RepositoryValidationError(
                        "ordinary price and time-in-force payload conflicts"
                    ) from None
                expected_price = (
                    ZERO
                    if order.trigger_price is None
                    else _canonical_positive_decimal(
                        "ordinary limit price", order.trigger_price
                    )
                )
                if (
                    not price.is_finite()
                    or price != expected_price
                    or (tif == "gtc")
                    is not (
                        order.purpose == "base_refill"
                        and not order.reduce_only
                        and order.trigger_price is not None
                    )
                ):
                    raise RepositoryValidationError(
                        "ordinary price and time-in-force payload conflicts"
                    )
                expected["price"] = (
                    "0"
                    if expected_price == ZERO
                    else format(expected_price, "f")
                )
                expected["tif"] = tif
            slip_ratio = payload.get("market_order_slip_ratio")
            if slip_ratio is not None:
                if not isinstance(slip_ratio, str):
                    raise RepositoryValidationError(
                        "market_order_slip_ratio is invalid"
                    )
                try:
                    canonical_slip = _canonical_positive_decimal(
                        "market_order_slip_ratio", Decimal(slip_ratio)
                    )
                except (ArithmeticError, RepositoryValidationError, ValueError):
                    raise RepositoryValidationError(
                        "market_order_slip_ratio is invalid"
                    ) from None
                if canonical_slip > Decimal("0.05"):
                    raise RepositoryValidationError(
                        "market_order_slip_ratio exceeds the smoke safety bound"
                    )
                expected["market_order_slip_ratio"] = format(canonical_slip, "f")
        if intent.kind == "cancel_ordinary":
            expected["gate_order_id"] = _gate_order_id(
                "gate_order_id", order.gate_order_id
            )
        return _canonical_json_object("intent payload", expected)

    if intent.kind == "create_price_triggered":
        operation = payload.get("operation")
    else:
        # A cancel freezes the original trigger direction/rule but replaces
        # its public operation with ``cancel``.  Recover the unique create
        # operation from the durable order identity plus that frozen rule;
        # purpose cannot be collapsed to replenishment/take-profit because
        # base-refill and cross-aggregate orders use distinct operations.
        operation = _price_cancel_create_operation(
            side=order.side,
            purpose=order.purpose,
            reduce_only=order.reduce_only,
            rule=payload.get("rule"),
        )
    sign, rule = _price_operation(
        operation,
        side=order.side,
        purpose=order.purpose,
        reduce_only=order.reduce_only,
    )
    full_close = order.dynamic_full_close
    if (
        type(full_close) is not bool
        or payload.get("full_close") is not full_close
        or (full_close and not order.reduce_only)
    ):
        raise RepositoryValidationError("price full-close payload conflicts")
    signed_size = 0 if full_close else int(quantity) * sign
    auto_size = (
        ("close_long" if order.side == "long" else "close_short")
        if full_close
        else None
    )
    order_type = None
    if order.reduce_only:
        order_type = (
            f"close-{order.side}-position"
            if full_close
            else f"plan-close-{order.side}-position"
        )
    trigger_price = _plain_positive_decimal_text(
        "trigger_price", order.trigger_price
    )
    expected = {
        **common,
        "auto_size": auto_size,
        "expiration": _price_expiration(payload.get("expiration")),
        "full_close": full_close,
        "operation": operation if intent.kind == "create_price_triggered" else "cancel",
        "order_kind": "price_triggered",
        "order_type": order_type,
        "price_type": 0,
        "reduce_only": order.reduce_only,
        "rule": rule,
        "signed_size": str(signed_size),
        "strategy_type": 0,
        "tif": "ioc",
        "trigger_price": trigger_price,
    }
    if intent.kind == "create_price_triggered":
        expected.update(
            {
                "initial_price": "0",
                "max_trade_age_seconds": _max_trade_age(
                    payload.get("max_trade_age_seconds")
                ),
                "quantity": str(quantity),
            }
        )
    else:
        expected["gate_price_order_id"] = _gate_order_id(
            "gate_price_order_id", order.gate_price_order_id
        )
    return _canonical_json_object("intent payload", expected)


def _validate_price_cancel_against_create(
    run: StrategyRun,
    order: ManagedOrder,
    cancel_intent: ExecutionIntent,
    create_intent: ExecutionIntent,
) -> None:
    """Prove a price cancel freezes the exact canonical create identity."""

    if (
        cancel_intent.managed_order_id != order.id
        or cancel_intent.run_id != order.run_id
        or cancel_intent.side != order.side
        or cancel_intent.kind != "cancel_price_triggered"
        or create_intent.managed_order_id != order.id
        or create_intent.run_id != order.run_id
        or create_intent.side != order.side
        or create_intent.kind != "create_price_triggered"
        or create_intent.payload_json
        != _expected_specialized_intent_payload(run, order, create_intent)
        or cancel_intent.payload_json
        != _expected_specialized_intent_payload(run, order, cancel_intent)
    ):
        raise StateConflict("price cancel provenance conflicts")
    try:
        cancel_payload = json.loads(cancel_intent.payload_json)
        create_payload = json.loads(create_intent.payload_json)
    except (TypeError, ValueError):
        raise StateConflict("price cancel provenance payload is invalid") from None
    frozen_fields = {
        "auto_size",
        "expiration",
        "full_close",
        "order_type",
        "price_type",
        "reduce_only",
        "rule",
        "signed_size",
        "strategy_type",
        "tif",
        "trigger_price",
    }
    if any(cancel_payload.get(field) != create_payload.get(field) for field in frozen_fields):
        raise StateConflict("price cancel does not match its create intent")


def _price_cancel_intents_for_order(
    session: Session, order: ManagedOrder
) -> list[ExecutionIntent]:
    return list(
        session.scalars(
            select(ExecutionIntent)
            .where(
                ExecutionIntent.managed_order_id == order.id,
                ExecutionIntent.kind == "cancel_price_triggered",
            )
            .limit(2)
        ).all()
    )


def _price_order_replacement_allowed_in_session(
    session: Session, order: ManagedOrder
) -> bool:
    if order.kind != "price_triggered":
        return False
    create_intent = _specialized_create_intent_for_order(
        session, order, required=True, price_stage="replacement"
    )
    run = session.get(StrategyRun, order.run_id)
    cancel_intents = _price_cancel_intents_for_order(session, order)
    if run is None or create_intent is None:
        raise StateConflict("price replacement provenance is incomplete")
    if len(cancel_intents) == 1:
        _validate_price_cancel_against_create(
            run, order, cancel_intents[0], create_intent
        )
    return (
        order.status == "canceled"
        and order.gate_price_order_id is not None
        and order.gate_order_id is None
        and order.filled_quantity == ZERO
        and order.terminal_fill_quantity == ZERO
        and len(cancel_intents) == 1
        and cancel_intents[0].status == "confirmed"
        and cancel_intents[0].error_code is None
    )


def _cross_price_order_pair_ready_in_session(
    session: Session, order: ManagedOrder
) -> bool:
    """Require one latest recoverable durable order for each cross leg."""

    if (
        order.purpose != "cross_take_profit"
        or order.kind != "price_triggered"
        or order.cross_aggregate_group_id is None
        or order.cross_aggregate_leg not in {"initiator", "opposite"}
    ):
        return False
    group = session.get(CrossAggregateGroup, order.cross_aggregate_group_id)
    if group is None or group.status not in {"prepared", "active", "draining"}:
        return False
    rows = list(
        session.execute(
            select(ManagedOrder, ExecutionIntent)
            .join(
                ExecutionIntent,
                ExecutionIntent.managed_order_id == ManagedOrder.id,
            )
            .where(
                ManagedOrder.cross_aggregate_group_id == group.id,
                ManagedOrder.purpose == "cross_take_profit",
                ManagedOrder.kind == "price_triggered",
                ExecutionIntent.kind == "create_price_triggered",
            )
            .order_by(ManagedOrder.id, ExecutionIntent.id)
        ).all()
    )
    latest: dict[str, tuple[ManagedOrder, ExecutionIntent]] = {}
    for candidate, intent in rows:
        if candidate.cross_aggregate_leg in {"initiator", "opposite"}:
            latest[candidate.cross_aggregate_leg] = (candidate, intent)
    if set(latest) != {"initiator", "opposite"}:
        return False
    if latest[order.cross_aggregate_leg][0].id != order.id:
        return False

    def leg_ready(
        leg: str, candidate: ManagedOrder, intent: ExecutionIntent
    ) -> bool:
        if candidate.status == "prepared":
            return intent.status == "prepared"
        if candidate.status in {"submitted", "open", "partially_filled"}:
            return (
                candidate.gate_price_order_id is not None
                and intent.status in {"submitted", "confirmed"}
            )
        if candidate.status in {"filled", "canceled"}:
            pending = sum(
                (
                    allocation.planned_quantity - allocation.applied_quantity
                    for allocation in session.scalars(
                        select(CrossAggregateAllocation).where(
                            CrossAggregateAllocation.group_id == group.id,
                            CrossAggregateAllocation.leg == leg,
                        )
                    )
                ),
                ZERO,
            )
            return pending == ZERO
        return False

    return all(
        leg_ready(leg, candidate, intent)
        for leg, (candidate, intent) in latest.items()
    )


def _confirmed_special_fill_quantity(
    session: Session, order: ManagedOrder, *, intent_kind: str
) -> Decimal:
    total = ZERO
    for receipt in session.scalars(
        select(ExecutionIntent).where(
            ExecutionIntent.run_id == order.run_id,
            ExecutionIntent.kind == intent_kind,
            ExecutionIntent.status == "confirmed",
        )
    ):
        try:
            payload = json.loads(receipt.payload_json)
            if payload.get("order_id") == order.id:
                total += _canonical_positive_decimal(
                    "confirmed fill delta",
                    Decimal(str(payload["exact_fill_delta"])),
                )
        except (AttributeError, KeyError, TypeError, ValueError):
            raise StateConflict("special fill receipt is invalid") from None
    return total


def _validate_order_reconcile_lifecycle(
    intent: ExecutionIntent, order: ManagedOrder
) -> None:
    """Reject impossible specialized intent/order/ID combinations."""

    for name, value, format_version in (
        (
            "managed ordinary/child ID",
            order.gate_order_id,
            order.gate_order_id_format_version,
        ),
        (
            "intent result ID",
            intent.gate_order_id,
            intent.gate_order_id_format_version,
        ),
    ):
        if value is None:
            continue
        try:
            _gate_order_id(name, value)
        except RepositoryValidationError:
            raise StateConflict(f"{name} is not canonical") from None
        if format_version != 1:
            raise StateConflict(f"{name} format is unsupported")
    if order.gate_price_order_id is not None:
        try:
            _gate_order_id("managed price parent ID", order.gate_price_order_id)
        except RepositoryValidationError:
            raise StateConflict("managed price parent ID is not canonical") from None

    pair = (intent.status, order.status)
    if order.kind == "ordinary":
        if order.gate_price_order_id is not None:
            raise StateConflict("ordinary reconcile route has a price parent ID")
        if intent.kind == "create_ordinary":
            allowed = {
                ("prepared", "prepared"),
                ("dispatching", "prepared"),
                ("unknown", "unknown"),
                ("submitted", "open"),
                ("submitted", "partially_filled"),
                ("submitted", "cancel_pending"),
                ("submitted", "unknown"),
                ("submitted", "filled"),
                ("submitted", "canceled"),
                ("confirmed", "filled"),
                ("confirmed", "canceled"),
                ("failed", "failed"),
            }
            requires_id = pair in {
                ("submitted", "open"),
                ("submitted", "partially_filled"),
                ("submitted", "cancel_pending"),
                ("submitted", "unknown"),
                ("submitted", "filled"),
                ("submitted", "canceled"),
                ("confirmed", "filled"),
                ("confirmed", "canceled"),
            }
        elif intent.kind == "cancel_ordinary":
            allowed = {
                ("prepared", "submitted"),
                ("prepared", "open"),
                ("prepared", "partially_filled"),
                ("dispatching", "cancel_pending"),
                ("unknown", "unknown"),
                ("confirmed", "filled"),
                ("confirmed", "canceled"),
            }
            requires_id = True
        else:
            raise StateConflict("ordinary reconcile intent kind conflicts")
        if pair not in allowed:
            raise StateConflict("ordinary reconcile lifecycle conflicts")
        if requires_id != (order.gate_order_id is not None):
            raise StateConflict("ordinary reconcile Gate ID conflicts")
        if intent.kind == "create_ordinary":
            if intent.gate_order_id != order.gate_order_id:
                raise StateConflict("ordinary create Gate ID provenance conflicts")
        elif intent.status == "confirmed":
            if intent.gate_order_id != order.gate_order_id:
                raise StateConflict("ordinary cancel Gate ID provenance conflicts")
        elif intent.gate_order_id is not None:
            raise StateConflict("ordinary cancel result ID is premature")
        return

    if order.kind != "price_triggered":
        raise StateConflict("order reconcile kind is unsupported")
    parent = order.gate_price_order_id
    child = order.gate_order_id
    if intent.kind == "create_price_triggered":
        if pair in {("prepared", "prepared"), ("dispatching", "prepared")}:
            valid = parent is None and child is None and intent.gate_order_id is None
        elif pair == ("unknown", "unknown"):
            valid = child is None and intent.gate_order_id == parent
        elif pair == ("confirmed", "canceled") and child is None:
            valid = parent is not None and intent.gate_order_id == parent
        elif pair in {
            ("submitted", "submitted"),
            ("submitted", "open"),
            ("submitted", "cancel_pending"),
            ("submitted", "unknown"),
            ("submitted", "canceled"),
        }:
            valid = parent is not None and child is None and intent.gate_order_id == parent
        elif pair in {
            ("confirmed", "submitted"),
            ("confirmed", "open"),
            ("confirmed", "partially_filled"),
            ("confirmed", "filled"),
            ("confirmed", "canceled"),
        }:
            valid = parent is not None and child is not None and intent.gate_order_id == parent
        elif pair == ("failed", "failed"):
            valid = child is None and intent.gate_order_id == parent
        elif pair == ("failed", "canceled"):
            valid = (
                parent is None
                and child is None
                and intent.gate_order_id is None
                and intent.error_code
                == PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
                and order.filled_quantity == ZERO
                and order.terminal_fill_quantity == ZERO
            )
        else:
            valid = False
        if not valid:
            raise StateConflict("price create reconcile lifecycle conflicts")
        return

    if intent.kind != "cancel_price_triggered" or parent is None:
        raise StateConflict("price cancel reconcile identity conflicts")
    if intent.gate_order_id is not None:
        raise StateConflict("price cancel intent has an unexpected result ID")
    if pair in {("prepared", "submitted"), ("prepared", "open")}:
        valid = child is None
    elif pair == ("dispatching", "cancel_pending"):
        valid = child is None
    elif pair == ("unknown", "unknown"):
        valid = child is None
    elif pair == ("confirmed", "canceled") and child is None:
        valid = True
    elif pair in {
        ("confirmed", "submitted"),
        ("confirmed", "open"),
        ("confirmed", "partially_filled"),
        ("confirmed", "filled"),
        ("confirmed", "canceled"),
    }:
        valid = child is not None
    else:
        valid = False
    if not valid:
        raise StateConflict("price cancel reconcile lifecycle conflicts")


def _require_intent_order_link(
    intent: ExecutionIntent, order: ManagedOrder
) -> None:
    if intent.managed_order_id != order.id:
        raise StateConflict("execution intent managed-order link conflicts")


def _specialized_create_intent_for_order(
    session: Session,
    order: ManagedOrder,
    *,
    required: bool,
    price_stage: str | None = None,
) -> ExecutionIntent | None:
    """Resolve and validate the unique create intent from either durable link."""

    create_kind = {
        "ordinary": "create_ordinary",
        "price_triggered": "create_price_triggered",
    }.get(order.kind)
    if create_kind is None:
        if required:
            raise StateConflict("managed order create provenance is unsupported")
        return None
    candidates = list(
        session.scalars(
            select(ExecutionIntent)
            .where(
                ExecutionIntent.kind == create_kind,
                ExecutionIntent.managed_order_id == order.id,
            )
            .limit(2)
        ).all()
    )
    return _validate_specialized_create_intent_candidates(
        order,
        candidates,
        required=required,
        price_stage=price_stage,
    )


def _market_engine_create_intent_for_order(
    session: Session, order: ManagedOrder
) -> ExecutionIntent | None:
    """Resolve strict create provenance only when an intent claims Rust ownership."""

    create_kind = {
        "ordinary": "create_ordinary",
        "price_triggered": "create_price_triggered",
    }.get(order.kind)
    if create_kind is None:
        return None
    candidates = list(
        session.scalars(
            select(ExecutionIntent)
            .where(
                ExecutionIntent.kind == create_kind,
                ExecutionIntent.managed_order_id == order.id,
            )
            .limit(2)
        ).all()
    )
    claims_market_engine = False
    for intent in candidates:
        try:
            payload = json.loads(intent.payload_json)
        except (TypeError, ValueError):
            continue
        if (
            isinstance(payload, dict)
            and payload.get("market_engine_binding") is not None
        ):
            claims_market_engine = True
            break
    if not claims_market_engine:
        return None
    return _validate_specialized_create_intent_candidates(
        order, candidates, required=True
    )


def _target_take_profit_base_reservation(
    session: Session,
    order: ManagedOrder,
) -> Decimal:
    """Return the durable rolling-base reservation of an untriggered target TP."""

    if (
        order.purpose != "take_profit"
        or order.kind != "price_triggered"
        or order.status not in {"prepared", "open"}
        or order.gate_order_id is not None
        or order.filled_quantity != ZERO
        or order.terminal_fill_quantity is not None
    ):
        raise StateConflict("target take-profit is triggered or unresolved")
    intent = _specialized_create_intent_for_order(
        session,
        order,
        required=True,
    )
    prepared_parent = (
        intent is not None
        and order.status == "prepared"
        and intent.status == "prepared"
        and order.gate_price_order_id is None
        and intent.gate_order_id is None
        and intent.error_code is None
    )
    open_parent = (
        intent is not None
        and order.status == "open"
        and intent.status == "submitted"
        and order.gate_price_order_id is not None
        and intent.gate_order_id == order.gate_price_order_id
        and intent.gate_order_id_format_version == 1
        and intent.error_code is None
    )
    if not (prepared_parent or open_parent):
        raise StateConflict("target take-profit create state is unresolved")
    try:
        payload = json.loads(
            intent.payload_json,
            object_pairs_hook=_unique_json_object,
        )
        allocation_mode = payload.get("allocation_mode")
        raw_base_quantity = payload.get("base_allocation_quantity")
        if not isinstance(raw_base_quantity, str):
            raise ValueError("base allocation is not text")
        base_quantity = _canonical_nonnegative_decimal(
            "base_allocation_quantity",
            Decimal(raw_base_quantity),
        )
    except (AttributeError, ArithmeticError, RepositoryValidationError, ValueError):
        raise StateConflict(
            "target take-profit allocation provenance conflicts"
        ) from None
    if (
        allocation_mode not in {"aggregate", "tail_only"}
        or (allocation_mode == "aggregate" and base_quantity <= ZERO)
        or (allocation_mode == "tail_only" and base_quantity != ZERO)
        or base_quantity > order.requested_quantity
    ):
        raise StateConflict("target take-profit allocation provenance conflicts")
    return base_quantity


def _cross_group_target_exit_reservation(
    session: Session,
    *,
    cycle_ids: set[int],
    source_cycle_id: int,
    target_cycle_id: int,
    target_refill_order_id: int | None,
) -> Decimal:
    """Validate active order coexistence and total the target base reservation."""

    active_orders = list(
        session.scalars(
            select(ManagedOrder).where(
                ManagedOrder.side_cycle_id.in_(cycle_ids),
                ManagedOrder.status.in_(
                    (
                        "prepared",
                        "submitted",
                        "open",
                        "partially_filled",
                        "cancel_pending",
                        "failed",
                        "unknown",
                    )
                ),
            )
        )
    )
    target_base_reservation = ZERO
    observed_target_refill_id: int | None = None
    for order in active_orders:
        if order.purpose == "replenishment":
            continue
        if order.purpose == "base_refill":
            if (
                order.id != target_refill_order_id
                or order.side_cycle_id != target_cycle_id
                or order.kind != "ordinary"
                or order.status not in {"prepared", "submitted", "open"}
                or order.filled_quantity != ZERO
                or order.terminal_fill_quantity is not None
                or order.reduce_only
            ):
                raise StateConflict("cross aggregate has an unsafe base refill")
            observed_target_refill_id = order.id
            continue
        if order.purpose == "take_profit" and order.side_cycle_id == target_cycle_id:
            target_base_reservation += _target_take_profit_base_reservation(
                session,
                order,
            )
            continue
        if order.purpose == "take_profit" and order.side_cycle_id == source_cycle_id:
            raise StateConflict("cross aggregate source has an active take-profit")
        if order.status == "unknown":
            raise StateConflict("cross aggregate exit state is unknown")
        raise StateConflict("cross aggregate cycle has an active order")
    if observed_target_refill_id != target_refill_order_id:
        raise StateConflict("cross aggregate base refill binding is inconsistent")
    return target_base_reservation


def _validate_target_take_profit_cross_capacity(
    session: Session,
    *,
    cycle: SideCycle,
    allocation_mode: str | None,
    base_allocation_quantity: Decimal | None,
) -> None:
    """Require explicit target metadata and keep it within cross capacity."""

    groups = list(
        session.scalars(
            select(CrossAggregateGroup).where(
                CrossAggregateGroup.run_id == cycle.run_id,
                CrossAggregateGroup.opposite_cycle_id == cycle.id,
                CrossAggregateGroup.status.in_(
                    ("planned", "prepared", "active", "draining")
                ),
            )
        )
    )
    if not groups:
        return
    if (
        allocation_mode not in {"aggregate", "tail_only"}
        or base_allocation_quantity is None
    ):
        raise StateConflict(
            "cross target take-profit allocation metadata is required"
        )
    if allocation_mode == "tail_only":
        if base_allocation_quantity != ZERO:
            raise StateConflict(
                "cross target take-profit allocation metadata conflicts"
            )
        return
    if base_allocation_quantity <= ZERO:
        raise StateConflict(
            "cross target take-profit allocation metadata conflicts"
        )
    runtime = session.scalar(
        select(ExecutionCycleRuntime).where(
            ExecutionCycleRuntime.side_cycle_id == cycle.id
        )
    )
    base = (
        None
        if runtime is None or runtime.rolling_base_batch_id is None
        else session.get(VirtualBatch, runtime.rolling_base_batch_id)
    )
    if base is None or base.side_cycle_id != cycle.id:
        raise StateConflict(
            "target take-profit cross reservation reference conflicts"
        )

    group_ids = {group.id for group in groups}
    allocations = list(
        session.scalars(
            select(CrossAggregateAllocation).where(
                CrossAggregateAllocation.group_id.in_(group_ids),
                CrossAggregateAllocation.leg == "opposite",
            )
        )
    )
    allocation_by_group: dict[int, CrossAggregateAllocation] = {}
    for allocation in allocations:
        if allocation.group_id in allocation_by_group:
            raise StateConflict(
                "target take-profit cross reservation provenance conflicts"
            )
        allocation_by_group[allocation.group_id] = allocation
    if set(allocation_by_group) != group_ids:
        raise StateConflict(
            "target take-profit cross reservation provenance conflicts"
        )

    cross_reservation = ZERO
    for allocation in allocation_by_group.values():
        pending = allocation.planned_quantity - allocation.applied_quantity
        if pending < ZERO or allocation.batch_id != base.id:
            raise StateConflict(
                "target take-profit cross reservation reference conflicts"
            )
        cross_reservation += pending
    if base_allocation_quantity + cross_reservation > base.remaining_quantity:
        raise StateConflict(
            "target take-profit combined base reservation is insufficient"
        )


def _validate_specialized_create_intent_candidates(
    order: ManagedOrder,
    candidates: list[ExecutionIntent],
    *,
    required: bool,
    price_stage: str | None = None,
) -> ExecutionIntent | None:
    create_kind = {
        "ordinary": "create_ordinary",
        "price_triggered": "create_price_triggered",
    }.get(order.kind)
    if create_kind is None:
        if required:
            raise StateConflict("managed order create provenance is unsupported")
        return None
    if not candidates:
        if required:
            raise StateConflict("managed order has no create intent provenance")
        return None
    if len(candidates) != 1:
        raise StateConflict("managed order create intent provenance is ambiguous")
    intent = candidates[0]
    try:
        payload = json.loads(intent.payload_json)
    except (TypeError, ValueError):
        raise StateConflict("managed order create intent payload is invalid") from None
    if (
        not isinstance(payload, dict)
        or type(payload.get("managed_order_id")) is not int
        or payload.get("managed_order_id") != order.id
        or intent.managed_order_id != order.id
        or intent.run_id != order.run_id
        or intent.side != order.side
        or intent.kind != create_kind
        or payload.get("order_kind") != order.kind
    ):
        raise StateConflict("managed order create intent provenance link conflicts")
    if intent.gate_order_id is not None:
        try:
            _gate_order_id("create intent result ID", intent.gate_order_id)
        except RepositoryValidationError:
            raise StateConflict("create intent result ID is not canonical") from None
        if intent.gate_order_id_format_version != 1:
            raise StateConflict("create intent result ID format is unsupported")
    if order.kind == "ordinary" and order.gate_order_id is not None:
        if (
            intent.gate_order_id != order.gate_order_id
            or intent.status not in {"submitted", "confirmed", "unknown"}
        ):
            raise StateConflict("ordinary create intent provenance conflicts")
    if order.kind == "price_triggered" and order.gate_price_order_id is not None:
        if intent.gate_order_id != order.gate_price_order_id:
            raise StateConflict("price parent create intent provenance conflicts")
        if order.gate_order_id is not None and intent.status != "confirmed":
            raise StateConflict("price child create intent is not confirmed")
    if price_stage == "child" and (
        order.kind != "price_triggered"
        or order.gate_price_order_id is None
        or order.gate_order_id is None
        or intent.status != "confirmed"
    ):
        raise StateConflict("price child create intent provenance is incomplete")
    if price_stage == "replacement":
        locally_crossed = (
            order.kind == "price_triggered"
            and order.status == "canceled"
            and order.gate_price_order_id is None
            and order.gate_order_id is None
            and order.filled_quantity == ZERO
            and order.terminal_fill_quantity == ZERO
            and intent.status == "failed"
            and intent.error_code == PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
            and intent.gate_order_id is None
        )
        definitively_rejected = (
            order.kind == "price_triggered"
            and order.status == "canceled"
            and order.gate_price_order_id is None
            and order.gate_order_id is None
            and order.filled_quantity == ZERO
            and order.terminal_fill_quantity == ZERO
            and intent.status == "failed"
            and intent.error_code == "gate_price_create_rejected"
            and intent.gate_order_id is None
        )
        if (
            order.kind != "price_triggered"
            or (
                order.gate_price_order_id is None
                and not (locally_crossed or definitively_rejected)
            )
        ):
            raise StateConflict(
                "price replacement create intent provenance is incomplete"
            )
    return intent


def _prefetch_specialized_create_intents(
    session: Session, orders: list[ManagedOrder]
) -> dict[int, list[ExecutionIntent]]:
    grouped: dict[int, list[ExecutionIntent]] = {order.id: [] for order in orders}
    order_ids = sorted(grouped)
    for offset in range(0, len(order_ids), SQLITE_IN_CHUNK):
        chunk = order_ids[offset : offset + SQLITE_IN_CHUNK]
        intents = session.scalars(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id.in_(chunk),
                ExecutionIntent.kind.in_(
                    {"create_ordinary", "create_price_triggered"}
                ),
            )
        ).all()
        for intent in intents:
            if intent.managed_order_id in grouped:
                grouped[intent.managed_order_id].append(intent)
    return grouped


def _terminal_fill_quantity(
    order: ManagedOrder,
    order_status: str,
    supplied: object,
) -> Decimal | None:
    terminal = order_status in {"filled", "canceled"}
    if not terminal:
        if supplied is not None:
            raise RepositoryValidationError(
                "nonterminal ordinary order cannot bind terminal fill quantity"
            )
        return None
    if supplied is None:
        raise RepositoryValidationError(
            "terminal ordinary order requires terminal fill quantity"
        )
    quantity = _canonical_nonnegative_decimal(
        "terminal_fill_quantity", supplied
    )
    if (
        quantity != quantity.to_integral_value()
        or quantity > Decimal(MAX_INT64)
    ):
        raise RepositoryValidationError(
            "terminal_fill_quantity must be a nonnegative integral int64 Decimal"
        )
    if quantity > order.requested_quantity:
        raise StateConflict("terminal fill quantity exceeds requested quantity")
    if order_status == "filled" and quantity != order.requested_quantity:
        raise StateConflict(
            "filled terminal order requires the full requested quantity cap"
        )
    if order.filled_quantity > quantity:
        raise StateConflict("recorded fills exceed terminal fill quantity")
    persisted = order.terminal_fill_quantity
    if persisted is not None and persisted != quantity:
        raise IdempotencyConflict("terminal fill quantity conflicts")
    return quantity


def _validate_json_value(
    value: object,
    *,
    depth: int,
    active: set[int],
    counter: list[int],
) -> None:
    if depth > MAX_JSON_DEPTH:
        raise RepositoryValidationError("JSON payload exceeds depth limit")
    counter[0] += 1
    if counter[0] > MAX_JSON_ITEMS:
        raise RepositoryValidationError("JSON payload exceeds item limit")

    if value is None or isinstance(value, bool):
        return
    if type(value) is int:
        if abs(value) >= 10**MAX_INTEGER_DIGITS:
            raise RepositoryValidationError("JSON integer exceeds digit limit")
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise RepositoryValidationError("JSON numbers must be finite")
        return
    if isinstance(value, str):
        if len(value) > MAX_JSON_STRING_CHARS:
            raise RepositoryValidationError("JSON string exceeds size limit")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as error:
            raise RepositoryValidationError("JSON strings must contain valid Unicode") from error
        return
    if isinstance(value, Decimal):
        raise RepositoryValidationError(
            "Decimal JSON values must be encoded explicitly as strings"
        )

    if type(value) is dict:
        identity = id(value)
        if identity in active:
            raise RepositoryValidationError("JSON payload cannot contain cycles")
        active.add(identity)
        try:
            for key, item in value.items():
                if not isinstance(key, str) or len(key) > MAX_JSON_KEY_CHARS:
                    raise RepositoryValidationError("JSON object keys must be bounded strings")
                try:
                    key.encode("utf-8")
                except UnicodeEncodeError as error:
                    raise RepositoryValidationError(
                        "JSON object keys must contain valid Unicode"
                    ) from error
                _validate_json_value(
                    item,
                    depth=depth + 1,
                    active=active,
                    counter=counter,
                )
        finally:
            active.remove(identity)
        return

    if type(value) is list:
        identity = id(value)
        if identity in active:
            raise RepositoryValidationError("JSON payload cannot contain cycles")
        active.add(identity)
        try:
            for item in value:
                _validate_json_value(
                    item,
                    depth=depth + 1,
                    active=active,
                    counter=counter,
                )
        finally:
            active.remove(identity)
        return

    raise RepositoryValidationError("JSON payload contains an unsupported type")


def _canonical_json(payload: object) -> str:
    _validate_json_value(payload, depth=0, active=set(), counter=[0])
    try:
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError, OverflowError) as error:
        raise RepositoryValidationError("JSON payload cannot be serialized") from error
    try:
        encoded_size = len(encoded.encode("utf-8"))
    except UnicodeEncodeError as error:
        raise RepositoryValidationError("JSON payload contains invalid Unicode") from error
    if encoded_size > MAX_JSON_BYTES:
        raise RepositoryValidationError("JSON payload exceeds size limit")
    return encoded


def _canonical_json_object(name: str, payload: object) -> str:
    if type(payload) is not dict:
        raise RepositoryValidationError(f"{name} must be a JSON object")
    return _canonical_json(payload)


def _market_engine_binding(value: object) -> dict[str, object]:
    """Validate the exact frozen candidate/allocation material carried by an intent."""

    if type(value) is not dict:
        raise RepositoryValidationError("market engine binding must be a JSON object")
    expected = {
        "protocol_version",
        "engine_generation",
        "strategy_group_id",
        "candidate_id",
        "trigger_identity",
        "quote_sequence",
        "quote_received_at",
        "config_version",
        "position_version",
        "aggregate_group_version",
        "aggregate_plan",
        "resolved_allocations",
    }
    if set(value) != expected:
        raise RepositoryValidationError("market engine binding shape conflicts")
    if value.get("protocol_version") != 1:
        raise RepositoryValidationError("market engine protocol version conflicts")
    for name in (
        "engine_generation",
        "candidate_id",
        "trigger_identity",
    ):
        item = value.get(name)
        if not isinstance(item, str) or _MARKET_ENGINE_ID_RE.fullmatch(item) is None:
            raise RepositoryValidationError(f"market engine {name} is invalid")
    for name in (
        "strategy_group_id",
        "quote_sequence",
        "quote_received_at",
        "config_version",
        "position_version",
        "aggregate_group_version",
    ):
        _positive_int(name, value.get(name))

    plan = value.get("aggregate_plan")
    resolved = value.get("resolved_allocations")
    if type(resolved) is not list:
        raise RepositoryValidationError("market engine resolved allocations are invalid")
    if plan is None:
        if resolved:
            raise RepositoryValidationError("direct candidate cannot resolve allocations")
    else:
        if type(plan) is not dict or set(plan) != {
            "kind",
            "aggregate_group_id",
            "role",
            "cycle_id",
            "side",
            "leg_id",
            "allocations",
        }:
            raise RepositoryValidationError("market engine aggregate plan is invalid")
        kind = plan.get("kind")
        role = plan.get("role")
        leg_id = plan.get("leg_id")
        if (kind, role, leg_id is None) not in {
            ("same_symbol", "initiator", True),
            ("same_symbol", "opposite", True),
            ("cross_symbol", "source", False),
            ("cross_symbol", "target", False),
        }:
            raise RepositoryValidationError("market engine aggregate identity conflicts")
        _positive_int("aggregate_group_id", plan.get("aggregate_group_id"))
        _positive_int("aggregate_cycle_id", plan.get("cycle_id"))
        if leg_id is not None:
            _positive_int("aggregate_leg_id", leg_id)
        if plan.get("side") not in {"long", "short"}:
            raise RepositoryValidationError("market engine aggregate side is invalid")
        demands = plan.get("allocations")
        if type(demands) is not list or not demands or len(demands) != len(resolved):
            raise RepositoryValidationError("market engine allocation count conflicts")
        allocation_ids: set[int] = set()
        batch_ids: set[int] = set()
        for demand, binding in zip(demands, resolved, strict=True):
            if type(demand) is not dict or set(demand) != {
                "allocation_id",
                "installed_at_candidate",
                "batch_id",
                "planned_quantity",
                "applied_quantity",
            }:
                raise RepositoryValidationError("market engine allocation demand is invalid")
            allocation_id = demand.get("allocation_id")
            installed = demand.get("installed_at_candidate")
            batch_id = _positive_int("aggregate_batch_id", demand.get("batch_id"))
            if type(installed) is not bool or installed is not (allocation_id is not None):
                raise RepositoryValidationError("market engine allocation install proof conflicts")
            if allocation_id is not None:
                allocation_id = _positive_int("aggregate_allocation_id", allocation_id)
            try:
                planned = _canonical_positive_decimal(
                    "aggregate planned quantity",
                    Decimal(demand.get("planned_quantity")),
                )
                applied = _canonical_nonnegative_decimal(
                    "aggregate applied quantity",
                    Decimal(demand.get("applied_quantity")),
                )
            except (ArithmeticError, TypeError, ValueError):
                raise RepositoryValidationError(
                    "market engine allocation quantity is invalid"
                ) from None
            if applied > planned or batch_id in batch_ids:
                raise RepositoryValidationError("market engine allocation demand conflicts")
            batch_ids.add(batch_id)
            if allocation_id is not None:
                if allocation_id in allocation_ids:
                    raise RepositoryValidationError("market engine allocation ID conflicts")
                allocation_ids.add(allocation_id)
            if type(binding) is not dict or set(binding) != {
                "allocation_id",
                "kind",
                "aggregate_group_id",
                "role",
                "batch_id",
            }:
                raise RepositoryValidationError("market engine allocation binding is invalid")
            resolved_id = _positive_int(
                "resolved_allocation_id", binding.get("allocation_id")
            )
            if (
                binding.get("kind") != kind
                or binding.get("aggregate_group_id") != plan.get("aggregate_group_id")
                or binding.get("role") != role
                or binding.get("batch_id") != batch_id
                or (allocation_id is not None and resolved_id != allocation_id)
            ):
                raise RepositoryValidationError("market engine allocation binding conflicts")

    # Copy through the repository's bounded canonical JSON encoder so callers cannot
    # retain mutable nested objects after preparation.
    return json.loads(_canonical_json_object("market engine binding", value))


def _canonical_integer_leverage(name: str, value: object) -> str:
    if isinstance(value, Decimal):
        candidate = value
    elif type(value) is int:
        candidate = Decimal(value)
    elif isinstance(value, str):
        try:
            candidate = Decimal(value)
        except Exception as error:
            raise RepositoryValidationError(f"{name} is invalid") from error
    else:
        raise RepositoryValidationError(f"{name} is invalid")
    if (
        not candidate.is_finite()
        or candidate != candidate.to_integral_value()
        or not Decimal("1") <= candidate <= Decimal("100")
    ):
        raise RepositoryValidationError(f"{name} is invalid")
    return str(int(candidate))


def _canonical_signed_decimal(name: str, value: object) -> Decimal:
    if not isinstance(value, Decimal):
        raise RepositoryValidationError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise RepositoryValidationError(f"{name} must be finite")
    if value.is_zero():
        return ZERO
    try:
        magnitude = validated_execution_decimal(name, value.copy_abs())
    except (TypeError, ValueError) as error:
        raise RepositoryValidationError(str(error)) from error
    return magnitude.copy_negate() if value < ZERO else magnitude


def _canonical_positive_decimal(name: str, value: object) -> Decimal:
    if not isinstance(value, Decimal):
        raise RepositoryValidationError(f"{name} must be a Decimal")
    try:
        return validated_execution_decimal(name, value)
    except (TypeError, ValueError) as error:
        raise RepositoryValidationError(str(error)) from error


def _plain_positive_decimal_text(name: str, value: object) -> str:
    return format(_canonical_positive_decimal(name, value), "f")


def _canonical_nonnegative_decimal(name: str, value: object) -> Decimal:
    if not isinstance(value, Decimal):
        raise RepositoryValidationError(f"{name} must be a Decimal")
    if not value.is_finite() or value < ZERO:
        raise RepositoryValidationError(f"{name} must be finite and nonnegative")
    if value.is_zero():
        return ZERO
    return _canonical_positive_decimal(name, value)


def _decimal_text(value: Decimal) -> str:
    canonical = _canonical_nonnegative_decimal("receipt decimal", value)
    return format(canonical, "f")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _parse_exit_receipt(payload_json: str) -> dict[str, object]:
    if not isinstance(payload_json, str):
        raise AllocationConflict("batch exit receipt is not text")
    try:
        payload_size = len(payload_json.encode("utf-8"))
    except UnicodeEncodeError as error:
        raise AllocationConflict("batch exit receipt contains invalid Unicode") from error
    if payload_size > MAX_JSON_BYTES:
        raise AllocationConflict("batch exit receipt exceeds its size limit")
    try:
        raw = json.loads(payload_json, object_pairs_hook=_unique_json_object)
    except (TypeError, ValueError, json.JSONDecodeError) as error:
        raise AllocationConflict("batch exit receipt is invalid") from error
    if type(raw) is not dict or set(raw) != _EXIT_RECEIPT_KEYS:
        raise AllocationConflict("batch exit receipt shape is invalid")
    if raw["version"] != 1:
        raise AllocationConflict("batch exit receipt version is unsupported")
    parsed: dict[str, object] = {"version": 1}
    for key in (
        "side_cycle_id",
        "managed_order_id",
        "base_batch_id",
        "tail_batch_id",
    ):
        try:
            parsed[key] = _positive_int(key, raw[key])
        except RepositoryValidationError as error:
            raise AllocationConflict("batch exit receipt identity is invalid") from error
    for key in _EXIT_RECEIPT_DECIMAL_FIELDS:
        value = raw[key]
        if not isinstance(value, str) or len(value) > 40:
            raise AllocationConflict("batch exit receipt decimal is invalid")
        try:
            decimal_value = Decimal(value)
            if key in {"allocated_quantity", "base_authorized_quantity"}:
                parsed[key] = _canonical_nonnegative_decimal(key, decimal_value)
            else:
                parsed[key] = _canonical_positive_decimal(key, decimal_value)
        except (RepositoryValidationError, ValueError) as error:
            raise AllocationConflict("batch exit receipt decimal is invalid") from error
        if _decimal_text(parsed[key]) != value:
            raise AllocationConflict("batch exit receipt decimal is not canonical")
    requested = parsed["requested_quantity"]
    authorized = Fraction(parsed["base_authorized_quantity"]) + Fraction(
        parsed["tail_authorized_quantity"]
    )
    if authorized != Fraction(requested):
        raise AllocationConflict("batch exit receipt authorization is inconsistent")
    if parsed["allocated_quantity"] > requested:
        raise AllocationConflict("batch exit receipt allocation exceeds authorization")
    if parsed["base_batch_id"] == parsed["tail_batch_id"]:
        if (
            parsed["base_authorized_quantity"] != ZERO
            or parsed["base_original_quantity"] != parsed["tail_original_quantity"]
            or parsed["base_remaining_before"] != parsed["tail_remaining_before"]
            or parsed["base_average_price"] != parsed["tail_average_price"]
        ):
            raise AllocationConflict("single-batch exit receipt is inconsistent")
    return parsed


def _exit_receipt_json(values: dict[str, object]) -> str:
    rendered = {
        key: (_decimal_text(value) if key in _EXIT_RECEIPT_DECIMAL_FIELDS else value)
        for key, value in values.items()
    }
    return _canonical_json(rendered)


def _authorized_allocations(
    receipt: dict[str, object], cumulative: Decimal
) -> tuple[Decimal, Decimal]:
    cumulative_fraction = Fraction(cumulative)
    tail_authorized = Fraction(receipt["tail_authorized_quantity"])
    base_authorized = Fraction(receipt["base_authorized_quantity"])
    tail = min(cumulative_fraction, tail_authorized)
    base = cumulative_fraction - tail
    if base < 0 or base > base_authorized:
        raise AllocationConflict("cumulative exit exceeds its original authorization")
    return _terminating_decimal(base), _terminating_decimal(tail)


def _terminating_decimal(value: Fraction) -> Decimal:
    numerator = value.numerator
    denominator = value.denominator
    twos = 0
    fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    if denominator != 1:
        raise RepositoryValidationError("quantity is not exactly representable")
    scale = max(twos, fives)
    coefficient = abs(numerator) * 2 ** (scale - twos) * 5 ** (scale - fives)
    digits = tuple(int(character) for character in str(coefficient)) if coefficient else (0,)
    return Decimal((int(numerator < 0), digits, -scale))


def _exact_sum(name: str, left: Decimal, right: Decimal) -> Decimal:
    try:
        return validated_execution_decimal(
            name, _terminating_decimal(Fraction(left) + Fraction(right))
        )
    except ValueError as error:
        raise FillConflict(f"{name} exceeds the execution decimal domain") from error


def _rounded_average(value: Fraction) -> Decimal:
    """Round an exact positive ratio half-even to DECIMAL(36,18), context-free."""
    scale = 10**18
    scaled_numerator = value.numerator * scale
    quotient, remainder = divmod(scaled_numerator, value.denominator)
    doubled = remainder * 2
    if doubled > value.denominator or (
        doubled == value.denominator and quotient % 2 == 1
    ):
        quotient += 1
    digits = tuple(int(character) for character in str(quotient)) if quotient else (0,)
    rounded = Decimal((0, digits, -18))
    try:
        return validated_execution_decimal("weighted average", rounded)
    except ValueError as error:
        raise FillConflict("weighted average exceeds the execution decimal domain") from error


def _gate_trade_id(value: object) -> str:
    if not isinstance(value, str) or not value.isascii() or not value.isdigit():
        raise RepositoryValidationError("gate_trade_id must be a canonical positive int64 string")
    if value == "0" or value.startswith("0") or len(value) > 19:
        raise RepositoryValidationError("gate_trade_id must be a canonical positive int64 string")
    if int(value) > MAX_INT64:
        raise RepositoryValidationError("gate_trade_id must be a canonical positive int64 string")
    return value


def _aware_utc_datetime(name: str, value: object) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise RepositoryValidationError(f"{name} must be a timezone-aware datetime")
    try:
        return value.astimezone(timezone.utc)
    except (OverflowError, ValueError) as error:
        raise RepositoryValidationError(f"{name} is outside the UTC datetime range") from error


def _validated_fill_values(
    side_cycle_id: object,
    managed_order_id: object,
    gate_trade_id: object,
    layer_no: object,
    quantity: object,
    price: object,
    fee: object,
    occurred_at: object,
) -> tuple[int, int, str, int, Decimal, Decimal, Decimal, datetime]:
    validated_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
    validated_order_id = _positive_int("managed_order_id", managed_order_id)
    trade_id = _gate_trade_id(gate_trade_id)
    if type(layer_no) is not int or not 0 <= layer_no <= 31:
        raise RepositoryValidationError("layer_no must be an integer from 0 to 31")
    return (
        validated_cycle_id,
        validated_order_id,
        trade_id,
        layer_no,
        _canonical_positive_decimal("quantity", quantity),
        _canonical_positive_decimal("price", price),
        _canonical_signed_decimal("fee", fee),
        _aware_utc_datetime("occurred_at", occurred_at),
    )


class ExecutionRepository:
    """Own complete, short transactions for execution state writes."""

    def __init__(
        self,
        database: Database,
        *,
        clock: Callable[[], datetime] | None = None,
        execution_authority: ExecutionAuthority | None = None,
    ) -> None:
        if not isinstance(database, Database):
            raise RepositoryValidationError("database must be a Database")
        if clock is not None and not callable(clock):
            raise RepositoryValidationError("clock must be callable")
        if execution_authority is not None and not isinstance(
            execution_authority, ExecutionAuthority
        ):
            raise RepositoryValidationError("execution_authority is invalid")
        self._database = database
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._execution_authority = execution_authority
        self._capability_lock = threading.Lock()
        self._transaction_local = threading.local()
        self._dispatch_permits: WeakKeyDictionary[
            AccountActionDispatchPermit, _DispatchCapabilityState
        ] = WeakKeyDictionary()
        self._consumed_dispatches: WeakKeyDictionary[
            ConsumedAccountActionDispatch, _DispatchCapabilityState
        ] = WeakKeyDictionary()
        self._preflight_proofs: WeakKeyDictionary[
            ValidatedPreflightProof, _DispatchCapabilityState
        ] = WeakKeyDictionary()

    def _now(self) -> datetime:
        try:
            value = self._clock()
        except Exception as error:
            raise RepositoryValidationError("clock failed") from error
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise RepositoryValidationError("clock must return a timezone-aware datetime")
        return value.astimezone(timezone.utc)

    def _assert_execution_scope(self, *, environment: str, contract: str) -> None:
        """Keep TestNet behavior, but require an unforgeable settings authority for live."""

        environment = _environment(environment)
        contract = _contract(contract)
        if environment == "testnet":
            return
        authority = self._execution_authority
        if authority is None:
            raise StateConflict("live execution authority is required")
        try:
            authority.assert_repository_scope(
                environment=environment, contract=contract
            )
        except ExecutionAuthorityDenied as error:
            raise StateConflict("live execution authority denied this route") from error

    @contextmanager
    def _transaction(self, *, immediate: bool = True) -> Generator[Session, None, None]:
        parent_session = getattr(self._transaction_local, "session", None)
        if parent_session is not None:
            yield parent_session
            return
        connection = None
        transaction = None
        session = None
        try:
            connection = self._database.engine.connect()
            if immediate and connection.dialect.name == "sqlite":
                # Database's begin listener turns this transaction into BEGIN IMMEDIATE.
                connection.info["migration_transaction"] = True
            transaction = connection.begin()
            session = Session(bind=connection, expire_on_commit=False, autoflush=False)
            self._transaction_local.session = session
            yield session
            session.flush()
            transaction.commit()
        except IntegrityError as error:
            if transaction is not None and transaction.is_active:
                transaction.rollback()
            raise StateConflict("repository constraint conflict") from error
        except SQLAlchemyError as error:
            if transaction is not None and transaction.is_active:
                transaction.rollback()
            raise ExecutionRepositoryError("repository database operation failed") from error
        except Exception:
            if transaction is not None and transaction.is_active:
                transaction.rollback()
            raise
        finally:
            if (
                session is not None
                and getattr(self._transaction_local, "session", None)
                is session
            ):
                del self._transaction_local.session
            if session is not None:
                session.close()
            if connection is not None:
                connection.close()

    @staticmethod
    def _detach(session: Session, value: ModelT) -> ModelT:
        session.flush()
        session.expunge(value)
        return value

    @staticmethod
    def _detach_many(session: Session, values: list[ModelT]) -> tuple[ModelT, ...]:
        session.flush()
        for value in values:
            session.expunge(value)
        return tuple(values)

    def create_run(
        self,
        strategy_id: int,
        api_connection_id: int,
        environment: str,
        config_snapshot: object,
        *,
        source_namespace: str,
    ) -> StrategyRun:
        strategy_id = _positive_int("strategy_id", strategy_id)
        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        environment = _bounded_text("environment", environment, maximum=16)
        if environment not in {"testnet", "live"}:
            raise RepositoryValidationError("environment must be testnet or live")
        namespace = _source_namespace(source_namespace)
        snapshot_json = _canonical_json_object("config_snapshot", config_snapshot)
        now = self._now()
        with self._transaction() as session:
            strategy = session.get(StrategyConfig, strategy_id)
            connection = session.get(ApiConnection, api_connection_id)
            if strategy is None or connection is None:
                raise RepositoryNotFound("strategy or API connection was not found")
            if strategy.api_connection_id != api_connection_id:
                raise StateConflict("strategy does not belong to the API connection")
            if connection.environment != environment:
                raise StateConflict("API connection environment does not match the run")
            if connection.purpose == "trading":
                raise StateConflict(
                    "trading runs require an execution lease and confirmed preflight"
                )
            settle = _settle(strategy.settle)
            contract = _contract(strategy.symbol)
            run = StrategyRun(
                strategy_id=strategy_id,
                api_connection_id=api_connection_id,
                environment=environment,
                source_namespace=namespace,
                settle=settle,
                contract=contract,
                config_snapshot_json=snapshot_json,
                started_at=now,
                created_at=now,
                updated_at=now,
            )
            session.add(run)
            return self._detach(session, run)

    def create_side_cycle(self, run_id: int, side: str, cycle_no: int) -> SideCycle:
        run_id = _positive_int("run_id", run_id)
        side = _side(side)
        cycle_no = _positive_int("cycle_no", cycle_no)
        now = self._now()
        with self._transaction() as session:
            if session.get(StrategyRun, run_id) is None:
                raise RepositoryNotFound("strategy run was not found")
            existing = session.scalar(
                select(SideCycle).where(
                    SideCycle.run_id == run_id,
                    SideCycle.side == side,
                    SideCycle.cycle_no == cycle_no,
                )
            )
            if existing is not None:
                return self._detach(session, existing)
            cycle = SideCycle(
                run_id=run_id,
                side=side,
                cycle_no=cycle_no,
                created_at=now,
                updated_at=now,
            )
            session.add(cycle)
            return self._detach(session, cycle)

    def ensure_run_runtime(self, run_id: int) -> ExecutionRunRuntime:
        run_id = _positive_int("run_id", run_id)
        now = self._now()
        with self._transaction() as session:
            if session.get(StrategyRun, run_id) is None:
                raise RepositoryNotFound("strategy run was not found")
            runtime = session.scalar(
                select(ExecutionRunRuntime).where(
                    ExecutionRunRuntime.run_id == run_id
                )
            )
            if runtime is None:
                runtime = ExecutionRunRuntime(
                    run_id=run_id,
                    command_kind="start",
                    command_seq=1,
                    risk_action="normal",
                    consecutive_rest_failures=0,
                    version=1,
                    created_at=now,
                    updated_at=now,
                )
                session.add(runtime)
            return self._detach(session, runtime)

    def ensure_cycle_runtime(self, side_cycle_id: int) -> ExecutionCycleRuntime:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        now = self._now()
        with self._transaction() as session:
            if session.get(SideCycle, side_cycle_id) is None:
                raise RepositoryNotFound("side cycle was not found")
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            if runtime is None:
                runtime = ExecutionCycleRuntime(
                    side_cycle_id=side_cycle_id,
                    replenishment_armed=False,
                    replenishment_target_price=None,
                    active_tier_snapshot=None,
                    take_profit_peak_price=None,
                    take_profit_target_price=None,
                    base_exit_entitlement_carry=ZERO,
                    rolling_base_batch_id=None,
                    rolling_base_reference_quantity=None,
                    version=1,
                    created_at=now,
                    updated_at=now,
                )
                session.add(runtime)
            return self._detach(session, runtime)

    def reset_group_trailing_trackers(self, strategy_group_id: int) -> int:
        """Discard rebuildable callback extrema after a runtime restart.

        Order/fill recovery runs before this boundary.  Durable inventory,
        rolling-base references, and in-flight aggregate submissions are left
        untouched; only quote-derived tracking state is cleared so the first
        fresh quote becomes the new baseline.
        """
        group_id = _positive_int("strategy_group_id", strategy_group_id)
        now = self._now()
        changed = 0
        with self._transaction() as session:
            if session.get(StrategyGroup, group_id) is None:
                raise RepositoryNotFound("strategy group was not found")
            strategy_ids = tuple(
                session.scalars(
                    select(StrategyGroupSymbol.strategy_id).where(
                        StrategyGroupSymbol.group_id == group_id
                    )
                ).all()
            )
            if strategy_ids:
                run_ids = tuple(
                    session.scalars(
                        select(StrategyRun.id).where(
                            StrategyRun.strategy_id.in_(strategy_ids),
                            StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                        )
                    ).all()
                )
            else:
                run_ids = ()
            cycles = (
                list(
                    session.scalars(
                        select(SideCycle).where(SideCycle.run_id.in_(run_ids))
                    ).all()
                )
                if run_ids
                else []
            )
            cycle_ids = tuple(cycle.id for cycle in cycles)
            for cycle in cycles:
                if (
                    cycle.armed
                    or cycle.extremum_price is not None
                    or cycle.peak_profit_rate != ZERO
                    or cycle.active_tier is not None
                ):
                    cycle.armed = False
                    cycle.extremum_price = None
                    cycle.peak_profit_rate = ZERO
                    cycle.active_tier = None
                    cycle.version += 1
                    cycle.updated_at = now
                    changed += 1
            runtimes = (
                list(
                    session.scalars(
                        select(ExecutionCycleRuntime).where(
                            ExecutionCycleRuntime.side_cycle_id.in_(cycle_ids)
                        )
                    ).all()
                )
                if cycle_ids
                else []
            )
            for runtime in runtimes:
                if (
                    runtime.replenishment_armed
                    or runtime.replenishment_target_price is not None
                    or runtime.active_tier_snapshot is not None
                    or runtime.take_profit_peak_price is not None
                    or runtime.take_profit_target_price is not None
                    or runtime.last_market_at is not None
                ):
                    runtime.replenishment_armed = False
                    runtime.replenishment_target_price = None
                    runtime.active_tier_snapshot = None
                    runtime.take_profit_peak_price = None
                    runtime.take_profit_target_price = None
                    runtime.last_market_at = None
                    runtime.version += 1
                    runtime.updated_at = now
                    changed += 1
            if run_ids:
                same_groups = list(
                    session.scalars(
                        select(CrossAggregateGroup).where(
                            CrossAggregateGroup.run_id.in_(run_ids),
                            CrossAggregateGroup.status == "planned",
                        )
                    ).all()
                )
                for aggregate in same_groups:
                    if (
                        aggregate.active_tier is not None
                        or aggregate.peak_profit_rate != ZERO
                        or aggregate.trigger_price is not None
                    ):
                        aggregate.active_tier = None
                        aggregate.peak_profit_rate = ZERO
                        aggregate.trigger_price = None
                        aggregate.version += 1
                        aggregate.updated_at = now
                        changed += 1
            cross_groups = list(
                session.scalars(
                    select(CrossSymbolAggregateGroup).where(
                        CrossSymbolAggregateGroup.strategy_group_id == group_id,
                        CrossSymbolAggregateGroup.status == "tracking",
                    )
                ).all()
            )
            for aggregate in cross_groups:
                if (
                    aggregate.active_tier is not None
                    or aggregate.peak_profit_rate != ZERO
                    or aggregate.trigger_profit_rate is not None
                    or aggregate.source_projected_pnl_usdt != ZERO
                    or aggregate.target_projected_pnl_usdt != ZERO
                    or aggregate.combined_projected_pnl_usdt != ZERO
                    or aggregate.current_profit_rate != ZERO
                ):
                    aggregate.active_tier = None
                    aggregate.peak_profit_rate = ZERO
                    aggregate.trigger_profit_rate = None
                    aggregate.source_projected_pnl_usdt = ZERO
                    aggregate.target_projected_pnl_usdt = ZERO
                    aggregate.combined_projected_pnl_usdt = ZERO
                    aggregate.current_profit_rate = ZERO
                    aggregate.version += 1
                    aggregate.updated_at = now
                    changed += 1
        return changed

    def initialize_rolling_base_reference(
        self,
        side_cycle_id: int,
        batch_id: int,
        quantity: Decimal,
        average_price: Decimal,
    ) -> ExecutionCycleRuntime:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        batch_id = _positive_int("batch_id", batch_id)
        quantity = _canonical_positive_decimal("quantity", quantity)
        average_price = _canonical_positive_decimal(
            "average_price", average_price
        )
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            batch = session.get(VirtualBatch, batch_id)
            if runtime is None or batch is None:
                raise RepositoryNotFound("rolling base runtime or batch was not found")
            if batch.side_cycle_id != side_cycle_id:
                raise StateConflict("rolling base batch belongs to another cycle")
            supplied = (batch.id, quantity, average_price)
            persisted = (
                runtime.rolling_base_batch_id,
                runtime.rolling_base_reference_quantity,
                runtime.rolling_base_reference_average_price,
            )
            if persisted == supplied:
                return self._detach(session, runtime)
            if persisted != (None, None, None):
                raise StateConflict("rolling base reference is already initialized")
            if quantity != batch.original_quantity or average_price != batch.average_price:
                raise StateConflict("rolling base reference conflicts with batch evidence")
            runtime.rolling_base_batch_id = batch.id
            runtime.rolling_base_reference_quantity = quantity
            runtime.rolling_base_reference_average_price = average_price
            runtime.rolling_base_refill_order_id = None
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def promote_rolling_base_reference(
        self,
        side_cycle_id: int,
        expected_batch_id: int,
        next_batch_id: int,
    ) -> ExecutionCycleRuntime:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_batch_id = _positive_int("expected_batch_id", expected_batch_id)
        next_batch_id = _positive_int("next_batch_id", next_batch_id)
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            current = session.get(VirtualBatch, expected_batch_id)
            promoted = session.get(VirtualBatch, next_batch_id)
            if runtime is None or current is None or promoted is None:
                raise RepositoryNotFound("rolling base promotion state was not found")
            if runtime.rolling_base_batch_id != expected_batch_id:
                raise StateConflict("rolling base promotion has a stale batch conflict")
            if runtime.rolling_base_refill_order_id is not None:
                raise StateConflict(
                    "rolling base promotion conflicts with a bound refill order"
                )
            if (
                current.side_cycle_id != side_cycle_id
                or promoted.side_cycle_id != side_cycle_id
                or current.remaining_quantity != ZERO
                or promoted.remaining_quantity <= ZERO
                or promoted.sequence_no <= current.sequence_no
            ):
                raise StateConflict("rolling base promotion evidence conflicts")
            runtime.rolling_base_batch_id = promoted.id
            runtime.rolling_base_reference_quantity = promoted.remaining_quantity
            runtime.rolling_base_reference_average_price = promoted.average_price
            runtime.rolling_base_reference_version += 1
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def bind_base_refill_order(
        self,
        side_cycle_id: int,
        expected_reference_version: int,
        order_id: int,
    ) -> ExecutionCycleRuntime:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_reference_version = _expected_version(
            expected_reference_version
        )
        order_id = _positive_int("order_id", order_id)
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("rolling base runtime was not found")
            if runtime.rolling_base_reference_version != expected_reference_version:
                raise StateConflict("rolling base reference version is stale")
            order = session.get(ManagedOrder, order_id)
            batch = session.get(VirtualBatch, runtime.rolling_base_batch_id)
            if order is None or batch is None:
                raise RepositoryNotFound("base refill order or batch was not found")
            if runtime.rolling_base_refill_order_id == order.id:
                return self._detach(session, runtime)
            if runtime.rolling_base_refill_order_id is not None:
                raise StateConflict("rolling base already has a refill order")
            reference = runtime.rolling_base_reference_quantity
            if (
                runtime.rolling_base_reference_average_price is None
                or reference is None
                or order.side_cycle_id != side_cycle_id
                or order.purpose != "base_refill"
                or order.reduce_only
                or order.status in {"canceled", "failed"}
                or order.requested_quantity != reference - batch.remaining_quantity
            ):
                raise StateConflict("base refill order binding conflicts")
            runtime.rolling_base_refill_order_id = order.id
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def apply_confirmed_base_refill(
        self,
        order_id: int,
        exact_fill_delta: Decimal,
        fill_vwap: Decimal,
        fingerprint: str,
    ) -> ExecutionCycleRuntime:
        order_id = _positive_int("order_id", order_id)
        exact_fill_delta = _canonical_positive_decimal(
            "exact_fill_delta", exact_fill_delta
        )
        fill_vwap = _canonical_positive_decimal("fill_vwap", fill_vwap)
        if (
            not isinstance(fingerprint, str)
            or not 1 <= len(fingerprint) <= 120
            or _LEASE_NAME_RE.fullmatch(fingerprint) is None
        ):
            raise RepositoryValidationError("base refill fingerprint is invalid")
        receipt_key = f"repo-base-refill:{fingerprint}"
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("base refill order was not found")
            create_intent = _market_engine_create_intent_for_order(
                session, order
            )

            def persist_market_engine_outcome() -> None:
                if create_intent is None:
                    return
                applied_quantity = _confirmed_special_fill_quantity(
                    session,
                    order,
                    intent_kind="apply_base_refill",
                )
                outcome = self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=create_intent,
                    order=order,
                    outcome_kind="fill",
                    terminal=(
                        order.status in {"filled", "canceled"}
                        and order.terminal_fill_quantity
                        == order.filled_quantity
                        and applied_quantity == order.filled_quantity
                    ),
                    cumulative_quantity=applied_quantity,
                )
                self._capture_direct_market_engine_fill_receipt_in_session(
                    session,
                    intent=create_intent,
                    order=order,
                    outcome=outcome,
                )

            payload = _canonical_json_object(
                "base refill receipt",
                {
                    "order_id": order_id,
                    "exact_fill_delta": str(exact_fill_delta),
                    "fill_vwap": str(fill_vwap),
                },
            )
            receipt = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == order.side_cycle_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("rolling base runtime was not found")
            if receipt is not None:
                if (
                    receipt.run_id != order.run_id
                    or receipt.side != order.side
                    or receipt.kind != "apply_base_refill"
                    or receipt.status != "confirmed"
                    or receipt.payload_json != payload
                ):
                    raise StateConflict("base refill replay conflicts")
                persist_market_engine_outcome()
                return self._detach(session, runtime)
            batch = session.get(VirtualBatch, runtime.rolling_base_batch_id)
            reference = runtime.rolling_base_reference_quantity
            reference_price = runtime.rolling_base_reference_average_price
            if (
                batch is None
                or reference is None
                or reference_price is None
                or runtime.rolling_base_refill_order_id != order.id
                or order.purpose != "base_refill"
                or order.reduce_only
                or order.status
                not in {"partially_filled", "filled", "canceled"}
                or exact_fill_delta > order.filled_quantity
                or batch.side_cycle_id != order.side_cycle_id
                or batch.remaining_quantity + exact_fill_delta > reference
            ):
                raise StateConflict("confirmed base refill evidence conflicts")
            rebuilt = rebuild_reference(
                batch.remaining_quantity,
                reference_price,
                exact_fill_delta,
                fill_vwap,
            )
            batch.remaining_quantity = rebuilt.quantity
            runtime.rolling_base_reference_average_price = rebuilt.average_price
            if rebuilt.quantity == reference:
                runtime.rolling_base_refill_order_id = None
            runtime.rolling_base_reference_version += 1
            runtime.version += 1
            runtime.updated_at = now
            session.add(
                ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="apply_base_refill",
                    idempotency_key=receipt_key,
                    payload_json=payload,
                    status="confirmed",
                    created_at=now,
                    updated_at=now,
                )
            )
            session.flush()
            persist_market_engine_outcome()
            return self._detach(session, runtime)

    def clear_terminal_base_refill_binding(
        self, order_id: int
    ) -> ExecutionCycleRuntime:
        """Release a fully applied terminal refill so a remaining deficit can rearm."""

        order_id = _positive_int("order_id", order_id)
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("base refill order was not found")
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id
                    == order.side_cycle_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("rolling base runtime was not found")
            if runtime.rolling_base_refill_order_id != order.id:
                return self._detach(session, runtime)
            if (
                order.purpose != "base_refill"
                or order.reduce_only
                or order.status not in {"canceled", "filled"}
                or order.terminal_fill_quantity is None
                or order.filled_quantity != order.terminal_fill_quantity
            ):
                raise StateConflict(
                    "base refill binding is not safely terminal"
                )
            applied_quantity = ZERO
            receipts = list(
                session.scalars(
                    select(ExecutionIntent).where(
                        ExecutionIntent.run_id == order.run_id,
                        ExecutionIntent.side == order.side,
                        ExecutionIntent.kind == "apply_base_refill",
                        ExecutionIntent.status == "confirmed",
                    )
                )
            )
            for receipt in receipts:
                try:
                    payload = json.loads(receipt.payload_json)
                    if payload.get("order_id") != order.id:
                        continue
                    delta = Decimal(payload["exact_fill_delta"])
                except (AttributeError, KeyError, TypeError, ValueError):
                    raise StateConflict(
                        "base refill application receipt is invalid"
                    ) from None
                if not delta.is_finite() or delta <= ZERO:
                    raise StateConflict(
                        "base refill application receipt is invalid"
                    )
                applied_quantity += delta
            if applied_quantity != order.terminal_fill_quantity:
                raise StateConflict(
                    "base refill terminal fills are not fully applied"
                )
            runtime.rolling_base_refill_order_id = None
            runtime.rolling_base_reference_version += 1
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def release_failed_untriggered_base_refill(
        self, order_id: int
    ) -> ManagedOrder:
        """Convert a proven zero-fill failed refill parent into a rearmable terminal."""

        order_id = _positive_int("order_id", order_id)
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("failed price order was not found")
            create_intents = list(
                session.scalars(
                    select(ExecutionIntent).where(
                        ExecutionIntent.managed_order_id == order.id,
                        ExecutionIntent.kind == "create_price_triggered",
                    )
                )
            )
            has_fill = session.scalar(
                select(ExecutionFill.id)
                .where(ExecutionFill.managed_order_id == order.id)
                .limit(1)
            ) is not None
            if (
                order.kind != "price_triggered"
                or order.purpose != "base_refill"
                or order.reduce_only
                or order.status != "failed"
                or order.gate_price_order_id is None
                or order.gate_order_id is not None
                or order.filled_quantity != ZERO
                or order.terminal_fill_quantity is not None
                or order.average_fill_price is not None
                or has_fill
                or len(create_intents) != 1
                or create_intents[0].status != "failed"
                or create_intents[0].gate_order_id
                != order.gate_price_order_id
            ):
                raise StateConflict(
                    "failed price parent is not proven untriggered and zero-fill"
                )
            intent = create_intents[0]
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id
                    == order.side_cycle_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("rolling base runtime was not found")
            if runtime.rolling_base_refill_order_id == order.id:
                runtime.rolling_base_refill_order_id = None
                runtime.rolling_base_reference_version += 1
                runtime.version += 1
                runtime.updated_at = now
            elif runtime.rolling_base_refill_order_id is not None:
                raise StateConflict(
                    "failed base refill binding conflicts with current runtime"
                )
            order.status = "canceled"
            order.terminal_fill_quantity = ZERO
            order.version += 1
            order.updated_at = now
            intent.error_code = PRICE_PARENT_FAILED_UNTRIGGERED_ERROR
            intent.version += 1
            intent.updated_at = now
            return self._detach(session, order)

    def create_cross_aggregate_group(
        self,
        run_id: int,
        initiator_cycle_id: int,
        opposite_cycle_id: int,
        *,
        expected_run_version: int,
        expected_cycle_versions: dict[int, int],
        expected_runtime_versions: dict[int, int],
        size_step: Decimal,
        target_layer_count: int | None = None,
    ) -> CrossAggregateGroup:
        """Atomically snapshot and reserve one immutable cross-side group."""
        run_id = _positive_int("run_id", run_id)
        initiator_cycle_id = _positive_int(
            "initiator_cycle_id", initiator_cycle_id
        )
        opposite_cycle_id = _positive_int(
            "opposite_cycle_id", opposite_cycle_id
        )
        expected_run_version = _expected_version(expected_run_version)
        if initiator_cycle_id == opposite_cycle_id:
            raise RepositoryValidationError("cross aggregate cycles must differ")
        expected_ids = {initiator_cycle_id, opposite_cycle_id}
        if (
            not isinstance(expected_cycle_versions, dict)
            or set(expected_cycle_versions) != expected_ids
            or not isinstance(expected_runtime_versions, dict)
            or set(expected_runtime_versions) != expected_ids
        ):
            raise RepositoryValidationError(
                "cross aggregate version maps are incomplete"
            )
        cycle_versions = {
            key: _expected_version(value)
            for key, value in expected_cycle_versions.items()
        }
        runtime_versions = {
            key: _expected_version(value)
            for key, value in expected_runtime_versions.items()
        }
        size_step = _canonical_positive_decimal("size_step", size_step)
        if target_layer_count is not None and (
            type(target_layer_count) is not int
            or not 1 <= target_layer_count <= 31
        ):
            raise RepositoryValidationError(
                "target_layer_count must be an integer from 1 to 31"
            )
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise RepositoryNotFound("cross aggregate run was not found")
            if run.version != expected_run_version:
                raise StateConflict("cross aggregate run version conflicts")
            cycles = {
                item.id: item
                for item in session.scalars(
                    select(SideCycle).where(SideCycle.id.in_(expected_ids))
                )
            }
            runtimes = {
                item.side_cycle_id: item
                for item in session.scalars(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id.in_(expected_ids)
                    )
                )
            }
            if set(cycles) != expected_ids or set(runtimes) != expected_ids:
                raise RepositoryNotFound("cross aggregate cycle state was not found")
            initiator_cycle = cycles[initiator_cycle_id]
            opposite_cycle = cycles[opposite_cycle_id]
            if (
                initiator_cycle.run_id != run_id
                or opposite_cycle.run_id != run_id
                or initiator_cycle.side == opposite_cycle.side
                or initiator_cycle.status != "running"
                or opposite_cycle.status != "running"
            ):
                raise StateConflict("cross aggregate cycle identity conflicts")
            for cycle_id in expected_ids:
                if (
                    cycles[cycle_id].version != cycle_versions[cycle_id]
                    or runtimes[cycle_id].version != runtime_versions[cycle_id]
                ):
                    raise StateConflict("cross aggregate version conflicts")
            existing = session.scalar(
                select(CrossAggregateGroup.id)
                .where(
                    CrossAggregateGroup.status.in_(
                        ("planned", "prepared", "active", "draining")
                    ),
                    or_(
                        CrossAggregateGroup.initiator_cycle_id.in_(expected_ids),
                        CrossAggregateGroup.opposite_cycle_id.in_(expected_ids),
                    ),
                )
                .limit(1)
            )
            if existing is not None:
                raise StateConflict("cross aggregate cycles already have an active group")

            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(
                        VirtualBatch.side_cycle_id.in_(expected_ids),
                        VirtualBatch.remaining_quantity > ZERO,
                    )
                    .order_by(
                        VirtualBatch.side_cycle_id,
                        VirtualBatch.sequence_no,
                        VirtualBatch.id,
                    )
                )
            )
            source_batches = [
                item for item in batches
                if item.side_cycle_id == initiator_cycle_id
            ]
            target_batches = [
                item for item in batches
                if item.side_cycle_id == opposite_cycle_id
            ]
            target_runtime = runtimes[opposite_cycle_id]
            if target_layer_count is None:
                target_layer_count = len(target_batches)
            if (
                not source_batches
                or not 1 <= len(target_batches) <= 31
                or target_runtime.rolling_base_batch_id != target_batches[0].id
                or target_runtime.rolling_base_reference_quantity is None
                or target_runtime.rolling_base_reference_average_price is None
            ):
                raise StateConflict("cross aggregate reference state is ineligible")
            if (
                runtimes[initiator_cycle_id].rolling_base_refill_order_id
                is not None
            ):
                raise StateConflict("cross aggregate has an unresolved base refill")
            target_exit_reservation = _cross_group_target_exit_reservation(
                session,
                cycle_ids=expected_ids,
                source_cycle_id=initiator_cycle_id,
                target_cycle_id=opposite_cycle_id,
                target_refill_order_id=(
                    target_runtime.rolling_base_refill_order_id
                ),
            )
            source_tail = source_batches[-1]
            target_base = target_batches[0]
            plan = plan_cross_aggregate(
                initiator_side=Side(initiator_cycle.side),
                initiator_reference_quantity=source_tail.remaining_quantity,
                initiator_reference_price=source_tail.average_price,
                opposite_reference_quantity=(
                    target_runtime.rolling_base_reference_quantity
                ),
                opposite_reference_price=(
                    target_runtime.rolling_base_reference_average_price
                ),
                target_layer_count=target_layer_count,
                size_step=size_step,
            )

            active_reservations = list(
                session.execute(
                    select(CrossAggregateAllocation, CrossAggregateGroup)
                    .join(
                        CrossAggregateGroup,
                        CrossAggregateGroup.id
                        == CrossAggregateAllocation.group_id,
                    )
                    .where(
                        CrossAggregateAllocation.batch_id.in_(
                            [item.id for item in batches]
                        ),
                        CrossAggregateGroup.status.in_(
                            ("planned", "prepared", "active", "draining")
                        ),
                    )
                ).all()
            )
            reserved_by_batch: dict[int, Decimal] = {}
            for allocation, _group in active_reservations:
                pending = allocation.planned_quantity - allocation.applied_quantity
                reserved_by_batch[allocation.batch_id] = (
                    reserved_by_batch.get(allocation.batch_id, ZERO) + pending
                )

            if (
                source_tail.remaining_quantity
                - reserved_by_batch.get(source_tail.id, ZERO)
                < plan.initiator_quantity
            ):
                raise StateConflict("cross aggregate initiator quantity is reserved")
            target_allocations: list[tuple[VirtualBatch, Decimal]] = []
            remaining_target = plan.aggregate_quantity
            for target_batch in target_batches:
                available = (
                    target_batch.remaining_quantity
                    - reserved_by_batch.get(target_batch.id, ZERO)
                    - (
                        target_exit_reservation
                        if target_batch.id == target_base.id
                        else ZERO
                    )
                )
                allocated = min(max(available, ZERO), remaining_target)
                if allocated > ZERO:
                    target_allocations.append((target_batch, allocated))
                    remaining_target -= allocated
                if remaining_target == ZERO:
                    break
            if remaining_target > ZERO:
                raise StateConflict(
                    "cross aggregate target reservation is insufficient"
                )

            group = CrossAggregateGroup(
                run_id=run_id,
                initiator_cycle_id=initiator_cycle_id,
                opposite_cycle_id=opposite_cycle_id,
                initiator_side=initiator_cycle.side,
                status="planned",
                opposite_layer_count=max(target_layer_count - 1, 1),
                total_layer_count=plan.total_layer_count,
                replan_requested=False,
                selection_share=plan.selection_share,
                initiator_quantity=plan.initiator_quantity,
                aggregate_quantity=plan.aggregate_quantity,
                net_quantity=plan.net_quantity,
                initiator_reference_price=plan.initiator_reference_price,
                opposite_reference_quantity=plan.opposite_reference_quantity,
                opposite_reference_price=plan.opposite_reference_price,
                virtual_price=plan.virtual_price,
                active_tier=None,
                peak_profit_rate=ZERO,
                trigger_price=None,
                version=1,
                created_at=now,
                updated_at=now,
            )
            session.add(group)
            session.flush()
            session.add(
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="initiator",
                    batch_id=source_tail.id,
                    planned_quantity=plan.initiator_quantity,
                    applied_quantity=ZERO,
                )
            )
            for target_batch, allocated in target_allocations:
                session.add(
                    CrossAggregateAllocation(
                        group_id=group.id,
                        leg="opposite",
                        batch_id=target_batch.id,
                        planned_quantity=allocated,
                        applied_quantity=ZERO,
                    )
                )
            for cycle_id in expected_ids:
                cycles[cycle_id].version += 1
                cycles[cycle_id].updated_at = now
                runtimes[cycle_id].version += 1
                runtimes[cycle_id].updated_at = now
            return self._detach(session, group)

    def cancel_planned_cross_aggregate_group(
        self, group_id: int, *, expected_version: int
    ) -> CrossAggregateGroup:
        group_id = _positive_int("group_id", group_id)
        expected_version = _expected_version(expected_version)
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.version != expected_version:
                raise StateConflict("cross aggregate group version conflicts")
            has_order = session.scalar(
                select(ManagedOrder.id)
                .where(ManagedOrder.cross_aggregate_group_id == group.id)
                .limit(1)
            )
            applied = session.scalar(
                select(CrossAggregateAllocation.id)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.applied_quantity > ZERO,
                )
                .limit(1)
            )
            if group.status != "planned" or has_order is not None or applied is not None:
                raise StateConflict("only an unsent planned cross group can be canceled")
            group.status = "canceled"
            group.version += 1
            group.updated_at = now
            return self._detach(session, group)

    def request_cross_aggregate_replan(
        self, group_id: int, *, expected_version: int
    ) -> CrossAggregateGroup:
        """Persist a dynamic replan barrier before any Gate parent is canceled."""

        group_id = _positive_int("group_id", group_id)
        expected_version = _expected_version(expected_version)
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.version != expected_version:
                raise StateConflict("cross aggregate group version conflicts")
            if group.status not in {"planned", "prepared", "active"}:
                raise StateConflict("cross aggregate group cannot be replanned")
            applied = session.scalar(
                select(CrossAggregateAllocation.id)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.applied_quantity > ZERO,
                )
                .limit(1)
            )
            filled = session.scalar(
                select(ManagedOrder.id)
                .where(
                    ManagedOrder.cross_aggregate_group_id == group.id,
                    ManagedOrder.filled_quantity > ZERO,
                )
                .limit(1)
            )
            if applied is not None or filled is not None:
                raise StateConflict("filled cross aggregate group cannot be replanned")
            if group.replan_requested:
                return self._detach(session, group)
            group.replan_requested = True
            group.version += 1
            group.updated_at = now
            return self._detach(session, group)

    def apply_cross_aggregate_replan(
        self,
        group_id: int,
        *,
        expected_version: int,
        size_step: Decimal,
    ) -> CrossAggregateGroup:
        """Replace an unfilled group's allocations and price plan atomically."""

        group_id = _positive_int("group_id", group_id)
        expected_version = _expected_version(expected_version)
        size_step = _canonical_positive_decimal("size_step", size_step)
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.version != expected_version:
                raise StateConflict("cross aggregate group version conflicts")
            if (
                not group.replan_requested
                or group.status not in {"planned", "prepared", "active"}
            ):
                raise StateConflict("cross aggregate replan was not requested")
            allocations = list(
                session.scalars(
                    select(CrossAggregateAllocation).where(
                        CrossAggregateAllocation.group_id == group.id
                    )
                )
            )
            if any(item.applied_quantity > ZERO for item in allocations):
                raise StateConflict("applied cross aggregate cannot be replanned")
            orders = list(
                session.scalars(
                    select(ManagedOrder).where(
                        ManagedOrder.cross_aggregate_group_id == group.id
                    )
                )
            )
            if any(
                item.status != "canceled"
                or item.filled_quantity != ZERO
                or item.terminal_fill_quantity != ZERO
                for item in orders
            ):
                raise CrossAggregateReplanUnsafeStateConflict(
                    "cross aggregate orders are not safely terminal"
                )
            if (group.status != "planned" or orders) and {
                item.cross_aggregate_leg for item in orders
            } != {"initiator", "opposite"}:
                raise StateConflict("cross aggregate parent pair is incomplete")

            cycle_ids = {group.initiator_cycle_id, group.opposite_cycle_id}
            cycles = {
                item.id: item
                for item in session.scalars(
                    select(SideCycle).where(SideCycle.id.in_(cycle_ids))
                )
            }
            runtimes = {
                item.side_cycle_id: item
                for item in session.scalars(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id.in_(cycle_ids)
                    )
                )
            }
            if set(cycles) != cycle_ids or set(runtimes) != cycle_ids:
                raise RepositoryNotFound("cross aggregate cycle state was not found")
            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(
                        VirtualBatch.side_cycle_id.in_(cycle_ids),
                        VirtualBatch.remaining_quantity > ZERO,
                    )
                    .order_by(
                        VirtualBatch.side_cycle_id,
                        VirtualBatch.sequence_no,
                        VirtualBatch.id,
                    )
                )
            )
            by_cycle = {
                cycle_id: [
                    item for item in batches if item.side_cycle_id == cycle_id
                ]
                for cycle_id in cycle_ids
            }
            source_batches = by_cycle[group.initiator_cycle_id]
            target_batches = by_cycle[group.opposite_cycle_id]
            if (
                not source_batches
                or not 1 <= len(target_batches) <= 31
            ):
                session.execute(
                    delete(CrossAggregateAllocation).where(
                        CrossAggregateAllocation.group_id == group.id
                    )
                )
                group.status = "canceled"
                group.replan_requested = False
                group.active_tier = None
                group.peak_profit_rate = ZERO
                group.trigger_price = None
                group.version += 1
                group.updated_at = now
                for cycle_id in cycle_ids:
                    cycles[cycle_id].version += 1
                    cycles[cycle_id].updated_at = now
                    runtimes[cycle_id].version += 1
                    runtimes[cycle_id].updated_at = now
                return self._detach(session, group)

            target_runtime = runtimes[group.opposite_cycle_id]
            source_tail = source_batches[-1]
            target_base = target_batches[0]
            if (
                target_runtime.rolling_base_batch_id != target_base.id
                or target_runtime.rolling_base_reference_quantity is None
                or target_runtime.rolling_base_reference_average_price is None
            ):
                raise StateConflict("cross aggregate reference state is ineligible")
            if (
                runtimes[group.initiator_cycle_id].rolling_base_refill_order_id
                is not None
            ):
                raise StateConflict("cross aggregate has an unresolved base refill")
            target_exit_reservation = _cross_group_target_exit_reservation(
                session,
                cycle_ids=cycle_ids,
                source_cycle_id=group.initiator_cycle_id,
                target_cycle_id=group.opposite_cycle_id,
                target_refill_order_id=(
                    target_runtime.rolling_base_refill_order_id
                ),
            )
            target_layer_count = group.total_layer_count
            plan = plan_cross_aggregate(
                initiator_side=Side(group.initiator_side),
                initiator_reference_quantity=source_tail.remaining_quantity,
                initiator_reference_price=source_tail.average_price,
                opposite_reference_quantity=(
                    target_runtime.rolling_base_reference_quantity
                ),
                opposite_reference_price=(
                    target_runtime.rolling_base_reference_average_price
                ),
                target_layer_count=target_layer_count,
                size_step=size_step,
            )
            if source_tail.remaining_quantity < plan.initiator_quantity:
                raise StateConflict("cross aggregate initiator quantity is insufficient")
            remaining_target = plan.aggregate_quantity
            target_allocations: list[tuple[VirtualBatch, Decimal]] = []
            for target_batch in target_batches:
                available = target_batch.remaining_quantity - (
                    target_exit_reservation
                    if target_batch.id == target_base.id
                    else ZERO
                )
                allocated = min(max(available, ZERO), remaining_target)
                if allocated > ZERO:
                    target_allocations.append((target_batch, allocated))
                    remaining_target -= allocated
                if remaining_target == ZERO:
                    break
            if remaining_target > ZERO:
                raise StateConflict(
                    "cross aggregate target reservation is insufficient"
                )

            session.execute(
                delete(CrossAggregateAllocation).where(
                    CrossAggregateAllocation.group_id == group.id
                )
            )
            session.add(
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="initiator",
                    batch_id=source_tail.id,
                    planned_quantity=plan.initiator_quantity,
                    applied_quantity=ZERO,
                )
            )
            for target_batch, allocated in target_allocations:
                session.add(
                    CrossAggregateAllocation(
                        group_id=group.id,
                        leg="opposite",
                        batch_id=target_batch.id,
                        planned_quantity=allocated,
                        applied_quantity=ZERO,
                    )
                )
            group.status = "planned"
            group.opposite_layer_count = max(target_layer_count - 1, 1)
            group.total_layer_count = plan.total_layer_count
            group.selection_share = plan.selection_share
            group.initiator_quantity = plan.initiator_quantity
            group.aggregate_quantity = plan.aggregate_quantity
            group.net_quantity = plan.net_quantity
            group.initiator_reference_price = plan.initiator_reference_price
            group.opposite_reference_quantity = plan.opposite_reference_quantity
            group.opposite_reference_price = plan.opposite_reference_price
            group.virtual_price = plan.virtual_price
            group.active_tier = None
            group.peak_profit_rate = ZERO
            group.trigger_price = None
            group.replan_requested = False
            group.version += 1
            group.updated_at = now
            for cycle_id in cycle_ids:
                cycles[cycle_id].version += 1
                cycles[cycle_id].updated_at = now
                runtimes[cycle_id].version += 1
                runtimes[cycle_id].updated_at = now
            return self._detach(session, group)

    def transition_cross_aggregate_group(
        self,
        group_id: int,
        *,
        expected_version: int,
        status: str,
    ) -> CrossAggregateGroup:
        """Advance a cross group through explicit durable lifecycle states."""
        group_id = _positive_int("group_id", group_id)
        expected_version = _expected_version(expected_version)
        transitions = {
            "planned": {"prepared", "draining", "error"},
            "prepared": {"active", "draining", "error"},
            "active": {"draining", "completed", "error"},
            "draining": {"completed", "error"},
        }
        if status not in {"prepared", "active", "draining", "completed", "error"}:
            raise RepositoryValidationError("cross aggregate status is unsupported")
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.version != expected_version:
                raise StateConflict("cross aggregate group version conflicts")
            if status not in transitions.get(group.status, set()):
                raise StateConflict("cross aggregate status transition conflicts")
            group.status = status
            group.version += 1
            group.updated_at = now
            return self._detach(session, group)

    def activate_cross_aggregate_group_if_dispatched(
        self, group_id: int
    ) -> CrossAggregateGroup:
        """Mark a prepared group active only after both legs reached Gate."""

        group_id = _positive_int("group_id", group_id)
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.status != "prepared":
                return self._detach(session, group)
            rows = list(
                session.scalars(
                    select(ManagedOrder).where(
                        ManagedOrder.cross_aggregate_group_id == group.id,
                        ManagedOrder.purpose == "cross_take_profit",
                    )
                )
            )
            dispatched_legs = {
                item.cross_aggregate_leg
                for item in rows
                if (
                    item.kind == "price_triggered"
                    and item.gate_price_order_id is not None
                )
                or (
                    item.kind == "ordinary"
                    and item.gate_order_id is not None
                )
            }
            if dispatched_legs == {"initiator", "opposite"}:
                group.status = "active"
                group.version += 1
                group.updated_at = now
            return self._detach(session, group)

    def cross_price_order_dispatch_ready(self, order_id: int) -> bool:
        order_id = _positive_int("order_id", order_id)
        with self._transaction(immediate=False) as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("cross price order was not found")
            return _cross_price_order_pair_ready_in_session(session, order)

    def release_rejected_cross_price_order(self, order_id: int) -> ManagedOrder:
        """Make a proven non-accepted cross create safely replaceable."""

        order_id = _positive_int("order_id", order_id)
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("rejected cross price order was not found")
            intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            if (
                order.purpose != "cross_take_profit"
                or order.kind != "price_triggered"
                or order.cross_aggregate_group_id is None
                or order.cross_aggregate_leg not in {"initiator", "opposite"}
                or intent is None
                or intent.status != "failed"
                or intent.error_code != "gate_price_create_rejected"
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
                or order.filled_quantity != ZERO
            ):
                raise StateConflict("cross price rejection evidence conflicts")
            if order.status == "canceled":
                if order.terminal_fill_quantity != ZERO:
                    raise StateConflict("cross price rejection terminal conflicts")
                return self._detach(session, order)
            if order.status != "failed" or order.terminal_fill_quantity is not None:
                raise StateConflict("cross price rejection lifecycle conflicts")
            order.status = "canceled"
            order.terminal_fill_quantity = ZERO
            order.version += 1
            order.updated_at = now
            return self._detach(session, order)

    def release_rejected_base_refill_price_order(
        self, order_id: int
    ) -> ManagedOrder:
        """Make a proven non-accepted base-refill create safely replaceable."""

        order_id = _positive_int("order_id", order_id)
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound(
                    "rejected base refill price order was not found"
                )
            intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            has_fill = session.scalar(
                select(ExecutionFill.id)
                .where(ExecutionFill.managed_order_id == order.id)
                .limit(1)
            ) is not None
            runtime = session.scalar(
                select(ExecutionCycleRuntime)
                .where(
                    ExecutionCycleRuntime.rolling_base_refill_order_id
                    == order.id
                )
                .limit(1)
            )
            try:
                material = json.loads(intent.payload_json)
                market_engine_owned = (
                    isinstance(material, dict)
                    and material.get("market_engine_binding") is not None
                )
            except (TypeError, ValueError):
                market_engine_owned = False
            if (
                order.purpose != "base_refill"
                or order.kind != "price_triggered"
                or order.cross_aggregate_group_id is not None
                or order.cross_aggregate_leg is not None
                or intent is None
                or intent.status != "failed"
                or intent.error_code != "gate_price_create_rejected"
                or intent.gate_order_id is not None
                or order.status != "failed"
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
                or order.filled_quantity != ZERO
                or order.terminal_fill_quantity is not None
                or order.average_fill_price is not None
                or has_fill
                or (runtime is not None and not market_engine_owned)
            ):
                raise StateConflict(
                    "base refill price rejection evidence conflicts"
                )
            order.status = "canceled"
            order.terminal_fill_quantity = ZERO
            order.version += 1
            order.updated_at = now
            if runtime is not None:
                runtime.rolling_base_refill_order_id = None
                runtime.rolling_base_reference_version += 1
                runtime.version += 1
                runtime.updated_at = now
            return self._detach(session, order)

    def update_cross_aggregate_tracker(
        self,
        group_id: int,
        *,
        expected_version: int,
        peak_profit_rate: Decimal,
        active_tier: int | None,
        trigger_price: Decimal | None,
    ) -> CrossAggregateGroup:
        group_id = _positive_int("group_id", group_id)
        expected_version = _expected_version(expected_version)
        peak = _canonical_nonnegative_decimal(
            "peak_profit_rate", peak_profit_rate
        )
        if active_tier is not None and (
            type(active_tier) is not int or not 1 <= active_tier <= 4
        ):
            raise RepositoryValidationError("active_tier is invalid")
        if (active_tier is None) != (trigger_price is None):
            raise RepositoryValidationError(
                "cross aggregate tracker fields must be paired"
            )
        trigger = (
            None
            if trigger_price is None
            else _canonical_positive_decimal("trigger_price", trigger_price)
        )
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if group.version != expected_version:
                raise StateConflict("cross aggregate group version conflicts")
            if group.status not in {"planned", "prepared", "active", "draining"}:
                raise StateConflict("cross aggregate group is terminal")
            supplied = (active_tier, peak, trigger)
            persisted = (
                group.active_tier,
                group.peak_profit_rate,
                group.trigger_price,
            )
            if persisted == supplied:
                return self._detach(session, group)
            if peak < group.peak_profit_rate:
                raise StateConflict("cross aggregate peak cannot decrease")
            group.active_tier = active_tier
            group.peak_profit_rate = peak
            group.trigger_price = trigger
            group.version += 1
            group.updated_at = now
            return self._detach(session, group)

    def apply_confirmed_cross_aggregate_fill(
        self,
        order_id: int,
        exact_fill_delta: Decimal,
        fingerprint: str,
    ) -> CrossAggregateGroup:
        result = self._apply_cross_aggregate_fill(
            order_id,
            exact_fill_delta,
            fingerprint,
            expected_group_version=None,
            frozen_allocations=(),
            capture_receipt=False,
        )
        if not isinstance(result, CrossAggregateGroup):
            raise StateConflict("cross aggregate fill result conflicts")
        return result

    def apply_prepared_same_symbol_fill(
        self,
        order_id: int,
        exact_fill_delta: Decimal,
        fingerprint: str,
        *,
        expected_group_version: int,
        frozen_allocations: tuple[FrozenSameSymbolAllocation, ...],
        candidate_namespace: str,
    ) -> CommittedSameSymbolFill | None:
        result = self._apply_cross_aggregate_fill(
            order_id,
            exact_fill_delta,
            fingerprint,
            expected_group_version=_expected_version(expected_group_version),
            frozen_allocations=frozen_allocations,
            capture_receipt=True,
            candidate_namespace=candidate_namespace,
        )
        if result is not None and not isinstance(result, CommittedSameSymbolFill):
            raise StateConflict("prepared same-symbol fill result conflicts")
        return result

    def prepared_same_symbol_fill_quantity(
        self, order_id: int, *, candidate_namespace: str
    ) -> Decimal:
        """Return the durable quantity already applied for one Rust candidate."""

        order_id = _positive_int("order_id", order_id)
        if (
            not isinstance(candidate_namespace, str)
            or _NAMESPACE_RE.fullmatch(candidate_namespace) is None
        ):
            raise RepositoryValidationError(
                "same-symbol candidate namespace is invalid"
            )
        with self._transaction(immediate=False) as session:
            order = session.get(ManagedOrder, order_id)
            if order is None:
                raise RepositoryNotFound("managed order was not found")
            applied = ZERO
            receipts = session.scalars(
                select(ExecutionIntent).where(
                    ExecutionIntent.run_id == order.run_id,
                    ExecutionIntent.kind == "apply_cross_aggregate_fill",
                    ExecutionIntent.status == "confirmed",
                    ExecutionIntent.idempotency_key.like(
                        f"repo-cross-fill:{candidate_namespace}:%"
                    ),
                )
            )
            for receipt in receipts:
                try:
                    payload = json.loads(receipt.payload_json)
                    if payload.get("order_id") != order.id:
                        continue
                    delta = _canonical_positive_decimal(
                        "exact_fill_delta",
                        Decimal(payload["exact_fill_delta"]),
                    )
                except (
                    AttributeError,
                    KeyError,
                    RepositoryValidationError,
                    TypeError,
                    ValueError,
                ):
                    raise StateConflict(
                        "same-symbol fill receipt is invalid"
                    ) from None
                applied += delta
            return applied

    def _apply_cross_aggregate_fill(
        self,
        order_id: int,
        exact_fill_delta: Decimal,
        fingerprint: str,
        *,
        expected_group_version: int | None,
        frozen_allocations: tuple[FrozenSameSymbolAllocation, ...],
        capture_receipt: bool,
        candidate_namespace: str | None = None,
    ) -> CrossAggregateGroup | CommittedSameSymbolFill | None:
        """Apply one confirmed cross-leg fill to its reserved batches once."""
        order_id = _positive_int("order_id", order_id)
        delta = (
            _canonical_nonnegative_decimal(
                "exact_fill_delta", exact_fill_delta
            )
            if capture_receipt
            else _canonical_positive_decimal(
                "exact_fill_delta", exact_fill_delta
            )
        )
        if (
            not isinstance(fingerprint, str)
            or not 1 <= len(fingerprint) <= 120
            or _LEASE_NAME_RE.fullmatch(fingerprint) is None
        ):
            raise RepositoryValidationError(
                "cross aggregate fill fingerprint is invalid"
            )
        if capture_receipt and (
            not isinstance(candidate_namespace, str)
            or _NAMESPACE_RE.fullmatch(candidate_namespace) is None
        ):
            raise RepositoryValidationError(
                "same-symbol candidate namespace is invalid"
            )
        receipt_key = (
            f"repo-cross-fill:{fingerprint}"
            if candidate_namespace is None
            else f"repo-cross-fill:{candidate_namespace}:{fingerprint}"
        )
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, order_id)
            if (
                order is None
                or order.purpose != "cross_take_profit"
                or not order.reduce_only
                or order.cross_aggregate_group_id is None
                or order.cross_aggregate_leg not in {"initiator", "opposite"}
                or order.status not in {"partially_filled", "filled", "canceled"}
                or delta > order.filled_quantity
                or (
                    delta == ZERO
                    and (
                        not capture_receipt
                        or order.status not in {"filled", "canceled"}
                        or order.filled_quantity <= ZERO
                        or order.terminal_fill_quantity
                        != order.filled_quantity
                    )
                )
            ):
                raise StateConflict("confirmed cross fill evidence conflicts")
            market_engine_intent = (
                _specialized_create_intent_for_order(
                    session, order, required=True
                )
                if capture_receipt
                else None
            )
            group = session.get(
                CrossAggregateGroup, order.cross_aggregate_group_id
            )
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            payload = _canonical_json_object(
                "cross aggregate fill receipt",
                {
                    "order_id": order.id,
                    "group_id": group.id,
                    "leg": order.cross_aggregate_leg,
                    "exact_fill_delta": str(delta),
                },
            )
            receipt = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            if receipt is not None:
                if (
                    receipt.run_id != order.run_id
                    or receipt.side != order.side
                    or receipt.kind != "apply_cross_aggregate_fill"
                    or receipt.status != "confirmed"
                    or receipt.payload_json != payload
                ):
                    raise StateConflict("cross aggregate fill replay conflicts")
                if capture_receipt:
                    return None
                return self._detach(session, group)
            if capture_receipt and delta == ZERO:
                terminal_outcome = session.scalar(
                    select(MarketEngineRecoveryOutcomeRecord).where(
                        MarketEngineRecoveryOutcomeRecord.candidate_intent_id
                        == market_engine_intent.id,
                        MarketEngineRecoveryOutcomeRecord.managed_order_id
                        == order.id,
                        MarketEngineRecoveryOutcomeRecord.outcome_kind == "fill",
                        MarketEngineRecoveryOutcomeRecord.cumulative_quantity
                        == order.filled_quantity,
                        MarketEngineRecoveryOutcomeRecord.terminal.is_(True),
                    )
                )
                if terminal_outcome is not None:
                    self._persist_market_engine_recovery_outcome_in_session(
                        session,
                        intent=market_engine_intent,
                        order=order,
                        outcome_kind="fill",
                        terminal=True,
                    )
                    return None
            if capture_receipt:
                prior_candidate_fills = session.scalar(
                    select(func.count(ExecutionIntent.id)).where(
                        ExecutionIntent.kind == "apply_cross_aggregate_fill",
                        ExecutionIntent.idempotency_key.like(
                            f"repo-cross-fill:{candidate_namespace}:%"
                        ),
                    )
                )
                if group.version != expected_group_version + prior_candidate_fills:
                    raise StateConflict("cross aggregate group version conflicts")
            allocations = list(
                session.scalars(
                    select(CrossAggregateAllocation)
                    .join(
                        VirtualBatch,
                        VirtualBatch.id == CrossAggregateAllocation.batch_id,
                    )
                    .where(
                        CrossAggregateAllocation.group_id == group.id,
                        CrossAggregateAllocation.leg
                        == order.cross_aggregate_leg,
                    )
                    .order_by(VirtualBatch.sequence_no, VirtualBatch.id)
                ).all()
            )
            if capture_receipt:
                if (
                    not isinstance(frozen_allocations, tuple)
                    or not frozen_allocations
                    or len(frozen_allocations) != len(allocations)
                ):
                    raise AllocationConflict(
                        "frozen same-symbol allocations are incomplete"
                    )
                by_id = {item.id: item for item in allocations}
                ordered = []
                for demand in frozen_allocations:
                    if not isinstance(demand, FrozenSameSymbolAllocation):
                        raise AllocationConflict(
                            "frozen same-symbol allocation conflicts"
                        )
                    allocation = by_id.get(demand.allocation_id)
                    if (
                        allocation is None
                        or allocation.batch_id != demand.batch_id
                        or allocation.planned_quantity
                        != demand.planned_quantity
                        or allocation.applied_quantity
                        < demand.applied_quantity
                        or allocation.applied_quantity
                        > demand.planned_quantity
                    ):
                        raise AllocationConflict(
                            "frozen same-symbol allocation conflicts"
                        )
                    ordered.append(allocation)
                allocations = ordered
            cycle_before = session.get(SideCycle, order.side_cycle_id)
            if cycle_before is None:
                raise RepositoryNotFound("cross aggregate cycle was not found")
            if delta == ZERO:
                if market_engine_intent is None:
                    raise StateConflict(
                        "prepared same-symbol candidate intent is missing"
                    )
                self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=market_engine_intent,
                    order=order,
                    outcome_kind="fill",
                    terminal=True,
                )
                return None

            def position_for_cycle() -> tuple[Decimal, Decimal | None]:
                position_batches = list(
                    session.scalars(
                        select(VirtualBatch).where(
                            VirtualBatch.side_cycle_id == cycle_before.id,
                            VirtualBatch.remaining_quantity > ZERO,
                        )
                    )
                )
                size = sum(
                    (item.remaining_quantity for item in position_batches), ZERO
                )
                if size == ZERO:
                    return ZERO, None
                value = sum(
                    (
                        item.remaining_quantity * item.average_price
                        for item in position_batches
                    ),
                    ZERO,
                )
                return size, (value / size).quantize(
                    Decimal("0.000000000000000001"),
                    rounding=ROUND_HALF_EVEN,
                )

            group_version_before = group.version
            cycle_version_before = cycle_before.version
            position_size_before, position_average_before = position_for_cycle()
            allocation_fill_proofs: list[CommittedSameSymbolAllocationFill] = []
            batch_fill_proofs: list[CommittedSameSymbolBatchFill] = []
            allocation_cycle_ids = {
                batch.side_cycle_id
                for allocation in allocations
                if (
                    batch := session.get(
                        VirtualBatch, allocation.batch_id
                    )
                )
                is not None
            }
            for cycle_id in allocation_cycle_ids:
                cycle_runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id == cycle_id
                    )
                )
                if (
                    cycle_runtime is not None
                    and cycle_runtime.rolling_base_refill_order_id is not None
                ):
                    raise AllocationConflict(
                        "cross aggregate fill conflicts with an unresolved base refill"
                    )
            remaining = delta
            affected_cycle_ids: set[int] = set()
            for allocation in allocations:
                pending = allocation.planned_quantity - allocation.applied_quantity
                if pending <= ZERO:
                    continue
                batch = session.get(VirtualBatch, allocation.batch_id)
                if batch is None:
                    raise RepositoryNotFound(
                        "cross aggregate allocation batch was not found"
                    )
                applied = min(pending, remaining)
                if batch.remaining_quantity < applied:
                    raise AllocationConflict(
                        "cross aggregate reserved batch quantity is insufficient"
                    )
                applied_before = allocation.applied_quantity
                remaining_before = batch.remaining_quantity
                batch.remaining_quantity -= applied
                allocation.applied_quantity += applied
                if capture_receipt and applied > ZERO:
                    allocation_fill_proofs.append(
                        CommittedSameSymbolAllocationFill(
                            allocation_id=allocation.id,
                            batch_id=batch.id,
                            applied_quantity_before=applied_before,
                            applied_quantity_after=allocation.applied_quantity,
                        )
                    )
                    batch_fill_proofs.append(
                        CommittedSameSymbolBatchFill(
                            batch_id=batch.id,
                            cycle_id=batch.side_cycle_id,
                            sequence_no=batch.sequence_no,
                            remaining_quantity_before=remaining_before,
                            remaining_quantity_after=batch.remaining_quantity,
                            average_price=batch.average_price,
                        )
                    )
                affected_cycle_ids.add(batch.side_cycle_id)
                remaining -= applied
                if remaining == ZERO:
                    break
            if remaining != ZERO:
                raise AllocationConflict(
                    "cross aggregate fill exceeds its reserved allocations"
                )
            session.flush()

            all_allocations = list(
                session.scalars(
                    select(CrossAggregateAllocation).where(
                        CrossAggregateAllocation.group_id == group.id
                    )
                ).all()
            )
            completed = all(
                item.applied_quantity == item.planned_quantity
                for item in all_allocations
            )
            group.status = "completed" if completed else "draining"
            group.version += 1
            group.updated_at = now

            run = session.get(StrategyRun, order.run_id)
            if run is None:
                raise RepositoryNotFound(
                    "cross aggregate strategy run was not found"
                )
            try:
                cycle_mode = json.loads(run.config_snapshot_json).get(
                    "cycle_mode", "cycle"
                )
            except (TypeError, ValueError):
                raise StateConflict(
                    "cross aggregate strategy snapshot is invalid"
                ) from None
            if cycle_mode not in {"cycle", "single"}:
                raise StateConflict(
                    "cross aggregate cycle mode is invalid"
                )

            all_cycle_ids = {
                batch.side_cycle_id
                for allocation in all_allocations
                if (
                    batch := session.get(VirtualBatch, allocation.batch_id)
                )
                is not None
            }
            cycle_ids_to_reconcile = (
                all_cycle_ids if completed else affected_cycle_ids
            )
            for cycle_id in cycle_ids_to_reconcile:
                cycle = session.get(SideCycle, cycle_id)
                runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id == cycle_id
                    )
                )
                if cycle is None or runtime is None:
                    raise RepositoryNotFound(
                        "cross aggregate cycle runtime was not found"
                    )
                active_batches = list(
                    session.scalars(
                        select(VirtualBatch)
                        .where(
                            VirtualBatch.side_cycle_id == cycle_id,
                            VirtualBatch.remaining_quantity > ZERO,
                        )
                        .order_by(VirtualBatch.sequence_no)
                    ).all()
                )
                current = (
                    None
                    if runtime.rolling_base_batch_id is None
                    else session.get(
                        VirtualBatch, runtime.rolling_base_batch_id
                    )
                )
                if current is not None and current.remaining_quantity == ZERO:
                    if active_batches:
                        promoted = active_batches[0]
                        runtime.rolling_base_batch_id = promoted.id
                        runtime.rolling_base_reference_quantity = (
                            promoted.remaining_quantity
                        )
                        runtime.rolling_base_reference_average_price = (
                            promoted.average_price
                        )
                    else:
                        runtime.rolling_base_batch_id = None
                        runtime.rolling_base_reference_quantity = None
                        runtime.rolling_base_reference_average_price = None
                    runtime.rolling_base_refill_order_id = None
                    runtime.rolling_base_reference_version += 1
                if not completed:
                    runtime.version += 1
                    runtime.updated_at = now
                    continue
                cycle.armed = False
                cycle.extremum_price = None
                cycle.peak_profit_rate = ZERO
                cycle.active_tier = None
                runtime.replenishment_armed = False
                runtime.replenishment_target_price = None
                runtime.active_tier_snapshot = None
                runtime.take_profit_peak_price = None
                runtime.take_profit_target_price = None
                runtime.base_exit_entitlement_carry = ZERO
                runtime.last_market_at = None
                if active_batches:
                    newest = active_batches[-1]
                    cycle.last_fill_price = newest.average_price
                    cycle.next_layer = min(newest.layer_no + 1, 31)
                    cycle.status = "running"
                else:
                    cycle.last_fill_price = None
                    cycle.next_layer = 1
                    cycle.status = (
                        "running" if cycle_mode == "cycle" else "complete"
                    )
                cycle.version += 1
                cycle.updated_at = now
                runtime.version += 1
                runtime.updated_at = now
            session.add(
                ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="apply_cross_aggregate_fill",
                    idempotency_key=receipt_key,
                    payload_json=payload,
                    status="confirmed",
                    created_at=now,
                    updated_at=now,
                )
            )
            if capture_receipt:
                session.flush()
                if market_engine_intent is None:
                    raise StateConflict(
                        "prepared same-symbol candidate intent is missing"
                    )
                self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=market_engine_intent,
                    order=order,
                    outcome_kind="fill",
                    terminal=(
                        order.status in {"filled", "canceled"}
                        and order.terminal_fill_quantity
                        == order.filled_quantity
                    ),
                )
                cycle_after = session.get(SideCycle, cycle_before.id)
                position_size_after, position_average_after = position_for_cycle()
                return CommittedSameSymbolFill(
                    aggregate_group_id=group.id,
                    frozen_group_version=expected_group_version,
                    candidate_namespace=candidate_namespace,
                    group_version_before=group_version_before,
                    terminal=completed,
                    role=order.cross_aggregate_leg,
                    cycle_id=cycle_before.id,
                    cycle_version_before=cycle_version_before,
                    cycle_version_after=cycle_after.version,
                    position_size_before=position_size_before,
                    position_size_after=position_size_after,
                    position_average_price_before=position_average_before,
                    position_average_price_after=position_average_after,
                    allocation_fills=tuple(allocation_fill_proofs),
                    batch_fills=tuple(batch_fill_proofs),
                )
            return self._detach(session, group)

    def issue_run_command(
        self, run_id: int, command_kind: str, *, expected_version: int
    ) -> ExecutionRunRuntime:
        run_id = _positive_int("run_id", run_id)
        expected_version = _expected_version(expected_version)
        if command_kind not in {"start", "pause", "stop", "emergency_close"}:
            raise RepositoryValidationError("run command is unsupported")
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionRunRuntime).where(
                    ExecutionRunRuntime.run_id == run_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("strategy run runtime was not found")
            if runtime.version != expected_version:
                raise StateConflict("strategy run runtime version conflicts")
            runtime.command_kind = command_kind
            runtime.command_seq += 1
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def settle_cross_aggregate_runtime_status(
        self, run_id: int
    ) -> ExecutionRunRuntime:
        run_id = _positive_int("run_id", run_id)
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionRunRuntime).where(
                    ExecutionRunRuntime.run_id == run_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("strategy run runtime was not found")
            if runtime.cross_first_order_aggregate_status != "draining":
                return self._detach(session, runtime)
            active_group = session.scalar(
                select(CrossAggregateGroup.id)
                .where(
                    CrossAggregateGroup.run_id == run_id,
                    CrossAggregateGroup.status.in_(
                        ("planned", "prepared", "active", "draining")
                    ),
                )
                .limit(1)
            )
            active_order = session.scalar(
                select(ManagedOrder.id)
                .where(
                    ManagedOrder.run_id == run_id,
                    ManagedOrder.purpose.in_(
                        ("base_refill", "cross_take_profit")
                    ),
                    ManagedOrder.status.in_(
                        (
                            "prepared", "submitted", "open",
                            "partially_filled", "cancel_pending", "unknown",
                        )
                    ),
                )
                .limit(1)
            )
            if active_group is None and active_order is None:
                runtime.cross_first_order_aggregate_status = "disabled"
                runtime.version += 1
                runtime.updated_at = now
            return self._detach(session, runtime)

    def update_run_risk(
        self,
        run_id: int,
        *,
        expected_version: int,
        risk_action: str,
        consecutive_rest_failures: int,
        last_market_at: datetime | None,
    ) -> ExecutionRunRuntime:
        run_id = _positive_int("run_id", run_id)
        expected_version = _expected_version(expected_version)
        if risk_action not in {"normal", "warn", "stop_adds", "pause", "critical"}:
            raise RepositoryValidationError("runtime risk action is unsupported")
        if (
            type(consecutive_rest_failures) is not int
            or not 0 <= consecutive_rest_failures <= 3
        ):
            raise RepositoryValidationError(
                "consecutive_rest_failures is outside bounds"
            )
        market_at = (
            None
            if last_market_at is None
            else _aware_utc_datetime("last_market_at", last_market_at)
        )
        now = self._now()
        with self._transaction() as session:
            runtime = session.scalar(
                select(ExecutionRunRuntime).where(
                    ExecutionRunRuntime.run_id == run_id
                )
            )
            if runtime is None:
                raise RepositoryNotFound("strategy run runtime was not found")
            if runtime.version != expected_version:
                raise StateConflict("strategy run runtime version conflicts")
            runtime.risk_action = risk_action
            runtime.consecutive_rest_failures = consecutive_rest_failures
            runtime.last_market_at = market_at
            runtime.version += 1
            runtime.updated_at = now
            return self._detach(session, runtime)

    def update_cycle_trackers(
        self,
        side_cycle_id: int,
        *,
        expected_cycle_version: int,
        expected_runtime_version: int,
        next_layer: int,
        armed: bool,
        extremum_price: Decimal | None,
        replenishment_target_price: Decimal | None,
        peak_profit_rate: Decimal,
        active_tier: int | None,
        take_profit_peak_price: Decimal | None,
        take_profit_target_price: Decimal | None,
        base_exit_entitlement_carry: Decimal,
        last_market_at: datetime,
    ) -> UpdatedCycleTrackers:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_cycle_version = _expected_version(expected_cycle_version)
        expected_runtime_version = _expected_version(expected_runtime_version)
        next_layer = _positive_int("next_layer", next_layer)
        if next_layer > 31:
            raise RepositoryValidationError("next_layer is outside supported bounds")
        if type(armed) is not bool:
            raise RepositoryValidationError("armed must be a boolean")
        if armed:
            if extremum_price is None or replenishment_target_price is None:
                raise RepositoryValidationError(
                    "armed replenishment requires extremum and target prices"
                )
            extremum = _canonical_positive_decimal(
                "extremum_price", extremum_price
            )
            replenishment_target = _canonical_positive_decimal(
                "replenishment_target_price", replenishment_target_price
            )
        else:
            if extremum_price is not None or replenishment_target_price is not None:
                raise RepositoryValidationError(
                    "unarmed replenishment cannot retain target state"
                )
            extremum = None
            replenishment_target = None
        peak = _canonical_nonnegative_decimal("peak_profit_rate", peak_profit_rate)
        if peak != peak.quantize(Decimal("0.00000001")):
            raise RepositoryValidationError(
                "peak_profit_rate exceeds persisted scale"
            )
        if peak == ZERO:
            if take_profit_peak_price is not None:
                raise RepositoryValidationError(
                    "zero peak cannot retain a peak price"
                )
            take_profit_peak = None
        else:
            if take_profit_peak_price is None:
                raise RepositoryValidationError(
                    "positive peak requires a peak price"
                )
            take_profit_peak = _canonical_positive_decimal(
                "take_profit_peak_price", take_profit_peak_price
            )
        if active_tier is None:
            if take_profit_target_price is not None:
                raise RepositoryValidationError(
                    "inactive take profit cannot retain a target price"
                )
            take_profit_target = None
        else:
            if type(active_tier) is not int or not 1 <= active_tier <= 4:
                raise RepositoryValidationError("active_tier is invalid")
            if take_profit_target_price is None:
                raise RepositoryValidationError(
                    "active take profit requires a target price"
                )
            take_profit_target = _canonical_positive_decimal(
                "take_profit_target_price", take_profit_target_price
            )
        base_exit_carry = _canonical_nonnegative_decimal(
            "base_exit_entitlement_carry", base_exit_entitlement_carry
        )
        if base_exit_carry != ZERO:
            raise RepositoryValidationError(
                "base_exit_entitlement_carry is retired and must remain zero"
            )
        market_at = _aware_utc_datetime("last_market_at", last_market_at)
        now = self._now()
        with self._transaction() as session:
            cycle = session.get(SideCycle, side_cycle_id)
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            if cycle is None or runtime is None:
                raise RepositoryNotFound("side cycle runtime was not found")
            if (
                cycle.version != expected_cycle_version
                or runtime.version != expected_runtime_version
            ):
                raise StateConflict("side cycle runtime version conflicts")
            if cycle.status in {"complete", "error"}:
                raise StateConflict("terminal side cycle trackers cannot advance")
            cycle.next_layer = next_layer
            cycle.armed = armed
            cycle.extremum_price = extremum
            cycle.peak_profit_rate = peak
            cycle.active_tier = active_tier
            cycle.version += 1
            cycle.updated_at = now
            runtime.replenishment_armed = armed
            runtime.replenishment_target_price = replenishment_target
            runtime.active_tier_snapshot = active_tier
            runtime.take_profit_peak_price = take_profit_peak
            runtime.take_profit_target_price = take_profit_target
            runtime.base_exit_entitlement_carry = base_exit_carry
            runtime.last_market_at = market_at
            runtime.version += 1
            runtime.updated_at = now
            session.flush()
            session.expunge(cycle)
            session.expunge(runtime)
            return UpdatedCycleTrackers(cycle=cycle, runtime=runtime)

    def activate_strategy_run(
        self,
        run_id: int,
        long_cycle_id: int,
        short_cycle_id: int,
        *,
        expected_run_version: int,
        expected_cycle_versions: dict[str, int],
    ) -> tuple[StrategyRun, tuple[SideCycle, SideCycle]]:
        """Activate one production run only with its exact long/short cycle pair."""

        run_id = _positive_int("run_id", run_id)
        long_cycle_id = _positive_int("long_cycle_id", long_cycle_id)
        short_cycle_id = _positive_int("short_cycle_id", short_cycle_id)
        expected_run_version = _expected_version(expected_run_version)
        if (
            type(expected_cycle_versions) is not dict
            or set(expected_cycle_versions) != {"long", "short"}
        ):
            raise RepositoryValidationError(
                "expected_cycle_versions must contain long and short"
            )
        expected = {
            side: _expected_version(version)
            for side, version in expected_cycle_versions.items()
        }
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            selected = [
                session.get(SideCycle, long_cycle_id),
                session.get(SideCycle, short_cycle_id),
            ]
            if run is None or any(item is None for item in selected):
                raise RepositoryNotFound("strategy run or side cycle was not found")
            cycles = [item for item in selected if item is not None]
            all_cycles = list(
                session.scalars(
                    select(SideCycle)
                    .where(SideCycle.run_id == run.id)
                    .order_by(SideCycle.side)
                ).all()
            )
            if (
                len(all_cycles) != 2
                or {item.id for item in all_cycles} != {long_cycle_id, short_cycle_id}
                or {item.side for item in all_cycles} != {"long", "short"}
                or any(item.run_id != run.id for item in cycles)
            ):
                raise StateConflict("strategy run does not have one exact dual cycle pair")
            by_side = {item.side: item for item in cycles}
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise StateConflict("strategy run snapshot is invalid") from None
            if snapshot.get("smoke") is True:
                raise StateConflict("smoke runs cannot use production activation")
            if (
                run.version != expected_run_version
                or run.status != "starting"
                or run.desired_state != "running"
                or any(
                    by_side[side].version != expected[side]
                    or by_side[side].status != "opening"
                    for side in ("long", "short")
                )
            ):
                raise StateConflict("strategy run activation state conflicts")
            run.status = "running"
            run.version += 1
            run.updated_at = now
            for side in ("long", "short"):
                cycle = by_side[side]
                cycle.status = "running"
                cycle.version += 1
                cycle.updated_at = now
            session.flush()
            session.expunge(run)
            result = tuple(by_side[side] for side in ("long", "short"))
            for cycle in result:
                session.expunge(cycle)
            return run, result  # type: ignore[return-value]

    def apply_entry_order_completion(
        self, side_cycle_id: int, managed_order_id: int
    ) -> UpdatedCycleTrackers:
        """Advance one side exactly once after a fully filled entry order."""

        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        now = self._now()
        with self._transaction() as session:
            cycle = session.get(SideCycle, side_cycle_id)
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            order = session.get(ManagedOrder, managed_order_id)
            batch = session.scalar(
                select(VirtualBatch).where(
                    VirtualBatch.source_order_id == managed_order_id
                )
            )
            if cycle is None or runtime is None or order is None or batch is None:
                raise RepositoryNotFound(
                    "entry completion cycle, runtime, order, or batch was not found"
                )
            create_intent = _market_engine_create_intent_for_order(
                session, order
            )
            if (
                create_intent is not None
                and order.purpose == "initial"
                and order.layer_no == 1
                and batch.layer_no == 1
            ):
                try:
                    create_payload = json.loads(create_intent.payload_json)
                    binding = _market_engine_binding(
                        create_payload.get("market_engine_binding")
                    )
                except (
                    AttributeError,
                    RepositoryValidationError,
                    TypeError,
                    ValueError,
                ):
                    raise StateConflict(
                        "market-engine initial binding is invalid"
                    ) from None
                if binding["aggregate_plan"] is not None:
                    raise StateConflict(
                        "market-engine initial binding conflicts"
                    )
                order.layer_no = 0
                batch.layer_no = 0
            positive_terminal_fill = (
                order.terminal_fill_quantity == order.filled_quantity
                and order.filled_quantity > ZERO
                and (
                    (
                        order.status == "filled"
                        and order.filled_quantity == order.requested_quantity
                    )
                    or (
                        order.status == "canceled"
                        and order.filled_quantity < order.requested_quantity
                    )
                )
            )
            if (
                order.side_cycle_id != cycle.id
                or order.run_id != cycle.run_id
                or order.side != cycle.side
                or order.purpose not in {"initial", "replenishment"}
                or order.reduce_only
                or not positive_terminal_fill
                or order.average_fill_price is None
                or order.layer_no is None
                or batch.side_cycle_id != cycle.id
                or batch.layer_no != order.layer_no
                or batch.original_quantity != order.filled_quantity
            ):
                raise StateConflict("entry completion evidence conflicts")
            active_batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(
                        VirtualBatch.side_cycle_id == cycle.id,
                        VirtualBatch.remaining_quantity > ZERO,
                    )
                    .order_by(VirtualBatch.sequence_no)
                ).all()
            )
            if runtime.base_exit_entitlement_carry != ZERO:
                raise StateConflict("retired base exit carry is not zero")
            if runtime.rolling_base_batch_id is None:
                if (
                    runtime.rolling_base_reference_quantity is not None
                    or len(active_batches) != 1
                    or active_batches[0].id != batch.id
                    or order.purpose != "initial"
                ):
                    raise StateConflict("rolling base cannot be initialized safely")
                runtime.rolling_base_batch_id = batch.id
                runtime.rolling_base_reference_quantity = batch.original_quantity
                runtime.rolling_base_reference_average_price = batch.average_price
            elif (
                runtime.rolling_base_reference_quantity is None
                or runtime.rolling_base_reference_average_price is None
                or not active_batches
                or active_batches[0].id != runtime.rolling_base_batch_id
            ):
                raise StateConflict("rolling base binding conflicts with active batches")
            receipt_key = (
                f"repo-entry:{order.source_namespace}:{managed_order_id}"
            )
            expected_payload = _canonical_json_object(
                "entry completion receipt",
                {
                    "managed_order_id": order.id,
                    "side_cycle_id": cycle.id,
                    "layer_no": order.layer_no,
                    "filled_quantity": str(order.filled_quantity),
                    "average_fill_price": str(order.average_fill_price),
                },
            )
            def persist_market_engine_outcome() -> None:
                if create_intent is None:
                    return
                outcome = self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=create_intent,
                    order=order,
                    outcome_kind="fill",
                    terminal=True,
                )
                self._capture_direct_market_engine_fill_receipt_in_session(
                    session,
                    intent=create_intent,
                    order=order,
                    outcome=outcome,
                )

            receipt = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            if receipt is not None:
                if (
                    receipt.run_id != cycle.run_id
                    or receipt.side != cycle.side
                    or receipt.kind != "apply_entry_completion"
                    or receipt.status != "confirmed"
                    or receipt.payload_json != expected_payload
                ):
                    raise StateConflict("entry completion receipt conflicts")
                persist_market_engine_outcome()
                session.expunge(cycle)
                session.expunge(runtime)
                return UpdatedCycleTrackers(cycle=cycle, runtime=runtime)

            if order.purpose == "initial":
                if order.layer_no != 0 or cycle.last_fill_price is not None:
                    raise StateConflict("initial completion conflicts with side progress")
                next_layer = 1
            else:
                if order.layer_no != cycle.next_layer:
                    raise StateConflict(
                        "replenishment completion conflicts with side progress"
                    )
                next_layer = order.layer_no + 1
                if next_layer > 31:
                    raise StateConflict("replenishment completion exceeds layer bounds")

            # Initial fills are applied before the long/short pair is activated.
            # Preserve ``opening`` so the pair can cross the production activation
            # boundary atomically; a resumed already-running cycle stays running.
            if order.purpose != "initial" or cycle.status != "opening":
                cycle.status = "running"
            cycle.next_layer = next_layer
            cycle.last_fill_price = order.average_fill_price
            cycle.armed = False
            cycle.extremum_price = None
            cycle.peak_profit_rate = ZERO
            cycle.active_tier = None
            cycle.version += 1
            cycle.updated_at = now
            runtime.replenishment_armed = False
            runtime.replenishment_target_price = None
            runtime.active_tier_snapshot = None
            runtime.take_profit_peak_price = None
            runtime.take_profit_target_price = None
            runtime.base_exit_entitlement_carry = ZERO
            runtime.last_market_at = None
            runtime.version += 1
            runtime.updated_at = now
            if order.purpose == "initial":
                run_runtime = session.scalar(
                    select(ExecutionRunRuntime).where(
                        ExecutionRunRuntime.run_id == cycle.run_id
                    )
                )
                if (
                    run_runtime is not None
                    and run_runtime.cross_first_order_aggregate_status
                    == "enabled_waiting_cycle"
                ):
                    run_runtime.cross_first_order_aggregate_status = "enabled"
                    run_runtime.version += 1
                    run_runtime.updated_at = now
            session.add(
                ExecutionIntent(
                    run_id=cycle.run_id,
                    side=cycle.side,
                    kind="apply_entry_completion",
                    idempotency_key=receipt_key,
                    payload_json=expected_payload,
                    status="confirmed",
                    created_at=now,
                    updated_at=now,
                )
            )
            session.flush()
            persist_market_engine_outcome()
            session.expunge(cycle)
            session.expunge(runtime)
            return UpdatedCycleTrackers(cycle=cycle, runtime=runtime)

    def start_smoke_run(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        expected_run_version: int,
        expected_cycle_version: int,
    ) -> tuple[StrategyRun, SideCycle]:
        """Atomically mark one dedicated audited smoke run as active."""

        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_run_version = _expected_version(expected_run_version)
        expected_cycle_version = _expected_version(expected_cycle_version)
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None or cycle.run_id != run.id:
                raise RepositoryNotFound("smoke run or side cycle was not found")
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise StateConflict("smoke run snapshot is invalid") from None
            if snapshot.get("smoke") is not True:
                raise StateConflict("run is not a dedicated smoke run")
            if (
                run.version != expected_run_version
                or cycle.version != expected_cycle_version
                or run.status != "starting"
                or run.desired_state != "running"
                or cycle.status != "opening"
            ):
                raise StateConflict("smoke run activation state conflicts")
            run.status = "running"
            run.version += 1
            run.updated_at = now
            cycle.status = "running"
            cycle.version += 1
            cycle.updated_at = now
            session.flush()
            session.expunge(run)
            session.expunge(cycle)
            return run, cycle

    def finish_smoke_run(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        expected_run_version: int,
        expected_cycle_version: int,
        outcome: str,
        error_code: str | None = None,
    ) -> tuple[StrategyRun, SideCycle]:
        """Finish a smoke run without deleting its durable execution history."""

        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_run_version = _expected_version(expected_run_version)
        expected_cycle_version = _expected_version(expected_cycle_version)
        if outcome not in {"stopped", "error"}:
            raise RepositoryValidationError("smoke outcome is unsupported")
        if outcome == "error":
            error_code = _bounded_text("error_code", error_code, maximum=120)
        elif error_code is not None:
            raise RepositoryValidationError("successful smoke cannot have an error code")
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None or cycle.run_id != run.id:
                raise RepositoryNotFound("smoke run or side cycle was not found")
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise StateConflict("smoke run snapshot is invalid") from None
            if snapshot.get("smoke") is not True:
                raise StateConflict("run is not a dedicated smoke run")
            if (
                run.version != expected_run_version
                or cycle.version != expected_cycle_version
                or run.status != "running"
                or cycle.status != "running"
            ):
                raise StateConflict("smoke run finish state conflicts")
            run.status = outcome
            run.desired_state = "stopped"
            run.stopped_at = now
            run.last_error_code = error_code
            run.version += 1
            run.updated_at = now
            cycle.status = "complete" if outcome == "stopped" else "error"
            cycle.version += 1
            cycle.updated_at = now
            session.flush()
            session.expunge(run)
            session.expunge(cycle)
            return run, cycle

    def finish_recovered_smoke_run(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        expected_run_version: int,
        expected_cycle_version: int,
    ) -> tuple[StrategyRun, SideCycle]:
        """Stop an errored smoke only after its persisted entry and exit fills balance."""

        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_run_version = _expected_version(expected_run_version)
        expected_cycle_version = _expected_version(expected_cycle_version)
        with self._transaction() as session:
            now = self._now()
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None or cycle.run_id != run.id:
                raise RepositoryNotFound("smoke run or side cycle was not found")
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise StateConflict("smoke run snapshot is invalid") from None
            if snapshot.get("smoke") is not True:
                raise StateConflict("run is not a dedicated smoke run")
            if (
                run.version != expected_run_version
                or cycle.version != expected_cycle_version
                or run.status != "error"
                or cycle.status != "error"
            ):
                raise StateConflict("recovered smoke state conflicts")
            cycles = list(
                session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            )
            if len(cycles) != 1 or cycles[0].id != cycle.id:
                raise StateConflict("recovered smoke cycle identity conflicts")
            orders = list(
                session.scalars(
                    select(ManagedOrder).where(ManagedOrder.run_id == run.id)
                ).all()
            )
            if not orders or any(
                order.side_cycle_id != cycle.id
                or (
                    order.status not in {"filled", "canceled"}
                    and not (
                        order.status == "failed" and order.filled_quantity == ZERO
                    )
                )
                for order in orders
            ):
                raise StateConflict("recovered smoke has unresolved orders")
            opened = sum(
                (
                    Fraction(order.filled_quantity)
                    for order in orders
                    if not order.reduce_only
                ),
                Fraction(0),
            )
            closed = sum(
                (
                    Fraction(order.filled_quantity)
                    for order in orders
                    if order.reduce_only
                ),
                Fraction(0),
            )
            if opened <= 0 or opened != closed:
                raise StateConflict("recovered smoke entry and exit fills do not balance")
            run.status = "stopped"
            run.desired_state = "stopped"
            run.stopped_at = now
            run.last_error_code = "smoke_recovered_flat"
            run.version += 1
            run.updated_at = now
            cycle.status = "complete"
            cycle.version += 1
            cycle.updated_at = now
            session.flush()
            session.expunge(run)
            session.expunge(cycle)
            return run, cycle

    def create_managed_order(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        kind: str,
        purpose: str,
        client_tag: str,
        requested_quantity: Decimal,
        reduce_only: bool,
        trigger_price: Decimal | None = None,
        layer_no: int | None = None,
        attempt_no: int = 1,
        cross_aggregate_group_id: int | None = None,
        cross_aggregate_leg: str | None = None,
    ) -> ManagedOrder:
        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        if kind not in {"ordinary", "price_triggered"}:
            raise RepositoryValidationError("managed order kind is unsupported")
        if purpose not in {
            "initial",
            "replenishment",
            "base_refill",
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }:
            raise RepositoryValidationError("managed order purpose is unsupported")
        if not isinstance(client_tag, str) or _CLIENT_TAG_RE.fullmatch(client_tag) is None:
            raise RepositoryValidationError("client_tag is invalid")
        requested_quantity = _canonical_positive_decimal(
            "requested_quantity", requested_quantity
        )
        if type(reduce_only) is not bool:
            raise RepositoryValidationError("reduce_only must be a boolean")
        expects_reduce_only = purpose in {
            "take_profit", "cross_take_profit", "emergency_close"
        }
        if reduce_only != expects_reduce_only:
            raise RepositoryValidationError("purpose conflicts with reduce_only")
        if kind == "ordinary" and trigger_price is not None:
            raise RepositoryValidationError("ordinary orders cannot have a trigger price")
        if kind == "price_triggered" and trigger_price is None:
            raise RepositoryValidationError("price-triggered orders require a trigger price")
        if trigger_price is not None:
            trigger_price = _canonical_positive_decimal("trigger_price", trigger_price)
        if layer_no is not None and (type(layer_no) is not int or not 0 <= layer_no <= 31):
            raise RepositoryValidationError("layer_no must be null or an integer from 0 to 31")
        attempt_no = _positive_int("attempt_no", attempt_no)
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None:
                raise RepositoryNotFound("strategy run or side cycle was not found")
            if cycle.run_id != run.id:
                raise StateConflict("side cycle does not belong to the strategy run")
            existing = session.scalar(
                select(ManagedOrder).where(ManagedOrder.client_tag == client_tag)
            )
            supplied = (
                run.id,
                cycle.id,
                cycle.side,
                run.source_namespace,
                purpose,
                kind,
                requested_quantity,
                trigger_price,
                reduce_only,
                layer_no,
                attempt_no,
            )
            if existing is not None:
                persisted = (
                    existing.run_id,
                    existing.side_cycle_id,
                    existing.side,
                    existing.source_namespace,
                    existing.purpose,
                    existing.kind,
                    existing.requested_quantity,
                    existing.trigger_price,
                    existing.reduce_only,
                    existing.layer_no,
                    existing.attempt_no,
                )
                if supplied != persisted:
                    raise IdempotencyConflict("client tag content conflicts")
                return self._detach(session, existing)
            order = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=cycle.side,
                source_namespace=run.source_namespace,
                purpose=purpose,
                kind=kind,
                client_tag=client_tag,
                requested_quantity=requested_quantity,
                trigger_price=trigger_price,
                reduce_only=reduce_only,
                layer_no=layer_no,
                attempt_no=attempt_no,
                cross_aggregate_group_id=cross_aggregate_group_id,
                cross_aggregate_leg=cross_aggregate_leg,
                created_at=now,
                updated_at=now,
            )
            session.add(order)
            return self._detach(session, order)

    def prepare_ordinary_order_create(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        expected_run_version: int,
        operation: str,
        purpose: str,
        client_tag: str,
        requested_quantity: Decimal,
        reduce_only: bool,
        market_order_slip_ratio: Decimal | None = None,
        idempotency_key: str,
        layer_no: int | None = None,
        attempt_no: int = 1,
        cross_aggregate_group_id: int | None = None,
        cross_aggregate_leg: str | None = None,
        cross_aggregate_group_version: int | None = None,
        allocation_mode: str | None = None,
        base_allocation_quantity: Decimal | None = None,
        market_engine_binding: object | None = None,
        limit_price: Decimal | None = None,
        time_in_force: str = "ioc",
    ) -> PreparedOrdinaryOrder:
        """Atomically prepare one ordinary ManagedOrder and its create intent."""

        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_run_version = _positive_int(
            "expected_run_version", expected_run_version
        )
        if purpose not in {
            "initial",
            "replenishment",
            "base_refill",
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }:
            raise RepositoryValidationError("managed order purpose is unsupported")
        if not isinstance(client_tag, str) or _CLIENT_TAG_RE.fullmatch(client_tag) is None:
            raise RepositoryValidationError("client_tag is invalid")
        quantity = _ordinary_quantity(requested_quantity)
        if type(reduce_only) is not bool:
            raise RepositoryValidationError("reduce_only must be a boolean")
        if market_order_slip_ratio is not None:
            market_order_slip_ratio = _canonical_positive_decimal(
                "market_order_slip_ratio", market_order_slip_ratio
            )
            if market_order_slip_ratio > Decimal("0.05"):
                raise RepositoryValidationError(
                    "market_order_slip_ratio exceeds the smoke safety bound"
                )
        if time_in_force not in {"ioc", "gtc"}:
            raise RepositoryValidationError("ordinary time in force is invalid")
        if time_in_force == "gtc":
            if purpose != "base_refill" or reduce_only or limit_price is None:
                raise RepositoryValidationError(
                    "only an opening base refill may use GTC"
                )
            limit_price = _canonical_positive_decimal("limit_price", limit_price)
            if market_order_slip_ratio is not None:
                raise RepositoryValidationError(
                    "GTC base refill cannot carry market slippage"
                )
        elif limit_price is not None:
            raise RepositoryValidationError("IOC ordinary order cannot carry a limit price")
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        if idempotency_key.startswith(INTERNAL_IDEMPOTENCY_PREFIX):
            raise RepositoryValidationError(
                "idempotency_key uses a reserved internal prefix"
            )
        if layer_no is not None and (
            type(layer_no) is not int or not 0 <= layer_no <= 31
        ):
            raise RepositoryValidationError(
                "layer_no must be null or an integer from 0 to 31"
            )
        attempt_no = _positive_int("attempt_no", attempt_no)
        if market_engine_binding is not None:
            market_engine_binding = _market_engine_binding(market_engine_binding)
        if allocation_mode is None:
            if base_allocation_quantity is not None:
                raise RepositoryValidationError(
                    "base allocation requires an allocation mode"
                )
        else:
            if purpose != "take_profit" or allocation_mode not in {
                "aggregate", "tail_only"
            }:
                raise RepositoryValidationError(
                    "take-profit allocation mode is invalid"
                )
            base_allocation_quantity = _canonical_nonnegative_decimal(
                "base_allocation_quantity", base_allocation_quantity
            )
            if (
                allocation_mode == "tail_only"
                and base_allocation_quantity != ZERO
            ) or (
                allocation_mode == "aggregate"
                and base_allocation_quantity <= ZERO
            ):
                raise RepositoryValidationError(
                    "take-profit base allocation conflicts with its mode"
                )
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None:
                raise RepositoryNotFound("strategy run or side cycle was not found")
            if run.version != expected_run_version:
                raise StateConflict("strategy run version conflicts")
            if cycle.run_id != run.id:
                raise StateConflict("side cycle does not belong to the strategy run")
            side = _side(cycle.side)
            if purpose == "cross_take_profit":
                if (
                    cross_aggregate_group_id is None
                    or cross_aggregate_group_version is None
                    or cross_aggregate_leg not in {"initiator", "opposite"}
                ):
                    raise RepositoryValidationError(
                        "cross take-profit binding is incomplete"
                    )
                group = session.get(
                    CrossAggregateGroup,
                    _positive_int(
                        "cross_aggregate_group_id", cross_aggregate_group_id
                    ),
                )
                remaining_authorized = (
                    None
                    if group is None
                    else sum(
                        (
                            item.planned_quantity - item.applied_quantity
                            for item in session.scalars(
                                select(CrossAggregateAllocation).where(
                                    CrossAggregateAllocation.group_id
                                    == group.id,
                                    CrossAggregateAllocation.leg
                                    == cross_aggregate_leg,
                                )
                            )
                        ),
                        ZERO,
                    )
                )
                if (
                    group is None
                    or group.version != _expected_version(
                        cross_aggregate_group_version
                    )
                    or group.status not in {
                        "planned", "prepared", "active", "draining"
                    }
                    or (
                        cycle.id
                        != (
                            group.initiator_cycle_id
                            if cross_aggregate_leg == "initiator"
                            else group.opposite_cycle_id
                        )
                    )
                    or quantity != remaining_authorized
                ):
                    raise StateConflict("cross take-profit binding conflicts")
            elif any(
                item is not None
                for item in (
                    cross_aggregate_group_id,
                    cross_aggregate_leg,
                    cross_aggregate_group_version,
                )
            ):
                raise RepositoryValidationError(
                    "non-cross order cannot carry a cross binding"
                )
            sign = _ordinary_operation(
                operation,
                side=side,
                purpose=purpose,
                reduce_only=reduce_only,
            )
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = _source_namespace(run.source_namespace)
            existing_order = session.scalar(
                select(ManagedOrder).where(ManagedOrder.client_tag == client_tag)
            )
            existing_intent = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            if (existing_order is None) != (existing_intent is None):
                raise IdempotencyConflict(
                    "ordinary order and create intent must already exist together"
                )
            if existing_order is None:
                order = ManagedOrder(
                    run_id=run.id,
                    side_cycle_id=cycle.id,
                    side=side,
                    source_namespace=namespace,
                    purpose=purpose,
                    kind="ordinary",
                    client_tag=client_tag,
                    requested_quantity=quantity,
                    reduce_only=reduce_only,
                    layer_no=layer_no,
                    attempt_no=attempt_no,
                    cross_aggregate_group_id=cross_aggregate_group_id,
                    cross_aggregate_leg=cross_aggregate_leg,
                    trigger_price=limit_price,
                    created_at=now,
                    updated_at=now,
                )
                session.add(order)
                session.flush()
            else:
                order = existing_order
            payload = {
                "client_tag": client_tag,
                "contract": contract,
                "managed_order_id": order.id,
                "operation": operation,
                "order_kind": "ordinary",
                "purpose": purpose,
                "quantity": str(quantity),
                "reduce_only": reduce_only,
                "settle": settle,
                "side": side,
                "signed_size": str(int(quantity) * sign),
                "source_namespace": namespace,
                "price": "0" if limit_price is None else str(limit_price),
                "tif": time_in_force,
            }
            if market_order_slip_ratio is not None:
                payload["market_order_slip_ratio"] = _plain_positive_decimal_text(
                    "market_order_slip_ratio", market_order_slip_ratio
                )
            if allocation_mode is not None:
                payload["allocation_mode"] = allocation_mode
                payload["base_allocation_quantity"] = str(
                    base_allocation_quantity
                )
            if market_engine_binding is not None:
                payload["market_engine_binding"] = market_engine_binding
            payload_json = _canonical_json_object("intent payload", payload)
            if existing_intent is None:
                intent = ExecutionIntent(
                    run_id=run.id,
                    managed_order_id=order.id,
                    side=side,
                    kind="create_ordinary",
                    idempotency_key=idempotency_key,
                    payload_json=payload_json,
                    created_at=now,
                    updated_at=now,
                )
                session.add(intent)
            else:
                intent = existing_intent
                persisted_order = (
                    order.run_id,
                    order.side_cycle_id,
                    order.side,
                    order.source_namespace,
                    order.purpose,
                    order.kind,
                    order.client_tag,
                    order.requested_quantity,
                    order.reduce_only,
                    order.layer_no,
                    order.attempt_no,
                    order.cross_aggregate_group_id,
                    order.cross_aggregate_leg,
                    order.trigger_price,
                )
                supplied_order = (
                    run.id,
                    cycle.id,
                    side,
                    namespace,
                    purpose,
                    "ordinary",
                    client_tag,
                    quantity,
                    reduce_only,
                    layer_no,
                    attempt_no,
                    cross_aggregate_group_id,
                    cross_aggregate_leg,
                    limit_price,
                )
                if persisted_order != supplied_order or (
                    intent.managed_order_id,
                    intent.run_id,
                    intent.side,
                    intent.kind,
                    intent.payload_json,
                ) != (order.id, run.id, side, "create_ordinary", payload_json):
                    raise IdempotencyConflict(
                        "ordinary order create content conflicts"
                    )
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedOrdinaryOrder(order=order, intent=intent)

    def prepare_market_engine_candidate(
        self,
        strategy_group_id: int,
        engine_generation: str,
        candidate: object,
        *,
        holder_id: str,
    ) -> object:
        """Atomically freeze one Rust candidate into exact allocations and an intent."""

        # Local imports keep the core repository usable without constructing the
        # optional Rust runtime bridge and avoid a dispatcher/repository cycle.
        from app.services.market_engine_dispatcher import (
            CandidateSafetyRejected,
            PreparedMarketEngineCandidate,
        )
        from app.services.market_engine_protocol import (
            OrderCandidate,
            PreparedAggregateAllocationBinding,
        )

        def reject(code: str) -> None:
            raise CandidateSafetyRejected(code)

        if not isinstance(candidate, OrderCandidate):
            reject("candidate_type")
        try:
            strategy_group_id = _positive_int(
                "strategy_group_id", strategy_group_id
            )
            engine_generation = _bounded_text(
                "engine_generation", engine_generation, maximum=128
            )
            holder_id = _bounded_text("holder_id", holder_id, maximum=120)
            quantity = _ordinary_quantity(Decimal(candidate.quantity))
            config_version = _expected_version(candidate.config_version)
            position_version = _expected_version(candidate.position_version)
            aggregate_version = _expected_version(
                candidate.aggregate_group_version
            )
            layer_no = _positive_int("layer_no", candidate.layer_no)
            if layer_no > 31:
                reject("layer_out_of_range")
        except (ArithmeticError, RepositoryValidationError, ValueError):
            reject("candidate_identity")

        if candidate.purpose not in {
            "initial",
            "replenishment",
            "base_refill",
            "base_refill_cancel",
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }:
            reject("purpose_not_approved")
        cancels_refill = candidate.purpose == "base_refill_cancel"
        closes = candidate.purpose in {
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }
        if cancels_refill:
            if candidate.reduce_only or candidate.cancel_managed_order_id is None:
                reject("cancel_identity_conflict")
        elif candidate.cancel_managed_order_id is not None:
            reject("cancel_identity_conflict")
        elif candidate.reduce_only is not closes:
            reject("purpose_reduce_only_conflict")
        if candidate.side == "buy":
            position_side = "short" if candidate.reduce_only else "long"
        elif candidate.side == "sell":
            position_side = "long" if candidate.reduce_only else "short"
        else:
            reject("candidate_side")
        operation = (
            None
            if cancels_refill
            else {
                ("long", False): "long_open",
                ("short", False): "short_open",
                ("long", True): "long_close",
                ("short", True): "short_close",
            }[(position_side, candidate.reduce_only)]
        )
        plan = candidate.aggregate_plan
        if (plan is None) != (candidate.purpose != "cross_take_profit"):
            reject("aggregate_purpose_conflict")

        digest_material = "|".join(
            (
                engine_generation,
                str(strategy_group_id),
                candidate.candidate_id,
                candidate.trigger_identity,
            )
        ).encode("utf-8")
        digest = hashlib.sha256(digest_material).hexdigest()
        client_tag = f"t-rust-{digest[:20]}"
        idempotency_key = f"market-engine:{digest}"
        now = self._now()

        with self._transaction() as session:
            group = session.get(StrategyGroup, strategy_group_id)
            if (
                group is None
                or group.status != "running"
                or group.config_version != config_version
            ):
                reject("stale_group")
            connection = session.get(ApiConnection, group.api_connection_id)
            if (
                connection is None
                or connection.status != "valid"
                or connection.purpose != "trading"
                or connection.account_identity is None
            ):
                reject("connection_not_trading")
            try:
                contract = _contract(candidate.contract)
                _connection_allows_contract(connection, contract)
                self._assert_execution_scope(
                    environment=connection.environment,
                    contract=contract,
                )
            except (ExecutionRepositoryError, RepositoryValidationError):
                reject("contract_not_authorized")

            symbols = list(
                session.scalars(
                    select(StrategyGroupSymbol)
                    .where(
                        StrategyGroupSymbol.group_id == group.id,
                        StrategyGroupSymbol.contract == contract,
                    )
                    .limit(2)
                )
            )
            if len(symbols) != 1:
                reject("symbol_not_member")
            symbol = symbols[0]
            opens_allowed = symbol.lifecycle_state in {
                "start_requested",
                "running",
            }
            closes_allowed = symbol.lifecycle_state in {
                "start_requested",
                "running",
                "exit_only_requested",
                "exit_only",
                "close_requested",
                "isolated",
            }
            if ((candidate.reduce_only or cancels_refill) and not closes_allowed) or (
                not candidate.reduce_only and not cancels_refill and not opens_allowed
            ):
                reject("symbol_lifecycle")

            runs = list(
                session.scalars(
                    select(StrategyRun)
                    .where(
                        StrategyRun.strategy_id == symbol.strategy_id,
                        StrategyRun.api_connection_id == connection.id,
                        StrategyRun.environment == connection.environment,
                        StrategyRun.settle == "usdt",
                        StrategyRun.contract == contract,
                        StrategyRun.status == "running",
                        StrategyRun.desired_state == "running",
                    )
                    .limit(2)
                )
            )
            if len(runs) != 1:
                reject("run_not_running")
            run = runs[0]
            if run.version != position_version:
                reject("stale_position")

            cycles = list(
                session.scalars(
                    select(SideCycle)
                    .where(
                        SideCycle.run_id == run.id,
                        SideCycle.side == position_side,
                        SideCycle.status.in_(("opening", "running", "paused")),
                    )
                    .order_by(SideCycle.cycle_no.desc())
                    .limit(2)
                )
            )
            if len(cycles) != 1:
                reject("cycle_not_active")
            cycle = cycles[0]
            if plan is not None and (
                plan.cycle_id != cycle.id or plan.side != position_side
            ):
                reject("aggregate_cycle")

            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment
                    == connection.environment,
                    AccountContractExecutionLease.account_identity
                    == connection.account_identity,
                    AccountContractExecutionLease.settle == "usdt",
                    AccountContractExecutionLease.contract == contract,
                )
            )
            if (
                lease is None
                or lease.holder_id != holder_id
                or lease.expires_at <= now
            ):
                reject("execution_lease")

            metadata = session.scalar(
                select(ContractCache).where(
                    ContractCache.environment == connection.environment,
                    ContractCache.settle == "usdt",
                    ContractCache.symbol == contract,
                )
            )
            if (
                metadata is None
                or metadata.status != "trading"
                or quantity < metadata.order_size_min
                or (
                    metadata.order_size_max is not None
                    and quantity > metadata.order_size_max
                )
                or metadata.order_size_step <= ZERO
                or quantity % metadata.order_size_step != ZERO
            ):
                reject("contract_quantity")
            refill_price = None
            price_step = None
            if candidate.purpose == "base_refill":
                try:
                    precision = int(metadata.price_precision)
                    refill_price = Decimal(
                        candidate.calculation_evidence.target_reference_price
                    )
                    price_step = Decimal(1).scaleb(-precision)
                except (ArithmeticError, TypeError, ValueError):
                    reject("contract_price")
                if (
                    precision < 0
                    or precision > 18
                    or refill_price <= ZERO
                ):
                    reject("contract_price")
            authority = self._execution_authority
            if (
                connection.environment == "live"
                and (
                    authority is None
                    or quantity > Decimal(authority.max_order_contracts)
                )
            ):
                reject("live_quantity_authority")

            if candidate.reduce_only:
                audit = session.scalar(
                    select(PositionAuditSnapshot)
                    .where(PositionAuditSnapshot.run_id == run.id)
                    .order_by(
                        PositionAuditSnapshot.observed_at.desc(),
                        PositionAuditSnapshot.id.desc(),
                    )
                    .limit(1)
                )
                local_size = (
                    None
                    if audit is None
                    else (
                        audit.local_long_size
                        if position_side == "long"
                        else audit.local_short_size
                    )
                )
                gate_size = (
                    None
                    if audit is None
                    else (
                        audit.gate_long_size
                        if position_side == "long"
                        else audit.gate_short_size
                    )
                )
                if (
                    audit is None
                    or audit.consistency_status != "matched"
                    or audit.api_connection_id != connection.id
                    or audit.environment != connection.environment
                    or audit.settle != "usdt"
                    or audit.contract != contract
                    or local_size is None
                    or gate_size is None
                    or local_size < quantity
                    or gate_size < quantity
                ):
                    reject("private_position")

            existing_intent = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            resolved_rows: list[
                tuple[int, str, int, str, int]
            ] = []
            same_symbol_binding: tuple[int, str, int] | None = None

            if plan is None:
                if candidate.purpose in {"base_refill", "base_refill_cancel"}:
                    runtime = session.scalar(
                        select(ExecutionCycleRuntime).where(
                            ExecutionCycleRuntime.side_cycle_id == cycle.id
                        )
                    )
                    if (
                        runtime is None
                        or runtime.rolling_base_reference_version
                        != aggregate_version
                    ):
                        reject("stale_cycle_reference")
                    try:
                        refill_reference_price = Decimal(
                            candidate.calculation_evidence.target_reference_price
                        )
                    except (ArithmeticError, TypeError, ValueError):
                        reject("base_refill_conflict")
                    if (
                        runtime.rolling_base_batch_id is None
                        or str(runtime.rolling_base_batch_id)
                        not in candidate.calculation_evidence.batch_ids
                        or refill_reference_price
                        != runtime.rolling_base_reference_average_price
                    ):
                        reject("base_refill_conflict")
                    if candidate.purpose == "base_refill_cancel":
                        order = session.get(
                            ManagedOrder, candidate.cancel_managed_order_id
                        )
                        if (
                            order is None
                            or runtime.rolling_base_refill_order_id != order.id
                            or runtime.rolling_base_batch_id is None
                            or str(runtime.rolling_base_batch_id)
                            not in candidate.calculation_evidence.batch_ids
                            or order.run_id != run.id
                            or order.side_cycle_id != cycle.id
                            or order.side != position_side
                            or order.kind != "price_triggered"
                            or order.purpose != "base_refill"
                            or order.reduce_only
                            or order.status
                            not in {"submitted", "open", "partially_filled"}
                            or order.gate_price_order_id is None
                            or order.gate_order_id is not None
                            or order.requested_quantity - order.filled_quantity
                            != quantity
                        ):
                            reject("base_refill_cancel_conflict")
                        try:
                            intent = self.prepare_price_order_cancel(
                                run.id,
                                order.id,
                                idempotency_key=idempotency_key,
                            )
                        except (
                            ArithmeticError,
                            IdempotencyConflict,
                            RepositoryValidationError,
                            StateConflict,
                            ValueError,
                        ):
                            reject("candidate_idempotency")
                        return PreparedMarketEngineCandidate(
                            intent_id=intent.id,
                            managed_order_id=order.id,
                            intent_version=intent.version,
                            managed_order_version=order.version,
                            intent_status=intent.status,
                            aggregate_allocations=(),
                        )
                elif cycle.version != aggregate_version:
                    reject("stale_cycle")
            elif plan.kind == "same_symbol":
                aggregate = session.get(
                    CrossAggregateGroup, plan.aggregate_group_id
                )
                expected_cycle = (
                    None
                    if aggregate is None
                    else (
                        aggregate.initiator_cycle_id
                        if plan.role == "initiator"
                        else aggregate.opposite_cycle_id
                    )
                )
                if (
                    aggregate is None
                    or aggregate.run_id != run.id
                    or aggregate.version != aggregate_version
                    or aggregate.status
                    not in {"planned", "prepared", "active", "draining"}
                    or expected_cycle != cycle.id
                    or plan.leg_id is not None
                ):
                    reject("same_symbol_aggregate")
                remaining = ZERO
                for demand in plan.allocations:
                    if (
                        not demand.installed_at_candidate
                        or demand.allocation_id is None
                    ):
                        reject("aggregate_allocation")
                    try:
                        planned = _canonical_positive_decimal(
                            "aggregate planned quantity",
                            Decimal(demand.planned_quantity),
                        )
                        applied = _canonical_nonnegative_decimal(
                            "aggregate applied quantity",
                            Decimal(demand.applied_quantity),
                        )
                    except (ArithmeticError, RepositoryValidationError, ValueError):
                        reject("aggregate_allocation")
                    row = session.get(
                        CrossAggregateAllocation, demand.allocation_id
                    )
                    batch = session.get(VirtualBatch, demand.batch_id)
                    if (
                        row is None
                        or row.group_id != aggregate.id
                        or row.leg != plan.role
                        or row.batch_id != demand.batch_id
                        or row.planned_quantity != planned
                        or row.applied_quantity != applied
                        or batch is None
                        or batch.side_cycle_id != cycle.id
                        or planned - applied > batch.remaining_quantity
                    ):
                        reject("aggregate_allocation")
                    remaining += planned - applied
                    resolved_rows.append(
                        (row.id, plan.kind, aggregate.id, plan.role, row.batch_id)
                    )
                if remaining != quantity:
                    reject("aggregate_quantity")
                same_symbol_binding = (
                    aggregate.id,
                    plan.role,
                    aggregate.version,
                )
            elif plan.kind == "cross_symbol":
                aggregate = session.get(
                    CrossSymbolAggregateGroup, plan.aggregate_group_id
                )
                leg = (
                    None
                    if plan.leg_id is None
                    else session.get(CrossSymbolAggregateLeg, plan.leg_id)
                )
                expected_contract = (
                    None
                    if aggregate is None
                    else (
                        aggregate.source_contract
                        if plan.role == "source"
                        else aggregate.target_contract
                    )
                )
                expected_side = (
                    None
                    if aggregate is None
                    else (
                        aggregate.source_side
                        if plan.role == "source"
                        else aggregate.target_side
                    )
                )
                if (
                    aggregate is None
                    or aggregate.strategy_group_id != group.id
                    or aggregate.version != aggregate_version
                    or aggregate.config_version != config_version
                    or aggregate.status not in {"prepared", "submitting", "draining"}
                    or leg is None
                    or leg.aggregate_group_id != aggregate.id
                    or leg.role != plan.role
                    or leg.contract != contract
                    or leg.side != position_side
                    or leg.cycle_id != cycle.id
                    or leg.status
                    not in {"pending", "prepared", "submitted", "unknown", "partially_filled"}
                    or leg.planned_quantity - leg.filled_quantity != quantity
                    or expected_contract != contract
                    or expected_side != position_side
                ):
                    reject("cross_symbol_aggregate")
                quantity_lock = session.scalar(
                    select(ExecutionQuantityLock).where(
                        ExecutionQuantityLock.aggregate_group_id == aggregate.id,
                        ExecutionQuantityLock.role == plan.role,
                    )
                )
                if (
                    quantity_lock is None
                    or quantity_lock.strategy_group_id != group.id
                    or quantity_lock.cycle_id != cycle.id
                    or quantity_lock.contract != contract
                    or quantity_lock.side != position_side
                    or quantity_lock.status != "active"
                    or quantity_lock.quantity
                    - quantity_lock.consumed_quantity
                    != quantity
                ):
                    reject("aggregate_quantity_lock")
                remaining = ZERO
                for demand in plan.allocations:
                    try:
                        planned = _canonical_positive_decimal(
                            "aggregate planned quantity",
                            Decimal(demand.planned_quantity),
                        )
                        applied = _canonical_nonnegative_decimal(
                            "aggregate applied quantity",
                            Decimal(demand.applied_quantity),
                        )
                    except (ArithmeticError, RepositoryValidationError, ValueError):
                        reject("aggregate_allocation")
                    if applied > planned:
                        reject("aggregate_allocation")
                    batch = session.get(VirtualBatch, demand.batch_id)
                    if (
                        batch is None
                        or batch.side_cycle_id != cycle.id
                        or planned - applied > batch.remaining_quantity
                    ):
                        reject("aggregate_allocation")
                    row = (
                        session.get(
                            CrossSymbolBatchAllocation, demand.allocation_id
                        )
                        if demand.allocation_id is not None
                        else session.scalar(
                            select(CrossSymbolBatchAllocation).where(
                                CrossSymbolBatchAllocation.leg_id == leg.id,
                                CrossSymbolBatchAllocation.batch_id
                                == demand.batch_id,
                            )
                        )
                    )
                    if row is None:
                        if (
                            demand.installed_at_candidate
                            or demand.allocation_id is not None
                            or applied != ZERO
                            or existing_intent is not None
                        ):
                            reject("aggregate_allocation")
                        row = CrossSymbolBatchAllocation(
                            aggregate_group_id=aggregate.id,
                            leg_id=leg.id,
                            batch_id=demand.batch_id,
                            planned_quantity=planned,
                            applied_quantity=ZERO,
                        )
                        session.add(row)
                        session.flush()
                    else:
                        if (
                            row.aggregate_group_id != aggregate.id
                            or row.leg_id != leg.id
                            or row.batch_id != demand.batch_id
                            or row.applied_quantity != applied
                            or demand.installed_at_candidate
                            is not (demand.allocation_id is not None)
                            or (
                                demand.allocation_id is not None
                                and row.id != demand.allocation_id
                            )
                        ):
                            reject("aggregate_allocation")
                        if row.planned_quantity != planned:
                            if (
                                existing_intent is not None
                                or demand.allocation_id is None
                                or planned < row.planned_quantity
                            ):
                                reject("aggregate_allocation")
                            row.planned_quantity = planned
                    remaining += planned - applied
                    resolved_rows.append(
                        (row.id, plan.kind, aggregate.id, plan.role, row.batch_id)
                    )
                if remaining != quantity:
                    reject("aggregate_quantity")
            else:
                reject("aggregate_kind")

            plan_wire = None
            if plan is not None:
                plan_wire = {
                    "kind": plan.kind,
                    "aggregate_group_id": plan.aggregate_group_id,
                    "role": plan.role,
                    "cycle_id": plan.cycle_id,
                    "side": plan.side,
                    "leg_id": plan.leg_id,
                    "allocations": [
                        {
                            "allocation_id": item.allocation_id,
                            "installed_at_candidate": item.installed_at_candidate,
                            "batch_id": item.batch_id,
                            "planned_quantity": item.planned_quantity,
                            "applied_quantity": item.applied_quantity,
                        }
                        for item in plan.allocations
                    ],
                }
            binding = {
                "protocol_version": 1,
                "engine_generation": engine_generation,
                "strategy_group_id": group.id,
                "candidate_id": candidate.candidate_id,
                "trigger_identity": candidate.trigger_identity,
                "quote_sequence": candidate.quote_sequence,
                "quote_received_at": candidate.quote_received_at,
                "config_version": candidate.config_version,
                "position_version": candidate.position_version,
                "aggregate_group_version": candidate.aggregate_group_version,
                "aggregate_plan": plan_wire,
                "resolved_allocations": [
                    {
                        "allocation_id": row_id,
                        "kind": kind,
                        "aggregate_group_id": aggregate_id,
                        "role": role,
                        "batch_id": batch_id,
                    }
                    for row_id, kind, aggregate_id, role, batch_id in resolved_rows
                ],
            }
            try:
                if candidate.purpose == "base_refill":
                    if refill_price is None or price_step is None:
                        reject("contract_price")
                    rounding = (
                        ROUND_CEILING
                        if candidate.side == "buy"
                        else ROUND_FLOOR
                    )
                    trigger_price = (
                        refill_price / price_step
                    ).to_integral_value(rounding=rounding) * price_step
                    existing_order = (
                        None
                        if existing_intent is None
                        else session.get(
                            ManagedOrder,
                            existing_intent.managed_order_id,
                        )
                    )
                    if existing_order is not None:
                        attempt_no = existing_order.attempt_no
                    else:
                        latest_refill = session.scalar(
                            select(ManagedOrder)
                            .where(
                                ManagedOrder.run_id == run.id,
                                ManagedOrder.side_cycle_id == cycle.id,
                                ManagedOrder.side == position_side,
                                ManagedOrder.kind == "price_triggered",
                                ManagedOrder.purpose == "base_refill",
                                ManagedOrder.layer_no == 0,
                            )
                            .order_by(
                                ManagedOrder.attempt_no.desc(),
                                ManagedOrder.id.desc(),
                            )
                            .limit(1)
                        )
                        attempt_no = (
                            1
                            if latest_refill is None
                            else latest_refill.attempt_no + 1
                        )
                    prepared = self.prepare_price_order_create(
                        run.id,
                        cycle.id,
                        expected_run_version=run.version,
                        operation=f"{position_side}_base_refill",
                        purpose="base_refill",
                        client_tag=client_tag,
                        requested_quantity=quantity,
                        trigger_price=trigger_price,
                        expiration=86400,
                        max_trade_age_seconds=300,
                        full_close=False,
                        idempotency_key=idempotency_key,
                        layer_no=0,
                        attempt_no=attempt_no,
                        market_engine_binding=binding,
                    )
                else:
                    prepared = self.prepare_ordinary_order_create(
                        run.id,
                        cycle.id,
                        expected_run_version=run.version,
                        operation=operation,
                        purpose=(
                            "cross_take_profit"
                            if same_symbol_binding is not None
                            else (
                                "take_profit"
                                if candidate.purpose == "cross_take_profit"
                                else candidate.purpose
                            )
                        ),
                        client_tag=client_tag,
                        requested_quantity=quantity,
                        reduce_only=candidate.reduce_only,
                        idempotency_key=idempotency_key,
                        layer_no=layer_no,
                        cross_aggregate_group_id=(
                            None
                            if same_symbol_binding is None
                            else same_symbol_binding[0]
                        ),
                        cross_aggregate_leg=(
                            None
                            if same_symbol_binding is None
                            else same_symbol_binding[1]
                        ),
                        cross_aggregate_group_version=(
                            None
                            if same_symbol_binding is None
                            else same_symbol_binding[2]
                        ),
                        market_engine_binding=binding,
                    )
            except (
                ArithmeticError,
                IdempotencyConflict,
                RepositoryValidationError,
                StateConflict,
                ValueError,
            ):
                reject("candidate_idempotency")
            if candidate.purpose == "base_refill":
                self.bind_base_refill_order(
                    cycle.id,
                    aggregate_version,
                    prepared.order.id,
                )
            intent_identity = f"intent:{prepared.intent.id}"
            protocol_bindings = tuple(
                PreparedAggregateAllocationBinding(
                    allocation_id=row_id,
                    kind=kind,
                    aggregate_group_id=aggregate_id,
                    candidate_id=candidate.candidate_id,
                    trigger_identity=candidate.trigger_identity,
                    role=role,
                    batch_id=batch_id,
                    intent_id=intent_identity,
                )
                for row_id, kind, aggregate_id, role, batch_id in resolved_rows
            )
            return PreparedMarketEngineCandidate(
                intent_id=prepared.intent.id,
                managed_order_id=prepared.order.id,
                intent_version=prepared.intent.version,
                managed_order_version=prepared.order.version,
                intent_status=prepared.intent.status,
                aggregate_allocations=protocol_bindings,
            )

    @staticmethod
    def _market_engine_outcome_receipt(
        row: MarketEngineRecoveryOutcomeRecord,
    ) -> MarketEngineRecoveryOutcome:
        return MarketEngineRecoveryOutcome(
            id=row.id,
            strategy_group_id=row.strategy_group_id,
            source_engine_generation=row.source_engine_generation,
            run_id=row.run_id,
            candidate_intent_id=row.candidate_intent_id,
            managed_order_id=row.managed_order_id,
            outcome_kind=row.outcome_kind,
            outcome_identity=row.outcome_identity,
            cumulative_quantity=row.cumulative_quantity,
            terminal=row.terminal,
            aggregate_kind=row.aggregate_kind,
            aggregate_group_id=row.aggregate_group_id,
            post_position_version=row.post_position_version,
            post_state_version=row.post_state_version,
            receipt_payload_json=row.receipt_payload_json,
            incremental_request_message_id=(
                row.incremental_request_message_id
            ),
            status=row.status,
            version=row.version,
        )

    @classmethod
    def _market_engine_recovery_receipt(
        cls,
        session: Session,
        batch: MarketEngineRecoveryBatch,
    ) -> MarketEngineRecoveryBatchReceipt:
        linked = tuple(
            session.execute(
                select(MarketEngineRecoveryItem, MarketEngineRecoveryOutcomeRecord)
                .join(
                    MarketEngineRecoveryOutcomeRecord,
                    MarketEngineRecoveryOutcomeRecord.id
                    == MarketEngineRecoveryItem.outcome_id,
                )
                .where(MarketEngineRecoveryItem.recovery_batch_id == batch.id)
                .order_by(MarketEngineRecoveryOutcomeRecord.outcome_identity)
            )
        )
        expected_outcome_status = (
            "batch_claimed" if batch.status == "pending" else "snapshot_absorbed"
        )
        if not linked or any(
            item.status != batch.status or outcome.status != expected_outcome_status
            for item, outcome in linked
        ):
            raise StateConflict("market engine recovery item status conflicts")
        return MarketEngineRecoveryBatchReceipt(
            id=batch.id,
            strategy_group_id=batch.strategy_group_id,
            engine_generation=batch.engine_generation,
            event_identity=batch.event_identity,
            request_id=batch.request_id,
            expected_config_version=batch.expected_config_version,
            expected_state_version=batch.expected_state_version,
            snapshot_engine_generation=batch.snapshot_engine_generation,
            snapshot_config_version=batch.snapshot_config_version,
            snapshot_state_version=batch.snapshot_state_version,
            status=batch.status,
            version=batch.version,
            outcomes=tuple(
                cls._market_engine_outcome_receipt(outcome)
                for _item, outcome in linked
            ),
        )

    def _persist_market_engine_recovery_outcome_in_session(
        self,
        session: Session,
        *,
        intent: ExecutionIntent,
        order: ManagedOrder,
        outcome_kind: str,
        terminal: bool,
        receipt_payload_json: str | None = None,
        cumulative_quantity: Decimal | None = None,
    ) -> MarketEngineRecoveryOutcomeRecord | None:
        try:
            material = json.loads(intent.payload_json)
        except (TypeError, ValueError):
            raise StateConflict(
                "market engine recovery intent payload conflicts"
            ) from None
        if not isinstance(material, dict):
            raise StateConflict(
                "market engine recovery intent payload conflicts"
            )
        raw_binding = material.get("market_engine_binding")
        if raw_binding is None:
            return None
        try:
            binding = _market_engine_binding(raw_binding)
        except (RepositoryValidationError, TypeError, ValueError):
            raise StateConflict(
                "market engine recovery intent binding conflicts"
            ) from None
        if outcome_kind not in {"fill", "no_fill"} or type(terminal) is not bool:
            raise RepositoryValidationError(
                "market engine recovery outcome material is invalid"
            )
        cumulative = (
            order.filled_quantity
            if cumulative_quantity is None
            else _canonical_nonnegative_decimal(
                "market engine recovery cumulative quantity",
                cumulative_quantity,
            )
        )
        if (
            (outcome_kind == "fill" and cumulative <= ZERO)
            or (outcome_kind == "no_fill" and cumulative != ZERO)
            or cumulative > order.filled_quantity
            or intent.id is None
            or order.id is None
            or intent.managed_order_id != order.id
            or intent.run_id != order.run_id
        ):
            raise StateConflict("market engine recovery outcome material conflicts")
        run = session.get(StrategyRun, order.run_id)
        group = session.get(StrategyGroup, binding["strategy_group_id"])
        symbol = (
            None
            if run is None or group is None
            else session.scalar(
                select(StrategyGroupSymbol).where(
                    StrategyGroupSymbol.group_id == group.id,
                    StrategyGroupSymbol.strategy_id == run.strategy_id,
                    StrategyGroupSymbol.contract == run.contract,
                )
            )
        )
        if run is None or group is None or symbol is None:
            raise StateConflict("market engine recovery outcome ownership conflicts")
        plan = binding["aggregate_plan"]
        aggregate_kind = None if plan is None else plan["kind"]
        aggregate_group_id = None if plan is None else plan["aggregate_group_id"]
        identity = (
            f"order:{order.id}:kind:{outcome_kind}:"
            f"cumulative:{_decimal_text(cumulative)}:"
            f"terminal:{1 if terminal else 0}"
        )
        existing = session.scalar(
            select(MarketEngineRecoveryOutcomeRecord).where(
                MarketEngineRecoveryOutcomeRecord.outcome_identity == identity
            )
        )
        if existing is not None:
            if (
                existing.strategy_group_id != group.id
                or existing.source_engine_generation
                != binding["engine_generation"]
                or existing.run_id != run.id
                or existing.candidate_intent_id != intent.id
                or existing.managed_order_id != order.id
                or existing.outcome_kind != outcome_kind
                or existing.cumulative_quantity != cumulative
                or existing.terminal != terminal
                or existing.aggregate_kind != aggregate_kind
                or existing.aggregate_group_id != aggregate_group_id
                or (
                    receipt_payload_json is not None
                    and existing.receipt_payload_json != receipt_payload_json
                )
            ):
                raise StateConflict("market engine recovery outcome replay conflicts")
            return existing
        if receipt_payload_json is not None:
            receipt_payload_json = _canonical_json_object(
                "market engine recovery receipt",
                json.loads(receipt_payload_json),
            )
        run.version += 1
        run.updated_at = self._now()
        group.version += 1
        group.updated_at = run.updated_at
        row = MarketEngineRecoveryOutcomeRecord(
            strategy_group_id=group.id,
            source_engine_generation=binding["engine_generation"],
            run_id=run.id,
            candidate_intent_id=intent.id,
            managed_order_id=order.id,
            outcome_kind=outcome_kind,
            outcome_identity=identity,
            cumulative_quantity=cumulative,
            terminal=terminal,
            aggregate_kind=aggregate_kind,
            aggregate_group_id=aggregate_group_id,
            post_position_version=run.version,
            post_state_version=group.version,
            receipt_payload_json=receipt_payload_json,
            status="pending",
            created_at=run.updated_at,
            updated_at=run.updated_at,
        )
        session.add(row)
        session.flush()
        return row

    def _capture_direct_market_engine_fill_receipt_in_session(
        self,
        session: Session,
        *,
        intent: ExecutionIntent,
        order: ManagedOrder,
        outcome: MarketEngineRecoveryOutcomeRecord | None,
    ) -> None:
        if outcome is None:
            return
        try:
            binding = _market_engine_binding(
                json.loads(intent.payload_json).get("market_engine_binding")
            )
        except (
            AttributeError,
            RepositoryValidationError,
            TypeError,
            ValueError,
        ) as error:
            raise StateConflict(
                "market engine fill receipt binding conflicts"
            ) from error
        if binding["aggregate_plan"] is not None:
            return
        if outcome.receipt_payload_json is not None:
            return
        from app.services.market_engine_snapshot import (
            MarketEngineSnapshotBuilder,
        )

        snapshot = MarketEngineSnapshotBuilder(
            self._database
        )._build_in_transaction(
            session,
            binding["strategy_group_id"],
            binding["engine_generation"],
        )
        position = next(
            (item for item in snapshot.positions if item.id == order.run_id),
            None,
        )
        cycles = tuple(
            item for item in snapshot.cycles if item.run_id == order.run_id
        )
        cycle_ids = {item.id for item in cycles}
        if (
            position is None
            or position.position_version != outcome.post_position_version
            or snapshot.state_version != outcome.post_state_version
        ):
            raise StateConflict(
                "market engine fill receipt snapshot conflicts"
            )
        outcome.receipt_payload_json = _canonical_json_object(
            "market engine fill receipt",
            {
                "candidate_id": binding["candidate_id"],
                "intent_id": f"intent:{intent.id}",
                "outcome_identity": outcome.outcome_identity,
                "position_id": order.run_id,
                "position_version": outcome.post_position_version,
                "state_version": outcome.post_state_version,
                "terminal": outcome.terminal,
                "position": asdict(position),
                "cycles": [asdict(item) for item in cycles],
                "cycle_trackers": [
                    asdict(item)
                    for item in snapshot.cycle_trackers
                    if item.cycle_id in cycle_ids
                ],
                "virtual_batches": [
                    asdict(item)
                    for item in snapshot.virtual_batches
                    if item.cycle_id in cycle_ids
                ],
                "same_symbol_aggregate_groups": [],
                "same_symbol_allocations": [],
                "cross_symbol_aggregate_groups": [],
                "cross_symbol_legs": [],
                "cross_symbol_allocations": [],
                "quantity_locks": [],
                "aggregate_dependencies": [],
                "aggregate_transition": None,
            },
        )
        session.flush()

    def pending_market_engine_recovery_outcomes(
        self,
        strategy_group_id: int,
        source_engine_generation: str | None,
    ) -> tuple[MarketEngineRecoveryOutcome, ...]:
        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        if source_engine_generation is not None and (
            not isinstance(source_engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(source_engine_generation) is None
        ):
            raise RepositoryValidationError(
                "market engine generation is invalid"
            )
        with self._transaction(immediate=False) as session:
            query = select(MarketEngineRecoveryOutcomeRecord).where(
                MarketEngineRecoveryOutcomeRecord.strategy_group_id
                == strategy_group_id,
                MarketEngineRecoveryOutcomeRecord.status.in_(
                    ("pending", "incremental_claimed")
                ),
            )
            if source_engine_generation is not None:
                query = query.where(
                    MarketEngineRecoveryOutcomeRecord.source_engine_generation
                    == source_engine_generation
                )
            rows = tuple(
                session.scalars(
                    query.order_by(
                        MarketEngineRecoveryOutcomeRecord.outcome_identity
                    )
                )
            )
            return tuple(self._market_engine_outcome_receipt(row) for row in rows)

    def claim_singleton_market_engine_incremental_fill(
        self,
        strategy_group_id: int,
        engine_generation: str,
        *,
        request_message_id: str,
    ) -> MarketEngineRecoveryOutcome | None:
        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        if (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
            or not isinstance(request_message_id, str)
            or _MARKET_ENGINE_MESSAGE_ID_RE.fullmatch(request_message_id)
            is None
        ):
            raise RepositoryValidationError(
                "market engine incremental claim is invalid"
            )
        now = self._now()
        with self._transaction() as session:
            pending_batch = session.scalar(
                select(MarketEngineRecoveryBatch.id).where(
                    MarketEngineRecoveryBatch.strategy_group_id
                    == strategy_group_id,
                    MarketEngineRecoveryBatch.status == "pending",
                )
            )
            candidates = tuple(
                session.scalars(
                    select(MarketEngineRecoveryOutcomeRecord)
                    .where(
                        MarketEngineRecoveryOutcomeRecord.strategy_group_id
                        == strategy_group_id,
                        MarketEngineRecoveryOutcomeRecord.status.in_(
                            ("pending", "incremental_claimed")
                        ),
                        ~MarketEngineRecoveryOutcomeRecord.id.in_(
                            select(MarketEngineRecoveryItem.outcome_id)
                        ),
                    )
                    .order_by(MarketEngineRecoveryOutcomeRecord.id)
                )
            )
            if pending_batch is not None or len(candidates) != 1:
                return None
            outcome = candidates[0]
            if (
                outcome.status != "pending"
                or outcome.source_engine_generation != engine_generation
                or outcome.outcome_kind != "fill"
                or not outcome.terminal
                or outcome.aggregate_kind is not None
                or outcome.aggregate_group_id is not None
                or outcome.receipt_payload_json is None
                or outcome.incremental_request_message_id is not None
            ):
                return None
            try:
                receipt = json.loads(outcome.receipt_payload_json)
            except (TypeError, ValueError):
                raise StateConflict(
                    "market engine incremental receipt conflicts"
                ) from None
            if (
                not isinstance(receipt, dict)
                or receipt.get("outcome_identity")
                != outcome.outcome_identity
                or receipt.get("position_version")
                != outcome.post_position_version
                or receipt.get("state_version") != outcome.post_state_version
                or receipt.get("terminal") is not True
                or receipt.get("aggregate_transition") is not None
            ):
                raise StateConflict(
                    "market engine incremental receipt conflicts"
                )
            outcome.incremental_request_message_id = request_message_id
            outcome.status = "incremental_claimed"
            outcome.version += 1
            outcome.updated_at = now
            session.flush()
            return self._market_engine_outcome_receipt(outcome)

    def mark_market_engine_incremental_fill_applied(
        self,
        recovery_outcome_id: int,
        *,
        request_message_id: str,
        candidate_id: str,
        intent_id: str,
        outcome_identity: str,
        post_position_version: int,
        post_state_version: int,
    ) -> MarketEngineRecoveryOutcome:
        recovery_outcome_id = _positive_int(
            "recovery_outcome_id", recovery_outcome_id
        )
        if (
            not isinstance(request_message_id, str)
            or _MARKET_ENGINE_MESSAGE_ID_RE.fullmatch(request_message_id)
            is None
            or not isinstance(candidate_id, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(candidate_id) is None
            or not isinstance(intent_id, str)
            or _MARKET_ENGINE_EVENT_RE.fullmatch(intent_id) is None
            or not isinstance(outcome_identity, str)
            or _MARKET_ENGINE_EVENT_RE.fullmatch(outcome_identity) is None
            or type(post_position_version) is not int
            or post_position_version < 1
            or type(post_state_version) is not int
            or post_state_version < 1
        ):
            raise StateConflict(
                "market engine incremental acknowledgement conflicts"
            )
        now = self._now()
        with self._transaction() as session:
            outcome = session.get(
                MarketEngineRecoveryOutcomeRecord, recovery_outcome_id
            )
            if outcome is None:
                raise RepositoryNotFound(
                    "market engine recovery outcome was not found"
                )
            try:
                receipt = json.loads(outcome.receipt_payload_json)
            except (TypeError, ValueError):
                raise StateConflict(
                    "market engine incremental acknowledgement conflicts"
                ) from None
            if (
                not isinstance(receipt, dict)
                or outcome.incremental_request_message_id
                != request_message_id
                or receipt.get("candidate_id") != candidate_id
                or receipt.get("intent_id") != intent_id
                or outcome.outcome_identity != outcome_identity
                or receipt.get("outcome_identity") != outcome_identity
                or outcome.post_position_version != post_position_version
                or receipt.get("position_version")
                != post_position_version
                or outcome.post_state_version != post_state_version
                or receipt.get("state_version") != post_state_version
                or outcome.status
                not in {"incremental_claimed", "incremental_applied"}
            ):
                raise StateConflict(
                    "market engine incremental acknowledgement conflicts"
                )
            if outcome.status == "incremental_claimed":
                outcome.status = "incremental_applied"
                outcome.version += 1
                outcome.updated_at = now
                session.flush()
            return self._market_engine_outcome_receipt(outcome)

    def collect_market_engine_recovery_outcomes(
        self,
        strategy_group_id: int,
        engine_generation: str,
        run_ids: tuple[int, ...],
    ) -> tuple[MarketEngineRecoveryOutcome, ...]:
        if (
            not isinstance(run_ids, tuple)
            or not run_ids
            or run_ids != tuple(sorted(set(run_ids)))
        ):
            raise RepositoryValidationError(
                "market engine recovery scan is invalid"
            )
        return tuple(
            item
            for item in self.pending_market_engine_recovery_outcomes(
                strategy_group_id, engine_generation
            )
            if item.run_id in run_ids
        )

    def prepare_market_engine_recovery_batch(
        self,
        strategy_group_id: int,
        engine_generation: str,
        event_identity: str,
        *,
        expected_config_version: int,
        expected_state_version: int,
    ) -> MarketEngineRecoveryBatchReceipt | None:
        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        expected_config_version = _positive_int(
            "expected_config_version", expected_config_version
        )
        expected_state_version = _positive_int(
            "expected_state_version", expected_state_version
        )
        if (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
            or not isinstance(event_identity, str)
            or _MARKET_ENGINE_EVENT_RE.fullmatch(event_identity) is None
        ):
            raise RepositoryValidationError(
                "market engine recovery batch is invalid"
            )
        now = self._now()
        with self._transaction() as session:
            group = session.get(StrategyGroup, strategy_group_id)
            if group is None:
                raise RepositoryNotFound("strategy group was not found")
            existing = session.scalar(
                select(MarketEngineRecoveryBatch).where(
                    MarketEngineRecoveryBatch.strategy_group_id == group.id,
                    MarketEngineRecoveryBatch.engine_generation
                    == engine_generation,
                    MarketEngineRecoveryBatch.event_identity == event_identity,
                )
            )
            if existing is not None:
                if (
                    existing.expected_config_version
                    != expected_config_version
                    or existing.expected_state_version != expected_state_version
                ):
                    raise StateConflict(
                        "market engine recovery batch replay conflicts"
                    )
                return self._market_engine_recovery_receipt(session, existing)
            outcomes = tuple(
                session.scalars(
                    select(MarketEngineRecoveryOutcomeRecord)
                    .where(
                        MarketEngineRecoveryOutcomeRecord.strategy_group_id
                        == group.id,
                        MarketEngineRecoveryOutcomeRecord.status.in_(
                            ("pending", "incremental_claimed")
                        ),
                        ~MarketEngineRecoveryOutcomeRecord.id.in_(
                            select(MarketEngineRecoveryItem.outcome_id)
                        ),
                    )
                    .order_by(
                        MarketEngineRecoveryOutcomeRecord.outcome_identity
                    )
                )
            )
            if not outcomes:
                return None
            request_material = (
                f"{group.id}|{engine_generation}|{event_identity}|"
                f"{expected_config_version}|{expected_state_version}|"
                + "|".join(item.outcome_identity for item in outcomes)
            )
            request_id = "recovery:" + hashlib.sha256(
                request_material.encode("utf-8")
            ).hexdigest()
            batch = MarketEngineRecoveryBatch(
                strategy_group_id=group.id,
                engine_generation=engine_generation,
                event_identity=event_identity,
                request_id=request_id,
                expected_config_version=expected_config_version,
                expected_state_version=expected_state_version,
                status="pending",
                created_at=now,
                updated_at=now,
            )
            session.add(batch)
            session.flush()
            for outcome in outcomes:
                outcome.status = "batch_claimed"
                outcome.version += 1
                outcome.updated_at = now
                session.add(
                    MarketEngineRecoveryItem(
                        recovery_batch_id=batch.id,
                        outcome_id=outcome.id,
                        status="pending",
                        created_at=now,
                        updated_at=now,
                    )
                )
            session.flush()
            return self._market_engine_recovery_receipt(session, batch)

    def pending_market_engine_recovery_batches(
        self,
        strategy_group_id: int,
        engine_generation: str | None,
    ) -> tuple[MarketEngineRecoveryBatchReceipt, ...]:
        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        if engine_generation is not None and (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
        ):
            raise RepositoryValidationError(
                "market engine generation is invalid"
            )
        with self._transaction(immediate=False) as session:
            query = select(MarketEngineRecoveryBatch).where(
                MarketEngineRecoveryBatch.strategy_group_id
                == strategy_group_id,
                MarketEngineRecoveryBatch.status == "pending",
            )
            if engine_generation is not None:
                query = query.where(
                    MarketEngineRecoveryBatch.engine_generation
                    == engine_generation
                )
            batches = tuple(
                session.scalars(query.order_by(MarketEngineRecoveryBatch.id))
            )
            return tuple(
                self._market_engine_recovery_receipt(session, batch)
                for batch in batches
            )

    def mark_market_engine_recovery_absorbed(
        self,
        recovery_batch_id: int,
        *,
        engine_generation: str,
        snapshot_engine_generation: str | None = None,
        snapshot_config_version: int,
        snapshot_state_version: int,
        snapshot_position_versions: tuple[tuple[int, int], ...],
    ) -> MarketEngineRecoveryBatchReceipt:
        recovery_batch_id = _positive_int(
            "recovery_batch_id", recovery_batch_id
        )
        if snapshot_engine_generation is None:
            snapshot_engine_generation = engine_generation
        if (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
            or not isinstance(snapshot_engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(snapshot_engine_generation)
            is None
            or type(snapshot_config_version) is not int
            or snapshot_config_version < 1
            or type(snapshot_state_version) is not int
            or snapshot_state_version < 1
            or not isinstance(snapshot_position_versions, tuple)
            or any(
                not isinstance(item, tuple)
                or len(item) != 2
                or type(item[0]) is not int
                or item[0] < 1
                or type(item[1]) is not int
                or item[1] < 1
                for item in snapshot_position_versions
            )
            or snapshot_position_versions
            != tuple(sorted(set(snapshot_position_versions)))
        ):
            raise RepositoryValidationError(
                "market engine recovery snapshot is invalid"
            )
        positions = dict(snapshot_position_versions)
        now = self._now()
        with self._transaction() as session:
            batch = session.get(MarketEngineRecoveryBatch, recovery_batch_id)
            if batch is None:
                raise RepositoryNotFound(
                    "market engine recovery batch was not found"
                )
            linked = tuple(
                session.execute(
                    select(
                        MarketEngineRecoveryItem,
                        MarketEngineRecoveryOutcomeRecord,
                    )
                    .join(
                        MarketEngineRecoveryOutcomeRecord,
                        MarketEngineRecoveryOutcomeRecord.id
                        == MarketEngineRecoveryItem.outcome_id,
                    )
                    .where(
                        MarketEngineRecoveryItem.recovery_batch_id == batch.id
                    )
                )
            )
            if (
                batch.engine_generation != engine_generation
                or snapshot_config_version
                < batch.expected_config_version
                or snapshot_state_version < batch.expected_state_version
                or not linked
                or any(
                    snapshot_state_version < outcome.post_state_version
                    or positions.get(outcome.run_id, 0)
                    < outcome.post_position_version
                    for _item, outcome in linked
                )
            ):
                raise StateConflict(
                    "market engine recovery snapshot floor conflicts"
                )
            if batch.status == "absorbed":
                if (
                    batch.snapshot_engine_generation
                    != snapshot_engine_generation
                    or batch.snapshot_config_version != snapshot_config_version
                    or batch.snapshot_state_version != snapshot_state_version
                ):
                    raise StateConflict(
                        "market engine recovery absorption replay conflicts"
                    )
                return self._market_engine_recovery_receipt(session, batch)
            if batch.status != "pending" or any(
                item.status != "pending"
                or outcome.status != "batch_claimed"
                for item, outcome in linked
            ):
                raise StateConflict(
                    "market engine recovery item status conflicts"
                )
            batch.snapshot_engine_generation = snapshot_engine_generation
            batch.snapshot_config_version = snapshot_config_version
            batch.snapshot_state_version = snapshot_state_version
            batch.status = "absorbed"
            batch.version += 1
            batch.updated_at = now
            for item, outcome in linked:
                item.status = "absorbed"
                item.updated_at = now
                outcome.status = "snapshot_absorbed"
                outcome.version += 1
                outcome.updated_at = now
            session.flush()
            return self._market_engine_recovery_receipt(session, batch)

    def committed_market_engine_no_fills(
        self,
        strategy_group_id: int,
        engine_generation: str,
        run_id: int,
    ) -> tuple[dict[str, object], ...]:
        """Claim each exact canceled-zero Rust order once before recovery control."""

        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        run_id = _positive_int("run_id", run_id)
        if (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
        ):
            raise RepositoryValidationError(
                "market engine generation is invalid"
            )
        now = self._now()
        claimed = []
        with self._transaction() as session:
            group = session.get(StrategyGroup, strategy_group_id)
            run = session.get(StrategyRun, run_id)
            if group is None or run is None:
                raise StateConflict(
                    "market engine no-fill runtime ownership conflicts"
                )
            intents = session.scalars(
                select(ExecutionIntent).where(
                    ExecutionIntent.run_id == run.id,
                    ExecutionIntent.kind == "create_ordinary",
                    ExecutionIntent.managed_order_id.is_not(None),
                    ExecutionIntent.status == "confirmed",
                )
            )
            for intent in intents:
                try:
                    material = json.loads(intent.payload_json)
                    binding = _market_engine_binding(
                        material.get("market_engine_binding")
                    )
                except (
                    AttributeError,
                    RepositoryValidationError,
                    TypeError,
                    ValueError,
                ):
                    continue
                if (
                    binding["engine_generation"] != engine_generation
                    or binding["strategy_group_id"] != group.id
                ):
                    continue
                order = session.get(ManagedOrder, intent.managed_order_id)
                if (
                    order is None
                    or order.run_id != run.id
                    or order.status != "canceled"
                    or order.filled_quantity != ZERO
                    or order.terminal_fill_quantity != ZERO
                ):
                    continue
                handoff_key = f"repo-market-engine-no-fill:{intent.id}"
                if session.scalar(
                    select(ExecutionIntent.id).where(
                        ExecutionIntent.idempotency_key == handoff_key
                    )
                ) is not None:
                    continue
                plan = binding["aggregate_plan"]
                payload = {
                    "candidate_id": binding["candidate_id"],
                    "intent_id": f"intent:{intent.id}",
                    "aggregate_kind": (
                        None if plan is None else plan["kind"]
                    ),
                    "aggregate_group_id": (
                        None if plan is None else plan["aggregate_group_id"]
                    ),
                }
                session.add(
                    ExecutionIntent(
                        run_id=run.id,
                        side=order.side,
                        kind="market_engine_no_fill_handoff",
                        idempotency_key=handoff_key,
                        payload_json=_canonical_json_object(
                            "market engine no-fill handoff", payload
                        ),
                        status="confirmed",
                        created_at=now,
                        updated_at=now,
                    )
                )
                claimed.append(payload)
        return tuple(claimed)

    def committed_market_engine_fills(
        self,
        strategy_group_id: int,
        engine_generation: str,
        run_id: int,
        *,
        aggregate_receipts: tuple[tuple[int, object], ...] = (),
    ) -> tuple[dict[str, object], ...]:
        """Finalize direct Rust fills once and capture their exact committed slice."""

        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        run_id = _positive_int("run_id", run_id)
        if (
            not isinstance(engine_generation, str)
            or _MARKET_ENGINE_ID_RE.fullmatch(engine_generation) is None
        ):
            raise RepositoryValidationError("market engine generation is invalid")
        now = self._now()
        payloads: list[dict[str, object]] = []
        receipt_by_intent = {intent_id: receipt for intent_id, receipt in aggregate_receipts}
        if len(receipt_by_intent) != len(aggregate_receipts):
            raise RepositoryValidationError("market engine aggregate receipt is duplicated")
        if len(aggregate_receipts) > 1:
            raise StateConflict(
                "multiple market engine aggregate fills require a full resnapshot"
            )
        with self._transaction() as session:
            group = session.get(StrategyGroup, strategy_group_id)
            run = session.get(StrategyRun, run_id)
            symbol = session.scalar(
                select(StrategyGroupSymbol).where(
                    StrategyGroupSymbol.group_id == strategy_group_id,
                    StrategyGroupSymbol.strategy_id == (
                        -1 if run is None else run.strategy_id
                    ),
                    StrategyGroupSymbol.contract == (
                        "" if run is None else run.contract
                    ),
                )
            )
            if group is None or run is None or symbol is None:
                raise StateConflict("market engine fill runtime ownership conflicts")
            intents = list(
                session.scalars(
                    select(ExecutionIntent)
                    .where(
                        ExecutionIntent.run_id == run.id,
                        ExecutionIntent.kind == "create_ordinary",
                        ExecutionIntent.managed_order_id.is_not(None),
                    )
                    .order_by(ExecutionIntent.id)
                )
            )

            def ledger_receipt_kind(order: ManagedOrder) -> str | None:
                return {
                    "initial": "apply_entry_completion",
                    "replenishment": "apply_entry_completion",
                    "base_refill": "apply_base_refill",
                    "take_profit": "allocate_executable_batch_exit",
                    "cross_take_profit": "apply_cross_aggregate_fill",
                    "emergency_close": "allocate_emergency_close",
                }.get(order.purpose)

            def positive_terminal_fill(order: ManagedOrder) -> bool:
                return (
                    order.terminal_fill_quantity == order.filled_quantity
                    and order.filled_quantity > ZERO
                    and (
                        (
                            order.status == "filled"
                            and order.filled_quantity
                            == order.requested_quantity
                        )
                        or (
                            order.status == "canceled"
                            and order.filled_quantity
                            < order.requested_quantity
                        )
                    )
                )

            def has_direct_ledger_receipt(order: ManagedOrder, kind: str) -> bool:
                receipts = session.scalars(
                    select(ExecutionIntent).where(
                        ExecutionIntent.run_id == run.id,
                        ExecutionIntent.kind == kind,
                        ExecutionIntent.status == "confirmed",
                    )
                )
                for ledger_receipt in receipts:
                    try:
                        material = json.loads(ledger_receipt.payload_json)
                    except (TypeError, ValueError):
                        continue
                    if material.get(
                        "managed_order_id", material.get("order_id")
                    ) == order.id:
                        return True
                return False

            unhandoff_committed = 0
            for candidate_intent in intents:
                try:
                    candidate_payload = json.loads(candidate_intent.payload_json)
                    candidate_binding = _market_engine_binding(
                        candidate_payload.get("market_engine_binding")
                    )
                except (
                    AttributeError,
                    RepositoryValidationError,
                    TypeError,
                    ValueError,
                ):
                    continue
                if (
                    candidate_binding["engine_generation"] != engine_generation
                    or candidate_binding["strategy_group_id"] != group.id
                ):
                    continue
                candidate_order = session.get(
                    ManagedOrder, candidate_intent.managed_order_id
                )
                durable_outcome = session.scalar(
                    select(MarketEngineRecoveryOutcomeRecord.id).where(
                        MarketEngineRecoveryOutcomeRecord.candidate_intent_id
                        == candidate_intent.id
                    )
                )
                if (
                    candidate_order is None
                    or candidate_order.run_id != run.id
                    or durable_outcome is not None
                    or not positive_terminal_fill(candidate_order)
                    or candidate_intent.status != "confirmed"
                    or session.scalar(
                        select(ExecutionIntent.id).where(
                            ExecutionIntent.idempotency_key
                            == f"repo-market-engine-fill:{candidate_intent.id}"
                        )
                    )
                    is not None
                ):
                    continue
                candidate_plan = candidate_binding["aggregate_plan"]
                if candidate_plan is not None:
                    committed = candidate_intent.id in receipt_by_intent
                else:
                    candidate_kind = ledger_receipt_kind(candidate_order)
                    committed = candidate_kind is not None and has_direct_ledger_receipt(
                        candidate_order, candidate_kind
                    )
                if committed:
                    unhandoff_committed += 1
            if unhandoff_committed > 1:
                raise StateConflict(
                    "multiple market engine fills require a full resnapshot"
                )

            for intent in intents:
                try:
                    intent_payload = json.loads(intent.payload_json)
                    raw_binding = intent_payload.get("market_engine_binding")
                except (AttributeError, TypeError, ValueError):
                    continue
                if raw_binding is None:
                    continue
                binding = _market_engine_binding(raw_binding)
                if (
                    binding["engine_generation"] != engine_generation
                    or binding["strategy_group_id"] != group.id
                ):
                    continue
                plan = binding["aggregate_plan"]
                order = session.get(ManagedOrder, intent.managed_order_id)
                durable_outcome = session.scalar(
                    select(MarketEngineRecoveryOutcomeRecord.id).where(
                        MarketEngineRecoveryOutcomeRecord.candidate_intent_id
                        == intent.id
                    )
                )
                if (
                    order is None
                    or order.run_id != run.id
                    or durable_outcome is not None
                    or not positive_terminal_fill(order)
                    or intent.status != "confirmed"
                ):
                    continue
                if plan is not None:
                    if plan.get("kind") not in {"same_symbol", "cross_symbol"}:
                        continue
                    receipt = receipt_by_intent.get(intent.id)
                    if receipt is None:
                        continue
                    from app.services.group_aggregation_repository import (
                        CommittedCrossSymbolLegFill,
                    )

                    expected_receipt_type = (
                        CommittedSameSymbolFill
                        if plan.get("kind") == "same_symbol"
                        else CommittedCrossSymbolLegFill
                    )
                    if (
                        not isinstance(receipt, expected_receipt_type)
                        or receipt.aggregate_group_id
                        != plan.get("aggregate_group_id")
                        or receipt.role != plan.get("role")
                        or receipt.cycle_id != plan.get("cycle_id")
                        or receipt.frozen_group_version
                        != binding["aggregate_group_version"]
                        or receipt.group_version_before
                        < receipt.frozen_group_version
                        or (
                            plan.get("kind") == "cross_symbol"
                            and receipt.leg_id != plan.get("leg_id")
                        )
                    ):
                        raise StateConflict(
                            "market engine aggregate fill receipt conflicts"
                        )
                handoff_key = f"repo-market-engine-fill:{intent.id}"
                existing = session.scalar(
                    select(ExecutionIntent).where(
                        ExecutionIntent.idempotency_key == handoff_key
                    )
                )
                if existing is not None:
                    if (
                        existing.run_id != run.id
                        or existing.side != order.side
                        or existing.kind != "market_engine_fill_handoff"
                        or existing.status != "confirmed"
                    ):
                        raise StateConflict("market engine fill handoff conflicts")
                    continue
                receipt_kind = ledger_receipt_kind(order)
                if receipt_kind is None:
                    raise StateConflict("market engine fill purpose conflicts")
                if plan is None:
                    if not has_direct_ledger_receipt(order, receipt_kind):
                        continue
                if run.version != binding["position_version"]:
                    raise StateConflict("market engine fill position version conflicts")
                run.version += 1
                run.updated_at = now
                group.version += 1
                group.updated_at = now
                receipt_payload = _canonical_json_object(
                    "market engine fill handoff",
                    {
                        "candidate_id": binding["candidate_id"],
                        "intent_id": f"intent:{intent.id}",
                        "managed_order_id": order.id,
                        "position_version": run.version,
                        "state_version": group.version,
                    },
                )
                session.add(
                    ExecutionIntent(
                        run_id=run.id,
                        side=order.side,
                        kind="market_engine_fill_handoff",
                        idempotency_key=handoff_key,
                        payload_json=receipt_payload,
                        status="confirmed",
                        created_at=now,
                        updated_at=now,
                    )
                )
                session.flush()
                from app.services.market_engine_snapshot import (
                    MarketEngineSnapshotBuilder,
                )

                snapshot = MarketEngineSnapshotBuilder(
                    self._database
                )._build_in_transaction(session, group.id, engine_generation)
                position = next(
                    (item for item in snapshot.positions if item.id == run.id),
                    None,
                )
                cycles = tuple(
                    item for item in snapshot.cycles if item.run_id == run.id
                )
                cycle_ids = {item.id for item in cycles}
                if position is None or position.position_version != run.version:
                    raise StateConflict("market engine fill position snapshot conflicts")
                aggregate_transition = None
                same_groups: list[dict[str, object]] = []
                same_allocations: list[dict[str, object]] = []
                cross_groups: list[dict[str, object]] = []
                cross_legs: list[dict[str, object]] = []
                cross_allocations: list[dict[str, object]] = []
                quantity_locks: list[dict[str, object]] = []
                dependencies: list[dict[str, object]] = []
                if plan is not None:
                    from app.services.market_engine_protocol import (
                        AggregateAllocationFillProof,
                        AggregateBatchActivePostProof,
                        AggregateBatchConsumedPostProof,
                        AggregateBatchFillProof,
                        AggregateFillTransitionProof,
                        AggregateLegFillProof,
                        AggregateQuantityLockFillProof,
                        canonical_decimal_text,
                        validate_aggregate_fill_transition_proof,
                    )

                    post_batch_ids = {item.id for item in snapshot.virtual_batches}
                    batch_fill_proofs = []
                    for item in receipt.batch_fills:
                        if item.batch_id in post_batch_ids:
                            after = AggregateBatchActivePostProof(
                                outcome="active",
                                average_price_after=canonical_decimal_text(
                                    item.average_price
                                ),
                            )
                        elif receipt.terminal and item.remaining_quantity_after == ZERO:
                            after = AggregateBatchConsumedPostProof(
                                outcome="consumed", average_price_after=None
                            )
                        else:
                            raise StateConflict(
                                "market engine aggregate batch post-state conflicts"
                            )
                        batch_fill_proofs.append(
                            AggregateBatchFillProof(
                                batch_id=item.batch_id,
                                cycle_id=item.cycle_id,
                                sequence_no=item.sequence_no,
                                remaining_quantity_before=canonical_decimal_text(
                                    item.remaining_quantity_before
                                ),
                                remaining_quantity_after=canonical_decimal_text(
                                    item.remaining_quantity_after
                                ),
                                average_price_before=canonical_decimal_text(
                                    item.average_price
                                ),
                                after=after,
                            )
                        )
                    if plan["kind"] == "same_symbol":
                        actual_fill_quantity = sum(
                            (
                                item.applied_quantity_after
                                - item.applied_quantity_before
                                for item in receipt.allocation_fills
                            ),
                            ZERO,
                        )
                        leg_fill = None
                        quantity_lock_fill = None
                        allocation_leg_id = None
                    else:
                        actual_fill_quantity = (
                            receipt.filled_quantity_after
                            - receipt.filled_quantity_before
                        )
                        leg_fill = AggregateLegFillProof(
                            leg_id=receipt.leg_id,
                            version_before=receipt.leg_version_before,
                            version_after=receipt.leg_version_after,
                            planned_quantity=canonical_decimal_text(
                                receipt.planned_quantity
                            ),
                            filled_quantity_before=canonical_decimal_text(
                                receipt.filled_quantity_before
                            ),
                            filled_quantity_after=canonical_decimal_text(
                                receipt.filled_quantity_after
                            ),
                        )
                        quantity_lock_fill = AggregateQuantityLockFillProof(
                            lock_id=receipt.lock_id,
                            version_before=receipt.lock_version_before,
                            version_after=receipt.lock_version_after,
                            quantity=canonical_decimal_text(receipt.lock_quantity),
                            consumed_quantity_before=canonical_decimal_text(
                                receipt.consumed_quantity_before
                            ),
                            consumed_quantity_after=canonical_decimal_text(
                                receipt.consumed_quantity_after
                            ),
                        )
                        allocation_leg_id = receipt.leg_id
                    snapshot_size = Decimal(
                        getattr(position, f"local_{plan['side']}_size")
                    )
                    snapshot_average_text = getattr(
                        position, f"local_{plan['side']}_average_price"
                    )
                    snapshot_average = (
                        None
                        if snapshot_average_text is None
                        else Decimal(snapshot_average_text)
                    )
                    snapshot_cycle = next(
                        (item for item in cycles if item.id == receipt.cycle_id),
                        None,
                    )
                    if (
                        actual_fill_quantity <= ZERO
                        or snapshot_size != receipt.position_size_after
                        or snapshot_average != receipt.position_average_price_after
                        or snapshot_cycle is None
                        or snapshot_cycle.version != receipt.cycle_version_after
                    ):
                        raise StateConflict(
                            "market engine aggregate fill snapshot conflicts"
                        )
                    aggregate_transition = AggregateFillTransitionProof(
                        kind=plan["kind"],
                        aggregate_group_id=receipt.aggregate_group_id,
                        expected_root_version=receipt.group_version_before,
                        outcome="terminal" if receipt.terminal else "active",
                        leg=receipt.role,
                        cycle_id=receipt.cycle_id,
                        cycle_version_before=receipt.cycle_version_before,
                        cycle_version=receipt.cycle_version_after,
                        position_id=run.id,
                        position_version_before=binding["position_version"],
                        position_version=run.version,
                        position_size_before=canonical_decimal_text(
                            receipt.position_size_before
                        ),
                        position_size_after=canonical_decimal_text(
                            receipt.position_size_after
                        ),
                        position_average_price_before=(
                            None
                            if receipt.position_average_price_before is None
                            else canonical_decimal_text(
                                receipt.position_average_price_before
                            )
                        ),
                        position_average_price_after=(
                            None
                            if receipt.position_average_price_after is None
                            else canonical_decimal_text(
                                receipt.position_average_price_after
                            )
                        ),
                        actual_fill_quantity=canonical_decimal_text(
                            actual_fill_quantity
                        ),
                        leg_fill=leg_fill,
                        allocation_fills=tuple(
                            AggregateAllocationFillProof(
                                allocation_id=item.allocation_id,
                                leg_id=allocation_leg_id,
                                batch_id=item.batch_id,
                                applied_quantity_before=canonical_decimal_text(
                                    item.applied_quantity_before
                                ),
                                applied_quantity_after=canonical_decimal_text(
                                    item.applied_quantity_after
                                ),
                            )
                            for item in receipt.allocation_fills
                        ),
                        quantity_lock_fill=quantity_lock_fill,
                        batch_fills=tuple(batch_fill_proofs),
                    )
                    validate_aggregate_fill_transition_proof(aggregate_transition)
                    if not receipt.terminal:
                        aggregate_id = receipt.aggregate_group_id
                        if plan["kind"] == "same_symbol":
                            same_groups = [
                                asdict(item)
                                for item in snapshot.same_symbol_aggregate_groups
                                if item.id == aggregate_id
                            ]
                            same_allocations = [
                                asdict(item)
                                for item in snapshot.same_symbol_allocations
                                if item.aggregate_group_id == aggregate_id
                            ]
                        else:
                            cross_groups = [
                                asdict(item)
                                for item in snapshot.cross_symbol_aggregate_groups
                                if item.id == aggregate_id
                            ]
                            cross_legs = [
                                asdict(item)
                                for item in snapshot.cross_symbol_legs
                                if item.aggregate_group_id == aggregate_id
                            ]
                            cross_allocations = [
                                asdict(item)
                                for item in snapshot.cross_symbol_allocations
                                if item.aggregate_group_id == aggregate_id
                            ]
                            quantity_locks = [
                                asdict(item)
                                for item in snapshot.quantity_locks
                                if item.aggregate_group_id == aggregate_id
                            ]
                        dependencies = [
                            asdict(item)
                            for item in snapshot.aggregate_dependencies
                            if item.kind == plan["kind"] and item.id == aggregate_id
                        ]
                        if (
                            (
                                plan["kind"] == "same_symbol"
                                and len(same_groups) != 1
                            )
                            or (
                                plan["kind"] == "cross_symbol"
                                and (
                                    len(cross_groups) != 1
                                    or len(cross_legs) != 2
                                )
                            )
                            or len(dependencies) != 1
                        ):
                            raise StateConflict(
                                "market engine aggregate post snapshot conflicts"
                            )
                payloads.append(
                    {
                        "candidate_id": binding["candidate_id"],
                        "intent_id": f"intent:{intent.id}",
                        "position_id": run.id,
                        "position_version": run.version,
                        "state_version": group.version,
                        "terminal": True,
                        "position": asdict(position),
                        "cycles": [asdict(item) for item in cycles],
                        "cycle_trackers": [
                            asdict(item)
                            for item in snapshot.cycle_trackers
                            if item.cycle_id in cycle_ids
                        ],
                        "virtual_batches": [
                            asdict(item)
                            for item in snapshot.virtual_batches
                            if item.cycle_id in cycle_ids
                        ],
                        "same_symbol_aggregate_groups": same_groups,
                        "same_symbol_allocations": same_allocations,
                        "cross_symbol_aggregate_groups": cross_groups,
                        "cross_symbol_legs": cross_legs,
                        "cross_symbol_allocations": cross_allocations,
                        "quantity_locks": quantity_locks,
                        "aggregate_dependencies": dependencies,
                        "aggregate_transition": (
                            None
                            if aggregate_transition is None
                            else asdict(aggregate_transition)
                        ),
                    }
                )
        return tuple(payloads)

    def prepare_cross_price_order_pair(
        self,
        preparations: tuple[
            CrossPriceOrderPreparation, CrossPriceOrderPreparation
        ],
    ) -> PreparedCrossPriceOrderPair:
        """Prepare both cross-group price legs and release them atomically."""

        if (
            not isinstance(preparations, tuple)
            or len(preparations) != 2
            or any(
                not isinstance(item, CrossPriceOrderPreparation)
                for item in preparations
            )
        ):
            raise RepositoryValidationError(
                "cross price-order pair must contain exactly two preparations"
            )
        group_ids = {
            item.cross_aggregate_group_id for item in preparations
        }
        group_versions = {
            item.cross_aggregate_group_version for item in preparations
        }
        if (
            len(group_ids) != 1
            or len(group_versions) != 1
            or {item.cross_aggregate_leg for item in preparations}
            != {"initiator", "opposite"}
            or any(item.purpose != "cross_take_profit" for item in preparations)
        ):
            raise RepositoryValidationError(
                "cross price-order pair binding is incomplete"
            )
        group_id = next(iter(group_ids))
        expected_version = next(iter(group_versions))
        now = self._now()
        with self._transaction() as session:
            group = session.get(CrossAggregateGroup, group_id)
            if group is None:
                raise RepositoryNotFound("cross aggregate group was not found")
            if (
                group.version != expected_version
                or group.status not in {"planned", "prepared"}
            ):
                raise StateConflict("cross price-order pair lifecycle conflicts")
            prepared = tuple(
                self.prepare_price_order_create(
                    item.run_id,
                    item.side_cycle_id,
                    expected_run_version=item.expected_run_version,
                    operation=item.operation,
                    purpose=item.purpose,
                    client_tag=item.client_tag,
                    requested_quantity=item.requested_quantity,
                    trigger_price=item.trigger_price,
                    expiration=item.expiration,
                    max_trade_age_seconds=item.max_trade_age_seconds,
                    full_close=item.full_close,
                    idempotency_key=item.idempotency_key,
                    layer_no=item.layer_no,
                    attempt_no=item.attempt_no,
                    cross_aggregate_group_id=(
                        item.cross_aggregate_group_id
                    ),
                    cross_aggregate_leg=item.cross_aggregate_leg,
                    cross_aggregate_group_version=(
                        item.cross_aggregate_group_version
                    ),
                )
                for item in preparations
            )
            durable_rows = list(
                session.execute(
                    select(ManagedOrder, ExecutionIntent)
                    .join(
                        ExecutionIntent,
                        ExecutionIntent.managed_order_id == ManagedOrder.id,
                    )
                    .where(
                        ManagedOrder.cross_aggregate_group_id == group.id,
                        ManagedOrder.purpose == "cross_take_profit",
                        ManagedOrder.kind == "price_triggered",
                        ManagedOrder.status == "prepared",
                        ExecutionIntent.kind == "create_price_triggered",
                        ExecutionIntent.status == "prepared",
                    )
                ).all()
            )
            if (
                len(durable_rows) != 2
                or {order.cross_aggregate_leg for order, _ in durable_rows}
                != {"initiator", "opposite"}
                or len({intent.id for _, intent in durable_rows}) != 2
            ):
                raise StateConflict(
                    "cross price-order pair is not durably complete"
                )
            if group.status == "planned":
                group.status = "prepared"
                group.version += 1
                group.updated_at = now
            session.flush()
            detached_group = self._detach(session, group)
            return PreparedCrossPriceOrderPair(
                orders=(prepared[0], prepared[1]),
                group=detached_group,
            )

    def prepare_price_order_create(
        self,
        run_id: int,
        side_cycle_id: int,
        *,
        expected_run_version: int,
        operation: str,
        purpose: str,
        client_tag: str,
        requested_quantity: Decimal,
        trigger_price: Decimal,
        expiration: int,
        max_trade_age_seconds: int,
        full_close: bool,
        idempotency_key: str,
        layer_no: int | None = None,
        attempt_no: int = 1,
        cross_aggregate_group_id: int | None = None,
        cross_aggregate_leg: str | None = None,
        cross_aggregate_group_version: int | None = None,
        allocation_mode: str | None = None,
        base_allocation_quantity: Decimal | None = None,
        market_engine_binding: object | None = None,
    ) -> PreparedPriceOrder:
        """Atomically prepare one price-triggered order and create intent."""

        run_id = _positive_int("run_id", run_id)
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        expected_run_version = _positive_int(
            "expected_run_version", expected_run_version
        )
        if not isinstance(client_tag, str) or _CLIENT_TAG_RE.fullmatch(client_tag) is None:
            raise RepositoryValidationError("client_tag is invalid")
        quantity = _ordinary_quantity(requested_quantity)
        trigger_price = _canonical_positive_decimal("trigger_price", trigger_price)
        expiration = _price_expiration(expiration)
        max_trade_age_seconds = _max_trade_age(max_trade_age_seconds)
        if type(full_close) is not bool:
            raise RepositoryValidationError("full_close must be a boolean")
        if full_close:
            raise RepositoryValidationError(
                "price-order full close is disabled until whole-side position "
                "authority and same-side growth can be proven atomically"
            )
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        if idempotency_key.startswith(INTERNAL_IDEMPOTENCY_PREFIX):
            raise RepositoryValidationError(
                "idempotency_key uses a reserved internal prefix"
            )
        if layer_no is not None and (
            type(layer_no) is not int or not 0 <= layer_no <= 31
        ):
            raise RepositoryValidationError(
                "layer_no must be null or an integer from 0 to 31"
            )
        attempt_no = _positive_int("attempt_no", attempt_no)
        if market_engine_binding is not None:
            market_engine_binding = _market_engine_binding(
                market_engine_binding
            )
        if allocation_mode is None:
            if base_allocation_quantity is not None:
                raise RepositoryValidationError(
                    "base allocation requires an allocation mode"
                )
        else:
            if purpose != "take_profit" or allocation_mode not in {
                "aggregate", "tail_only"
            }:
                raise RepositoryValidationError(
                    "take-profit allocation mode is invalid"
                )
            base_allocation_quantity = _canonical_nonnegative_decimal(
                "base_allocation_quantity", base_allocation_quantity
            )
            if (
                allocation_mode == "tail_only"
                and base_allocation_quantity != ZERO
            ) or (
                allocation_mode == "aggregate"
                and base_allocation_quantity <= ZERO
            ):
                raise RepositoryValidationError(
                    "take-profit base allocation conflicts with its mode"
                )
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            cycle = session.get(SideCycle, side_cycle_id)
            if run is None or cycle is None:
                raise RepositoryNotFound("strategy run or side cycle was not found")
            if run.version != expected_run_version:
                raise StateConflict("strategy run version conflicts")
            if cycle.run_id != run.id:
                raise StateConflict("side cycle does not belong to the strategy run")
            side = _side(cycle.side)
            reduce_only = purpose in {"take_profit", "cross_take_profit"}
            sign, rule = _price_operation(
                operation,
                side=side,
                purpose=purpose,
                reduce_only=reduce_only,
            )
            if purpose == "cross_take_profit":
                if (
                    cross_aggregate_group_id is None
                    or cross_aggregate_group_version is None
                    or cross_aggregate_leg not in {"initiator", "opposite"}
                ):
                    raise RepositoryValidationError(
                        "cross take-profit binding is incomplete"
                    )
                group = session.get(
                    CrossAggregateGroup,
                    _positive_int(
                        "cross_aggregate_group_id", cross_aggregate_group_id
                    ),
                )
                remaining_authorized = (
                    None
                    if group is None
                    else sum(
                        (
                            item.planned_quantity - item.applied_quantity
                            for item in session.scalars(
                                select(CrossAggregateAllocation).where(
                                    CrossAggregateAllocation.group_id
                                    == group.id,
                                    CrossAggregateAllocation.leg
                                    == cross_aggregate_leg,
                                )
                            )
                        ),
                        ZERO,
                    )
                )
                if (
                    group is None
                    or group.version != _expected_version(
                        cross_aggregate_group_version
                    )
                    or group.status not in {
                        "planned", "prepared", "active", "draining"
                    }
                    or cycle.id
                    != (
                        group.initiator_cycle_id
                        if cross_aggregate_leg == "initiator"
                        else group.opposite_cycle_id
                    )
                    or quantity != remaining_authorized
                    or group.trigger_price != trigger_price
                ):
                    raise StateConflict("cross take-profit binding conflicts")
            elif any(
                item is not None
                for item in (
                    cross_aggregate_group_id,
                    cross_aggregate_leg,
                    cross_aggregate_group_version,
                )
            ):
                raise RepositoryValidationError(
                    "non-cross order cannot carry a cross binding"
                )
            if full_close and not reduce_only:
                raise RepositoryValidationError(
                    "full close conflicts with a replenishment price order"
                )
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = _source_namespace(run.source_namespace)
            signed_size = 0 if full_close else int(quantity) * sign
            auto_size = (
                ("close_long" if side == "long" else "close_short")
                if full_close
                else None
            )
            order_type = None
            if reduce_only:
                order_type = (
                    f"close-{side}-position"
                    if full_close
                    else f"plan-close-{side}-position"
                )
            existing_order = session.scalar(
                select(ManagedOrder).where(ManagedOrder.client_tag == client_tag)
            )
            existing_intent = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            if (existing_order is None) != (existing_intent is None):
                raise IdempotencyConflict(
                    "price order and create intent must already exist together"
                )
            if existing_order is None:
                stream_filter = (
                    ManagedOrder.run_id == run.id,
                    ManagedOrder.side_cycle_id == cycle.id,
                    ManagedOrder.side == side,
                    ManagedOrder.kind == "price_triggered",
                    ManagedOrder.purpose == purpose,
                )
                active = session.scalar(
                    text(
                        "SELECT id FROM managed_orders INDEXED BY "
                        "uq_managed_orders_active_price_stream WHERE "
                        "run_id=:run_id AND side_cycle_id=:cycle_id AND "
                        "side=:side AND purpose=:purpose AND "
                        "kind='price_triggered' AND status IN "
                        "('prepared', 'submitted', 'open', 'partially_filled', "
                        "'cancel_pending', 'failed', 'unknown') LIMIT 1"
                    ),
                    {
                        "run_id": run.id,
                        "cycle_id": cycle.id,
                        "side": side,
                        "purpose": purpose,
                    },
                )
                if active is not None:
                    raise StateConflict(
                        "price-order business slot has an active or unresolved predecessor"
                    )
                latest_stream = session.scalar(
                    select(ManagedOrder)
                    .where(*stream_filter)
                    .order_by(ManagedOrder.id.desc())
                    .limit(1)
                )
                latest_slot = session.scalar(
                    select(ManagedOrder)
                    .where(*stream_filter, ManagedOrder.layer_no == layer_no)
                    .order_by(ManagedOrder.attempt_no.desc(), ManagedOrder.id.desc())
                    .limit(1)
                )
                expected_layer = cycle.next_layer
                if purpose == "take_profit":
                    active_batches = session.scalars(
                        select(VirtualBatch)
                        .where(
                            VirtualBatch.side_cycle_id == cycle.id,
                            VirtualBatch.remaining_quantity > ZERO,
                        )
                        .order_by(VirtualBatch.sequence_no)
                    ).all()
                    if len(active_batches) == 1:
                        expected_layer = 0
                    elif len(active_batches) >= 2:
                        active_views = tuple(
                            VirtualBatchView(
                                id=item.id,
                                sequence_no=item.sequence_no,
                                original_quantity=item.original_quantity,
                                remaining_quantity=item.remaining_quantity,
                                average_price=item.average_price,
                            )
                            for item in active_batches
                        )
                        expected_layer = effective_aggregate_tail_layer(active_views)
                    else:
                        # Compatibility for repository-level preparation tests;
                        # the live engine never emits take profit without a batch.
                        expected_layer = cycle.next_layer - 1
                elif purpose == "base_refill":
                    expected_layer = 0
                elif purpose == "cross_take_profit":
                    expected_layer = 0
                if layer_no is not None and layer_no != expected_layer:
                    raise StateConflict(
                        "price-order layer conflicts with strategy progress"
                    )
                if latest_slot is None:
                    if latest_stream is not None and latest_stream.status != "filled":
                        raise StateConflict(
                            "a canceled price-order layer can only replace the same layer"
                        )
                    if attempt_no != 1:
                        raise StateConflict(
                            "first price-order slot attempt must be one"
                        )
                else:
                    cancel_intents = _price_cancel_intents_for_order(
                        session, latest_slot
                    )
                    create_intent = (
                        _specialized_create_intent_for_order(
                            session,
                            latest_slot,
                            required=True,
                            price_stage="replacement",
                        )
                        if latest_slot.gate_price_order_id is None
                        else None
                    )
                    failed_parent_create_intent = (
                        _specialized_create_intent_for_order(
                            session,
                            latest_slot,
                            required=True,
                            price_stage="replacement",
                        )
                        if (
                            latest_slot.status == "canceled"
                            and latest_slot.gate_price_order_id is not None
                            and latest_slot.gate_order_id is None
                            and not cancel_intents
                        )
                        else None
                    )
                    canceled_predecessor = (
                        latest_slot.status == "canceled"
                        and latest_slot.gate_price_order_id is not None
                        and latest_slot.gate_order_id is None
                        and latest_slot.terminal_fill_quantity == ZERO
                        and latest_slot.filled_quantity == ZERO
                        and len(cancel_intents) == 1
                        and cancel_intents[0].status == "confirmed"
                    )
                    crossed_predecessor = (
                        latest_slot.status == "canceled"
                        and latest_slot.gate_price_order_id is None
                        and latest_slot.gate_order_id is None
                        and latest_slot.terminal_fill_quantity == ZERO
                        and latest_slot.filled_quantity == ZERO
                        and not cancel_intents
                        and create_intent is not None
                        and create_intent.status == "failed"
                        and create_intent.error_code
                        == PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
                    )
                    rejected_predecessor = (
                        latest_slot.status == "canceled"
                        and latest_slot.gate_price_order_id is None
                        and latest_slot.gate_order_id is None
                        and latest_slot.filled_quantity == ZERO
                        and latest_slot.terminal_fill_quantity == ZERO
                        and not cancel_intents
                        and create_intent is not None
                        and create_intent.status == "failed"
                        and create_intent.error_code
                        == "gate_price_create_rejected"
                    )
                    failed_parent_predecessor = (
                        purpose == "base_refill"
                        and latest_slot.status == "canceled"
                        and latest_slot.gate_price_order_id is not None
                        and latest_slot.gate_order_id is None
                        and latest_slot.filled_quantity == ZERO
                        and latest_slot.terminal_fill_quantity == ZERO
                        and not cancel_intents
                        and failed_parent_create_intent is not None
                        and failed_parent_create_intent.status == "failed"
                        and failed_parent_create_intent.error_code
                        == PRICE_PARENT_FAILED_UNTRIGGERED_ERROR
                    )
                    filled_take_profit_predecessor = (
                        purpose == "take_profit"
                        and latest_slot.status == "filled"
                        and latest_slot.gate_price_order_id is not None
                        and latest_slot.gate_order_id is not None
                        and latest_slot.terminal_fill_quantity
                        == latest_slot.requested_quantity
                        and latest_slot.filled_quantity
                        == latest_slot.requested_quantity
                        and not cancel_intents
                    )
                    depleted_batch = (
                        session.scalar(
                            select(VirtualBatch).where(
                                VirtualBatch.source_order_id == latest_slot.id
                            )
                        )
                        if purpose == "replenishment"
                        and latest_slot.status == "filled"
                        else None
                    )
                    depleted_replenishment_predecessor = (
                        purpose == "replenishment"
                        and latest_slot.status == "filled"
                        and latest_slot.gate_price_order_id is not None
                        and latest_slot.gate_order_id is not None
                        and latest_slot.terminal_fill_quantity
                        == latest_slot.requested_quantity
                        and latest_slot.filled_quantity
                        == latest_slot.requested_quantity
                        and not cancel_intents
                        and depleted_batch is not None
                        and depleted_batch.side_cycle_id == cycle.id
                        and depleted_batch.layer_no == latest_slot.layer_no
                        and depleted_batch.original_quantity
                        == latest_slot.requested_quantity
                        and depleted_batch.remaining_quantity == ZERO
                        and cycle.next_layer == layer_no
                    )
                    filled_base_refill_predecessor = (
                        purpose == "base_refill"
                        and latest_slot.status == "filled"
                        and latest_slot.terminal_fill_quantity
                        == latest_slot.requested_quantity
                        and latest_slot.filled_quantity
                        == latest_slot.requested_quantity
                        and not cancel_intents
                    )
                    filled_cross_predecessor = (
                        purpose == "cross_take_profit"
                        and latest_slot.status == "filled"
                        and latest_slot.terminal_fill_quantity
                        == latest_slot.requested_quantity
                        and latest_slot.filled_quantity
                        == latest_slot.requested_quantity
                        and not cancel_intents
                    )
                    terminal_partial_predecessor = (
                        purpose in {"base_refill", "cross_take_profit"}
                        and latest_slot.status == "canceled"
                        and latest_slot.gate_price_order_id is not None
                        and latest_slot.gate_order_id is not None
                        and latest_slot.terminal_fill_quantity is not None
                        and ZERO < latest_slot.terminal_fill_quantity
                        < latest_slot.requested_quantity
                        and latest_slot.filled_quantity
                        == latest_slot.terminal_fill_quantity
                        and not cancel_intents
                        and _confirmed_special_fill_quantity(
                            session,
                            latest_slot,
                            intent_kind=(
                                "apply_base_refill"
                                if purpose == "base_refill"
                                else "apply_cross_aggregate_fill"
                            ),
                        )
                        == latest_slot.terminal_fill_quantity
                    )
                    if not (
                        canceled_predecessor
                        or crossed_predecessor
                        or rejected_predecessor
                        or failed_parent_predecessor
                        or filled_take_profit_predecessor
                        or depleted_replenishment_predecessor
                        or filled_base_refill_predecessor
                        or filled_cross_predecessor
                        or terminal_partial_predecessor
                    ):
                        raise StateConflict(
                            "price-order slot predecessor is not safely terminal"
                        )
                    expected_attempt = latest_slot.attempt_no + 1
                    if attempt_no != expected_attempt:
                        raise StateConflict(
                            "price-order replacement attempt is not the exact next attempt"
                        )
                if purpose == "take_profit":
                    _validate_target_take_profit_cross_capacity(
                        session,
                        cycle=cycle,
                        allocation_mode=allocation_mode,
                        base_allocation_quantity=base_allocation_quantity,
                    )
                order = ManagedOrder(
                    run_id=run.id,
                    side_cycle_id=cycle.id,
                    side=side,
                    source_namespace=namespace,
                    purpose=purpose,
                    kind="price_triggered",
                    client_tag=client_tag,
                    requested_quantity=quantity,
                    trigger_price=trigger_price,
                    reduce_only=reduce_only,
                    dynamic_full_close=full_close,
                    authorized_max_quantity=quantity if full_close else None,
                    layer_no=layer_no,
                    attempt_no=attempt_no,
                    cross_aggregate_group_id=cross_aggregate_group_id,
                    cross_aggregate_leg=cross_aggregate_leg,
                    created_at=now,
                    updated_at=now,
                )
                session.add(order)
                session.flush()
            else:
                order = existing_order
            payload = {
                "auto_size": auto_size,
                "client_tag": client_tag,
                "contract": contract,
                "expiration": expiration,
                "full_close": full_close,
                "initial_price": "0",
                "managed_order_id": order.id,
                "max_trade_age_seconds": max_trade_age_seconds,
                "operation": operation,
                "order_kind": "price_triggered",
                "order_type": order_type,
                "price_type": 0,
                "purpose": purpose,
                "quantity": str(quantity),
                "reduce_only": reduce_only,
                "rule": rule,
                "settle": settle,
                "side": side,
                "signed_size": str(signed_size),
                "source_namespace": namespace,
                "strategy_type": 0,
                "tif": "ioc",
                "trigger_price": _plain_positive_decimal_text(
                    "trigger_price", trigger_price
                ),
            }
            if allocation_mode is not None:
                payload["allocation_mode"] = allocation_mode
                payload["base_allocation_quantity"] = str(
                    base_allocation_quantity
                )
            if market_engine_binding is not None:
                payload["market_engine_binding"] = market_engine_binding
            payload_json = _canonical_json_object("intent payload", payload)
            if existing_intent is None:
                intent = ExecutionIntent(
                    run_id=run.id,
                    managed_order_id=order.id,
                    side=side,
                    kind="create_price_triggered",
                    idempotency_key=idempotency_key,
                    payload_json=payload_json,
                    created_at=now,
                    updated_at=now,
                )
                session.add(intent)
            else:
                intent = existing_intent
                persisted_order = (
                    order.run_id,
                    order.side_cycle_id,
                    order.side,
                    order.source_namespace,
                    order.purpose,
                    order.kind,
                    order.client_tag,
                    (
                        order.authorized_max_quantity
                        if order.dynamic_full_close
                        else order.requested_quantity
                    ),
                    order.trigger_price,
                    order.reduce_only,
                    order.dynamic_full_close,
                    order.authorized_max_quantity,
                    order.layer_no,
                    order.attempt_no,
                    order.cross_aggregate_group_id,
                    order.cross_aggregate_leg,
                )
                supplied_order = (
                    run.id,
                    cycle.id,
                    side,
                    namespace,
                    purpose,
                    "price_triggered",
                    client_tag,
                    quantity,
                    trigger_price,
                    reduce_only,
                    full_close,
                    quantity if full_close else None,
                    layer_no,
                    attempt_no,
                    cross_aggregate_group_id,
                    cross_aggregate_leg,
                )
                if persisted_order != supplied_order or (
                    intent.managed_order_id,
                    intent.run_id,
                    intent.side,
                    intent.kind,
                    intent.payload_json,
                ) != (
                    order.id,
                    run.id,
                    side,
                    "create_price_triggered",
                    payload_json,
                ):
                    raise IdempotencyConflict(
                        "price order create content conflicts"
                    )
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def complete_price_create_dispatch(
        self,
        binding: IntentDispatchBinding,
        *,
        gate_price_order_id: str,
    ) -> PreparedPriceOrder:
        gate_price_order_id = _gate_order_id(
            "gate_price_order_id", gate_price_order_id
        )
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("execution intent or managed order was not found")
            _require_intent_order_link(intent, order)
            if (
                intent.version != binding.intent_version
                or intent.status != "dispatching"
                or intent.kind != "create_price_triggered"
                or order.version != binding.managed_order_version
                or order.status != "prepared"
                or order.kind != "price_triggered"
                or order.run_id != binding.run_id
                or order.side != binding.side
            ):
                raise StateConflict("price create result binding conflicts")
            if order.gate_price_order_id not in {None, gate_price_order_id}:
                raise IdempotencyConflict("price-order parent ID conflicts")
            order.gate_price_order_id = gate_price_order_id
            order.status = "submitted"
            order.version += 1
            order.updated_at = now
            intent.gate_order_id = gate_price_order_id
            intent.gate_order_id_format_version = 1
            intent.status = "submitted"
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def prepare_price_order_cancel(
        self,
        run_id: int,
        managed_order_id: int,
        *,
        idempotency_key: str,
    ) -> ExecutionIntent:
        run_id = _positive_int("run_id", run_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        if idempotency_key.startswith(INTERNAL_IDEMPOTENCY_PREFIX):
            raise RepositoryValidationError(
                "idempotency_key uses a reserved internal prefix"
            )
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            order = session.get(ManagedOrder, managed_order_id)
            if run is None or order is None:
                raise RepositoryNotFound("strategy run or managed order was not found")
            existing_by_key = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            if existing_by_key is not None:
                create_intent = _specialized_create_intent_for_order(
                    session, order, required=True
                )
                if (
                    existing_by_key.managed_order_id != order.id
                    or existing_by_key.run_id != run.id
                    or existing_by_key.side != order.side
                    or existing_by_key.kind != "cancel_price_triggered"
                    or existing_by_key.payload_json
                    != _expected_specialized_intent_payload(
                        run, order, existing_by_key
                    )
                ):
                    raise IdempotencyConflict("price cancel content conflicts")
                if create_intent is None:
                    raise StateConflict("price cancel create provenance is missing")
                _validate_price_cancel_against_create(
                    run, order, existing_by_key, create_intent
                )
                return self._detach(session, existing_by_key)
            if (
                order.run_id != run.id
                or order.kind != "price_triggered"
                or order.status not in {"submitted", "open"}
                or order.gate_price_order_id is None
                or order.gate_order_id is not None
            ):
                raise StateConflict(
                    "only an untriggered unfinished price order can be canceled"
                )
            create_intents = list(
                session.scalars(
                    select(ExecutionIntent)
                    .where(
                        ExecutionIntent.managed_order_id == order.id,
                        ExecutionIntent.kind == "create_price_triggered",
                    )
                    .order_by(ExecutionIntent.id)
                    .limit(2)
                ).all()
            )
            if len(create_intents) != 1:
                raise StateConflict("price create intent identity is ambiguous")
            try:
                create_payload = json.loads(create_intents[0].payload_json)
            except (TypeError, ValueError):
                raise StateConflict("price create intent identity is invalid") from None
            if (
                create_payload.get("client_tag") != order.client_tag
                or create_payload.get("contract") != run.contract
                or create_payload.get("settle") != run.settle
                or create_payload.get("side") != order.side
                or create_payload.get("purpose") != order.purpose
                or _canonical_positive_decimal(
                    "trigger_price", Decimal(str(create_payload.get("trigger_price")))
                )
                != _canonical_positive_decimal("trigger_price", order.trigger_price)
                or create_payload.get("reduce_only") is not order.reduce_only
            ):
                raise StateConflict("price create intent identity conflicts")
            payload_json = _canonical_json_object(
                "intent payload",
                {
                    "client_tag": order.client_tag,
                    "contract": _contract(run.contract),
                    "auto_size": create_payload.get("auto_size"),
                    "expiration": create_payload.get("expiration"),
                    "full_close": create_payload.get("full_close"),
                    "gate_price_order_id": _gate_order_id(
                        "gate_price_order_id", order.gate_price_order_id
                    ),
                    "managed_order_id": order.id,
                    "operation": "cancel",
                    "order_kind": "price_triggered",
                    "order_type": create_payload.get("order_type"),
                    "price_type": 0,
                    "purpose": order.purpose,
                    "reduce_only": order.reduce_only,
                    "rule": create_payload.get("rule"),
                    "settle": _settle(run.settle),
                    "side": order.side,
                    "signed_size": create_payload.get("signed_size"),
                    "source_namespace": _source_namespace(run.source_namespace),
                    "strategy_type": 0,
                    "tif": "ioc",
                    "trigger_price": create_payload.get("trigger_price"),
                },
            )
            existing = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            existing_for_order = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.managed_order_id == order.id,
                    ExecutionIntent.kind == "cancel_price_triggered",
                )
            )
            if existing_for_order is not None and existing_for_order is not existing:
                raise StateConflict("price order already has a durable cancel intent")
            if existing is not None:
                if (
                    existing.managed_order_id,
                    existing.run_id,
                    existing.side,
                    existing.kind,
                    existing.payload_json,
                ) != (
                    order.id,
                    run.id,
                    order.side,
                    "cancel_price_triggered",
                    payload_json,
                ):
                    raise IdempotencyConflict("price cancel content conflicts")
                return self._detach(session, existing)
            intent = ExecutionIntent(
                run_id=run.id,
                managed_order_id=order.id,
                side=order.side,
                kind="cancel_price_triggered",
                idempotency_key=idempotency_key,
                payload_json=payload_json,
                created_at=now,
                updated_at=now,
            )
            session.add(intent)
            return self._detach(session, intent)

    def apply_price_order_snapshot(
        self,
        intent_id: int,
        managed_order_id: int,
        *,
        expected_intent_version: int,
        expected_order_version: int,
        gate_price_order_id: str,
        lifecycle_state: str,
        gate_order_id: str | None,
    ) -> PreparedPriceOrder:
        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_intent_version = _expected_version(expected_intent_version)
        expected_order_version = _expected_version(expected_order_version)
        parent_id = _gate_order_id("gate_price_order_id", gate_price_order_id)
        if gate_order_id is not None:
            gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if lifecycle_state not in {"open", "triggered", "canceled", "failed", "unknown"}:
            raise RepositoryValidationError("price order lifecycle is unsupported")
        if (lifecycle_state == "triggered") != (gate_order_id is not None):
            raise StateConflict("triggered price order requires exactly one child ID")
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("price order records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.kind != "create_price_triggered"
                or order.kind != "price_triggered"
                or intent.run_id != order.run_id
                or intent.side != order.side
                or order.gate_price_order_id != parent_id
                or intent.gate_order_id != parent_id
            ):
                raise StateConflict("price order snapshot binding conflicts")
            target_order_status = {
                "open": "open",
                "triggered": "submitted",
                "canceled": "canceled",
                "failed": "failed",
                "unknown": "unknown",
            }[lifecycle_state]
            if lifecycle_state == "triggered" and order.gate_order_id is not None:
                target_order_status = order.status
            target_intent_status = {
                "open": "submitted",
                "triggered": "confirmed",
                "canceled": "confirmed",
                "failed": "failed",
                "unknown": "unknown",
            }[lifecycle_state]
            fresh_binding = (
                intent.version == expected_intent_version
                and order.version == expected_order_version
            )
            if not fresh_binding:
                current_lifecycle = None
                if order.gate_order_id is not None and intent.status == "confirmed":
                    current_lifecycle = "triggered"
                elif (
                    order.gate_order_id is None
                    and order.status == "canceled"
                    and intent.status == "confirmed"
                ):
                    current_lifecycle = "canceled"
                elif order.status == "failed" and intent.status == "failed":
                    current_lifecycle = "failed"
                elif order.status == "open" and intent.status == "submitted":
                    current_lifecycle = "open"
                elif order.status == "unknown" and intent.status == "unknown":
                    current_lifecycle = "unknown"
                if current_lifecycle is None:
                    raise StateConflict("price order snapshot binding conflicts")

                terminal_lifecycles = {"triggered", "canceled", "failed"}
                if (
                    current_lifecycle == "triggered"
                    and lifecycle_state == "triggered"
                    and order.gate_order_id != gate_order_id
                ):
                    raise IdempotencyConflict(
                        "price order child Gate order ID conflicts"
                    )
                if (
                    current_lifecycle in terminal_lifecycles
                    and lifecycle_state in terminal_lifecycles
                    and current_lifecycle != lifecycle_state
                ):
                    raise StateConflict("price order terminal snapshots conflict")

                lifecycle_rank = {
                    "unknown": 0,
                    "open": 1,
                    "triggered": 2,
                    "canceled": 2,
                    "failed": 2,
                }
                one_snapshot_ahead = (
                    intent.version
                    in {expected_intent_version, expected_intent_version + 1}
                    and order.version
                    in {expected_order_version, expected_order_version + 1}
                )
                if current_lifecycle == lifecycle_state:
                    if not one_snapshot_ahead:
                        raise StateConflict(
                            "price order snapshot binding conflicts"
                        )
                    return PreparedPriceOrder(
                        order=self._detach(session, order),
                        intent=self._detach(session, intent),
                    )
                if (
                    lifecycle_rank[current_lifecycle]
                    > lifecycle_rank[lifecycle_state]
                ):
                    return PreparedPriceOrder(
                        order=self._detach(session, order),
                        intent=self._detach(session, intent),
                    )
                if (
                    not one_snapshot_ahead
                    or lifecycle_rank[current_lifecycle]
                    >= lifecycle_rank[lifecycle_state]
                ):
                    raise StateConflict("price order snapshot binding conflicts")

            if order.gate_order_id is not None and order.gate_order_id != gate_order_id:
                raise IdempotencyConflict("price order child Gate order ID conflicts")
            if order.gate_order_id is not None and lifecycle_state != "triggered":
                raise StateConflict(
                    "price parent cannot overwrite an already-bound child lifecycle"
                )
            if (
                order.status in {"filled", "canceled", "failed"}
                and order.status != target_order_status
            ):
                raise StateConflict("terminal price order snapshot conflicts")
            changed = False
            if gate_order_id is not None and order.gate_order_id is None:
                order.gate_order_id = gate_order_id
                order.gate_order_id_format_version = 1
                changed = True
            if order.status != target_order_status:
                order.status = target_order_status
                changed = True
            if target_order_status == "canceled" and lifecycle_state == "canceled":
                if order.filled_quantity != ZERO:
                    raise StateConflict("untriggered canceled price order has fills")
                if order.terminal_fill_quantity not in {None, ZERO}:
                    raise IdempotencyConflict("price cancel terminal fill cap conflicts")
                if order.terminal_fill_quantity is None:
                    order.terminal_fill_quantity = ZERO
                    changed = True
            if changed:
                order.version += 1
                order.updated_at = now
            if intent.status != target_intent_status:
                if target_intent_status not in _INTENT_TRANSITIONS[intent.status]:
                    raise StateConflict("price intent snapshot transition is forbidden")
                intent.status = target_intent_status
                intent.version += 1
                intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def apply_price_child_snapshot(
        self,
        managed_order_id: int,
        *,
        expected_order_version: int,
        gate_order_id: str,
        order_status: str,
        terminal_fill_quantity: Decimal | None = None,
    ) -> ManagedOrder:
        """Bind an exchange-observed child lifecycle without replaying its parent."""

        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_order_version = _expected_version(expected_order_version)
        gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if order_status not in {"open", "partially_filled", "filled", "canceled"}:
            raise RepositoryValidationError("price child order status is unsupported")
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise RepositoryNotFound("price child managed order was not found")
            _specialized_create_intent_for_order(
                session, order, required=True, price_stage="child"
            )
            if (
                order.version != expected_order_version
                or order.kind != "price_triggered"
                or order.gate_price_order_id is None
                or order.gate_order_id != gate_order_id
                or order.status
                not in {"submitted", "open", "partially_filled", "filled", "canceled"}
            ):
                raise StateConflict("price child snapshot binding conflicts")

            target_status = order_status
            supplied_cap = terminal_fill_quantity
            if order.dynamic_full_close:
                authorized = _ordinary_quantity(order.authorized_max_quantity)
                if order.status != "filled" and order.requested_quantity != authorized:
                    raise StateConflict(
                        "dynamic full-close authorization has already diverged"
                    )
                if order_status in {"filled", "canceled"}:
                    cap = _canonical_nonnegative_decimal(
                        "terminal_fill_quantity", terminal_fill_quantity
                    )
                    if cap != cap.to_integral_value() or cap > Decimal(MAX_INT64):
                        raise RepositoryValidationError(
                            "terminal_fill_quantity must be a nonnegative integral int64 Decimal"
                        )
                    if cap > authorized:
                        raise StateConflict(
                            "dynamic full-close quantity exceeds its authorized maximum"
                        )
                    if order_status == "filled" and cap == ZERO:
                        target_status = "canceled"
                    elif order_status == "filled":
                        order.requested_quantity = cap
                    supplied_cap = cap
            quantity = _terminal_fill_quantity(order, target_status, supplied_cap)
            if order.status in {"filled", "canceled"} and order.status != target_status:
                raise StateConflict("terminal price child snapshot conflicts")
            if (
                order.status != target_status
                and target_status not in _ORDER_TRANSITIONS[order.status]
                and not (
                    target_status == "canceled"
                    and order.status in {"submitted", "open", "partially_filled"}
                )
            ):
                raise StateConflict("price child snapshot transition is forbidden")
            changed = (
                order.status != target_status
                or order.terminal_fill_quantity != quantity
            )
            if changed:
                order.status = target_status
                order.terminal_fill_quantity = quantity
                order.version += 1
                order.updated_at = now
            return self._detach(session, order)

    def complete_price_cancel_dispatch(
        self,
        binding: IntentDispatchBinding,
        *,
        lifecycle_state: str = "canceled",
        gate_order_id: str | None = None,
    ) -> PreparedPriceOrder:
        if lifecycle_state not in {"canceled", "triggered"}:
            raise RepositoryValidationError("price cancel result is unsupported")
        if gate_order_id is not None:
            gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if (lifecycle_state == "triggered") != (gate_order_id is not None):
            raise StateConflict("triggered price cancel requires a child order ID")
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("price cancel records were not found")
            _require_intent_order_link(intent, order)
            run = session.get(StrategyRun, order.run_id)
            create_intent = _specialized_create_intent_for_order(
                session,
                order,
                required=True,
                price_stage=("child" if order.gate_order_id is not None else None),
            )
            if run is None or create_intent is None:
                raise StateConflict("price cancel create provenance is incomplete")
            _validate_price_cancel_against_create(
                run, order, intent, create_intent
            )
            if (
                intent.kind == "cancel_price_triggered"
                and intent.status == "confirmed"
                and intent.error_code is None
                and intent.version == binding.intent_version + 1
                and order.version == binding.managed_order_version + 1
                and (
                    (
                        lifecycle_state == "canceled"
                        and order.status == "canceled"
                        and order.gate_order_id is None
                        and order.terminal_fill_quantity == ZERO
                    )
                    or (
                        lifecycle_state == "triggered"
                        and order.status == "submitted"
                        and order.gate_order_id == gate_order_id
                        and order.terminal_fill_quantity is None
                    )
                )
            ):
                return PreparedPriceOrder(
                    order=self._detach(session, order),
                    intent=self._detach(session, intent),
                )
            if (
                intent.version != binding.intent_version
                or intent.status not in {"dispatching", "unknown"}
                or intent.kind != "cancel_price_triggered"
                or order.version != binding.managed_order_version
                or order.status not in {"cancel_pending", "unknown"}
                or order.kind != "price_triggered"
                or order.gate_price_order_id is None
                or (order.gate_order_id is not None and order.gate_order_id != gate_order_id)
                or (lifecycle_state == "canceled" and order.filled_quantity != ZERO)
            ):
                raise StateConflict("price cancel result binding conflicts")
            if lifecycle_state == "canceled":
                order.status = "canceled"
                order.terminal_fill_quantity = ZERO
            else:
                order.status = "submitted"
                order.gate_order_id = gate_order_id
                order.gate_order_id_format_version = 1
                if create_intent.status != "confirmed":
                    if create_intent.status not in {"submitted", "unknown"}:
                        raise StateConflict(
                            "triggered price create intent cannot be confirmed"
                        )
                    create_intent.status = "confirmed"
                    create_intent.error_code = None
                    create_intent.version += 1
                    create_intent.updated_at = now
            order.version += 1
            order.updated_at = now
            intent.status = "confirmed"
            intent.error_code = None
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def mark_price_dispatch_unknown(
        self,
        binding: IntentDispatchBinding,
        *,
        error_code: str,
    ) -> PreparedPriceOrder:
        error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("price dispatch records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.version != binding.intent_version
                or intent.status != "dispatching"
                or intent.kind not in {"create_price_triggered", "cancel_price_triggered"}
                or order.version != binding.managed_order_version
                or order.status not in {"prepared", "cancel_pending"}
                or order.kind != "price_triggered"
            ):
                raise StateConflict("price unknown result binding conflicts")
            order.status = "unknown"
            order.version += 1
            order.updated_at = now
            intent.status = "unknown"
            intent.error_code = error_code
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def mark_price_create_failed(
        self,
        binding: IntentDispatchBinding,
        *,
        error_code: str,
    ) -> PreparedPriceOrder:
        """Record a proven non-accepted create after durable dispatching."""

        error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("price create records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.version != binding.intent_version
                or intent.status != "dispatching"
                or intent.kind != "create_price_triggered"
                or order.version != binding.managed_order_version
                or order.status != "prepared"
                or order.kind != "price_triggered"
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
            ):
                raise StateConflict("price pre-send failure binding conflicts")
            order.status = "failed"
            order.version += 1
            order.updated_at = now
            intent.status = "failed"
            intent.error_code = error_code
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def price_order_replacement_allowed(self, managed_order_id: int) -> bool:
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise RepositoryNotFound("managed order was not found")
            return _price_order_replacement_allowed_in_session(session, order)

    def inspect_price_order_for_reconcile(
        self, intent_id: int, managed_order_id: int
    ) -> PriceOrderReconcileBinding:
        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            run = None if intent is None else session.get(StrategyRun, intent.run_id)
            connection = None if run is None else session.get(ApiConnection, run.api_connection_id)
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("price reconcile records were not found")
            _require_intent_order_link(intent, order)
            create_intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            if (
                intent.kind != "create_price_triggered"
                or create_intent is None
                or create_intent.id != intent.id
                or intent.status not in {"submitted", "confirmed", "unknown"}
                or order.kind != "price_triggered"
                or order.status not in {"submitted", "open", "unknown"}
                or order.gate_price_order_id is None
                or order.gate_order_id is not None
                or intent.gate_order_id != order.gate_price_order_id
                or intent.run_id != order.run_id
                or intent.side != order.side
                or run.status not in _PROTECTED_RUN_STATUSES
            ):
                raise StateConflict("price order is not eligible for ID reconciliation")
            try:
                payload = json.loads(intent.payload_json)
                quantity = _ordinary_quantity(order.requested_quantity)
                sign, rule = _price_operation(
                    payload.get("operation"),
                    side=order.side,
                    purpose=order.purpose,
                    reduce_only=order.reduce_only,
                )
                full_close = payload.get("full_close")
                if type(full_close) is not bool:
                    raise RepositoryValidationError("full_close is invalid")
                expected_signed = 0 if full_close else int(quantity) * sign
                if (
                    payload.get("managed_order_id") != order.id
                    or payload.get("client_tag") != order.client_tag
                    or payload.get("contract") != run.contract
                    or payload.get("settle") != run.settle
                    or payload.get("side") != order.side
                    or payload.get("purpose") != order.purpose
                    or payload.get("quantity") != str(quantity)
                    or _canonical_positive_decimal(
                        "trigger_price", Decimal(str(payload.get("trigger_price")))
                    )
                    != _canonical_positive_decimal(
                        "trigger_price", order.trigger_price
                    )
                    or payload.get("signed_size") != str(expected_signed)
                    or payload.get("rule") != rule
                    or payload.get("reduce_only") is not order.reduce_only
                    or payload.get("order_kind") != "price_triggered"
                    or payload.get("strategy_type") != 0
                    or payload.get("price_type") != 0
                    or payload.get("initial_price") != "0"
                    or payload.get("tif") != "ioc"
                    or payload.get("source_namespace") != order.source_namespace
                ):
                    raise RepositoryValidationError("payload conflicts")
                _price_expiration(payload.get("expiration"))
                _max_trade_age(payload.get("max_trade_age_seconds"))
            except (AttributeError, RepositoryValidationError, TypeError, ValueError):
                raise StateConflict("price reconcile payload is invalid") from None
            identity = _account_identity(connection.account_identity)
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = execution_source_namespace(run.environment, identity, settle)
            self._assert_execution_scope(
                environment=run.environment, contract=contract
            )
            if (
                connection.environment != run.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or run.source_namespace != namespace
                or order.source_namespace != namespace
            ):
                raise StateConflict("price reconcile execution identity conflicts")
            _connection_allows_contract(connection, contract)
            return PriceOrderReconcileBinding(
                intent_id=intent.id,
                intent_version=intent.version,
                managed_order_id=order.id,
                managed_order_version=order.version,
                settle=settle,
                contract=contract,
                gate_price_order_id=_gate_order_id(
                    "gate_price_order_id", order.gate_price_order_id
                ),
                payload_json=intent.payload_json,
            )

    def bind_managed_order_ids(
        self,
        managed_order_id: int,
        *,
        expected_version: int,
        gate_order_id: str | None = None,
        gate_price_order_id: str | None = None,
    ) -> ManagedOrder:
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_version = _expected_version(expected_version)
        if gate_order_id is None and gate_price_order_id is None:
            raise RepositoryValidationError("at least one Gate order ID is required")
        if gate_order_id is not None:
            gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if gate_price_order_id is not None:
            gate_price_order_id = _gate_order_id(
                "gate_price_order_id", gate_price_order_id
            )
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise RepositoryNotFound("managed order was not found")
            _specialized_create_intent_for_order(
                session,
                order,
                required=False,
            )
            if order.version != expected_version:
                raise StateConflict("managed order version is stale")
            if order.kind == "price_triggered":
                raise StateConflict(
                    "price-triggered order IDs require a specialized lifecycle binder"
                )
            if gate_price_order_id is not None and order.kind != "price_triggered":
                raise StateConflict("ordinary orders cannot bind a price-order parent")
            for field, supplied in (
                ("gate_order_id", gate_order_id),
                ("gate_price_order_id", gate_price_order_id),
            ):
                if supplied is None:
                    continue
                persisted = getattr(order, field)
                if persisted is not None and persisted != supplied:
                    raise IdempotencyConflict(f"managed order {field} conflicts")
            changed = (
                (gate_order_id is not None and order.gate_order_id is None)
                or (
                    gate_price_order_id is not None
                    and order.gate_price_order_id is None
                )
            )
            if changed:
                if gate_order_id is not None:
                    order.gate_order_id = gate_order_id
                if gate_price_order_id is not None:
                    order.gate_price_order_id = gate_price_order_id
                order.version += 1
                order.updated_at = now
            return self._detach(session, order)

    def complete_ordinary_create_dispatch(
        self,
        intent_id: int,
        managed_order_id: int,
        *,
        expected_intent_version: int,
        expected_order_version: int,
        gate_order_id: str,
        order_status: str,
        terminal_fill_quantity: Decimal | None = None,
    ) -> PreparedOrdinaryOrder:
        """Atomically bind a known Gate create result to its order and intent."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_intent_version = _expected_version(expected_intent_version)
        expected_order_version = _expected_version(expected_order_version)
        gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if order_status not in {"open", "partially_filled", "filled", "canceled"}:
            raise RepositoryValidationError("ordinary order result status is unsupported")
        intent_status = (
            "confirmed" if order_status in {"filled", "canceled"} else "submitted"
        )
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("execution intent or managed order was not found")
            _require_intent_order_link(intent, order)
            if (
                order_status in {"filled", "canceled"}
                and intent.kind == "create_ordinary"
                and intent.status == "confirmed"
                and intent.error_code is None
                and intent.version == expected_intent_version + 1
                and intent.gate_order_id == gate_order_id
                and order.version >= expected_order_version + 1
                and order.status == order_status
                and order.gate_order_id == gate_order_id
            ):
                quantity = _terminal_fill_quantity(
                    order, order_status, terminal_fill_quantity
                )
                if order.terminal_fill_quantity != quantity:
                    raise IdempotencyConflict("terminal fill quantity conflicts")
                return PreparedOrdinaryOrder(
                    order=self._detach(session, order),
                    intent=self._detach(session, intent),
                )
            if (
                intent.version != expected_intent_version
                or intent.status != "dispatching"
                or order.version != expected_order_version
                or order.status != "prepared"
                or intent.kind != "create_ordinary"
                or intent.run_id != order.run_id
                or intent.side != order.side
            ):
                raise StateConflict("ordinary create result binding conflicts")
            try:
                payload = json.loads(intent.payload_json)
            except (TypeError, ValueError):
                raise StateConflict("ordinary create intent payload is invalid") from None
            if payload.get("managed_order_id") != order.id or payload.get("client_tag") != order.client_tag:
                raise StateConflict("ordinary create intent payload conflicts")
            quantity = _terminal_fill_quantity(
                order, order_status, terminal_fill_quantity
            )
            order.gate_order_id = gate_order_id
            order.gate_order_id_format_version = 1
            order.status = order_status
            order.terminal_fill_quantity = quantity
            order.version += 1
            order.updated_at = now
            intent.gate_order_id = gate_order_id
            intent.gate_order_id_format_version = 1
            intent.status = intent_status
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
        return PreparedOrdinaryOrder(order=order, intent=intent)

    def apply_ordinary_order_lifecycle_snapshot(
        self,
        managed_order_id: int,
        *,
        expected_version: int,
        gate_order_id: str,
        order_status: str,
        cumulative_filled_quantity: Decimal,
    ) -> ManagedOrder:
        """Persist one exact Gate IOC lifecycle without inventing fill rows."""

        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_version = _expected_version(expected_version)
        gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if order_status not in {
            "open",
            "partially_filled",
            "filled",
            "canceled",
        }:
            raise RepositoryValidationError(
                "ordinary order lifecycle status is unsupported"
            )
        cumulative = _canonical_nonnegative_decimal(
            "cumulative_filled_quantity", cumulative_filled_quantity
        )
        if cumulative != cumulative.to_integral_value() or cumulative > Decimal(
            MAX_INT64
        ):
            raise RepositoryValidationError(
                "cumulative_filled_quantity must be an integral int64 Decimal"
            )
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise RepositoryNotFound("managed order was not found")
            intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            if (
                order.version != expected_version
                or order.kind != "ordinary"
                or order.gate_price_order_id is not None
                or order.gate_order_id != gate_order_id
                or intent is None
                or intent.gate_order_id != gate_order_id
                or intent.gate_order_id_format_version != 1
                or intent.status not in {"submitted", "confirmed"}
                or cumulative < order.filled_quantity
                or cumulative > order.requested_quantity
            ):
                raise StateConflict("ordinary order lifecycle binding conflicts")

            if order_status == "open":
                valid_quantity = cumulative == ZERO
            elif order_status == "partially_filled":
                valid_quantity = ZERO < cumulative < order.requested_quantity
            elif order_status == "filled":
                valid_quantity = cumulative == order.requested_quantity
            else:
                valid_quantity = cumulative < order.requested_quantity
            if not valid_quantity:
                raise StateConflict("ordinary order lifecycle quantity conflicts")

            terminal = (
                cumulative if order_status in {"filled", "canceled"} else None
            )
            if order.status in {"filled", "canceled"}:
                if (
                    order.status != order_status
                    or order.terminal_fill_quantity != terminal
                    or intent.status != "confirmed"
                ):
                    raise StateConflict("terminal ordinary lifecycle conflicts")
                if cumulative == ZERO:
                    self._persist_market_engine_recovery_outcome_in_session(
                        session,
                        intent=intent,
                        order=order,
                        outcome_kind="no_fill",
                        terminal=True,
                    )
                return self._detach(session, order)
            if (
                order.status != order_status
                and order_status not in _ORDER_TRANSITIONS[order.status]
                and not (
                    order_status == "canceled"
                    and order.status
                    in {"submitted", "open", "partially_filled"}
                )
            ):
                raise StateConflict("ordinary order lifecycle transition is forbidden")

            if (
                order.status != order_status
                or order.terminal_fill_quantity != terminal
            ):
                order.status = order_status
                order.terminal_fill_quantity = terminal
                order.version += 1
                order.updated_at = now
            if order_status in {"filled", "canceled"} and intent.status != "confirmed":
                if "confirmed" not in _INTENT_TRANSITIONS[intent.status]:
                    raise StateConflict("ordinary create intent cannot be confirmed")
                intent.status = "confirmed"
                intent.error_code = None
                intent.version += 1
                intent.updated_at = now
            session.flush()
            if order_status in {"filled", "canceled"} and cumulative == ZERO:
                self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=intent,
                    order=order,
                    outcome_kind="no_fill",
                    terminal=True,
                )
            return self._detach(session, order)

    def prepare_ordinary_order_cancel(
        self,
        run_id: int,
        managed_order_id: int,
        *,
        idempotency_key: str,
    ) -> ExecutionIntent:
        """Persist a cancel intent before any DELETE authority can be minted."""

        run_id = _positive_int("run_id", run_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        if idempotency_key.startswith(INTERNAL_IDEMPOTENCY_PREFIX):
            raise RepositoryValidationError(
                "idempotency_key uses a reserved internal prefix"
            )
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            order = session.get(ManagedOrder, managed_order_id)
            if run is None or order is None:
                raise RepositoryNotFound("strategy run or managed order was not found")
            existing_by_key = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            if existing_by_key is not None:
                if (
                    existing_by_key.managed_order_id != order.id
                    or existing_by_key.run_id != run.id
                    or existing_by_key.side != order.side
                    or existing_by_key.kind != "cancel_ordinary"
                    or existing_by_key.payload_json
                    != _expected_specialized_intent_payload(
                        run, order, existing_by_key
                    )
                ):
                    raise IdempotencyConflict("ordinary cancel content conflicts")
                return self._detach(session, existing_by_key)
            if (
                order.run_id != run.id
                or order.source_namespace != run.source_namespace
                or order.kind != "ordinary"
                or order.status not in {"submitted", "open", "partially_filled"}
                or order.gate_order_id is None
            ):
                raise StateConflict("only a matching unfinished ordinary order can be canceled")
            payload_json = _canonical_json_object(
                "intent payload",
                {
                    "client_tag": order.client_tag,
                    "contract": _contract(run.contract),
                    "gate_order_id": _gate_order_id(
                        "gate_order_id", order.gate_order_id
                    ),
                    "managed_order_id": order.id,
                    "operation": "cancel",
                    "order_kind": "ordinary",
                    "purpose": order.purpose,
                    "quantity": str(_ordinary_quantity(order.requested_quantity)),
                    "reduce_only": order.reduce_only,
                    "settle": _settle(run.settle),
                    "side": order.side,
                    "signed_size": str(
                        int(_ordinary_quantity(order.requested_quantity))
                        * _ordinary_operation(
                            {
                                ("long", False): "long_open",
                                ("short", False): "short_open",
                                ("long", True): "long_close",
                                ("short", True): "short_close",
                            }[(order.side, order.reduce_only)],
                            side=order.side,
                            purpose=order.purpose,
                            reduce_only=order.reduce_only,
                        )
                    ),
                    "source_namespace": _source_namespace(run.source_namespace),
                },
            )
            existing = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            existing_for_order = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.managed_order_id == order.id,
                    ExecutionIntent.kind == "cancel_ordinary",
                )
            )
            if existing_for_order is not None and existing_for_order is not existing:
                raise StateConflict("ordinary order already has a durable cancel intent")
            if existing is not None:
                if (
                    existing.managed_order_id,
                    existing.run_id,
                    existing.side,
                    existing.kind,
                    existing.payload_json,
                ) != (
                    order.id,
                    run.id,
                    order.side,
                    "cancel_ordinary",
                    payload_json,
                ):
                    raise IdempotencyConflict("ordinary cancel content conflicts")
                return self._detach(session, existing)
            intent = ExecutionIntent(
                run_id=run.id,
                managed_order_id=order.id,
                side=order.side,
                kind="cancel_ordinary",
                idempotency_key=idempotency_key,
                payload_json=payload_json,
                created_at=now,
                updated_at=now,
            )
            session.add(intent)
            return self._detach(session, intent)

    def inspect_order_reconcile_route(
        self, intent_id: int, managed_order_id: int
    ) -> OrderReconcileRoute:
        """Return only durable routing facts; this grants no write authority."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            run = None if intent is None else session.get(StrategyRun, intent.run_id)
            connection = (
                None if run is None else session.get(ApiConnection, run.api_connection_id)
            )
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("order reconcile route was not found")
            _require_intent_order_link(intent, order)
            expected_order_kind = {
                "create_ordinary": "ordinary",
                "cancel_ordinary": "ordinary",
                "create_price_triggered": "price_triggered",
                "cancel_price_triggered": "price_triggered",
            }.get(intent.kind)
            if (
                expected_order_kind is None
                or order.kind != expected_order_kind
                or intent.run_id != order.run_id
                or intent.side != order.side
                or run.status not in _PROTECTED_RUN_STATUSES
            ):
                raise StateConflict("order reconcile route conflicts")
            identity = _account_identity(connection.account_identity)
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = execution_source_namespace(run.environment, identity, settle)
            _connection_allows_contract(connection, contract)
            self._assert_execution_scope(
                environment=run.environment, contract=contract
            )
            try:
                expected_payload_json = _expected_specialized_intent_payload(
                    run,
                    order,
                    intent,
                )
            except (
                ArithmeticError,
                AttributeError,
                ExecutionRepositoryError,
                TypeError,
                ValueError,
            ):
                raise StateConflict(
                    "order reconcile route provenance conflicts"
                ) from None
            if (
                connection.environment != run.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or run.source_namespace != namespace
                or order.source_namespace != namespace
                or intent.payload_json != expected_payload_json
            ):
                raise StateConflict("order reconcile route provenance conflicts")
            _validate_order_reconcile_lifecycle(intent, order)
            create_intent = _specialized_create_intent_for_order(
                session,
                order,
                required=True,
                price_stage=None,
            )
            if intent.kind.startswith("create_") and create_intent.id != intent.id:
                raise StateConflict("order reconcile create provenance conflicts")
            if intent.kind == "cancel_price_triggered":
                _validate_price_cancel_against_create(
                    run, order, intent, create_intent
                )
            replacement_allowed = False
            if (
                intent.kind == "cancel_price_triggered"
                and
                order.kind == "price_triggered"
                and order.status == "canceled"
                and order.gate_price_order_id is not None
            ):
                replacement_allowed = _price_order_replacement_allowed_in_session(
                    session, order
                )
            return OrderReconcileRoute(
                intent_id=intent.id,
                managed_order_id=order.id,
                managed_order_version=order.version,
                kind=intent.kind,
                intent_status=intent.status,
                intent_error_code=intent.error_code,
                order_status=order.status,
                gate_order_id=order.gate_order_id,
                gate_price_order_id=order.gate_price_order_id,
                replacement_allowed=replacement_allowed,
            )

    def inspect_ordinary_cancel_for_reconcile(
        self, intent_id: int, managed_order_id: int
    ) -> IntentDispatchBinding:
        return self._inspect_cancel_for_reconcile(
            intent_id, managed_order_id, expected_kind="cancel_ordinary"
        )

    def inspect_price_cancel_for_reconcile(
        self, intent_id: int, managed_order_id: int
    ) -> IntentDispatchBinding:
        return self._inspect_cancel_for_reconcile(
            intent_id, managed_order_id, expected_kind="cancel_price_triggered"
        )

    def _inspect_cancel_for_reconcile(
        self,
        intent_id: int,
        managed_order_id: int,
        *,
        expected_kind: str,
    ) -> IntentDispatchBinding:
        """Bind cancellation recovery to one durable numeric Gate ID."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        if expected_kind not in {"cancel_ordinary", "cancel_price_triggered"}:
            raise RepositoryValidationError("cancel reconcile kind is invalid")
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            run = None if intent is None else session.get(StrategyRun, intent.run_id)
            connection = (
                None if run is None else session.get(ApiConnection, run.api_connection_id)
            )
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("cancel reconcile records were not found")
            _require_intent_order_link(intent, order)
            expected_order_kind = (
                "ordinary" if expected_kind == "cancel_ordinary" else "price_triggered"
            )
            if (
                intent.kind != expected_kind
                or intent.status not in {"dispatching", "unknown"}
                or order.status not in {"cancel_pending", "unknown"}
                or order.kind != expected_order_kind
                or order.run_id != run.id
                or intent.side != order.side
                or run.status not in _PROTECTED_RUN_STATUSES
            ):
                raise StateConflict("cancel is not eligible for reconciliation")
            try:
                payload = json.loads(intent.payload_json)
            except (TypeError, ValueError):
                raise StateConflict("cancel reconcile payload is invalid") from None
            identity = _account_identity(connection.account_identity)
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = execution_source_namespace(run.environment, identity, settle)
            _connection_allows_contract(connection, contract)
            self._assert_execution_scope(
                environment=run.environment, contract=contract
            )
            durable_gate_id = (
                order.gate_order_id
                if expected_kind == "cancel_ordinary"
                else order.gate_price_order_id
            )
            payload_gate_id = payload.get(
                "gate_order_id"
                if expected_kind == "cancel_ordinary"
                else "gate_price_order_id"
            )
            if (
                durable_gate_id is None
                or payload_gate_id != durable_gate_id
                or payload.get("operation") != "cancel"
                or payload.get("managed_order_id") != order.id
                or payload.get("client_tag") != order.client_tag
                or payload.get("contract") != contract
                or payload.get("settle") != settle
                or payload.get("side") != order.side
                or payload.get("purpose") != order.purpose
                or payload.get("order_kind") != expected_order_kind
                or payload.get("source_namespace") != namespace
                or connection.environment != run.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or order.source_namespace != namespace
                or run.source_namespace != namespace
                or intent.payload_json
                != _expected_specialized_intent_payload(run, order, intent)
            ):
                raise StateConflict("cancel reconcile binding conflicts")
            create_intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            if expected_kind == "cancel_price_triggered":
                if create_intent is None:
                    raise StateConflict("price cancel create provenance is missing")
                _validate_price_cancel_against_create(
                    run, order, intent, create_intent
                )
            return IntentDispatchBinding(
                intent_id=intent.id,
                intent_version=intent.version,
                managed_order_id=order.id,
                managed_order_version=order.version,
                run_id=run.id,
                run_version=run.version,
                api_connection_id=connection.id,
                environment=run.environment,
                account_identity=identity,
                source_namespace=namespace,
                settle=settle,
                contract=contract,
                side=order.side,
                kind=intent.kind,
                payload_json=intent.payload_json,
                client_tag=order.client_tag,
                operation="cancel",
                holder_id="",
            )

    def inspect_ordinary_create_for_reconcile(
        self, intent_id: int, managed_order_id: int
    ) -> IntentDispatchBinding:
        """Return a query-only create binding; this mints no write capability."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            run = None if intent is None else session.get(StrategyRun, intent.run_id)
            connection = None if run is None else session.get(ApiConnection, run.api_connection_id)
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("ordinary reconcile records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.kind != "create_ordinary"
                or intent.status not in {"dispatching", "unknown"}
                or order.status not in {"prepared", "unknown"}
                or order.kind != "ordinary"
                or intent.run_id != order.run_id
                or intent.side != order.side
                or run.status not in _PROTECTED_RUN_STATUSES
            ):
                raise StateConflict("ordinary create is not eligible for reconciliation")
            try:
                payload = json.loads(intent.payload_json)
                expected_payload_json = _expected_specialized_intent_payload(
                    run,
                    order,
                    intent,
                )
            except (
                ArithmeticError,
                AttributeError,
                ExecutionRepositoryError,
                TypeError,
                ValueError,
            ):
                raise StateConflict("ordinary create intent payload is invalid") from None
            identity = _account_identity(connection.account_identity)
            namespace = execution_source_namespace(run.environment, identity, _settle(run.settle))
            try:
                _connection_allows_contract(connection, _contract(run.contract))
            except StateConflict:
                raise StateConflict("ordinary reconcile binding conflicts") from None
            self._assert_execution_scope(
                environment=run.environment, contract=_contract(run.contract)
            )
            if (
                intent.payload_json != expected_payload_json
                or connection.environment != run.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or order.source_namespace != namespace
                or run.source_namespace != namespace
            ):
                raise StateConflict("ordinary reconcile binding conflicts")
            return IntentDispatchBinding(
                intent_id=intent.id,
                intent_version=intent.version,
                managed_order_id=order.id,
                managed_order_version=order.version,
                run_id=run.id,
                run_version=run.version,
                api_connection_id=connection.id,
                environment=run.environment,
                account_identity=identity,
                source_namespace=namespace,
                settle=_settle(run.settle),
                contract=_contract(run.contract),
                side=order.side,
                kind=intent.kind,
                payload_json=intent.payload_json,
                client_tag=order.client_tag,
                operation=payload.get("operation"),
                holder_id="",
            )

    def inspect_unknown_price_parent_recovery(
        self, intent_id: int, managed_order_id: int
    ) -> UnknownPriceParentRecoveryBinding:
        """Bind a query-only recovery to one exact unknown price create."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            run = None if intent is None else session.get(StrategyRun, intent.run_id)
            connection = (
                None if run is None else session.get(ApiConnection, run.api_connection_id)
            )
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("unknown price create records were not found")
            _require_intent_order_link(intent, order)
            create_intent = _specialized_create_intent_for_order(
                session, order, required=True
            )
            identity = _account_identity(connection.account_identity)
            settle = _settle(run.settle)
            contract = _contract(run.contract)
            namespace = execution_source_namespace(run.environment, identity, settle)
            _connection_allows_contract(connection, contract)
            self._assert_execution_scope(
                environment=run.environment, contract=contract
            )
            if (
                create_intent is None
                or create_intent.id != intent.id
                or intent.kind != "create_price_triggered"
                or intent.status != "unknown"
                or intent.error_code
                not in {"gate_price_create_unknown", "gate_price_create_protocol_unknown"}
                or intent.gate_order_id is not None
                or order.kind != "price_triggered"
                or order.status != "unknown"
                or order.run_id != run.id
                or order.side != intent.side
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
                or _price_cancel_intents_for_order(session, order)
                or run.status not in _PROTECTED_RUN_STATUSES
                or connection.environment != run.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or run.source_namespace != namespace
                or order.source_namespace != namespace
                or intent.payload_json
                != _expected_specialized_intent_payload(run, order, intent)
            ):
                raise StateConflict("unknown price create recovery binding conflicts")
            if intent.created_at is None or intent.updated_at is None:
                raise StateConflict("unknown price create timestamps are missing")
            return UnknownPriceParentRecoveryBinding(
                intent_id=intent.id,
                intent_version=intent.version,
                managed_order_id=order.id,
                managed_order_version=order.version,
                run_id=run.id,
                api_connection_id=connection.id,
                environment=run.environment,
                account_identity=identity,
                source_namespace=namespace,
                settle=settle,
                contract=contract,
                side=order.side,
                payload_json=intent.payload_json,
                client_tag=order.client_tag,
                created_at=intent.created_at,
                unknown_at=intent.updated_at,
            )

    def complete_unknown_price_parent_recovery(
        self,
        binding: UnknownPriceParentRecoveryBinding,
        *,
        gate_price_order_id: str,
    ) -> PreparedPriceOrder:
        """Atomically bind a separately verified explicit Gate parent ID."""

        gate_price_order_id = _gate_order_id(
            "gate_price_order_id", gate_price_order_id
        )
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("unknown price create records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.kind == "create_price_triggered"
                and intent.status == "submitted"
                and intent.error_code is None
                and intent.version == binding.intent_version + 1
                and intent.gate_order_id == gate_price_order_id
                and order.kind == "price_triggered"
                and order.status == "submitted"
                and order.version == binding.managed_order_version + 1
                and order.gate_price_order_id == gate_price_order_id
                and order.gate_order_id is None
            ):
                return PreparedPriceOrder(
                    order=self._detach(session, order),
                    intent=self._detach(session, intent),
                )
            if (
                intent.kind != "create_price_triggered"
                or intent.status != "unknown"
                or intent.error_code
                not in {"gate_price_create_unknown", "gate_price_create_protocol_unknown"}
                or intent.version != binding.intent_version
                or intent.payload_json != binding.payload_json
                or intent.gate_order_id is not None
                or order.kind != "price_triggered"
                or order.status != "unknown"
                or order.version != binding.managed_order_version
                or order.run_id != binding.run_id
                or order.side != binding.side
                or order.source_namespace != binding.source_namespace
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
            ):
                raise StateConflict("unknown price parent result binding conflicts")
            conflicting_order = session.scalar(
                select(ManagedOrder).where(
                    ManagedOrder.source_namespace == binding.source_namespace,
                    ManagedOrder.gate_price_order_id == gate_price_order_id,
                    ManagedOrder.id != order.id,
                )
            )
            if conflicting_order is not None:
                raise IdempotencyConflict("price-order parent ID is already bound")
            order.gate_price_order_id = gate_price_order_id
            order.status = "submitted"
            order.version += 1
            order.updated_at = now
            intent.gate_order_id = gate_price_order_id
            intent.gate_order_id_format_version = 1
            intent.status = "submitted"
            intent.error_code = None
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedPriceOrder(order=order, intent=intent)

    def complete_ordinary_create_recovery(
        self,
        binding: IntentDispatchBinding,
        *,
        gate_order_id: str,
        order_status: str,
        terminal_fill_quantity: Decimal | None = None,
    ) -> PreparedOrdinaryOrder:
        gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if order_status not in {"open", "partially_filled", "filled", "canceled"}:
            raise RepositoryValidationError("ordinary order result status is unsupported")
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("ordinary reconcile records were not found")
            _require_intent_order_link(intent, order)
            expected_intent_status = (
                "confirmed"
                if order_status in {"filled", "canceled"}
                else "submitted"
            )
            if (
                intent.kind == "create_ordinary"
                and intent.status == expected_intent_status
                and intent.error_code is None
                and intent.version == binding.intent_version + 1
                and intent.gate_order_id == gate_order_id
                and order.version >= binding.managed_order_version + 1
                and order.status == order_status
                and order.gate_order_id == gate_order_id
            ):
                quantity = _terminal_fill_quantity(
                    order, order_status, terminal_fill_quantity
                )
                if order.terminal_fill_quantity != quantity:
                    raise IdempotencyConflict("terminal fill quantity conflicts")
                return PreparedOrdinaryOrder(
                    order=self._detach(session, order),
                    intent=self._detach(session, intent),
                )
            if (
                intent.version != binding.intent_version
                or intent.status not in {"dispatching", "unknown"}
                or order.version != binding.managed_order_version
                or order.status not in {"prepared", "unknown"}
                or intent.payload_json != binding.payload_json
            ):
                raise StateConflict("ordinary reconcile result binding conflicts")
            quantity = _terminal_fill_quantity(
                order, order_status, terminal_fill_quantity
            )
            order.gate_order_id = gate_order_id
            order.gate_order_id_format_version = 1
            order.status = order_status
            order.terminal_fill_quantity = quantity
            order.version += 1
            order.updated_at = now
            intent.gate_order_id = gate_order_id
            intent.gate_order_id_format_version = 1
            intent.error_code = None
            intent.status = "confirmed" if order_status in {"filled", "canceled"} else "submitted"
            intent.version += 1
            intent.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedOrdinaryOrder(order=order, intent=intent)

    def expire_prepared_market_engine_candidates(
        self,
        strategy_group_id: int,
        active_engine_generation: str,
    ) -> tuple[int, ...]:
        """Release candidates persisted before a disconnected Rust acknowledgement.

        A prepared ordinary intent has not crossed ``begin_intent_dispatch`` and
        therefore has not acquired exchange authority.  Once a new engine
        generation connects, an intent from an older generation can never receive
        its Rust acknowledgement; keeping it prepared would turn it into a
        permanent pending-order lock in every later snapshot.
        """

        strategy_group_id = _positive_int(
            "strategy_group_id", strategy_group_id
        )
        active_engine_generation = _bounded_text(
            "active_engine_generation",
            active_engine_generation,
            maximum=128,
        )
        now = self._now()
        expired: list[int] = []
        with self._transaction() as session:
            group = session.get(StrategyGroup, strategy_group_id)
            if group is None:
                raise RepositoryNotFound("strategy group was not found")
            rows = session.execute(
                select(ExecutionIntent, ManagedOrder)
                .join(
                    ManagedOrder,
                    ExecutionIntent.managed_order_id == ManagedOrder.id,
                )
                .join(StrategyRun, ExecutionIntent.run_id == StrategyRun.id)
                .join(
                    StrategyGroupSymbol,
                    StrategyRun.strategy_id == StrategyGroupSymbol.strategy_id,
                )
                .where(
                    StrategyGroupSymbol.group_id == strategy_group_id,
                    StrategyRun.api_connection_id == group.api_connection_id,
                    ExecutionIntent.kind == "create_ordinary",
                    ExecutionIntent.status == "prepared",
                    ManagedOrder.kind == "ordinary",
                    ManagedOrder.status == "prepared",
                    ManagedOrder.gate_order_id.is_(None),
                )
                .order_by(ExecutionIntent.id)
            ).all()
            for intent, order in rows:
                try:
                    payload = json.loads(intent.payload_json)
                except (TypeError, ValueError):
                    continue
                if not isinstance(payload, dict):
                    continue
                raw_binding = payload.get("market_engine_binding")
                if raw_binding is None:
                    continue
                try:
                    binding = _market_engine_binding(raw_binding)
                except (RepositoryValidationError, TypeError, ValueError) as error:
                    raise StateConflict(
                        "prepared market engine candidate binding conflicts"
                    ) from error
                if binding["strategy_group_id"] != strategy_group_id:
                    raise StateConflict(
                        "prepared market engine candidate group conflicts"
                    )
                if binding["engine_generation"] == active_engine_generation:
                    continue
                _require_intent_order_link(intent, order)
                intent.status = "failed"
                intent.error_code = "market_engine_candidate_generation_expired"
                intent.version += 1
                intent.updated_at = now
                order.status = "failed"
                order.version += 1
                order.updated_at = now
                if order.purpose == "base_refill":
                    runtime = session.scalar(
                        select(ExecutionCycleRuntime).where(
                            ExecutionCycleRuntime.side_cycle_id
                            == order.side_cycle_id
                        )
                    )
                    if runtime is None:
                        raise RepositoryNotFound(
                            "rolling base runtime was not found"
                        )
                    if runtime.rolling_base_refill_order_id == order.id:
                        runtime.rolling_base_refill_order_id = None
                        runtime.rolling_base_reference_version += 1
                        runtime.version += 1
                        runtime.updated_at = now
                expired.append(intent.id)
        return tuple(expired)

    def complete_ordinary_cancel_dispatch(
        self,
        binding: IntentDispatchBinding,
        *,
        order_status: str,
        terminal_fill_quantity: Decimal,
    ) -> PreparedOrdinaryOrder:
        if order_status not in {"filled", "canceled"}:
            raise RepositoryValidationError(
                "ordinary cancel confirmation must be terminal"
            )
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, binding.intent_id)
            order = session.get(ManagedOrder, binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("ordinary cancel records were not found")
            _require_intent_order_link(intent, order)
            if (
                intent.kind == "cancel_ordinary"
                and intent.status == "confirmed"
                and intent.error_code is None
                and intent.version == binding.intent_version + 1
                and order.version >= binding.managed_order_version + 1
                and order.status == order_status
                and intent.gate_order_id == order.gate_order_id
            ):
                quantity = _terminal_fill_quantity(
                    order, order_status, terminal_fill_quantity
                )
                if order.terminal_fill_quantity != quantity:
                    raise IdempotencyConflict("terminal fill quantity conflicts")
                return PreparedOrdinaryOrder(
                    order=self._detach(session, order),
                    intent=self._detach(session, intent),
                )
            if (
                intent.kind != "cancel_ordinary"
                or intent.status not in {"dispatching", "unknown"}
                or intent.version != binding.intent_version
                or order.status not in {"cancel_pending", "unknown"}
                or order.version != binding.managed_order_version
                or intent.payload_json != binding.payload_json
            ):
                raise StateConflict("ordinary cancel result binding conflicts")
            quantity = _terminal_fill_quantity(
                order, order_status, terminal_fill_quantity
            )
            intent.gate_order_id = order.gate_order_id
            intent.gate_order_id_format_version = 1
            intent.status = "confirmed"
            intent.error_code = None
            intent.version += 1
            intent.updated_at = now
            order.status = order_status
            order.terminal_fill_quantity = quantity
            order.version += 1
            order.updated_at = now
            if order.purpose == "base_refill" and quantity == ZERO:
                runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id
                        == order.side_cycle_id
                    )
                )
                if runtime is None:
                    raise RepositoryNotFound("rolling base runtime was not found")
                if runtime.rolling_base_refill_order_id == order.id:
                    runtime.rolling_base_refill_order_id = None
                    runtime.rolling_base_reference_version += 1
                    runtime.version += 1
                    runtime.updated_at = now
                elif runtime.rolling_base_refill_order_id is not None:
                    raise StateConflict("base refill cancel binding conflicts")
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedOrdinaryOrder(order=order, intent=intent)

    def mark_ordinary_dispatch_unknown(
        self,
        intent_id: int,
        managed_order_id: int,
        *,
        expected_intent_version: int,
        expected_order_version: int,
        error_code: str = "gate_outcome_unknown",
    ) -> PreparedOrdinaryOrder:
        """Atomically pause local create accounting without inferring absence."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_intent_version = _expected_version(expected_intent_version)
        expected_order_version = _expected_version(expected_order_version)
        error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("execution intent or managed order was not found")
            _require_intent_order_link(intent, order)
            if (
                intent.version != expected_intent_version
                or intent.status != "dispatching"
                or order.version != expected_order_version
                or order.status not in {"prepared", "cancel_pending"}
                or intent.kind not in {"create_ordinary", "cancel_ordinary"}
            ):
                raise StateConflict("ordinary unknown result binding conflicts")
            intent.status = "unknown"
            intent.error_code = error_code
            intent.version += 1
            intent.updated_at = now
            order.status = "unknown"
            order.version += 1
            order.updated_at = now
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedOrdinaryOrder(order=order, intent=intent)

    def mark_ordinary_create_dispatch_failed(
        self,
        intent_id: int,
        managed_order_id: int,
        *,
        expected_intent_version: int,
        expected_order_version: int,
        error_code: str,
    ) -> PreparedOrdinaryOrder:
        """Atomically record a definite pre-acceptance create rejection."""

        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_intent_version = _expected_version(expected_intent_version)
        expected_order_version = _expected_version(expected_order_version)
        error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("execution intent or managed order was not found")
            _require_intent_order_link(intent, order)
            if (
                intent.kind != "create_ordinary"
                or intent.status != "dispatching"
                or intent.version != expected_intent_version
                or order.status != "prepared"
                or order.version != expected_order_version
            ):
                raise StateConflict("ordinary create failure binding conflicts")
            intent.status = "failed"
            intent.error_code = error_code
            intent.version += 1
            intent.updated_at = now
            order.status = "failed"
            order.version += 1
            order.updated_at = now
            if order.purpose == "base_refill":
                runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id
                        == order.side_cycle_id
                    )
                )
                if runtime is None:
                    raise RepositoryNotFound("rolling base runtime was not found")
                if runtime.rolling_base_refill_order_id == order.id:
                    runtime.rolling_base_refill_order_id = None
                    runtime.rolling_base_reference_version += 1
                    runtime.version += 1
                    runtime.updated_at = now
                elif runtime.rolling_base_refill_order_id is not None:
                    raise StateConflict("failed base refill binding conflicts")
            session.flush()
            session.expunge(order)
            session.expunge(intent)
            return PreparedOrdinaryOrder(order=order, intent=intent)

    def transition_managed_order(
        self,
        managed_order_id: int,
        status: str,
        *,
        expected_version: int,
    ) -> ManagedOrder:
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_version = _expected_version(expected_version)
        if status not in _ORDER_TRANSITIONS:
            raise RepositoryValidationError("managed order status is unsupported")
        if status in {"filled", "canceled"}:
            raise StateConflict(
                "terminal managed order states require a specialized repository path"
            )
        now = self._now()
        with self._transaction() as session:
            order = session.get(ManagedOrder, managed_order_id)
            if order is None:
                raise RepositoryNotFound("managed order was not found")
            _specialized_create_intent_for_order(
                session,
                order,
                required=order.kind == "price_triggered",
            )
            if order.version != expected_version:
                raise StateConflict("managed order version is stale")
            if status == order.status:
                return self._detach(session, order)
            if status not in _ORDER_TRANSITIONS[order.status]:
                raise StateConflict("managed order status transition is forbidden")
            order.status = status
            order.version += 1
            order.updated_at = now
            return self._detach(session, order)

    def prepare_account_action(
        self,
        api_connection_id: int,
        settle: str,
        contract: str,
        kind: str,
        idempotency_key: str,
        payload: object,
    ) -> AccountActionJournal:
        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        settle = _settle(settle)
        contract = _contract(contract)
        kind = _bounded_text("kind", kind, maximum=48)
        if kind not in _ACCOUNT_ACTION_KINDS:
            raise RepositoryValidationError("account action kind is unsupported")
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        payload_json = _canonical_json_object("account action payload", payload)
        now = self._now()
        with self._transaction() as session:
            connection = session.get(ApiConnection, api_connection_id)
            if connection is None:
                raise RepositoryNotFound("API connection was not found")
            if connection.purpose != "trading" or connection.status != "valid":
                raise StateConflict("API connection is not enabled for trading")
            _connection_allows_contract(connection, contract)
            identity = _account_identity(connection.account_identity)
            existing = session.scalar(
                select(AccountActionJournal).where(
                    AccountActionJournal.environment == connection.environment,
                    AccountActionJournal.account_identity == identity,
                    AccountActionJournal.settle == settle,
                    AccountActionJournal.idempotency_key == idempotency_key,
                )
            )
            supplied = (
                connection.environment,
                identity,
                settle,
                contract,
                kind,
                payload_json,
            )
            if existing is not None:
                persisted = (
                    existing.environment,
                    existing.account_identity,
                    existing.settle,
                    existing.contract,
                    existing.kind,
                    existing.payload_json,
                )
                if supplied != persisted:
                    raise IdempotencyConflict("account action key content conflicts")
                return self._detach(session, existing)
            unresolved = session.scalar(
                select(AccountActionJournal.id)
                .where(
                    AccountActionJournal.environment == connection.environment,
                    AccountActionJournal.account_identity == identity,
                    AccountActionJournal.settle == settle,
                    AccountActionJournal.contract == contract,
                    AccountActionJournal.kind == kind,
                    AccountActionJournal.payload_json == payload_json,
                    AccountActionJournal.status.in_(
                        {"prepared", "dispatching", "submitted", "unknown"}
                    ),
                )
                .limit(1)
            )
            if unresolved is not None:
                raise StateConflict(
                    "an equivalent account action has an unresolved outcome"
                )
            action = AccountActionJournal(
                api_connection_id=api_connection_id,
                environment=connection.environment,
                account_identity=identity,
                settle=settle,
                contract=contract,
                kind=kind,
                idempotency_key=idempotency_key,
                payload_json=payload_json,
                created_at=now,
                updated_at=now,
            )
            session.add(action)
            return self._detach(session, action)

    def transition_account_action(
        self,
        action_id: int,
        status: str,
        *,
        expected_version: int,
        gate_result_id: str | None = None,
        error_code: str | None = None,
    ) -> AccountActionJournal:
        action_id = _positive_int("action_id", action_id)
        expected_version = _expected_version(expected_version)
        if status not in _ACTION_TRANSITIONS:
            raise RepositoryValidationError("account action status is unsupported")
        if gate_result_id is not None:
            gate_result_id = _gate_order_id("gate_result_id", gate_result_id)
        if error_code is not None:
            error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            action = session.get(AccountActionJournal, action_id)
            if action is None:
                raise RepositoryNotFound("account action was not found")
            if action.version != expected_version:
                raise StateConflict("account action version is stale")
            if action.status == "prepared" and (
                gate_result_id is not None or error_code is not None
            ):
                raise StateConflict(
                    "prepared account action cannot accept result metadata"
                )
            if action.status == "prepared" and status == "dispatching":
                raise StateConflict(
                    "prepared account actions require begin_account_action_dispatch"
                )
            if status == "confirmed":
                raise StateConflict(
                    "account action confirmation requires validated exchange state"
                )
            next_gate_result_id, result_changed = _bind_optional_metadata(
                action.gate_result_id,
                gate_result_id,
                "account action Gate result ID conflicts",
            )
            next_error_code, error_changed = _bind_optional_metadata(
                action.error_code,
                error_code,
                "account action error code conflicts",
            )
            if status == action.status:
                if result_changed or error_changed:
                    action.gate_result_id = next_gate_result_id
                    action.error_code = next_error_code
                    action.version += 1
                    action.updated_at = now
                return self._detach(session, action)
            if status not in _ACTION_TRANSITIONS[action.status]:
                raise StateConflict("account action status transition is forbidden")
            action.status = status
            action.gate_result_id = next_gate_result_id
            action.error_code = next_error_code
            action.version += 1
            action.updated_at = now
            return self._detach(session, action)

    def prepare_intent(
        self,
        run_id: int,
        side: str,
        kind: str,
        idempotency_key: str,
        payload: object,
    ) -> ExecutionIntent:
        run_id = _positive_int("run_id", run_id)
        side = _side(side)
        kind = _bounded_text("kind", kind, maximum=48)
        if kind in _SPECIALIZED_INTENT_KINDS:
            raise RepositoryValidationError(
                "specialized execution intents require their atomic preparation API"
            )
        idempotency_key = _bounded_text(
            "idempotency_key", idempotency_key, maximum=160
        )
        if idempotency_key.startswith(INTERNAL_IDEMPOTENCY_PREFIX):
            raise RepositoryValidationError("idempotency_key uses a reserved internal prefix")
        payload_json = _canonical_json_object("intent payload", payload)
        now = self._now()
        with self._transaction() as session:
            if session.get(StrategyRun, run_id) is None:
                raise RepositoryNotFound("strategy run was not found")
            existing = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == idempotency_key
                )
            )
            if existing is not None:
                supplied = (run_id, side, kind, payload_json)
                persisted = (
                    existing.run_id,
                    existing.side,
                    existing.kind,
                    existing.payload_json,
                )
                if supplied != persisted:
                    raise IdempotencyConflict("idempotency key content conflicts")
                return self._detach(session, existing)
            intent = ExecutionIntent(
                run_id=run_id,
                side=side,
                kind=kind,
                idempotency_key=idempotency_key,
                payload_json=payload_json,
                created_at=now,
                updated_at=now,
            )
            session.add(intent)
            return self._detach(session, intent)

    def mark_intent_submitted(
        self, intent_id: int, gate_order_id: str
    ) -> ExecutionIntent:
        intent_id = _positive_int("intent_id", intent_id)
        with self._transaction(immediate=False) as session:
            intent = session.get(ExecutionIntent, intent_id)
            if intent is None:
                raise RepositoryNotFound("execution intent was not found")
            version = intent.version
        return self.transition_intent(
            intent_id,
            "submitted",
            expected_version=version,
            gate_order_id=gate_order_id,
        )

    def transition_intent(
        self,
        intent_id: int,
        status: str,
        *,
        expected_version: int,
        gate_order_id: str | None = None,
        error_code: str | None = None,
    ) -> ExecutionIntent:
        intent_id = _positive_int("intent_id", intent_id)
        expected_version = _expected_version(expected_version)
        if status not in _INTENT_TRANSITIONS:
            raise RepositoryValidationError("execution intent status is unsupported")
        if gate_order_id is not None:
            gate_order_id = _gate_order_id("gate_order_id", gate_order_id)
        if error_code is not None:
            error_code = _bounded_text("error_code", error_code, maximum=120)
        now = self._now()
        with self._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            if intent is None:
                raise RepositoryNotFound("execution intent was not found")
            if intent.managed_order_id is not None:
                order = session.get(ManagedOrder, intent.managed_order_id)
                if order is None:
                    raise StateConflict("execution intent managed-order link is missing")
                _require_intent_order_link(intent, order)
                expected_order_kind = {
                    "create_ordinary": "ordinary",
                    "cancel_ordinary": "ordinary",
                    "create_price_triggered": "price_triggered",
                    "cancel_price_triggered": "price_triggered",
                }.get(intent.kind)
                try:
                    payload = json.loads(intent.payload_json)
                except (TypeError, ValueError):
                    raise StateConflict(
                        "specialized intent managed-order payload is invalid"
                    ) from None
                if (
                    expected_order_kind is None
                    or not isinstance(payload, dict)
                    or payload.get("managed_order_id") != order.id
                    or intent.run_id != order.run_id
                    or intent.side != order.side
                    or order.kind != expected_order_kind
                ):
                    raise StateConflict(
                        "specialized intent managed-order link conflicts"
                    )
            if intent.version != expected_version:
                raise StateConflict("execution intent version is stale")
            if intent.status == "prepared" and (
                gate_order_id is not None or error_code is not None
            ):
                raise StateConflict(
                    "prepared execution intent cannot accept result metadata"
                )
            next_gate_order_id, order_changed = _bind_optional_metadata(
                intent.gate_order_id,
                gate_order_id,
                "intent is bound to another Gate order",
            )
            next_error_code, error_changed = _bind_optional_metadata(
                intent.error_code,
                error_code,
                "intent error code conflicts",
            )
            if status == intent.status:
                if order_changed or error_changed:
                    intent.gate_order_id = next_gate_order_id
                    if order_changed:
                        intent.gate_order_id_format_version = 1
                    intent.error_code = next_error_code
                    intent.version += 1
                    intent.updated_at = now
                return self._detach(session, intent)
            if status not in _INTENT_TRANSITIONS[intent.status]:
                raise StateConflict("execution intent status transition is forbidden")
            intent.status = status
            intent.gate_order_id = next_gate_order_id
            if order_changed:
                intent.gate_order_id_format_version = 1
            intent.error_code = next_error_code
            intent.version += 1
            intent.updated_at = now
            return self._detach(session, intent)

    def record_fill(
        self,
        side_cycle_id: int,
        managed_order_id: int,
        gate_trade_id: str,
        layer_no: int,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
        *,
        occurred_at: datetime,
    ) -> ExecutionFill:
        values = _validated_fill_values(
            side_cycle_id,
            managed_order_id,
            gate_trade_id,
            layer_no,
            quantity,
            price,
            fee,
            occurred_at,
        )
        now = self._now()
        with self._transaction() as session:
            fill = self._record_fill_in_session(session, values, now)
            return self._detach(session, fill)

    def inspect_fill_recovery(
        self, api_connection_id: int, settle: str
    ) -> FillRecoveryInspection:
        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        settle = _settle(settle)
        with self._transaction(immediate=False) as session:
            connection = session.get(ApiConnection, api_connection_id)
            if (
                connection is None
                or connection.purpose != "trading"
                or connection.status != "valid"
            ):
                raise StateConflict("fill recovery connection is invalid")
            identity = _account_identity(connection.account_identity)
            allowed_contracts = parse_allowed_contracts(
                connection.allowed_contracts_json
            )
            namespace = execution_source_namespace(
                connection.environment, identity, settle
            )
            managed_contracts = set(
                session.scalars(
                    select(AccountContractExecutionLease.contract).where(
                        AccountContractExecutionLease.environment
                        == connection.environment,
                        AccountContractExecutionLease.account_identity == identity,
                        AccountContractExecutionLease.settle == settle,
                    )
                    .order_by(AccountContractExecutionLease.contract)
                    .limit(MAX_ACCOUNT_CONTRACT_REGISTRY_READ)
                ).all()
            )
            if not managed_contracts <= set(allowed_contracts):
                raise StateConflict(
                    "fill recovery connection allowlist does not cover all managed contracts"
                )
            for managed_contract in managed_contracts:
                self._assert_execution_scope(
                    environment=connection.environment,
                    contract=managed_contract,
                )
            common_filter = (
                ManagedOrder.source_namespace == namespace,
                StrategyRun.source_namespace == namespace,
                StrategyRun.settle == settle,
            )
            ordinary_active_rows = session.execute(
                select(ManagedOrder, StrategyRun)
                .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
                .where(
                    *common_filter,
                    text(_UNRESOLVED_MANAGED_ORDER_SQL),
                    ManagedOrder.gate_order_id.is_not(None),
                )
                .limit(101)
            ).all()
            ordinary_terminal_rows = session.execute(
                select(ManagedOrder, StrategyRun)
                .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
                .where(
                    *common_filter,
                    text(_TERMINAL_FILL_DEFICIT_SQL),
                    ManagedOrder.gate_order_id.is_not(None),
                )
                .limit(101)
            ).all()
            price_active_rows = session.execute(
                select(ManagedOrder, StrategyRun)
                .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
                .where(
                    *common_filter,
                    text(_UNRESOLVED_MANAGED_ORDER_SQL),
                    ManagedOrder.gate_price_order_id.is_not(None),
                )
                .limit(101)
            ).all()
            price_terminal_rows = session.execute(
                select(ManagedOrder, StrategyRun)
                .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
                .where(
                    *common_filter,
                    text(_TERMINAL_FILL_DEFICIT_SQL),
                    ManagedOrder.gate_price_order_id.is_not(None),
                )
                .limit(101)
            ).all()
            ordinary_rows = (*ordinary_active_rows, *ordinary_terminal_rows)
            price_rows = (*price_active_rows, *price_terminal_rows)
            rows_by_id = {
                order.id: (order, run)
                for order, run in (*ordinary_rows, *price_rows)
            }
            if (
                len(ordinary_active_rows) > 100
                or len(ordinary_terminal_rows) > 100
                or len(price_active_rows) > 100
                or len(price_terminal_rows) > 100
                or len(rows_by_id) > 100
            ):
                raise StateConflict(
                    "fill recovery unresolved-order set exceeds its bounded limit"
                )
            rows = [rows_by_id[order_id] for order_id in sorted(rows_by_id)]
            earliest_linked_order_at = min(
                (
                    order.created_at
                    for order, _run in rows
                    if order.gate_order_id is not None
                ),
                default=None,
            )
            intents_by_order = _prefetch_specialized_create_intents(
                session, [order for order, _run in rows]
            )
            bindings: list[ManagedFillOrderBinding] = []
            for order, run in rows:
                self._assert_execution_scope(
                    environment=run.environment, contract=run.contract
                )
                if (
                    run.environment != connection.environment
                    or _CLIENT_TAG_RE.fullmatch(order.client_tag) is None
                    or order.purpose
                    not in {
                        "initial",
                        "replenishment",
                        "base_refill",
                        "take_profit",
                        "cross_take_profit",
                        "emergency_close",
                    }
                ):
                    raise StateConflict("fill recovery order identity conflicts")
                intent = _validate_specialized_create_intent_candidates(
                    order,
                    intents_by_order[order.id],
                    required=True,
                    price_stage=(
                        "child"
                        if order.kind == "price_triggered"
                        and order.gate_order_id is not None
                        else None
                    ),
                )
                layer_no = order.layer_no
                if layer_no is None:
                    if order.purpose == "replenishment":
                        raise StateConflict("replenishment fill layer is unresolved")
                    layer_no = 0
                quantity = _ordinary_quantity(order.requested_quantity)
                sign = (
                    -1
                    if (order.side == "short") != order.reduce_only
                    else 1
                )
                signed_size = (
                    0
                    if order.dynamic_full_close
                    else int(quantity) * sign
                )
                bindings.append(
                    ManagedFillOrderBinding(
                        managed_order_id=order.id,
                        managed_order_version=order.version,
                        side_cycle_id=order.side_cycle_id,
                        source_namespace=namespace,
                        settle=settle,
                        contract=_contract(run.contract),
                        gate_order_id=(
                            None
                            if order.gate_order_id is None
                            else _gate_order_id("gate_order_id", order.gate_order_id)
                        ),
                        gate_price_order_id=(
                            None
                            if order.gate_price_order_id is None
                            else _gate_order_id(
                                "gate_price_order_id", order.gate_price_order_id
                            )
                        ),
                        client_tag=order.client_tag,
                        kind=order.kind,
                        side=_side(order.side),
                        purpose=order.purpose,
                        reduce_only=order.reduce_only,
                        layer_no=layer_no,
                        requested_quantity=_canonical_positive_decimal(
                            "requested_quantity", order.requested_quantity
                        ),
                        signed_size=signed_size,
                        status=order.status,
                        created_at=order.created_at,
                        create_intent_id=intent.id,
                        create_intent_version=intent.version,
                        create_intent_status=intent.status,
                        create_intent_gate_order_id=_gate_order_id(
                            "create_intent_gate_order_id", intent.gate_order_id
                        ),
                    )
                )
            watermark = session.scalar(
                select(FillWatermark).where(
                    FillWatermark.source_namespace == namespace,
                    FillWatermark.settle == settle,
                )
            )
            return FillRecoveryInspection(
                source_namespace=namespace,
                settle=settle,
                allowed_contracts=allowed_contracts,
                watermark=None if watermark is None else self._detach(session, watermark),
                orders=tuple(bindings),
                earliest_linked_order_at=earliest_linked_order_at,
            )

    def resolve_fill_order_bindings(
        self,
        api_connection_id: int,
        settle: str,
        gate_order_ids: list[str],
    ) -> tuple[ManagedFillOrderBinding, ...]:
        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        settle = _settle(settle)
        if type(gate_order_ids) is not list or len(gate_order_ids) > 10_000:
            raise RepositoryValidationError("gate_order_ids must be a bounded list")
        canonical_ids = tuple(
            _gate_order_id("gate_order_id", value) for value in gate_order_ids
        )
        if len(canonical_ids) != len(set(canonical_ids)):
            raise RepositoryValidationError("gate_order_ids contains duplicates")
        if not canonical_ids:
            return ()
        with self._transaction(immediate=False) as session:
            connection = session.get(ApiConnection, api_connection_id)
            if (
                connection is None
                or connection.purpose != "trading"
                or connection.status != "valid"
            ):
                raise StateConflict("fill recovery connection is invalid")
            identity = _account_identity(connection.account_identity)
            allowed_contracts = parse_allowed_contracts(
                connection.allowed_contracts_json
            )
            namespace = execution_source_namespace(
                connection.environment, identity, settle
            )
            rows = list(
                session.execute(
                    select(ManagedOrder, StrategyRun)
                    .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
                    .where(
                        ManagedOrder.source_namespace == namespace,
                        ManagedOrder.gate_order_id.in_(canonical_ids),
                        StrategyRun.source_namespace == namespace,
                        StrategyRun.settle == settle,
                        StrategyRun.contract.in_(allowed_contracts),
                    )
                    .order_by(ManagedOrder.id)
                    .limit(len(canonical_ids) + 1)
                ).all()
            )
            if len(rows) > len(canonical_ids):
                raise StateConflict("fill order identity is not unique")
            intents_by_order = _prefetch_specialized_create_intents(
                session, [order for order, _run in rows]
            )
            bindings: list[ManagedFillOrderBinding] = []
            for order, run in rows:
                self._assert_execution_scope(
                    environment=run.environment, contract=run.contract
                )
                if run.environment != connection.environment:
                    raise StateConflict("fill recovery order identity conflicts")
                intent = _validate_specialized_create_intent_candidates(
                    order,
                    intents_by_order[order.id],
                    required=True,
                    price_stage="child" if order.kind == "price_triggered" else None,
                )
                if order.kind == "price_triggered":
                    if (
                        order.gate_price_order_id is None
                        or intent.status != "confirmed"
                        or intent.gate_order_id != order.gate_price_order_id
                    ):
                        raise StateConflict(
                            "price fill parent-to-child provenance conflicts"
                        )
                layer_no = order.layer_no
                if layer_no is None:
                    if order.purpose == "replenishment":
                        raise StateConflict("replenishment fill layer is unresolved")
                    layer_no = 0
                bindings.append(
                    ManagedFillOrderBinding(
                        managed_order_id=order.id,
                        managed_order_version=order.version,
                        side_cycle_id=order.side_cycle_id,
                        source_namespace=namespace,
                        settle=settle,
                        contract=_contract(run.contract),
                        gate_order_id=_gate_order_id(
                            "gate_order_id", order.gate_order_id
                        ),
                        gate_price_order_id=(
                            None
                            if order.gate_price_order_id is None
                            else _gate_order_id(
                                "gate_price_order_id", order.gate_price_order_id
                            )
                        ),
                        client_tag=order.client_tag,
                        kind=order.kind,
                        side=_side(order.side),
                        purpose=order.purpose,
                        reduce_only=order.reduce_only,
                        layer_no=layer_no,
                        requested_quantity=_canonical_positive_decimal(
                            "requested_quantity", order.requested_quantity
                        ),
                        signed_size=(
                            0
                            if order.dynamic_full_close
                            else int(_ordinary_quantity(order.requested_quantity))
                            * (
                                -1
                                if (order.side == "short") != order.reduce_only
                                else 1
                            )
                        ),
                        status=order.status,
                        created_at=order.created_at,
                        create_intent_id=intent.id,
                        create_intent_version=intent.version,
                        create_intent_status=intent.status,
                        create_intent_gate_order_id=_gate_order_id(
                            "create_intent_gate_order_id", intent.gate_order_id
                        ),
                    )
                )
            return tuple(bindings)

    def _prepare_fill_batch_context(
        self,
        session: Session,
        namespace: str,
        validated: list[
            tuple[int, int, str, int, Decimal, Decimal, Decimal, datetime]
        ],
    ) -> _FillBatchContext:
        order_ids = sorted({values[1] for values in validated})
        trade_ids = sorted({values[2] for values in validated}, key=int)
        orders_by_id: dict[int, ManagedOrder] = {}
        for offset in range(0, len(order_ids), SQLITE_IN_CHUNK):
            for order in session.scalars(
                select(ManagedOrder).where(
                    ManagedOrder.id.in_(
                        order_ids[offset : offset + SQLITE_IN_CHUNK]
                    )
                )
            ).all():
                orders_by_id[order.id] = order
        if set(orders_by_id) != set(order_ids):
            raise RepositoryNotFound("managed order was not found")
        if any(
            order.source_namespace != namespace for order in orders_by_id.values()
        ):
            raise FillConflict("fill belongs to another execution source")

        cycle_ids = sorted({order.side_cycle_id for order in orders_by_id.values()})
        cycles_by_id: dict[int, SideCycle] = {}
        for offset in range(0, len(cycle_ids), SQLITE_IN_CHUNK):
            for cycle in session.scalars(
                select(SideCycle).where(
                    SideCycle.id.in_(
                        cycle_ids[offset : offset + SQLITE_IN_CHUNK]
                    )
                )
            ).all():
                cycles_by_id[cycle.id] = cycle
        if set(cycles_by_id) != set(cycle_ids):
            raise RepositoryNotFound("side cycle was not found")

        existing_by_trade_id: dict[str, ExecutionFill] = {}
        for offset in range(0, len(trade_ids), SQLITE_IN_CHUNK):
            existing = session.scalars(
                select(ExecutionFill).where(
                    ExecutionFill.source_namespace == namespace,
                    ExecutionFill.gate_trade_id.in_(
                        trade_ids[offset : offset + SQLITE_IN_CHUNK]
                    ),
                )
            ).all()
            existing_by_trade_id.update(
                {fill.gate_trade_id: fill for fill in existing}
            )

        batches_by_order: dict[int, VirtualBatch] = {}
        for offset in range(0, len(order_ids), SQLITE_IN_CHUNK):
            batches = session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.source_order_id.in_(
                        order_ids[offset : offset + SQLITE_IN_CHUNK]
                    )
                )
            ).all()
            batches_by_order.update(
                {batch.source_order_id: batch for batch in batches}
            )

        new_order_ids = sorted(
            {
                values[1]
                for values in validated
                if values[2] not in existing_by_trade_id
            }
        )
        remaining_history_budget = MAX_BATCH_PRIOR_FILL_ROWS
        history_counts: Counter[int] = Counter()
        for offset in range(0, len(new_order_ids), SQLITE_IN_CHUNK):
            prior_order_ids = list(
                session.scalars(
                    select(ExecutionFill.managed_order_id)
                    .where(
                        ExecutionFill.managed_order_id.in_(
                            new_order_ids[offset : offset + SQLITE_IN_CHUNK]
                        )
                    )
                    .order_by(
                        ExecutionFill.managed_order_id,
                        ExecutionFill.id,
                    )
                    .limit(remaining_history_budget + 1)
                ).all()
            )
            history_counts.update(prior_order_ids)
            if any(
                history_count >= MAX_FILLS_PER_ORDER
                for history_count in history_counts.values()
            ):
                raise FillConflict(
                    "managed order fill history reached its safety limit; pause for manual recovery"
                )
            if len(prior_order_ids) > remaining_history_budget:
                raise FillConflict(
                    "batch fill history reached its safety limit; pause for manual recovery"
                )
            remaining_history_budget -= len(prior_order_ids)
        prior_by_order: dict[int, list[ExecutionFill]] = {
            order_id: [] for order_id in new_order_ids
        }
        for offset in range(0, len(new_order_ids), SQLITE_IN_CHUNK):
            prior_fills = session.scalars(
                select(ExecutionFill)
                .where(
                    ExecutionFill.managed_order_id.in_(
                        new_order_ids[offset : offset + SQLITE_IN_CHUNK]
                    )
                )
                .order_by(ExecutionFill.managed_order_id, ExecutionFill.id)
            ).all()
            for fill in prior_fills:
                prior_by_order[fill.managed_order_id].append(fill)
        aggregates_by_order: dict[int, _FillOrderAggregate] = {}
        for order_id, prior_fills in prior_by_order.items():
            if len(prior_fills) >= MAX_FILLS_PER_ORDER:
                raise FillConflict(
                    "managed order fill history reached its safety limit; pause for manual recovery"
                )
            prior_quantity = sum(
                (Fraction(fill.quantity) for fill in prior_fills), Fraction(0)
            )
            if prior_quantity != Fraction(orders_by_id[order_id].filled_quantity):
                raise StateConflict(
                    "managed order fill total disagrees with persisted fills"
                )
            aggregates_by_order[order_id] = _FillOrderAggregate(
                fill_count=len(prior_fills),
                quantity=prior_quantity,
                weighted_value=sum(
                    (
                        Fraction(fill.quantity) * Fraction(fill.price)
                        for fill in prior_fills
                    ),
                    Fraction(0),
                ),
            )

        intents_by_order = _prefetch_specialized_create_intents(
            session, list(orders_by_id.values())
        )
        batch_cycle_ids = sorted(
            {
                orders_by_id[order_id].side_cycle_id
                for order_id in new_order_ids
                if not orders_by_id[order_id].reduce_only
            }
        )
        cycle_batches: dict[int, list[VirtualBatch]] = {
            cycle_id: [] for cycle_id in batch_cycle_ids
        }
        for offset in range(0, len(batch_cycle_ids), SQLITE_IN_CHUNK):
            batches = session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.side_cycle_id.in_(
                        batch_cycle_ids[offset : offset + SQLITE_IN_CHUNK]
                    )
                )
            ).all()
            for batch in batches:
                cycle_batches[batch.side_cycle_id].append(batch)
                batches_by_order[batch.source_order_id] = batch
        return _FillBatchContext(
            orders_by_id=orders_by_id,
            cycles_by_id=cycles_by_id,
            intents_by_order=intents_by_order,
            existing_by_trade_id=existing_by_trade_id,
            batches_by_order=batches_by_order,
            cycle_batches=cycle_batches,
            aggregates_by_order=aggregates_by_order,
            resequence_cycle_ids=set(),
        )

    def _record_fill_in_session(
        self,
        session: Session,
        values: tuple[int, int, str, int, Decimal, Decimal, Decimal, datetime],
        now: datetime,
        batch_context: _FillBatchContext | None = None,
    ) -> ExecutionFill:
        (
            side_cycle_id,
            managed_order_id,
            trade_id,
            layer_no,
            quantity,
            price,
            fee,
            occurred_at,
        ) = values
        cycle = (
            session.get(SideCycle, side_cycle_id)
            if batch_context is None
            else batch_context.cycles_by_id.get(side_cycle_id)
        )
        order = (
            session.get(ManagedOrder, managed_order_id)
            if batch_context is None
            else batch_context.orders_by_id.get(managed_order_id)
        )
        if cycle is None or order is None:
            raise RepositoryNotFound("side cycle or managed order was not found")
        if (
            order.side_cycle_id != cycle.id
            or order.run_id != cycle.run_id
            or order.side != cycle.side
        ):
            raise StateConflict("managed order does not belong to the side cycle")
        if order.kind == "price_triggered":
            try:
                create_intent = (
                    _specialized_create_intent_for_order(
                        session, order, required=True, price_stage="child"
                    )
                    if batch_context is None
                    else _validate_specialized_create_intent_candidates(
                        order,
                        batch_context.intents_by_order[order.id],
                        required=True,
                        price_stage="child",
                    )
                )
            except StateConflict as error:
                raise FillConflict(
                    "price-triggered child fill create provenance conflicts"
                ) from error
            if (
                order.gate_price_order_id is None
                or order.gate_order_id is None
                or order.status
                not in {"submitted", "open", "partially_filled", "filled", "canceled"}
                or create_intent.status != "confirmed"
                or create_intent.gate_order_id != order.gate_price_order_id
            ):
                raise FillConflict(
                    "price-triggered fill requires confirmed parent-to-child provenance"
                )
        if order.dynamic_full_close and order.terminal_fill_quantity is None:
            raise FillConflict(
                "dynamic full-close fills require an exchange-confirmed terminal cap"
            )
        expects_reduce_only = order.purpose in {
            "take_profit", "cross_take_profit", "emergency_close"
        }
        if order.reduce_only != expects_reduce_only:
            raise StateConflict("managed order purpose conflicts with reduce-only state")
        if order.layer_no is None:
            if order.purpose == "initial" and layer_no != 0:
                raise FillConflict("initial fills must use layer zero")
            if order.purpose == "replenishment" and layer_no == 0:
                raise FillConflict("replenishment fills must use layers 1 through 30")
            order.layer_no = layer_no
        elif order.layer_no != layer_no:
            raise FillConflict("fill layer conflicts with the managed order")

        existing = (
            session.scalar(
                select(ExecutionFill).where(
                    ExecutionFill.source_namespace == order.source_namespace,
                    ExecutionFill.gate_trade_id == trade_id,
                )
            )
            if batch_context is None
            else batch_context.existing_by_trade_id.get(trade_id)
        )
        if existing is not None:
            batch = (
                session.scalar(
                    select(VirtualBatch).where(
                        VirtualBatch.source_order_id == existing.managed_order_id
                    )
                )
                if batch_context is None
                else batch_context.batches_by_order.get(existing.managed_order_id)
            )
            existing_layer = batch.layer_no if batch is not None else order.layer_no
            supplied = (
                managed_order_id,
                quantity,
                price,
                fee,
                layer_no,
                occurred_at,
            )
            persisted = (
                existing.managed_order_id,
                existing.quantity,
                existing.price,
                existing.fee,
                existing_layer,
                existing.occurred_at,
            )
            if supplied != persisted:
                raise FillConflict("Gate trade ID content conflicts")
            return existing

        if (
            order.status in {"filled", "canceled"}
            and order.terminal_fill_quantity is None
        ):
            raise FillConflict("terminal order is missing terminal fill quantity")

        previous_quantity = order.filled_quantity
        total_quantity = _exact_sum("filled quantity", previous_quantity, quantity)
        fill_limit = (
            order.terminal_fill_quantity
            if order.terminal_fill_quantity is not None
            else order.requested_quantity
        )
        if total_quantity > fill_limit:
            if order.terminal_fill_quantity is not None:
                raise FillConflict("fill exceeds terminal fill quantity")
            raise FillConflict("fill exceeds requested quantity")
        if batch_context is None:
            prior_fills = list(
                session.scalars(
                    select(ExecutionFill)
                    .where(ExecutionFill.managed_order_id == managed_order_id)
                    .order_by(ExecutionFill.id)
                    .limit(MAX_FILLS_PER_ORDER)
                ).all()
            )
            if len(prior_fills) >= MAX_FILLS_PER_ORDER:
                raise FillConflict(
                    "managed order fill history reached its safety limit; pause for manual recovery"
                )
            prior_quantity = sum(
                (Fraction(item.quantity) for item in prior_fills), Fraction(0)
            )
            if prior_quantity != Fraction(previous_quantity):
                raise StateConflict(
                    "managed order fill total disagrees with persisted fills"
                )
            weighted_value = sum(
                (
                    Fraction(item.quantity) * Fraction(item.price)
                    for item in prior_fills
                ),
                Fraction(quantity) * Fraction(price),
            )
        else:
            aggregate = batch_context.aggregates_by_order[managed_order_id]
            if aggregate.fill_count >= MAX_FILLS_PER_ORDER:
                raise FillConflict(
                    "managed order fill history reached its safety limit; pause for manual recovery"
                )
            if aggregate.quantity != Fraction(previous_quantity):
                raise StateConflict(
                    "managed order fill total disagrees with persisted fills"
                )
            weighted_value = (
                aggregate.weighted_value
                + Fraction(quantity) * Fraction(price)
            )
        average_price = _rounded_average(weighted_value / Fraction(total_quantity))
        target_status = (
            "filled" if total_quantity == order.requested_quantity else "partially_filled"
        )
        preserve_terminal_status = order.status in {"filled", "canceled"}
        if order.status == "failed" or (
            not preserve_terminal_status
            and target_status != order.status
            and target_status not in _ORDER_TRANSITIONS[order.status]
        ):
            raise StateConflict("fill cannot bypass the managed order state machine")
        fill = ExecutionFill(
            managed_order_id=managed_order_id,
            source_namespace=order.source_namespace,
            gate_trade_id=trade_id,
            quantity=quantity,
            price=price,
            fee=fee,
            occurred_at=occurred_at,
            created_at=now,
        )
        session.add(fill)
        if batch_context is not None:
            batch_context.existing_by_trade_id[trade_id] = fill
            aggregate.fill_count += 1
            aggregate.quantity = Fraction(total_quantity)
            aggregate.weighted_value = weighted_value
        order.filled_quantity = total_quantity
        order.average_fill_price = average_price
        if not preserve_terminal_status:
            order.status = target_status
            if target_status == "filled":
                order.terminal_fill_quantity = _terminal_fill_quantity(
                    order, "filled", order.requested_quantity
                )
        order.version += 1
        order.updated_at = now

        if not order.reduce_only and order.purpose != "base_refill":
            batch = (
                session.scalar(
                    select(VirtualBatch).where(
                        VirtualBatch.source_order_id == managed_order_id
                    )
                )
                if batch_context is None
                else batch_context.batches_by_order.get(managed_order_id)
            )
            needs_resequence = False
            if batch is None:
                if batch_context is None:
                    existing_active_batch_count, maximum_sequence = session.execute(
                        select(
                            func.count(VirtualBatch.id).filter(
                                VirtualBatch.remaining_quantity > Decimal("0")
                            ),
                            func.max(VirtualBatch.sequence_no),
                        ).where(VirtualBatch.side_cycle_id == side_cycle_id)
                    ).one()
                else:
                    cycle_batches = batch_context.cycle_batches[side_cycle_id]
                    existing_active_batch_count = _active_virtual_batch_count(
                        cycle_batches
                    )
                    maximum_sequence = max(
                        (item.sequence_no for item in cycle_batches), default=0
                    )
                if existing_active_batch_count >= MAX_ACTIVE_BATCHES:
                    raise FillConflict("side cycle reached its virtual batch safety limit")
                sequence_no = (maximum_sequence or 0) + 1
                if sequence_no > MAX_INT64:
                    raise StateConflict("virtual batch sequence space is exhausted")
                batch = VirtualBatch(
                    side_cycle_id=side_cycle_id,
                    sequence_no=sequence_no,
                    layer_no=layer_no,
                    source_order_id=managed_order_id,
                    original_quantity=quantity,
                    remaining_quantity=quantity,
                    average_price=price,
                    opened_at=occurred_at,
                )
                session.add(batch)
                if batch_context is not None:
                    batch_context.batches_by_order[managed_order_id] = batch
                    batch_context.cycle_batches[side_cycle_id].append(batch)
                needs_resequence = True
            else:
                batch.original_quantity = _exact_sum(
                    "batch original quantity", batch.original_quantity, quantity
                )
                batch.remaining_quantity = _exact_sum(
                    "batch remaining quantity", batch.remaining_quantity, quantity
                )
                batch.average_price = average_price
                if occurred_at < batch.opened_at:
                    batch.opened_at = occurred_at
                    needs_resequence = True
            if needs_resequence:
                if batch_context is None:
                    session.flush()
                    self._resequence_batches(session, side_cycle_id)
                else:
                    batch_context.resequence_cycle_ids.add(side_cycle_id)
        return fill

    def ingest_fill_batch(
        self,
        source_namespace: str,
        settle: str,
        fills: list[dict[str, object]],
        *,
        complete_through: datetime,
        overlap_window_version: int,
        truncated: bool = False,
        authorities: dict[int, ManagedFillOrderBinding] | None = None,
    ) -> tuple[tuple[ExecutionFill, ...], FillWatermark]:
        namespace = _source_namespace(source_namespace)
        settle = _settle(settle)
        complete_through = _aware_utc_datetime(
            "complete_through", complete_through
        )
        overlap_window_version = _positive_int(
            "overlap_window_version", overlap_window_version
        )
        if type(truncated) is not bool:
            raise RepositoryValidationError("truncated must be a boolean")
        if truncated:
            raise StateConflict("truncated fill batches cannot advance a watermark")
        if type(fills) is not list or len(fills) > 10_000:
            raise RepositoryValidationError("fills must be a bounded list")
        if authorities is not None and (
            type(authorities) is not dict
            or any(
                type(managed_order_id) is not int
                or not isinstance(authority, ManagedFillOrderBinding)
                or authority.managed_order_id != managed_order_id
                for managed_order_id, authority in authorities.items()
            )
        ):
            raise RepositoryValidationError("fill authorities are invalid")
        required_keys = {
            "side_cycle_id",
            "managed_order_id",
            "gate_trade_id",
            "layer_no",
            "quantity",
            "price",
            "fee",
            "occurred_at",
        }
        validated: list[
            tuple[int, int, str, int, Decimal, Decimal, Decimal, datetime]
        ] = []
        seen_trade_ids: set[str] = set()
        for item in fills:
            if type(item) is not dict or set(item) != required_keys:
                raise RepositoryValidationError("fill batch item shape is invalid")
            values = _validated_fill_values(
                item["side_cycle_id"],
                item["managed_order_id"],
                item["gate_trade_id"],
                item["layer_no"],
                item["quantity"],
                item["price"],
                item["fee"],
                item["occurred_at"],
            )
            if values[2] in seen_trade_ids:
                raise RepositoryValidationError("fill batch repeats a Gate trade ID")
            seen_trade_ids.add(values[2])
            validated.append(values)
        if any(values[7] > complete_through for values in validated):
            raise StateConflict("fill occurred after complete_through")
        batch_last_gate_trade_id = max(
            (values[2] for values in validated), key=int, default=None
        )

        now = self._now()
        with self._transaction() as session:
            if authorities is not None:
                expected_order_ids = {values[1] for values in validated}
                authority_order_ids = set(authorities)
                if not expected_order_ids <= authority_order_ids:
                    raise StateConflict("fill authority coverage is incomplete")
                rows: list[tuple[ManagedOrder, StrategyRun]] = []
                ordered_ids = sorted(authority_order_ids)
                for offset in range(0, len(ordered_ids), SQLITE_IN_CHUNK):
                    rows.extend(
                        session.execute(
                            select(ManagedOrder, StrategyRun)
                            .join(
                                StrategyRun,
                                StrategyRun.id == ManagedOrder.run_id,
                            )
                            .where(
                                ManagedOrder.id.in_(
                                    ordered_ids[
                                        offset : offset + SQLITE_IN_CHUNK
                                    ]
                                )
                            )
                        ).all()
                    )
                orders_by_id = {order.id: (order, run) for order, run in rows}
                if set(orders_by_id) != authority_order_ids:
                    raise StateConflict("fill ingest authority order is missing")
                intents_by_order = _prefetch_specialized_create_intents(
                    session, [order for order, _run in rows]
                )
                for managed_order_id, authority in authorities.items():
                    order, run = orders_by_id[managed_order_id]
                    intent = _validate_specialized_create_intent_candidates(
                        order,
                        intents_by_order[managed_order_id],
                        required=True,
                        price_stage=(
                            "child"
                            if order.kind == "price_triggered"
                            and order.gate_order_id is not None
                            else None
                        ),
                    )
                    layer_no = order.layer_no
                    if layer_no is None:
                        layer_no = 0
                    quantity = _ordinary_quantity(order.requested_quantity)
                    signed_size = (
                        0
                        if order.dynamic_full_close
                        else int(quantity)
                        * (
                            -1
                            if (order.side == "short") != order.reduce_only
                            else 1
                        )
                    )
                    current = (
                        order.version,
                        order.side_cycle_id,
                        order.source_namespace,
                        _settle(run.settle),
                        _contract(run.contract),
                        order.gate_order_id,
                        order.gate_price_order_id,
                        order.client_tag,
                        order.kind,
                        order.side,
                        order.purpose,
                        order.reduce_only,
                        layer_no,
                        quantity,
                        signed_size,
                        order.status,
                        intent.id,
                        intent.version,
                        intent.status,
                        intent.gate_order_id,
                    )
                    expected = (
                        authority.managed_order_version,
                        authority.side_cycle_id,
                        authority.source_namespace,
                        authority.settle,
                        authority.contract,
                        authority.gate_order_id,
                        authority.gate_price_order_id,
                        authority.client_tag,
                        authority.kind,
                        authority.side,
                        authority.purpose,
                        authority.reduce_only,
                        authority.layer_no,
                        authority.requested_quantity,
                        authority.signed_size,
                        authority.status,
                        authority.create_intent_id,
                        authority.create_intent_version,
                        authority.create_intent_status,
                        authority.create_intent_gate_order_id,
                    )
                    if current != expected or order.source_namespace != namespace:
                        raise StateConflict("stale fill ingest authority binding")
            batch_context = self._prepare_fill_batch_context(
                session, namespace, validated
            )
            accepted = [
                self._record_fill_in_session(
                    session, values, now, batch_context=batch_context
                )
                for values in validated
            ]
            if batch_context.resequence_cycle_ids:
                session.flush()
                for side_cycle_id in sorted(
                    batch_context.resequence_cycle_ids
                ):
                    self._resequence_preloaded_batches(
                        session,
                        batch_context.cycle_batches[side_cycle_id],
                    )

            watermark = session.scalar(
                select(FillWatermark).where(
                    FillWatermark.source_namespace == namespace,
                    FillWatermark.settle == settle,
                )
            )
            if watermark is None:
                watermark = FillWatermark(
                    source_namespace=namespace,
                    settle=settle,
                    last_gate_time=complete_through,
                    last_gate_trade_id=batch_last_gate_trade_id,
                    overlap_window_version=overlap_window_version,
                    created_at=now,
                    updated_at=now,
                )
                session.add(watermark)
            else:
                if complete_through < watermark.last_gate_time:
                    raise StateConflict("fill watermark cannot move backwards")
                if overlap_window_version < watermark.overlap_window_version:
                    raise StateConflict("fill overlap window version cannot move backwards")
                next_gate_trade_id = watermark.last_gate_trade_id
                if batch_last_gate_trade_id is not None and (
                    next_gate_trade_id is None
                    or int(batch_last_gate_trade_id) > int(next_gate_trade_id)
                ):
                    next_gate_trade_id = batch_last_gate_trade_id
                if (
                    complete_through != watermark.last_gate_time
                    or next_gate_trade_id != watermark.last_gate_trade_id
                    or overlap_window_version != watermark.overlap_window_version
                ):
                    watermark.last_gate_time = complete_through
                    watermark.last_gate_trade_id = next_gate_trade_id
                    watermark.overlap_window_version = overlap_window_version
                    watermark.version += 1
                    watermark.updated_at = now
            session.flush()
            for fill in accepted:
                session.expunge(fill)
            session.expunge(watermark)
            return tuple(accepted), watermark

    @staticmethod
    def _resequence_preloaded_batches(
        session: Session, batches: list[VirtualBatch]
    ) -> None:
        if _active_virtual_batch_count(batches) > MAX_ACTIVE_BATCHES:
            raise StateConflict("side cycle exceeds the virtual batch safety limit")
        ordered = sorted(
            batches,
            key=lambda item: (
                item.opened_at,
                item.source_order_id,
                0 if item.id is None else item.id,
            ),
        )
        if all(
            item.sequence_no == index for index, item in enumerate(ordered, 1)
        ):
            return
        maximum_sequence = max(
            (item.sequence_no for item in batches), default=0
        )
        temporary_start = maximum_sequence + 1
        if temporary_start + len(ordered) - 1 > MAX_INT64:
            raise StateConflict("virtual batch sequence space is exhausted")
        for offset, item in enumerate(ordered):
            item.sequence_no = temporary_start + offset
        session.flush()
        for sequence_no, item in enumerate(ordered, 1):
            item.sequence_no = sequence_no
        session.flush()

    @staticmethod
    def _resequence_batches(session: Session, side_cycle_id: int) -> None:
        batches = list(
            session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.side_cycle_id == side_cycle_id
                )
            ).all()
        )
        if _active_virtual_batch_count(batches) > MAX_ACTIVE_BATCHES:
            raise StateConflict("side cycle exceeds the virtual batch safety limit")
        ordered = sorted(
            batches,
            key=lambda item: (item.opened_at, item.source_order_id, item.id),
        )
        if all(item.sequence_no == index for index, item in enumerate(ordered, 1)):
            return
        maximum_sequence = max((item.sequence_no for item in batches), default=0)
        temporary_start = maximum_sequence + 1
        if temporary_start + len(ordered) - 1 > MAX_INT64:
            raise StateConflict("virtual batch sequence space is exhausted")
        for offset, item in enumerate(ordered):
            item.sequence_no = temporary_start + offset
        session.flush()
        for sequence_no, item in enumerate(ordered, 1):
            item.sequence_no = sequence_no
        session.flush()

    def batch_for_order(self, managed_order_id: int) -> VirtualBatch:
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        with self._transaction(immediate=False) as session:
            batch = session.scalar(
                select(VirtualBatch).where(
                    VirtualBatch.source_order_id == managed_order_id
                )
            )
            if batch is None:
                raise RepositoryNotFound("virtual batch was not found")
            return self._detach(session, batch)

    def allocate_executable_batch_exit(
        self,
        side_cycle_id: int,
        managed_order_id: int,
        filled_quantity: Decimal,
        *,
        size_step: Decimal,
        allow_partial_market_engine: bool = False,
    ) -> ExecutableExitAllocation:
        """Allocate one proven standalone or aggregate take-profit fill once."""

        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        filled_quantity = _canonical_positive_decimal(
            "filled_quantity", filled_quantity
        )
        size_step = _canonical_positive_decimal("size_step", size_step)
        if type(allow_partial_market_engine) is not bool:
            raise RepositoryValidationError(
                "allow_partial_market_engine must be a bool"
            )
        now = self._now()
        with self._transaction() as session:
            cycle = session.get(SideCycle, side_cycle_id)
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            order = session.get(ManagedOrder, managed_order_id)
            if cycle is None or runtime is None or order is None:
                raise RepositoryNotFound(
                    "executable exit cycle, runtime, or order was not found"
                )
            # A terminal snapshot can be committed before its exact fills and
            # apply receipts are recovered after a crash.  The durable binding,
            # not the latest order status, therefore marks unsettled refill
            # work and must prevent rolling-base promotion.
            unresolved_refill = (
                runtime.rolling_base_refill_order_id is not None
            )
            create_intents = list(
                session.scalars(
                    select(ExecutionIntent).where(
                        ExecutionIntent.managed_order_id == order.id,
                        ExecutionIntent.kind.in_(
                            ("create_price_triggered", "create_ordinary")
                        ),
                    )
                ).all()
            )
            positive_terminal_fill = (
                order.terminal_fill_quantity == order.filled_quantity
                and order.filled_quantity > ZERO
                and (
                    (
                        order.status == "filled"
                        and order.filled_quantity == order.requested_quantity
                    )
                    or (
                        order.status == "canceled"
                        and order.filled_quantity < order.requested_quantity
                    )
                )
            )
            positive_partial_fill = (
                allow_partial_market_engine
                and order.status == "partially_filled"
                and order.terminal_fill_quantity is None
                and ZERO < order.filled_quantity < order.requested_quantity
            )
            common_conflict = (
                order.side_cycle_id != cycle.id
                or order.run_id != cycle.run_id
                or order.side != cycle.side
                or order.purpose != "take_profit"
                or not order.reduce_only
                or not (positive_terminal_fill or positive_partial_fill)
                or order.gate_order_id is None
                or filled_quantity != order.filled_quantity
                or len(create_intents) != 1
            )
            intent = create_intents[0] if len(create_intents) == 1 else None
            price_evidence = (
                intent is not None
                and order.kind == "price_triggered"
                and order.gate_price_order_id is not None
                and intent.kind == "create_price_triggered"
                and intent.status == "confirmed"
                and intent.gate_order_id == order.gate_price_order_id
            )
            ordinary_evidence = (
                intent is not None
                and order.kind == "ordinary"
                and order.gate_price_order_id is None
                and intent.kind == "create_ordinary"
                and intent.status
                == ("submitted" if positive_partial_fill else "confirmed")
                and intent.gate_order_id == order.gate_order_id
            )
            if common_conflict or not (price_evidence or ordinary_evidence):
                raise AllocationConflict(
                    "executable aggregate exit evidence conflicts"
                )
            try:
                create_payload = json.loads(intent.payload_json)
            except (TypeError, ValueError):
                raise AllocationConflict(
                    "take-profit allocation metadata is invalid"
                ) from None
            if allow_partial_market_engine:
                try:
                    binding = _market_engine_binding(
                        create_payload.get("market_engine_binding")
                    )
                except (
                    AttributeError,
                    RepositoryValidationError,
                    TypeError,
                    ValueError,
                ):
                    raise AllocationConflict(
                        "market-engine take-profit binding is invalid"
                    ) from None
                if binding["aggregate_plan"] is not None:
                    raise AllocationConflict(
                        "direct market-engine take-profit binding conflicts"
                    )
            allocation_mode = create_payload.get("allocation_mode")
            explicit_allocation_mode = allocation_mode is not None
            if allocation_mode is None:
                allocation_mode = "aggregate"
            if allocation_mode not in {"aggregate", "tail_only"}:
                raise AllocationConflict(
                    "take-profit allocation mode is invalid"
                )
            base_allocation_text = create_payload.get(
                "base_allocation_quantity"
            )
            persisted_base_allocation: Decimal | None = None
            if explicit_allocation_mode:
                try:
                    persisted_base_allocation = Decimal(
                        base_allocation_text
                    )
                except (TypeError, ValueError):
                    raise AllocationConflict(
                        "tail-only allocation metadata is incomplete"
                    ) from None
                if (
                    allocation_mode == "tail_only"
                    and persisted_base_allocation != ZERO
                ) or (
                    allocation_mode == "aggregate"
                    and persisted_base_allocation <= ZERO
                ):
                    raise AllocationConflict(
                        "take-profit base allocation conflicts with its mode"
                    )
            receipt_key = (
                f"repo-grid-exit:{order.source_namespace}:{managed_order_id}"
            )
            receipt = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(VirtualBatch.side_cycle_id == side_cycle_id)
                    .order_by(VirtualBatch.sequence_no)
                ).all()
            )
            if receipt is not None:
                try:
                    payload = json.loads(receipt.payload_json)
                    previous_filled = _canonical_positive_decimal(
                        "previous filled quantity",
                        Decimal(payload["filled_quantity"]),
                    )
                except (TypeError, ValueError):
                    raise AllocationConflict(
                        "executable aggregate exit receipt is invalid"
                    ) from None
                except (KeyError, RepositoryValidationError):
                    raise AllocationConflict(
                        "executable aggregate exit receipt is invalid"
                    ) from None
                if (
                    receipt.run_id != order.run_id
                    or receipt.side != order.side
                    or receipt.kind != "allocate_executable_batch_exit"
                    or receipt.status != "confirmed"
                    or payload.get("managed_order_id") != order.id
                    or payload.get("side_cycle_id") != cycle.id
                    or payload.get("size_step") != str(size_step)
                    or payload.get("mode")
                    not in {"single_batch", "aggregate", "tail_only"}
                ):
                    raise AllocationConflict(
                        "executable aggregate exit receipt conflicts"
                    )
                if filled_quantity < previous_filled:
                    raise AllocationConflict(
                        "executable aggregate exit cumulative fill decreased"
                    )
                if filled_quantity == previous_filled:
                    outcome = self._persist_market_engine_recovery_outcome_in_session(
                        session,
                        intent=intent,
                        order=order,
                        outcome_kind="fill",
                        terminal=positive_terminal_fill,
                    )
                    self._capture_direct_market_engine_fill_receipt_in_session(
                        session,
                        intent=intent,
                        order=order,
                        outcome=outcome,
                    )
                    detached = self._detach_many(session, batches)
                    session.expunge(cycle)
                    session.expunge(runtime)
                    return ExecutableExitAllocation(cycle, runtime, detached)

                by_id = {item.id: item for item in batches}

                def restore(batch_id: object, raw_quantity: object) -> None:
                    try:
                        identity = _positive_int("batch_id", batch_id)
                        quantity = _canonical_positive_decimal(
                            "restored quantity", Decimal(raw_quantity)
                        )
                    except (
                        RepositoryValidationError,
                        TypeError,
                        ValueError,
                    ):
                        raise AllocationConflict(
                            "executable aggregate exit receipt is invalid"
                        ) from None
                    batch = by_id.get(identity)
                    if batch is None:
                        raise AllocationConflict(
                            "executable aggregate exit receipt batch is missing"
                        )
                    batch.remaining_quantity += quantity
                    if batch.remaining_quantity > batch.original_quantity:
                        raise AllocationConflict(
                            "executable aggregate exit receipt over-restores a batch"
                        )

                mode = payload["mode"]
                if mode == "single_batch":
                    restore(payload.get("batch_id"), payload.get("quantity"))
                elif mode == "tail_only":
                    restore(
                        payload.get("tail_batch_id"),
                        payload.get("tail_quantity"),
                    )
                else:
                    allocations = payload.get("base_allocations")
                    if not isinstance(allocations, list):
                        raise AllocationConflict(
                            "executable aggregate exit receipt is invalid"
                        )
                    for allocation in allocations:
                        if not isinstance(allocation, dict):
                            raise AllocationConflict(
                                "executable aggregate exit receipt is invalid"
                            )
                        restore(
                            allocation.get("batch_id"),
                            allocation.get("quantity"),
                        )
                    restore(
                        payload.get("tail_batch_id"),
                        payload.get("tail_quantity"),
                    )
                session.delete(receipt)
                session.flush()

            views = tuple(
                VirtualBatchView(
                    id=batch.id,
                    sequence_no=batch.sequence_no,
                    original_quantity=batch.original_quantity,
                    remaining_quantity=batch.remaining_quantity,
                    average_price=batch.average_price,
                )
                for batch in batches
            )
            by_id = {item.id: item for item in batches}
            active = sorted(
                (item for item in batches if item.remaining_quantity > ZERO),
                key=lambda item: item.sequence_no,
            )
            carry_before = runtime.base_exit_entitlement_carry
            if carry_before != ZERO:
                raise AllocationConflict("retired base exit carry is not zero")
            if active and (
                runtime.rolling_base_batch_id != active[0].id
                or runtime.rolling_base_reference_quantity is None
            ):
                raise AllocationConflict(
                    "rolling base binding conflicts with active batches"
                )
            if len(active) == 1:
                sole = active[0]
                if unresolved_refill:
                    raise AllocationConflict(
                        "take-profit exit conflicts with an unresolved base refill"
                    )
                if order.layer_no != 0 and not (
                    allow_partial_market_engine and order.layer_no == 1
                ):
                    raise AllocationConflict(
                        "take-profit order conflicts with current take-profit mode"
                    )
                if order.requested_quantity != sole.remaining_quantity:
                    raise AllocationConflict(
                        "take-profit order does not match sole remaining batch"
                    )
                sole.remaining_quantity -= filled_quantity
                next_carry = ZERO
                receipt_evidence = {
                    "mode": "single_batch",
                    "batch_id": sole.id,
                    "authorized_quantity": str(order.requested_quantity),
                    "quantity": str(filled_quantity),
                    "average_price": str(sole.average_price),
                    "carry_before": str(carry_before),
                    "carry_after": str(next_carry),
                }
            elif len(active) >= 2:
                try:
                    effective_tail_layer = effective_aggregate_tail_layer(views)
                except (TypeError, ValueError) as error:
                    raise AllocationConflict(
                        "executable aggregate exit cannot be authorized"
                    ) from error
                next_carry = ZERO
                if allocation_mode == "tail_only":
                    tail = active[-1]
                    if order.requested_quantity != tail.remaining_quantity:
                        raise AllocationConflict(
                            "tail-only order does not match newest batch"
                        )
                    tail.remaining_quantity -= filled_quantity
                    receipt_evidence = {
                        "mode": "tail_only",
                        "tail_layer": effective_tail_layer,
                        "tail_batch_id": tail.id,
                        "tail_average_price": str(tail.average_price),
                        "authorized_tail_quantity": str(
                            order.requested_quantity
                        ),
                        "tail_quantity": str(filled_quantity),
                        "actual_quantity": str(filled_quantity),
                        "base_allocations": [],
                        "actual_base_quantity": str(ZERO),
                        "carry_before": str(carry_before),
                        "carry_after": str(next_carry),
                    }
                else:
                    try:
                        aggregate = plan_rounded_aggregate_exit(
                            views,
                            tail_layer=order.layer_no,
                            rolling_base_batch_id=runtime.rolling_base_batch_id,
                            base_reference_quantity=(
                                runtime.rolling_base_reference_quantity
                            ),
                            size_step=size_step,
                        )
                    except (TypeError, ValueError) as error:
                        raise AllocationConflict(
                            "executable aggregate exit cannot be authorized"
                        ) from error
                    if aggregate.actual_quantity != order.requested_quantity:
                        raise AllocationConflict(
                            "take-profit order does not match executable aggregate"
                        )
                    if (
                        persisted_base_allocation is not None
                        and persisted_base_allocation
                        != aggregate.actual_base_quantity
                    ):
                        raise AllocationConflict(
                            "persisted take-profit base allocation conflicts"
                        )
                    rolling_base = by_id.get(runtime.rolling_base_batch_id)
                    rolling_base_exit_quantity = sum(
                        (
                            quantity
                            for batch_id, quantity in aggregate.base_allocations
                            if batch_id == runtime.rolling_base_batch_id
                        ),
                        ZERO,
                    )
                    if unresolved_refill and (
                        rolling_base is None
                        or rolling_base_exit_quantity
                        >= rolling_base.remaining_quantity
                    ):
                        raise AllocationConflict(
                            "take-profit exit conflicts with an unresolved base refill"
                        )
                    tail = by_id.get(aggregate.tail_batch_id)
                    if tail is None or tail.id == aggregate.rolling_base_batch_id:
                        raise AllocationConflict(
                            "executable aggregate requires distinct base and tail"
                        )
                    if aggregate.tail_quantity != tail.remaining_quantity:
                        raise AllocationConflict(
                            "executable aggregate exceeds remaining batch quantity"
                        )
                    for batch_id, quantity in aggregate.base_allocations:
                        allocated_batch = by_id.get(batch_id)
                        if (
                            allocated_batch is None
                            or allocated_batch.id == tail.id
                            or quantity > allocated_batch.remaining_quantity
                        ):
                            raise AllocationConflict(
                                "executable aggregate allocation exceeds real batches"
                            )
                    applied_tail_quantity = min(
                        filled_quantity, aggregate.tail_quantity
                    )
                    remaining_fill = filled_quantity - applied_tail_quantity
                    applied_base_allocations: list[tuple[int, Decimal]] = []
                    for batch_id, quantity in aggregate.base_allocations:
                        if remaining_fill == ZERO:
                            break
                        applied = min(quantity, remaining_fill)
                        by_id[batch_id].remaining_quantity -= applied
                        applied_base_allocations.append((batch_id, applied))
                        remaining_fill -= applied
                    if remaining_fill != ZERO:
                        raise AllocationConflict(
                            "partial executable aggregate exceeds authorization"
                        )
                    tail.remaining_quantity -= applied_tail_quantity
                    actual_base_quantity = filled_quantity - applied_tail_quantity
                    receipt_evidence = {
                        "mode": "aggregate",
                        "tail_layer": aggregate.tail_layer,
                        "rolling_base_batch_id": aggregate.rolling_base_batch_id,
                        "tail_batch_id": tail.id,
                        "tail_average_price": str(tail.average_price),
                        "base_reference_quantity": str(
                            aggregate.base_reference_quantity
                        ),
                        "raw_base_quantity": str(aggregate.raw_base_quantity),
                        "planned_base_quantity": str(
                            aggregate.planned_base_quantity
                        ),
                        "virtual_quantity": str(aggregate.virtual_quantity),
                        "virtual_average_price": str(
                            aggregate.virtual_average_price
                        ),
                        "actual_base_quantity": str(
                            actual_base_quantity
                        ),
                        "authorized_base_allocations": [
                            {
                                "batch_id": batch_id,
                                "quantity": str(quantity),
                                "average_price": str(
                                    by_id[batch_id].average_price
                                ),
                            }
                            for batch_id, quantity in aggregate.base_allocations
                        ],
                        "base_allocations": [
                            {
                                "batch_id": batch_id,
                                "quantity": str(quantity),
                                "average_price": str(by_id[batch_id].average_price),
                            }
                            for batch_id, quantity in applied_base_allocations
                        ],
                        "authorized_tail_quantity": str(
                            aggregate.tail_quantity
                        ),
                        "tail_quantity": str(applied_tail_quantity),
                        "actual_quantity": str(filled_quantity),
                        "carry_before": str(carry_before),
                        "carry_after": str(next_carry),
                    }
            else:
                raise AllocationConflict("take-profit exit has no remaining batch")
            remaining_batches = sorted(
                (item for item in batches if item.remaining_quantity > ZERO),
                key=lambda item: item.sequence_no,
            )
            run = session.get(StrategyRun, cycle.run_id)
            if run is None:
                raise AllocationConflict("strategy run is missing during aggregate exit")
            try:
                snapshot = json.loads(run.config_snapshot_json)
                configured_tiers = tiers_from_snapshot(snapshot)
            except (TypeError, ValueError):
                raise AllocationConflict(
                    "strategy snapshot is invalid during aggregate exit"
                ) from None
            runtime.base_exit_entitlement_carry = next_carry
            if remaining_batches:
                if not any(
                    item.id == runtime.rolling_base_batch_id
                    for item in remaining_batches
                ):
                    promoted = remaining_batches[0]
                    runtime.rolling_base_batch_id = promoted.id
                    runtime.rolling_base_reference_quantity = (
                        promoted.remaining_quantity
                    )
                    runtime.rolling_base_reference_average_price = (
                        promoted.average_price
                    )
                    runtime.rolling_base_refill_order_id = None
                    runtime.rolling_base_reference_version += 1
            else:
                runtime.rolling_base_batch_id = None
                runtime.rolling_base_reference_quantity = None
                runtime.rolling_base_reference_average_price = None
                runtime.rolling_base_refill_order_id = None
                runtime.rolling_base_reference_version += 1
            runtime.replenishment_armed = False
            runtime.replenishment_target_price = None
            runtime.active_tier_snapshot = None
            runtime.take_profit_peak_price = None
            runtime.take_profit_target_price = None
            runtime.last_market_at = None
            runtime.version += 1
            runtime.updated_at = now
            if remaining_batches:
                newest_remaining = remaining_batches[-1]
                cycle.last_fill_price = newest_remaining.average_price
                cycle.next_layer = min(newest_remaining.layer_no + 1, 31)
                cycle.status = "running"
                next_views = tuple(
                    VirtualBatchView(
                        id=item.id,
                        sequence_no=item.sequence_no,
                        original_quantity=item.original_quantity,
                        remaining_quantity=item.remaining_quantity,
                        average_price=item.average_price,
                    )
                    for item in remaining_batches
                )
                if len(remaining_batches) == 1:
                    monitoring_price = next_views[0].average_price
                else:
                    effective_tail_layer = effective_aggregate_tail_layer(next_views)
                    monitoring = plan_rounded_aggregate_exit(
                        next_views,
                        tail_layer=effective_tail_layer,
                        rolling_base_batch_id=runtime.rolling_base_batch_id,
                        base_reference_quantity=(
                            runtime.rolling_base_reference_quantity
                        ),
                        size_step=size_step,
                    )
                    monitoring_price = monitoring.virtual_average_price
                side = Side(order.side)
                handoff = advance_take_profit(
                    None,
                    profit_rate(
                        side,
                        monitoring_price,
                        order.average_fill_price,
                    ),
                    configured_tiers,
                )
                cycle.peak_profit_rate = handoff.peak_rate
                cycle.active_tier = handoff.active_tier
                runtime.active_tier_snapshot = handoff.active_tier
                if handoff.peak_rate > ZERO:
                    runtime.take_profit_peak_price = order.average_fill_price
                runtime.take_profit_target_price = (
                    None
                    if handoff.trigger_rate is None
                    else round_trigger_price(
                        trigger_price(
                            side,
                            monitoring_price,
                            handoff.trigger_rate,
                        ),
                        Decimal("0.000000000000000001"),
                        rule="lte" if side is Side.LONG else "gte",
                    )
                )
                runtime.last_market_at = max(
                    session.scalars(
                        select(ExecutionFill.occurred_at).where(
                            ExecutionFill.managed_order_id == order.id
                        )
                    ).all(),
                    default=order.updated_at,
                )
            else:
                cycle.last_fill_price = None
                cycle.next_layer = 1
                cycle.status = (
                    "running" if snapshot.get("cycle_mode") == "cycle" else "complete"
                )
            cycle.armed = False
            cycle.extremum_price = None
            if not remaining_batches:
                cycle.peak_profit_rate = ZERO
                cycle.active_tier = None
            cycle.version += 1
            cycle.updated_at = now
            payload_json = _canonical_json_object(
                "executable aggregate exit receipt",
                {
                    "version": 3,
                    "side_cycle_id": cycle.id,
                    "managed_order_id": order.id,
                    "filled_quantity": str(filled_quantity),
                    "size_step": str(size_step),
                    **receipt_evidence,
                },
            )
            session.add(
                ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="allocate_executable_batch_exit",
                    idempotency_key=receipt_key,
                    payload_json=payload_json,
                    status="confirmed",
                    gate_order_id=order.gate_order_id,
                    gate_order_id_format_version=1,
                    created_at=now,
                    updated_at=now,
                )
            )
            session.flush()
            outcome = self._persist_market_engine_recovery_outcome_in_session(
                session,
                intent=intent,
                order=order,
                outcome_kind="fill",
                terminal=positive_terminal_fill,
            )
            self._capture_direct_market_engine_fill_receipt_in_session(
                session,
                intent=intent,
                order=order,
                outcome=outcome,
            )
            detached = self._detach_many(session, batches)
            session.expunge(cycle)
            session.expunge(runtime)
            return ExecutableExitAllocation(cycle, runtime, detached)

    def allocate_emergency_close(
        self,
        side_cycle_id: int,
        managed_order_id: int,
    ) -> UpdatedCycleTrackers:
        """Apply one exact full-side emergency close once."""

        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        now = self._now()
        with self._transaction() as session:
            cycle = session.get(SideCycle, side_cycle_id)
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == side_cycle_id
                )
            )
            order = session.get(ManagedOrder, managed_order_id)
            if cycle is None or runtime is None or order is None:
                raise RepositoryNotFound("emergency close state was not found")
            create_intent = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.managed_order_id == order.id,
                    ExecutionIntent.kind == "create_ordinary",
                )
            )
            if (
                order.side_cycle_id != cycle.id
                or order.run_id != cycle.run_id
                or order.side != cycle.side
                or order.kind != "ordinary"
                or order.purpose != "emergency_close"
                or not order.reduce_only
                or order.status != "filled"
                or order.gate_order_id is None
                or order.terminal_fill_quantity != order.requested_quantity
                or order.filled_quantity != order.requested_quantity
                or create_intent is None
                or create_intent.status != "confirmed"
                or create_intent.gate_order_id != order.gate_order_id
            ):
                raise AllocationConflict("emergency close evidence conflicts")
            market_engine_intent = _market_engine_create_intent_for_order(
                session, order
            )

            def persist_market_engine_outcome() -> None:
                if market_engine_intent is None:
                    return
                outcome = self._persist_market_engine_recovery_outcome_in_session(
                    session,
                    intent=market_engine_intent,
                    order=order,
                    outcome_kind="fill",
                    terminal=True,
                )
                self._capture_direct_market_engine_fill_receipt_in_session(
                    session,
                    intent=market_engine_intent,
                    order=order,
                    outcome=outcome,
                )

            receipt_key = f"repo-emergency-close:{order.source_namespace}:{order.id}"
            existing = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(VirtualBatch.side_cycle_id == cycle.id)
                    .order_by(VirtualBatch.sequence_no)
                ).all()
            )
            expected_payload = _canonical_json_object(
                "emergency close receipt",
                {
                    "managed_order_id": order.id,
                    "side_cycle_id": cycle.id,
                    "filled_quantity": str(order.filled_quantity),
                    "gate_order_id": order.gate_order_id,
                },
            )
            if existing is not None:
                if (
                    existing.run_id != order.run_id
                    or existing.side != order.side
                    or existing.kind != "allocate_emergency_close"
                    or existing.status != "confirmed"
                    or existing.payload_json != expected_payload
                ):
                    raise AllocationConflict("emergency close receipt conflicts")
                persist_market_engine_outcome()
                session.expunge(cycle)
                session.expunge(runtime)
                return UpdatedCycleTrackers(cycle=cycle, runtime=runtime)
            remaining = sum(
                (item.remaining_quantity for item in batches), Decimal("0")
            )
            if remaining != order.filled_quantity:
                raise AllocationConflict(
                    "emergency close does not equal the remaining side ledger"
                )
            for item in batches:
                item.remaining_quantity = ZERO
            cycle.status = "complete"
            cycle.next_layer = 1
            cycle.last_fill_price = None
            cycle.armed = False
            cycle.extremum_price = None
            cycle.peak_profit_rate = ZERO
            cycle.active_tier = None
            cycle.version += 1
            cycle.updated_at = now
            runtime.replenishment_armed = False
            runtime.replenishment_target_price = None
            runtime.active_tier_snapshot = None
            runtime.take_profit_peak_price = None
            runtime.take_profit_target_price = None
            runtime.base_exit_entitlement_carry = ZERO
            runtime.rolling_base_batch_id = None
            runtime.rolling_base_reference_quantity = None
            runtime.rolling_base_reference_average_price = None
            runtime.rolling_base_refill_order_id = None
            runtime.rolling_base_reference_version += 1
            runtime.last_market_at = None
            runtime.version += 1
            runtime.updated_at = now
            session.add(
                ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="allocate_emergency_close",
                    idempotency_key=receipt_key,
                    payload_json=expected_payload,
                    status="confirmed",
                    gate_order_id=order.gate_order_id,
                    gate_order_id_format_version=1,
                    created_at=now,
                    updated_at=now,
                )
            )
            session.flush()
            persist_market_engine_outcome()
            session.expunge(cycle)
            session.expunge(runtime)
            return UpdatedCycleTrackers(cycle=cycle, runtime=runtime)

    def complete_flat_strategy_run(self, run_id: int) -> StrategyRun:
        run_id = _positive_int("run_id", run_id)
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise RepositoryNotFound("strategy run was not found")
            if run.status == "stopped" and run.desired_state == "stopped":
                return self._detach(session, run)
            cycles = list(
                session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            )
            remaining = session.scalar(
                select(func.count(VirtualBatch.id))
                .join(SideCycle, SideCycle.id == VirtualBatch.side_cycle_id)
                .where(
                    SideCycle.run_id == run.id,
                    VirtualBatch.remaining_quantity > ZERO,
                )
            )
            unresolved = session.scalar(
                select(func.count(ManagedOrder.id)).where(
                    ManagedOrder.run_id == run.id,
                    ManagedOrder.status.in_(
                        (
                            "prepared",
                            "submitted",
                            "open",
                            "partially_filled",
                            "cancel_pending",
                            "unknown",
                        )
                    ),
                )
            )
            if (
                len(cycles) != 2
                or {item.side for item in cycles} != {"long", "short"}
                or remaining != 0
                or unresolved != 0
            ):
                raise StateConflict("strategy run is not durably flat")
            for cycle in cycles:
                if cycle.status != "complete":
                    cycle.status = "complete"
                    cycle.version += 1
                    cycle.updated_at = now
            run.status = "stopped"
            run.desired_state = "stopped"
            run.stopped_at = now
            run.last_error_code = None
            run.version += 1
            run.updated_at = now
            return self._detach(session, run)

    def reconcile_externally_flat_run(
        self, run_id: int, *, evidence: dict[str, object]
    ) -> StrategyRun:
        """Administrative recovery after independently verified external closes."""

        run_id = _positive_int("run_id", run_id)
        evidence_json = _canonical_json_object("external flat evidence", evidence)
        now = self._now()
        with self._transaction() as session:
            run = session.get(StrategyRun, run_id)
            if run is None:
                raise RepositoryNotFound("strategy run was not found")
            fingerprint = f"strategy.external_flat:{run.id}"
            existing = session.scalar(
                select(AuditLog).where(
                    AuditLog.event_type == fingerprint,
                    AuditLog.resource_type == "strategy_run",
                    AuditLog.resource_id == str(run.id),
                )
            )
            if existing is not None:
                if existing.redacted_detail != evidence_json:
                    raise StateConflict("external flat evidence conflicts")
                return self._detach(session, run)
            unresolved = session.scalar(
                select(func.count(ManagedOrder.id)).where(
                    ManagedOrder.run_id == run.id,
                    ManagedOrder.status.in_(
                        (
                            "prepared",
                            "submitted",
                            "open",
                            "partially_filled",
                            "cancel_pending",
                            "unknown",
                        )
                    ),
                )
            )
            if unresolved != 0:
                raise StateConflict("external flat run still has unresolved managed orders")
            cycles = list(
                session.scalars(
                    select(SideCycle).where(SideCycle.run_id == run.id)
                ).all()
            )
            for cycle in cycles:
                for batch in session.scalars(
                    select(VirtualBatch).where(
                        VirtualBatch.side_cycle_id == cycle.id
                    )
                ).all():
                    batch.remaining_quantity = ZERO
                runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id == cycle.id
                    )
                )
                cycle.status = "complete"
                cycle.next_layer = 1
                cycle.last_fill_price = None
                cycle.armed = False
                cycle.extremum_price = None
                cycle.peak_profit_rate = ZERO
                cycle.active_tier = None
                cycle.version += 1
                cycle.updated_at = now
                if runtime is not None:
                    runtime.replenishment_armed = False
                    runtime.replenishment_target_price = None
                    runtime.active_tier_snapshot = None
                    runtime.take_profit_peak_price = None
                    runtime.take_profit_target_price = None
                    runtime.base_exit_entitlement_carry = ZERO
                    runtime.rolling_base_batch_id = None
                    runtime.rolling_base_reference_quantity = None
                    runtime.rolling_base_reference_average_price = None
                    runtime.rolling_base_refill_order_id = None
                    runtime.rolling_base_reference_version += 1
                    runtime.last_market_at = None
                    runtime.version += 1
                    runtime.updated_at = now
            run.status = "stopped"
            run.desired_state = "stopped"
            run.stopped_at = now
            run.last_error_code = "externally_flat_reconciled"
            run.version += 1
            run.updated_at = now
            strategy = session.get(StrategyConfig, run.strategy_id)
            if strategy is None:
                raise StateConflict("external flat strategy is missing")
            strategy.status = "validated"
            session.add(
                AuditLog(
                    event_type=fingerprint,
                    result="success",
                    resource_type="strategy_run",
                    resource_id=str(run.id),
                    redacted_detail=evidence_json,
                    created_at=now,
                )
            )
            return self._detach(session, run)

    def allocate_batch_exit(
        self,
        side_cycle_id: int,
        managed_order_id: int,
        filled_quantity: Decimal,
    ) -> tuple[VirtualBatch, ...]:
        side_cycle_id = _positive_int("side_cycle_id", side_cycle_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        filled_quantity = _canonical_positive_decimal("filled_quantity", filled_quantity)
        now = self._now()
        with self._transaction() as session:
            cycle = session.get(SideCycle, side_cycle_id)
            order = session.get(ManagedOrder, managed_order_id)
            if cycle is None or order is None:
                raise RepositoryNotFound("side cycle or managed order was not found")
            if (
                order.side_cycle_id != cycle.id
                or order.run_id != cycle.run_id
                or order.side != cycle.side
            ):
                raise StateConflict("managed order does not belong to the side cycle")
            if order.purpose != "take_profit" or not order.reduce_only:
                raise AllocationConflict("batch exits require a reduce-only take-profit order")
            if filled_quantity > order.requested_quantity:
                raise AllocationConflict("exit fill exceeds the managed order quantity")
            if filled_quantity != order.filled_quantity:
                raise AllocationConflict(
                    "exit allocation must equal the order's persisted actual fill"
                )

            receipt_key = f"repo-exit:{order.source_namespace}:{managed_order_id}"
            receipt = session.scalar(
                select(ExecutionIntent).where(
                    ExecutionIntent.idempotency_key == receipt_key
                )
            )
            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(VirtualBatch.side_cycle_id == side_cycle_id)
                    .order_by(VirtualBatch.sequence_no)
                ).all()
            )
            by_id = {batch.id: batch for batch in batches}
            if receipt is None:
                views = tuple(
                    VirtualBatchView(
                        id=batch.id,
                        sequence_no=batch.sequence_no,
                        original_quantity=batch.original_quantity,
                        remaining_quantity=batch.remaining_quantity,
                        average_price=batch.average_price,
                    )
                    for batch in batches
                )
                try:
                    aggregate = select_aggregate_slice(views, BASE_SHARE)
                except (TypeError, ValueError) as error:
                    raise AllocationConflict("batch exit cannot be authorized") from error
                if order.requested_quantity != aggregate.quantity:
                    raise AllocationConflict(
                        "take-profit order quantity does not match the current aggregate"
                    )
                base_batch = by_id[aggregate.base_batch_id]
                tail_batch = by_id[aggregate.tail_batch_id]
                receipt_values: dict[str, object] = {
                    "version": 1,
                    "side_cycle_id": side_cycle_id,
                    "managed_order_id": managed_order_id,
                    "base_batch_id": base_batch.id,
                    "tail_batch_id": tail_batch.id,
                    "base_authorized_quantity": aggregate.base_quantity,
                    "tail_authorized_quantity": aggregate.tail_quantity,
                    "requested_quantity": aggregate.quantity,
                    "allocated_quantity": ZERO,
                    "base_original_quantity": base_batch.original_quantity,
                    "tail_original_quantity": tail_batch.original_quantity,
                    "base_remaining_before": base_batch.remaining_quantity,
                    "tail_remaining_before": tail_batch.remaining_quantity,
                    "base_average_price": base_batch.average_price,
                    "tail_average_price": tail_batch.average_price,
                }
                receipt = ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="allocate_batch_exit",
                    idempotency_key=receipt_key,
                    payload_json=_exit_receipt_json(receipt_values),
                    status="confirmed",
                    gate_order_id=order.gate_order_id,
                    gate_order_id_format_version=(
                        order.gate_order_id_format_version
                        if order.gate_order_id is not None
                        else None
                    ),
                    created_at=now,
                    updated_at=now,
                )
                session.add(receipt)
            else:
                persisted_identity = (
                    receipt.run_id,
                    receipt.side,
                    receipt.kind,
                    receipt.status,
                )
                expected_identity = (
                    order.run_id,
                    order.side,
                    "allocate_batch_exit",
                    "confirmed",
                )
                if persisted_identity != expected_identity:
                    raise AllocationConflict(
                        "batch exit allocation conflicts with its receipt"
                    )
                receipt_values = _parse_exit_receipt(receipt.payload_json)
                if (
                    receipt_values["side_cycle_id"] != side_cycle_id
                    or receipt_values["managed_order_id"] != managed_order_id
                    or receipt_values["requested_quantity"]
                    != _canonical_positive_decimal(
                        "requested_quantity", order.requested_quantity
                    )
                ):
                    raise AllocationConflict(
                        "batch exit allocation conflicts with its receipt"
                    )

            previous_allocated = receipt_values["allocated_quantity"]
            if filled_quantity < previous_allocated:
                raise AllocationConflict("cumulative exit allocation cannot decrease")
            base_batch = by_id.get(receipt_values["base_batch_id"])
            tail_batch = by_id.get(receipt_values["tail_batch_id"])
            if base_batch is None or tail_batch is None:
                raise AllocationConflict("the original authorized slice has changed")

            previous_base, previous_tail = _authorized_allocations(
                receipt_values, previous_allocated
            )
            expected_by_batch: dict[int, Fraction] = {}
            for role, batch, allocated in (
                ("base", base_batch, previous_base),
                ("tail", tail_batch, previous_tail),
            ):
                original = receipt_values[f"{role}_original_quantity"]
                average = receipt_values[f"{role}_average_price"]
                before = receipt_values[f"{role}_remaining_before"]
                if batch.original_quantity != original or batch.average_price != average:
                    raise AllocationConflict("the original authorized slice has changed")
                expected_by_batch[batch.id] = expected_by_batch.get(
                    batch.id, Fraction(before)
                ) - Fraction(allocated)
            for batch_id, expected in expected_by_batch.items():
                if expected < 0 or Fraction(by_id[batch_id].remaining_quantity) != expected:
                    raise AllocationConflict("the original authorized slice has changed")

            if filled_quantity == previous_allocated:
                return self._detach_many(session, batches)

            target_base, target_tail = _authorized_allocations(
                receipt_values, filled_quantity
            )
            target_by_batch: dict[int, Fraction] = {}
            for role, batch, allocated in (
                ("base", base_batch, target_base),
                ("tail", tail_batch, target_tail),
            ):
                before = receipt_values[f"{role}_remaining_before"]
                target_by_batch[batch.id] = target_by_batch.get(
                    batch.id, Fraction(before)
                ) - Fraction(allocated)
            for batch_id, target in target_by_batch.items():
                if target < 0:
                    raise AllocationConflict(
                        "cumulative exit exceeds the original authorized slice"
                    )
                by_id[batch_id].remaining_quantity = _terminating_decimal(target)

            receipt_values["allocated_quantity"] = filled_quantity
            receipt.payload_json = _exit_receipt_json(receipt_values)
            receipt.updated_at = now
            return self._detach_many(session, batches)

    def acquire_execution_lease(
        self,
        environment: str,
        account_identity: str,
        settle: str,
        contract: str,
        holder_id: str,
        ttl_seconds: int,
    ) -> bool:
        environment = _environment(environment)
        account_identity = _account_identity(account_identity)
        settle = _settle(settle)
        contract = _contract(contract)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        ttl_seconds = self._lease_ttl(ttl_seconds)
        source_namespace = execution_source_namespace(
            environment, account_identity, settle
        )
        with self._transaction() as session:
            now, expires = self._lease_times(ttl_seconds)
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == settle,
                    StrategyRun.contract == contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                return False
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == environment,
                    AccountContractExecutionLease.account_identity == account_identity,
                    AccountContractExecutionLease.settle == settle,
                    AccountContractExecutionLease.contract == contract,
                )
            )
            if lease is None:
                session.add(
                    AccountContractExecutionLease(
                        environment=environment,
                        account_identity=account_identity,
                        settle=settle,
                        contract=contract,
                        holder_id=holder_id,
                        heartbeat_at=now,
                        expires_at=expires,
                    )
                )
                return True
            if lease.holder_id == holder_id or lease.expires_at <= now:
                lease.holder_id = holder_id
                lease.heartbeat_at = now
                lease.expires_at = expires
                lease.version += 1
                return True
            return False

    def release_execution_lease(
        self,
        environment: str,
        account_identity: str,
        settle: str,
        contract: str,
        holder_id: str,
    ) -> bool:
        """Expire one held execution lease while preserving its registry row."""

        environment = _environment(environment)
        account_identity = _account_identity(account_identity)
        settle = _settle(settle)
        contract = _contract(contract)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        source_namespace = execution_source_namespace(
            environment, account_identity, settle
        )
        with self._transaction() as session:
            now = self._now()
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == settle,
                    StrategyRun.contract == contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                return False
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == environment,
                    AccountContractExecutionLease.account_identity == account_identity,
                    AccountContractExecutionLease.settle == settle,
                    AccountContractExecutionLease.contract == contract,
                )
            )
            if lease is None or lease.holder_id != holder_id:
                return False
            lease.heartbeat_at = now - timedelta(microseconds=1)
            lease.expires_at = now
            lease.version += 1
            return True

    def renew_execution_lease(
        self,
        environment: str,
        account_identity: str,
        settle: str,
        contract: str,
        holder_id: str,
        ttl_seconds: int,
    ) -> bool:
        """Renew only the persisted exact holder, including during recovery."""

        environment = _environment(environment)
        account_identity = _account_identity(account_identity)
        settle = _settle(settle)
        contract = _contract(contract)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        ttl_seconds = self._lease_ttl(ttl_seconds)
        self._assert_execution_scope(environment=environment, contract=contract)
        with self._transaction() as session:
            now, expires = self._lease_times(ttl_seconds)
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == environment,
                    AccountContractExecutionLease.account_identity == account_identity,
                    AccountContractExecutionLease.settle == settle,
                    AccountContractExecutionLease.contract == contract,
                )
            )
            if lease is None or lease.holder_id != holder_id:
                return False
            lease.heartbeat_at = now
            lease.expires_at = expires
            lease.version += 1
            return True

    def begin_account_action_dispatch(
        self,
        action_id: int,
        holder_id: str,
        *,
        expected_version: int,
    ) -> AccountActionDispatchPermit:
        """Durably enter dispatching and mint the only permit for this process flow."""

        action_id = _positive_int("action_id", action_id)
        expected_version = _expected_version(expected_version)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        with self._transaction() as session:
            now = self._now()
            action = session.get(AccountActionJournal, action_id)
            if action is None:
                raise RepositoryNotFound("account action was not found")
            if action.version != expected_version or action.status != "prepared":
                raise StateConflict("account action must be fresh and prepared")
            unresolved_sibling = session.scalar(
                select(AccountActionJournal.id)
                .where(
                    AccountActionJournal.id != action.id,
                    AccountActionJournal.environment == action.environment,
                    AccountActionJournal.account_identity
                    == action.account_identity,
                    AccountActionJournal.settle == action.settle,
                    AccountActionJournal.contract == action.contract,
                    AccountActionJournal.kind == action.kind,
                    AccountActionJournal.payload_json == action.payload_json,
                    AccountActionJournal.status.in_(
                        {"prepared", "dispatching", "submitted", "unknown"}
                    ),
                )
                .limit(1)
            )
            if unresolved_sibling is not None:
                raise StateConflict(
                    "an equivalent account action has an unresolved outcome"
                )
            connection = session.get(ApiConnection, action.api_connection_id)
            if connection is None:
                raise RepositoryNotFound("API connection was not found")
            self._assert_execution_scope(
                environment=connection.environment, contract=action.contract
            )
            if (
                connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity is None
            ):
                raise StateConflict("API connection is not enabled for trading")
            identity = _account_identity(connection.account_identity)
            if (
                action.environment != connection.environment
                or action.account_identity != identity
                or action.settle != "usdt"
            ):
                raise StateConflict("account action execution identity conflicts")
            _connection_allows_contract(connection, action.contract)
            source_namespace = execution_source_namespace(
                connection.environment, identity, action.settle
            )
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == connection.environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == action.settle,
                    StrategyRun.contract == action.contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                raise StateConflict("account contract already has a protected run")
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == connection.environment,
                    AccountContractExecutionLease.account_identity == identity,
                    AccountContractExecutionLease.settle == action.settle,
                    AccountContractExecutionLease.contract == action.contract,
                )
            )
            if (
                lease is None
                or lease.holder_id != holder_id
                or lease.expires_at <= now
            ):
                raise StateConflict("account contract execution lease is not held")
            action.status = "dispatching"
            action.version += 1
            action.updated_at = now
            state = _DispatchCapabilityState(
                action_id=action.id,
                action_version=action.version,
                api_connection_id=action.api_connection_id,
                environment=action.environment,
                account_identity=action.account_identity,
                settle=action.settle,
                contract=action.contract,
                kind=action.kind,
                payload_json=action.payload_json,
                holder_id=holder_id,
                lease_version=lease.version,
            )
        permit = AccountActionDispatchPermit(
            _CAPABILITY_CONSTRUCTOR_TOKEN, object()
        )
        with self._capability_lock:
            self._dispatch_permits[permit] = state
        return permit

    def _load_testnet_trading_connection(self, api_connection_id: int) -> ApiConnection:
        """Internal factory input; callers must not expose encrypted fields."""

        return self._load_trading_connection(api_connection_id, environment="testnet")

    def _load_trading_connection(
        self, api_connection_id: int, *, environment: str
    ) -> ApiConnection:
        """Internal controlled-factory input for one exact execution environment."""

        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        environment = _environment(environment)
        with self._transaction(immediate=False) as session:
            connection = session.get(ApiConnection, api_connection_id)
            if connection is None:
                raise RepositoryNotFound("API connection was not found")
            if (
                connection.environment != environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity is None
            ):
                raise StateConflict(
                    "API connection is not enabled for the execution environment"
                )
            _account_identity(connection.account_identity)
            allowed = parse_allowed_contracts(connection.allowed_contracts_json)
            if not allowed:
                raise StateConflict("API connection contract allowlist is empty")
            return self._detach(session, connection)

    @staticmethod
    def _assert_dispatch_state_matches(
        state: _DispatchCapabilityState,
        *,
        expected_kind: str,
        expected_payload_json: str,
        expected_api_connection_id: int,
        expected_account_identity: str,
        expected_contract: str,
    ) -> None:
        if (
            state.kind != expected_kind
            or state.payload_json != expected_payload_json
            or state.api_connection_id != expected_api_connection_id
            or state.account_identity != expected_account_identity
            or state.contract != expected_contract
        ):
            raise StateConflict("dispatch capability binding conflicts")

    def consume_account_action_dispatch(
        self,
        permit: AccountActionDispatchPermit,
        *,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
        expected_contract: str,
        lease_ttl_seconds: int,
    ) -> ConsumedAccountActionDispatch:
        """Consume a fresh-flow permit and atomically recheck/extend its lease."""

        if not isinstance(permit, AccountActionDispatchPermit):
            raise StateConflict("dispatch permit is invalid")
        expected_kind = _bounded_text("expected_kind", expected_kind, maximum=48)
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        expected_api_connection_id = _positive_int(
            "expected_api_connection_id", expected_api_connection_id
        )
        expected_account_identity = _account_identity(expected_account_identity)
        expected_contract = _contract(expected_contract)
        lease_ttl_seconds = self._lease_ttl(lease_ttl_seconds)
        with self._capability_lock:
            state = self._dispatch_permits.pop(permit, None)
        if state is None:
            raise StateConflict("dispatch permit is unavailable or already consumed")
        self._assert_dispatch_state_matches(
            state,
            expected_kind=expected_kind,
            expected_payload_json=expected_payload_json,
            expected_api_connection_id=expected_api_connection_id,
            expected_account_identity=expected_account_identity,
            expected_contract=expected_contract,
        )
        with self._transaction() as session:
            now = self._now()
            action = session.get(AccountActionJournal, state.action_id)
            connection = session.get(ApiConnection, state.api_connection_id)
            if action is None or connection is None:
                raise RepositoryNotFound("account action or API connection was not found")
            if (
                action.version != state.action_version
                or action.status != "dispatching"
                or action.api_connection_id != state.api_connection_id
                or action.environment != state.environment
                or action.account_identity != state.account_identity
                or action.settle != state.settle
                or action.contract != state.contract
                or action.kind != state.kind
                or action.payload_json != state.payload_json
            ):
                raise StateConflict("dispatching account action changed before Gate I/O")
            if (
                connection.environment != state.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != state.account_identity
            ):
                raise StateConflict("API connection dispatch binding conflicts")
            self._assert_execution_scope(
                environment=state.environment, contract=state.contract
            )
            _connection_allows_contract(connection, state.contract)
            source_namespace = execution_source_namespace(
                state.environment, state.account_identity, state.settle
            )
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == state.environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == state.settle,
                    StrategyRun.contract == state.contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                raise StateConflict("account contract already has a protected run")
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == state.environment,
                    AccountContractExecutionLease.account_identity
                    == state.account_identity,
                    AccountContractExecutionLease.settle == state.settle,
                    AccountContractExecutionLease.contract == state.contract,
                )
            )
            if (
                lease is None
                or lease.holder_id != state.holder_id
                or lease.version != state.lease_version
                or lease.expires_at <= now
            ):
                raise StateConflict(
                    "account contract execution lease version or holder changed"
                )
            _now, desired_expiry = self._lease_times(lease_ttl_seconds)
            lease.heartbeat_at = now
            if lease.expires_at < desired_expiry:
                lease.expires_at = desired_expiry
            lease.version += 1
        consumed = ConsumedAccountActionDispatch(
            _CAPABILITY_CONSTRUCTOR_TOKEN, object()
        )
        with self._capability_lock:
            self._consumed_dispatches[consumed] = state
        return consumed

    def inspect_account_action_dispatch_permit(
        self,
        permit: AccountActionDispatchPermit,
        *,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
    ) -> AccountActionDispatchBinding:
        """Read an in-process permit binding without creating or consuming authority."""

        if not isinstance(permit, AccountActionDispatchPermit):
            raise StateConflict("dispatch permit is invalid")
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        with self._capability_lock:
            state = self._dispatch_permits.get(permit)
        if state is None:
            raise StateConflict("dispatch permit is unavailable or already consumed")
        self._assert_dispatch_state_matches(
            state,
            expected_kind=_bounded_text(
                "expected_kind", expected_kind, maximum=48
            ),
            expected_payload_json=expected_payload_json,
            expected_api_connection_id=_positive_int(
                "expected_api_connection_id", expected_api_connection_id
            ),
            expected_account_identity=_account_identity(expected_account_identity),
            expected_contract=state.contract,
        )
        return AccountActionDispatchBinding(
            action_id=state.action_id,
            action_version=state.action_version,
            api_connection_id=state.api_connection_id,
            environment=state.environment,
            account_identity=state.account_identity,
            settle=state.settle,
            contract=state.contract,
            kind=state.kind,
            holder_id=state.holder_id,
        )

    def inspect_account_action_for_reconcile(
        self,
        action_id: int,
        *,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
    ) -> AccountActionReconcileBinding:
        """Return a durable query-only binding; this grants no POST authority."""

        action_id = _positive_int("action_id", action_id)
        expected_kind = _bounded_text("expected_kind", expected_kind, maximum=48)
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        expected_api_connection_id = _positive_int(
            "expected_api_connection_id", expected_api_connection_id
        )
        expected_account_identity = _account_identity(expected_account_identity)
        with self._transaction(immediate=False) as session:
            action = session.get(AccountActionJournal, action_id)
            connection = session.get(ApiConnection, expected_api_connection_id)
            if action is None or connection is None:
                raise RepositoryNotFound("account action or API connection was not found")
            if action.status not in {"dispatching", "submitted", "unknown"}:
                raise StateConflict("account action is not eligible for reconciliation")
            if (
                action.api_connection_id != expected_api_connection_id
                or action.account_identity != expected_account_identity
                or action.kind != expected_kind
                or action.payload_json != expected_payload_json
            ):
                raise StateConflict("reconcile action binding conflicts")
            if (
                connection.id != action.api_connection_id
                or connection.environment != action.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != action.account_identity
            ):
                raise StateConflict("reconcile connection binding conflicts")
            _connection_allows_contract(connection, action.contract)
            self._assert_execution_scope(
                environment=action.environment, contract=action.contract
            )
            return AccountActionReconcileBinding(
                action_id=action.id,
                action_version=action.version,
                api_connection_id=action.api_connection_id,
                environment=action.environment,
                account_identity=action.account_identity,
                settle=action.settle,
                contract=action.contract,
                kind=action.kind,
            )

    def inspect_account_action_reconcile_route(
        self,
        action_id: int,
        *,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
    ) -> AccountActionReconcileRoute:
        """Strictly inspect active or confirmed account reconciliation state."""

        action_id = _positive_int("action_id", action_id)
        expected_kind = _bounded_text("expected_kind", expected_kind, maximum=48)
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        connection_id = _positive_int(
            "expected_api_connection_id", expected_api_connection_id
        )
        identity = _account_identity(expected_account_identity)
        with self._transaction(immediate=False) as session:
            action = session.get(AccountActionJournal, action_id)
            connection = session.get(ApiConnection, connection_id)
            if action is None or connection is None:
                raise RepositoryNotFound("account action or API connection was not found")
            if action.status not in {
                "dispatching",
                "submitted",
                "unknown",
                "confirmed",
            }:
                raise StateConflict("account action is not eligible for reconciliation")
            if (
                action.api_connection_id != connection_id
                or action.account_identity != identity
                or action.kind != expected_kind
                or action.payload_json != expected_payload_json
                or connection.environment != action.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != action.account_identity
            ):
                raise StateConflict("account reconcile route conflicts")
            _connection_allows_contract(connection, action.contract)
            self._assert_execution_scope(
                environment=action.environment, contract=action.contract
            )
            return AccountActionReconcileRoute(
                action_id=action.id, status=action.status, kind=action.kind
            )

    def confirm_reconciled_account_action(
        self,
        action_id: int,
        *,
        attestation: object,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
        expected_contract: str,
    ) -> AccountActionJournal:
        """Confirm only an exact, query-only Gate reconciliation result."""

        from app.services.gate_trading_client import (
            ValidatedGateReconcileAttestation,
        )

        if not isinstance(attestation, ValidatedGateReconcileAttestation):
            raise StateConflict("validated Gate reconcile attestation is required")
        issued = attestation._claim_for_repository(repository=self)
        action_id = _positive_int("action_id", action_id)
        expected_kind = _bounded_text("expected_kind", expected_kind, maximum=48)
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        expected_api_connection_id = _positive_int(
            "expected_api_connection_id", expected_api_connection_id
        )
        expected_account_identity = _account_identity(expected_account_identity)
        expected_contract = _contract(expected_contract)
        if (
            action_id != issued.action_id
            or expected_kind != issued.kind
            or expected_payload_json != issued.payload_json
            or expected_api_connection_id != issued.api_connection_id
            or expected_account_identity != issued.account_identity
            or expected_contract != issued.contract
        ):
            raise StateConflict("validated Gate reconcile attestation binding conflicts")
        with self._transaction() as session:
            action = session.get(AccountActionJournal, action_id)
            connection = session.get(ApiConnection, expected_api_connection_id)
            if action is None or connection is None:
                raise RepositoryNotFound("account action or API connection was not found")
            if action.status not in {"dispatching", "submitted", "unknown"}:
                raise StateConflict("account action is not eligible for reconciliation")
            if (
                action.version != issued.action_version
                or action.api_connection_id != expected_api_connection_id
                or action.account_identity != expected_account_identity
                or action.contract != expected_contract
                or action.kind != expected_kind
                or action.payload_json != expected_payload_json
            ):
                raise StateConflict("reconcile action binding conflicts")
            if (
                connection.environment != action.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != action.account_identity
            ):
                raise StateConflict("reconcile connection binding conflicts")
            _connection_allows_contract(connection, action.contract)
            self._assert_execution_scope(
                environment=action.environment, contract=action.contract
            )
            action.status = "confirmed"
            action.error_code = None
            action.version += 1
            action.updated_at = self._now()
            return self._detach(session, action)

    def mark_account_action_reconcile_unknown(
        self, binding: AccountActionReconcileBinding
    ) -> AccountActionJournal:
        """Persist a query mismatch without granting another POST authority."""

        if not isinstance(binding, AccountActionReconcileBinding):
            raise RepositoryValidationError("account reconcile binding is invalid")
        with self._transaction() as session:
            action = session.get(AccountActionJournal, binding.action_id)
            if action is None:
                raise RepositoryNotFound("account action was not found")
            if action.status == "unknown":
                if (
                    action.version != binding.action_version
                    or action.api_connection_id != binding.api_connection_id
                    or action.environment != binding.environment
                    or action.account_identity != binding.account_identity
                    or action.settle != binding.settle
                    or action.contract != binding.contract
                    or action.kind != binding.kind
                ):
                    raise StateConflict("account reconcile mismatch binding conflicts")
                return self._detach(session, action)
            if (
                action.version != binding.action_version
                or action.status not in {"dispatching", "submitted"}
                or action.api_connection_id != binding.api_connection_id
                or action.environment != binding.environment
                or action.account_identity != binding.account_identity
                or action.settle != binding.settle
                or action.contract != binding.contract
                or action.kind != binding.kind
            ):
                raise StateConflict("account reconcile mismatch binding conflicts")
            action.status = "unknown"
            action.error_code = "gate_reconcile_mismatch"
            action.version += 1
            action.updated_at = self._now()
            return self._detach(session, action)

    def claim_consumed_account_dispatch(
        self,
        capability: ConsumedAccountActionDispatch,
        *,
        expected_kind: str,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
        expected_contract: str,
    ) -> None:
        """Atomically claim the consumed capability immediately before one POST."""

        if not isinstance(capability, ConsumedAccountActionDispatch):
            raise StateConflict("consumed dispatch capability is invalid")
        expected_payload_json = _canonical_json_object(
            "expected account action payload", expected_payload
        )
        with self._capability_lock:
            state = self._consumed_dispatches.pop(capability, None)
            if state is None:
                raise StateConflict("consumed dispatch capability is unavailable")
        self._assert_dispatch_state_matches(
            state,
            expected_kind=_bounded_text(
                "expected_kind", expected_kind, maximum=48
            ),
            expected_payload_json=expected_payload_json,
            expected_api_connection_id=_positive_int(
                "expected_api_connection_id", expected_api_connection_id
            ),
            expected_account_identity=_account_identity(expected_account_identity),
            expected_contract=_contract(expected_contract),
        )

    def _complete_validated_preflight(
        self,
        permit: AccountActionDispatchPermit,
        *,
        attestation: object,
        expected_payload: object,
        expected_api_connection_id: int,
        expected_account_identity: str,
        expected_contract: str,
        lease_ttl_seconds: int,
    ) -> ValidatedPreflightProof:
        """Internal Gate-preflight completion after a fully validated snapshot."""

        from app.services.gate_trading_client import (
            ValidatedGateStartupSnapshotAttestation,
        )

        if not isinstance(attestation, ValidatedGateStartupSnapshotAttestation):
            raise StateConflict("validated Gate snapshot attestation is required")
        issued = attestation._claim_for_repository(repository=self)
        expected_payload_json = _canonical_json_object(
            "expected preflight payload", expected_payload
        )
        expected_api_connection_id = _positive_int(
            "expected_api_connection_id", expected_api_connection_id
        )
        expected_account_identity = _account_identity(expected_account_identity)
        expected_contract = _contract(expected_contract)
        target_leverage = json.loads(expected_payload_json).get("target_leverage")
        if (
            permit is not issued.permit
            or expected_api_connection_id != issued.api_connection_id
            or expected_account_identity != issued.account_identity
            or expected_contract != issued.contract
            or target_leverage != issued.target_leverage
        ):
            raise StateConflict("validated Gate snapshot attestation binding conflicts")
        binding = self.inspect_account_action_dispatch_permit(
            permit,
            expected_kind="preflight",
            expected_payload=expected_payload,
            expected_api_connection_id=expected_api_connection_id,
            expected_account_identity=expected_account_identity,
        )
        if (
            binding.action_id != issued.action_id
            or binding.action_version != issued.action_version
            or binding.api_connection_id != issued.api_connection_id
            or binding.account_identity != issued.account_identity
            or binding.contract != issued.contract
        ):
            raise StateConflict("validated Gate snapshot attestation binding conflicts")

        consumed = self.consume_account_action_dispatch(
            permit,
            expected_kind="preflight",
            expected_payload=expected_payload,
            expected_api_connection_id=expected_api_connection_id,
            expected_account_identity=expected_account_identity,
            expected_contract=expected_contract,
            lease_ttl_seconds=lease_ttl_seconds,
        )
        with self._capability_lock:
            state = self._consumed_dispatches.pop(consumed, None)
        if state is None:
            raise StateConflict("validated preflight capability is unavailable")
        with self._transaction() as session:
            now = self._now()
            action = session.get(AccountActionJournal, state.action_id)
            if action is None:
                raise RepositoryNotFound("preflight action was not found")
            if (
                action.version != state.action_version
                or action.status != "dispatching"
                or action.kind != "preflight"
                or action.payload_json != state.payload_json
            ):
                raise StateConflict("preflight action changed after validation")
            source_namespace = execution_source_namespace(
                state.environment, state.account_identity, state.settle
            )
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == state.environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == state.settle,
                    StrategyRun.contract == state.contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                raise StateConflict("account contract already has a protected run")
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == state.environment,
                    AccountContractExecutionLease.account_identity
                    == state.account_identity,
                    AccountContractExecutionLease.settle == state.settle,
                    AccountContractExecutionLease.contract == state.contract,
                )
            )
            if (
                lease is None
                or lease.holder_id != state.holder_id
                or lease.version != state.lease_version + 1
                or lease.expires_at <= now
            ):
                raise StateConflict(
                    "account contract execution lease changed after validation"
                )
            action.status = "confirmed"
            action.version += 1
            action.updated_at = now
            proof_state = _DispatchCapabilityState(
                action_id=state.action_id,
                action_version=action.version,
                api_connection_id=state.api_connection_id,
                environment=state.environment,
                account_identity=state.account_identity,
                settle=state.settle,
                contract=state.contract,
                kind=state.kind,
                payload_json=state.payload_json,
                holder_id=state.holder_id,
                lease_version=lease.version,
            )
        proof = ValidatedPreflightProof(_CAPABILITY_CONSTRUCTOR_TOKEN, object())
        with self._capability_lock:
            self._preflight_proofs[proof] = proof_state
        return proof

    def create_run_after_preflight(
        self,
        strategy_id: int,
        api_connection_id: int,
        preflight_action_id: int,
        holder_id: str,
        config_snapshot: object,
        *,
        proof: ValidatedPreflightProof,
    ) -> StrategyRun:
        strategy_id = _positive_int("strategy_id", strategy_id)
        api_connection_id = _positive_int("api_connection_id", api_connection_id)
        preflight_action_id = _positive_int(
            "preflight_action_id", preflight_action_id
        )
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        if not isinstance(proof, ValidatedPreflightProof):
            raise StateConflict("validated preflight proof is required")
        snapshot_json = _canonical_json_object("config_snapshot", config_snapshot)
        with self._capability_lock:
            proof_state = self._preflight_proofs.pop(proof, None)
        if proof_state is None:
            raise StateConflict("validated preflight proof is unavailable or consumed")
        if (
            proof_state.action_id != preflight_action_id
            or proof_state.api_connection_id != api_connection_id
            or proof_state.holder_id != holder_id
            or proof_state.kind != "preflight"
        ):
            raise StateConflict("validated preflight proof binding conflicts")
        with self._transaction() as session:
            now = self._now()
            strategy = session.get(StrategyConfig, strategy_id)
            connection = session.get(ApiConnection, api_connection_id)
            action = session.get(AccountActionJournal, preflight_action_id)
            if strategy is None or connection is None or action is None:
                raise RepositoryNotFound(
                    "strategy, API connection, or preflight action was not found"
                )
            if strategy.api_connection_id != connection.id:
                raise StateConflict("strategy does not belong to the API connection")
            if (
                connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity is None
            ):
                raise StateConflict("API connection is not enabled for trading")
            identity = _account_identity(connection.account_identity)
            settle = _settle(strategy.settle)
            contract = _contract(strategy.symbol)
            source_namespace = execution_source_namespace(
                connection.environment, identity, settle
            )
            _connection_allows_contract(connection, contract)
            if (
                action.api_connection_id != connection.id
                or action.environment != connection.environment
                or action.account_identity != identity
                or action.settle != settle
                or action.contract != contract
                or action.kind != "preflight"
                or action.status != "confirmed"
                or action.version != proof_state.action_version
                or proof_state.environment != action.environment
                or proof_state.account_identity != action.account_identity
                or proof_state.settle != action.settle
                or proof_state.contract != action.contract
                or proof_state.payload_json != action.payload_json
            ):
                raise StateConflict("preflight action does not authorize this run")
            try:
                preflight_payload = json.loads(action.payload_json)
                snapshot_payload = json.loads(snapshot_json)
                proof_leverage = _canonical_integer_leverage(
                    "preflight target leverage",
                    preflight_payload.get("target_leverage"),
                )
                strategy_leverage = _canonical_integer_leverage(
                    "strategy leverage", strategy.leverage
                )
                snapshot_leverage = _canonical_integer_leverage(
                    "config snapshot leverage", snapshot_payload.get("leverage")
                )
            except (AttributeError, RepositoryValidationError, ValueError, TypeError):
                raise StateConflict(
                    "preflight, strategy, or config snapshot execution fields are invalid"
                ) from None
            if (
                proof_leverage != strategy_leverage
                or snapshot_leverage != proof_leverage
                or snapshot_payload.get("settle") != settle
                or snapshot_payload.get("symbol") != contract
            ):
                raise StateConflict(
                    "preflight target conflicts with strategy or config snapshot"
                )
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == connection.environment,
                    AccountContractExecutionLease.account_identity == identity,
                    AccountContractExecutionLease.settle == settle,
                    AccountContractExecutionLease.contract == contract,
                )
            )
            if (
                lease is None
                or lease.holder_id != holder_id
                or lease.version != proof_state.lease_version
                or lease.expires_at <= now
            ):
                raise StateConflict("account contract execution lease is not held")
            protected_run = session.scalar(
                select(StrategyRun.id)
                .where(
                    StrategyRun.environment == connection.environment,
                    StrategyRun.source_namespace == source_namespace,
                    StrategyRun.settle == settle,
                    StrategyRun.contract == contract,
                    StrategyRun.status.in_(_PROTECTED_RUN_STATUSES),
                )
                .limit(1)
            )
            if protected_run is not None:
                raise StateConflict("account contract already has a protected run")
            run = StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment=connection.environment,
                source_namespace=source_namespace,
                settle=settle,
                contract=contract,
                config_snapshot_json=snapshot_json,
                started_at=now,
                created_at=now,
                updated_at=now,
            )
            session.add(run)
            return self._detach(session, run)

    @staticmethod
    def _lease_identity(name: object, holder_id: object) -> tuple[str, str]:
        name = _bounded_text("lease name", name, maximum=80)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _LEASE_NAME_RE.fullmatch(name) is None:
            raise RepositoryValidationError("lease name is not canonical")
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        return name, holder_id

    @staticmethod
    def _lease_ttl(ttl_seconds: object) -> int:
        if (
            type(ttl_seconds) is not int
            or ttl_seconds <= 0
            or ttl_seconds > MAX_LEASE_TTL_SECONDS
        ):
            raise RepositoryValidationError(
                f"ttl_seconds must be an integer from 1 to {MAX_LEASE_TTL_SECONDS}"
            )
        return ttl_seconds

    def _lease_times(self, ttl_seconds: int) -> tuple[datetime, datetime]:
        now = self._now()
        try:
            expires = now + timedelta(seconds=ttl_seconds)
        except OverflowError as error:
            raise RepositoryValidationError("lease expiry is outside datetime range") from error
        return now, expires

    def acquire_lease(self, name: str, holder_id: str, ttl_seconds: int) -> bool:
        name, holder_id = self._lease_identity(name, holder_id)
        ttl_seconds = self._lease_ttl(ttl_seconds)
        with self._transaction() as session:
            now, expires = self._lease_times(ttl_seconds)
            lease = session.get(WorkerLease, name)
            if lease is None:
                session.add(
                    WorkerLease(
                        name=name,
                        holder_id=holder_id,
                        heartbeat_at=now,
                        expires_at=expires,
                    )
                )
                return True
            if lease.holder_id == holder_id or lease.expires_at <= now:
                lease.holder_id = holder_id
                lease.heartbeat_at = now
                lease.expires_at = expires
                return True
            return False

    def renew_lease(self, name: str, holder_id: str, ttl_seconds: int) -> bool:
        name, holder_id = self._lease_identity(name, holder_id)
        ttl_seconds = self._lease_ttl(ttl_seconds)
        with self._transaction() as session:
            now, expires = self._lease_times(ttl_seconds)
            lease = session.get(WorkerLease, name)
            if (
                lease is None
                or lease.holder_id != holder_id
                or lease.expires_at <= now
            ):
                return False
            lease.heartbeat_at = now
            lease.expires_at = expires
            return True

    def release_lease(self, name: str, holder_id: str) -> bool:
        name, holder_id = self._lease_identity(name, holder_id)
        with self._transaction() as session:
            lease = session.get(WorkerLease, name)
            if lease is None or lease.holder_id != holder_id:
                return False
            session.delete(lease)
            return True


def _install_intent_dispatch_protocol():
    """Install one-shot order-intent capabilities with closure-held registries."""

    @dataclass(frozen=True, slots=True)
    class CapabilityState:
        repository: ExecutionRepository
        binding: IntentDispatchBinding
        lease_version: int
        validated_at: datetime | None

    permits: WeakKeyDictionary[object, CapabilityState] = WeakKeyDictionary()
    consumed: WeakKeyDictionary[object, CapabilityState] = WeakKeyDictionary()
    capability_lock = threading.Lock()

    class IntentPermit:
        __slots__ = ("__weakref__",)

        def __new__(cls):
            raise TypeError("IntentDispatchPermit cannot be constructed directly")

    class ConsumedIntent:
        __slots__ = ("__weakref__",)

        def __new__(cls):
            raise TypeError("ConsumedIntentDispatch cannot be constructed directly")

    def load_binding(
        repository: ExecutionRepository,
        session: Session,
        intent: ExecutionIntent,
        order: ManagedOrder,
        holder_id: str,
        *,
        validation_now: datetime | None = None,
    ) -> tuple[IntentDispatchBinding, int]:
        run = session.get(StrategyRun, intent.run_id)
        connection = None if run is None else session.get(ApiConnection, run.api_connection_id)
        if run is None or connection is None:
            raise RepositoryNotFound("strategy run or API connection was not found")
        kind_to_order_kind = {
            "create_ordinary": "ordinary",
            "cancel_ordinary": "ordinary",
            "create_price_triggered": "price_triggered",
            "cancel_price_triggered": "price_triggered",
        }
        if (
            intent.kind not in kind_to_order_kind
            or intent.managed_order_id != order.id
            or order.kind != kind_to_order_kind[intent.kind]
            or order.run_id != run.id
            or intent.side != order.side
            or run.status not in _PROTECTED_RUN_STATUSES
        ):
            raise StateConflict("order dispatch managed-order binding conflicts")
        if intent.kind == "create_price_triggered" and order.dynamic_full_close:
            raise StateConflict(
                "dynamic full-close price create has no dispatch authority"
            )
        try:
            payload = json.loads(intent.payload_json)
            if (
                intent.kind == "create_price_triggered"
                and payload.get("full_close") is True
            ):
                raise RepositoryValidationError(
                    "dynamic full-close price create has no dispatch authority"
                )
            operation = payload.get("operation")
            expected_payload_json = _expected_specialized_intent_payload(
                run,
                order,
                intent,
            )
        except (
            ArithmeticError,
            AttributeError,
            ExecutionRepositoryError,
            TypeError,
            ValueError,
        ):
            raise StateConflict("order intent payload is invalid") from None
        if intent.payload_json != expected_payload_json:
            raise StateConflict("order intent payload conflicts")
        identity = _account_identity(connection.account_identity)
        settle = _settle(run.settle)
        contract = _contract(run.contract)
        namespace = execution_source_namespace(run.environment, identity, settle)
        repository._assert_execution_scope(
            environment=run.environment, contract=contract
        )
        if (
            connection.environment != run.environment
            or connection.purpose != "trading"
            or connection.status != "valid"
            or order.source_namespace != namespace
            or run.source_namespace != namespace
        ):
            raise StateConflict("order execution identity conflicts")
        _connection_allows_contract(connection, contract)
        lease = session.scalar(
            select(AccountContractExecutionLease).where(
                AccountContractExecutionLease.environment == run.environment,
                AccountContractExecutionLease.account_identity == identity,
                AccountContractExecutionLease.settle == settle,
                AccountContractExecutionLease.contract == contract,
            )
        )
        if validation_now is None:
            validation_now = repository._now()
        if (
            not isinstance(validation_now, datetime)
            or validation_now.tzinfo is None
        ):
            raise RepositoryValidationError("dispatch validation time is invalid")
        if (
            lease is None
            or lease.holder_id != holder_id
            or lease.expires_at <= validation_now
        ):
            raise StateConflict("account contract execution lease is not held")
        return (
            IntentDispatchBinding(
                intent_id=intent.id,
                intent_version=intent.version,
                managed_order_id=order.id,
                managed_order_version=order.version,
                run_id=run.id,
                run_version=run.version,
                api_connection_id=connection.id,
                environment=run.environment,
                account_identity=identity,
                source_namespace=namespace,
                settle=settle,
                contract=contract,
                side=order.side,
                kind=intent.kind,
                payload_json=intent.payload_json,
                client_tag=order.client_tag,
                operation=operation,
                holder_id=holder_id,
            ),
            lease.version,
        )

    def begin(
        repository: ExecutionRepository,
        intent_id: int,
        managed_order_id: int,
        holder_id: str,
        *,
        expected_intent_version: int,
        expected_order_version: int,
    ) -> IntentPermit:
        intent_id = _positive_int("intent_id", intent_id)
        managed_order_id = _positive_int("managed_order_id", managed_order_id)
        expected_intent_version = _expected_version(expected_intent_version)
        expected_order_version = _expected_version(expected_order_version)
        holder_id = _bounded_text("holder_id", holder_id, maximum=120)
        if _HOLDER_ID_RE.fullmatch(holder_id) is None:
            raise RepositoryValidationError("holder_id is not canonical")
        with repository._transaction() as session:
            intent = session.get(ExecutionIntent, intent_id)
            order = session.get(ManagedOrder, managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("execution intent or managed order was not found")
            if (
                order.purpose == "cross_take_profit"
                and order.kind == "price_triggered"
            ):
                if not _cross_price_order_pair_ready_in_session(session, order):
                    raise StateConflict(
                        "cross take-profit pair is not ready for dispatch"
                    )
            allowed_order_statuses = (
                {"prepared"}
                if intent.kind in {"create_ordinary", "create_price_triggered"}
                else {"submitted", "open", "partially_filled"}
            )
            if (
                intent.status != "prepared"
                or intent.version != expected_intent_version
                or order.status not in allowed_order_statuses
                or order.version != expected_order_version
            ):
                raise StateConflict("intent and managed order must be fresh and prepared")
            binding, lease_version = load_binding(
                repository, session, intent, order, holder_id
            )
            if intent.kind == "create_price_triggered":
                # Price creates first receive a preflight-only permit.  GET and
                # trigger validation happen while durable state stays prepared.
                next_intent_version = intent.version + 1
                next_order_version = order.version
            else:
                intent.status = "dispatching"
                intent.version += 1
                intent.updated_at = repository._now()
                if intent.kind in {"cancel_ordinary", "cancel_price_triggered"}:
                    order.status = "cancel_pending"
                    order.version += 1
                    order.updated_at = repository._now()
                next_intent_version = intent.version
                next_order_version = order.version
            binding = IntentDispatchBinding(
                **{
                    **binding.__dict__,
                    "intent_version": next_intent_version,
                    "managed_order_version": next_order_version,
                }
            )
        permit = object.__new__(IntentPermit)
        with capability_lock:
            permits[permit] = CapabilityState(
                repository, binding, lease_version, None
            )
        return permit

    def inspect(
        repository: ExecutionRepository, permit: IntentPermit
    ) -> IntentDispatchBinding:
        if not isinstance(permit, IntentPermit):
            raise StateConflict("intent dispatch permit is invalid")
        with capability_lock:
            state = permits.get(permit)
        if state is None or state.repository is not repository:
            raise StateConflict("intent dispatch permit is unavailable")
        return state.binding

    def consume(
        repository: ExecutionRepository,
        permit: IntentPermit,
        *,
        expected_binding: IntentDispatchBinding,
        lease_ttl_seconds: int,
    ) -> ConsumedIntent:
        if not isinstance(permit, IntentPermit):
            raise StateConflict("intent dispatch permit is invalid")
        lease_ttl_seconds = repository._lease_ttl(lease_ttl_seconds)
        with capability_lock:
            state = permits.pop(permit, None)
        if state is None or state.repository is not repository or state.binding != expected_binding:
            raise StateConflict("intent dispatch permit binding conflicts")
        with repository._transaction() as session:
            intent = session.get(ExecutionIntent, state.binding.intent_id)
            order = session.get(ManagedOrder, state.binding.managed_order_id)
            run = session.get(StrategyRun, state.binding.run_id)
            connection = session.get(ApiConnection, state.binding.api_connection_id)
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("intent dispatch records were not found")
            price_create_preflight = state.binding.kind == "create_price_triggered"
            expected_intent_status = (
                "prepared" if price_create_preflight else "dispatching"
            )
            expected_intent_version = (
                state.binding.intent_version - 1
                if price_create_preflight
                else state.binding.intent_version
            )
            if (
                intent.status != expected_intent_status
                or intent.version != expected_intent_version
                or intent.managed_order_id != order.id
                or order.version != state.binding.managed_order_version
                or order.status
                != (
                    "prepared"
                    if state.binding.kind in {"create_ordinary", "create_price_triggered"}
                    else "cancel_pending"
                )
                or run.version != state.binding.run_version
                or run.status not in _PROTECTED_RUN_STATUSES
                or connection.environment != state.binding.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != state.binding.account_identity
            ):
                raise StateConflict("dispatching intent changed before Gate I/O")
            current_binding, lease_version = load_binding(
                repository, session, intent, order, state.binding.holder_id
            )
            if price_create_preflight:
                current_binding = IntentDispatchBinding(
                    **{
                        **current_binding.__dict__,
                        "intent_version": current_binding.intent_version + 1,
                    }
                )
            if current_binding != state.binding or lease_version != state.lease_version:
                raise StateConflict("intent dispatch or lease binding changed")
            now = repository._now()
            if price_create_preflight:
                intent.status = "dispatching"
                intent.version += 1
                intent.updated_at = now
            lease = session.scalar(
                select(AccountContractExecutionLease).where(
                    AccountContractExecutionLease.environment == state.binding.environment,
                    AccountContractExecutionLease.account_identity == state.binding.account_identity,
                    AccountContractExecutionLease.settle == state.binding.settle,
                    AccountContractExecutionLease.contract == state.binding.contract,
                )
            )
            desired_expiry = now + timedelta(seconds=lease_ttl_seconds)
            lease.heartbeat_at = now
            if lease.expires_at < desired_expiry:
                lease.expires_at = desired_expiry
            lease.version += 1
            renewed_lease_version = lease.version
        capability = object.__new__(ConsumedIntent)
        with capability_lock:
            consumed[capability] = CapabilityState(
                repository, state.binding, renewed_lease_version, now
            )
        return capability

    def claim(
        repository: ExecutionRepository,
        capability: ConsumedIntent,
        *,
        expected_binding: IntentDispatchBinding,
    ) -> None:
        if not isinstance(capability, ConsumedIntent):
            raise StateConflict("consumed intent dispatch capability is invalid")
        with capability_lock:
            state = consumed.pop(capability, None)
        if state is None or state.repository is not repository or state.binding != expected_binding:
            raise StateConflict("consumed intent dispatch binding conflicts")
        if state.binding.kind == "create_price_triggered":
            raise StateConflict(
                "price create requires deadline-bound claim authority"
            )
        with repository._transaction() as session:
            intent = session.get(ExecutionIntent, state.binding.intent_id)
            order = session.get(ManagedOrder, state.binding.managed_order_id)
            run = session.get(StrategyRun, state.binding.run_id)
            connection = session.get(ApiConnection, state.binding.api_connection_id)
            if intent is None or order is None or run is None or connection is None:
                raise RepositoryNotFound("intent dispatch records were not found")
            if (
                intent.status != "dispatching"
                or intent.version != state.binding.intent_version
                or intent.kind != state.binding.kind
                or intent.managed_order_id != state.binding.managed_order_id
                or intent.run_id != state.binding.run_id
                or intent.side != state.binding.side
                or order.id != state.binding.managed_order_id
                or order.version != state.binding.managed_order_version
                or order.status
                != (
                    "prepared"
                    if state.binding.kind in {"create_ordinary", "create_price_triggered"}
                    else "cancel_pending"
                )
                or order.run_id != state.binding.run_id
                or order.side != state.binding.side
                or order.source_namespace != state.binding.source_namespace
                or order.kind
                != (
                    "ordinary"
                    if state.binding.kind in {"create_ordinary", "cancel_ordinary"}
                    else "price_triggered"
                )
                or order.client_tag != state.binding.client_tag
                or run.version != state.binding.run_version
                or run.status not in _PROTECTED_RUN_STATUSES
                or run.api_connection_id != state.binding.api_connection_id
                or run.environment != state.binding.environment
                or run.settle != state.binding.settle
                or run.contract != state.binding.contract
                or run.source_namespace != state.binding.source_namespace
                or connection.environment != state.binding.environment
                or connection.purpose != "trading"
                or connection.status != "valid"
                or connection.account_identity != state.binding.account_identity
            ):
                raise StateConflict("dispatching intent changed before Gate I/O")
            current_binding, lease_version = load_binding(
                repository, session, intent, order, state.binding.holder_id
            )
            if current_binding != state.binding or lease_version != state.lease_version:
                raise StateConflict("intent dispatch or renewed lease binding changed")

    def claim_price_create(
        repository: ExecutionRepository,
        capability: ConsumedIntent,
        *,
        expected_binding: IntentDispatchBinding,
        latest_occurred_at: datetime,
        max_trade_age_seconds: int,
    ) -> bool:
        """Claim a price POST only while the latest-trade deadline is current."""

        if not isinstance(capability, ConsumedIntent):
            raise StateConflict("consumed intent dispatch capability is invalid")
        if (
            not isinstance(latest_occurred_at, datetime)
            or latest_occurred_at.tzinfo is None
            or type(max_trade_age_seconds) is not int
            or not 1 <= max_trade_age_seconds <= 300
        ):
            raise RepositoryValidationError(
                "price create claim freshness binding is invalid"
            )
        with capability_lock:
            state = consumed.pop(capability, None)
        if (
            state is None
            or state.repository is not repository
            or state.binding != expected_binding
            or state.binding.kind != "create_price_triggered"
            or state.validated_at is None
        ):
            raise StateConflict("price create claim binding conflicts")
        try:
            with repository._transaction() as session:
                intent = session.get(ExecutionIntent, state.binding.intent_id)
                order = session.get(ManagedOrder, state.binding.managed_order_id)
                run = session.get(StrategyRun, state.binding.run_id)
                connection = session.get(ApiConnection, state.binding.api_connection_id)
                if (
                    intent is None
                    or order is None
                    or run is None
                    or connection is None
                ):
                    raise RepositoryNotFound(
                        "price create claim records were not found"
                    )
                if (
                    intent.status != "dispatching"
                    or intent.version != state.binding.intent_version
                    or intent.kind != "create_price_triggered"
                    or intent.managed_order_id != state.binding.managed_order_id
                    or intent.run_id != state.binding.run_id
                    or intent.side != state.binding.side
                    or order.id != state.binding.managed_order_id
                    or order.version != state.binding.managed_order_version
                    or order.status != "prepared"
                    or order.run_id != state.binding.run_id
                    or order.side != state.binding.side
                    or order.source_namespace != state.binding.source_namespace
                    or order.kind != "price_triggered"
                    or order.client_tag != state.binding.client_tag
                    or order.gate_price_order_id is not None
                    or order.gate_order_id is not None
                    or run.version != state.binding.run_version
                    or run.status not in _PROTECTED_RUN_STATUSES
                    or run.api_connection_id != state.binding.api_connection_id
                    or run.environment != state.binding.environment
                    or run.settle != state.binding.settle
                    or run.contract != state.binding.contract
                    or run.source_namespace != state.binding.source_namespace
                    or connection.environment != state.binding.environment
                    or connection.purpose != "trading"
                    or connection.status != "valid"
                    or connection.account_identity != state.binding.account_identity
                ):
                    raise StateConflict(
                        "price create intent changed before final claim"
                    )
                claim_now = repository._now().astimezone(timezone.utc)
                current_binding, lease_version = load_binding(
                    repository,
                    session,
                    intent,
                    order,
                    state.binding.holder_id,
                    validation_now=claim_now,
                )
                if (
                    current_binding != state.binding
                    or lease_version != state.lease_version
                ):
                    raise StateConflict(
                        "price create or lease changed before final claim"
                    )
                occurred = latest_occurred_at.astimezone(timezone.utc)
                deadline = occurred + timedelta(seconds=max_trade_age_seconds)
                if not occurred <= claim_now <= deadline:
                    intent.status = "prepared"
                    intent.version += 1
                    intent.updated_at = claim_now
                    return False
                return True
        except Exception:
            # No authority was claimed and the transaction rolled back.  Put
            # the one-shot capability back so the coordinator can abort using
            # the consume-time attestation without consulting a broken clock.
            with capability_lock:
                consumed[capability] = state
            raise

    def abort_price_create(
        repository: ExecutionRepository,
        capability: ConsumedIntent,
        *,
        expected_binding: IntentDispatchBinding,
    ) -> None:
        """Consume an unclaimed price-create capability and safely re-arm it."""

        if not isinstance(capability, ConsumedIntent):
            raise StateConflict("consumed intent dispatch capability is invalid")
        with capability_lock:
            state = consumed.pop(capability, None)
        if (
            state is None
            or state.repository is not repository
            or state.binding != expected_binding
            or state.binding.kind != "create_price_triggered"
            or state.validated_at is None
        ):
            raise StateConflict("price create abort binding conflicts")
        with repository._transaction() as session:
            intent = session.get(ExecutionIntent, state.binding.intent_id)
            order = session.get(ManagedOrder, state.binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound("price create dispatch records were not found")
            if (
                intent.managed_order_id != order.id
                or intent.kind != "create_price_triggered"
                or intent.status != "dispatching"
                or intent.version != state.binding.intent_version
                or order.kind != "price_triggered"
                or order.status != "prepared"
                or order.version != state.binding.managed_order_version
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
            ):
                raise StateConflict("price create abort durable binding conflicts")
            current_binding, lease_version = load_binding(
                repository,
                session,
                intent,
                order,
                state.binding.holder_id,
                validation_now=state.validated_at,
            )
            if (
                current_binding != state.binding
                or lease_version != state.lease_version
            ):
                raise StateConflict("price create abort lease binding conflicts")
            intent.status = "prepared"
            intent.version += 1
            intent.updated_at = state.validated_at

    def cancel_crossed_price_create_before_send(
        repository: ExecutionRepository,
        permit: IntentPermit,
        *,
        expected_binding: IntentDispatchBinding,
    ) -> PreparedPriceOrder:
        """Terminalize one proven-unsent trigger whose condition already crossed."""

        if not isinstance(permit, IntentPermit):
            raise StateConflict("intent dispatch permit is invalid")
        with capability_lock:
            state = permits.pop(permit, None)
        if (
            state is None
            or state.repository is not repository
            or state.binding != expected_binding
            or state.binding.kind != "create_price_triggered"
        ):
            raise StateConflict("crossed price create permit binding conflicts")
        with repository._transaction() as session:
            intent = session.get(ExecutionIntent, state.binding.intent_id)
            order = session.get(ManagedOrder, state.binding.managed_order_id)
            if intent is None or order is None:
                raise RepositoryNotFound(
                    "crossed price create records were not found"
                )
            if (
                intent.status != "prepared"
                or intent.version != state.binding.intent_version - 1
                or intent.kind != "create_price_triggered"
                or intent.managed_order_id != order.id
                or order.status != "prepared"
                or order.version != state.binding.managed_order_version
                or order.kind != "price_triggered"
                or order.gate_price_order_id is not None
                or order.gate_order_id is not None
                or order.filled_quantity != ZERO
                or order.terminal_fill_quantity is not None
            ):
                raise StateConflict(
                    "crossed price create durable binding conflicts"
                )
            current_binding, lease_version = load_binding(
                repository,
                session,
                intent,
                order,
                state.binding.holder_id,
            )
            current_binding = IntentDispatchBinding(
                **{
                    **current_binding.__dict__,
                    "intent_version": current_binding.intent_version + 1,
                }
            )
            if (
                current_binding != state.binding
                or lease_version != state.lease_version
            ):
                raise StateConflict(
                    "crossed price create lease binding conflicts"
                )
            now = repository._now()
            order.status = "canceled"
            order.terminal_fill_quantity = ZERO
            order.version += 1
            order.updated_at = now
            intent.status = "failed"
            intent.error_code = PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
            intent.version += 1
            intent.updated_at = now
            session.flush()
            return PreparedPriceOrder(
                order=repository._detach(session, order),
                intent=repository._detach(session, intent),
            )

    ExecutionRepository.begin_intent_dispatch = begin
    ExecutionRepository.inspect_intent_dispatch = inspect
    ExecutionRepository.consume_intent_dispatch = consume
    ExecutionRepository.claim_consumed_intent_dispatch = claim
    ExecutionRepository.claim_price_create_dispatch = claim_price_create
    ExecutionRepository.abort_price_create_dispatch = abort_price_create
    ExecutionRepository.cancel_crossed_price_create_before_send = (
        cancel_crossed_price_create_before_send
    )
    return IntentPermit, ConsumedIntent


IntentDispatchPermit, ConsumedIntentDispatch = _install_intent_dispatch_protocol()
del _install_intent_dispatch_protocol


__all__ = [
    "AllocationConflict",
    "AccountActionReconcileRoute",
    "ExecutionRepository",
    "ExecutionRepositoryError",
    "FillConflict",
    "FillRecoveryInspection",
    "IdempotencyConflict",
    "IntentDispatchBinding",
    "IntentDispatchPermit",
    "ManagedFillOrderBinding",
    "OrderReconcileRoute",
    "PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR",
    "ConsumedIntentDispatch",
    "CrossPriceOrderPreparation",
    "PreparedCrossPriceOrderPair",
    "PreparedOrdinaryOrder",
    "PreparedPriceOrder",
    "PriceOrderReconcileBinding",
    "UnknownPriceParentRecoveryBinding",
    "RepositoryNotFound",
    "RepositoryValidationError",
    "StateConflict",
]
