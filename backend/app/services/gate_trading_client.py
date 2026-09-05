"""Fail-closed Gate USDT futures preflight protocol boundary.

The adapter in this module does not persist execution state.  Read operations are
bounded and validate the response before returning it.  Its write primitives are
kept private to :class:`GateTradingPreflight`, which requires a repository-backed
dispatch authorization before they can be reached.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import math
import re
import threading
from typing import Any, Awaitable, Callable, Literal, Protocol
from weakref import WeakKeyDictionary

import httpx

from app.core.security import SecretBox
from app.services.connections import parse_allowed_contracts
from app.services.gate_client import (
    GateApiError,
    GateClockError,
    GateOutcomeUnknown,
    GateSignedTransport,
    LiveTradingDisabled,
    parse_gate_decimal,
    parse_gate_int64_id,
)
from app.services.execution_repository import (
    AccountActionDispatchPermit,
    ConsumedAccountActionDispatch,
    ConsumedIntentDispatch,
    ExecutionRepository,
    IntentDispatchBinding,
    IntentDispatchPermit,
    ManagedFillOrderBinding,
    RepositoryValidationError,
    StateConflict,
    UnknownPriceParentRecoveryBinding,
    ValidatedPreflightProof,
)


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_IDENTITY_HASH_RE = re.compile(r"[0-9a-f]{64}\Z")
_MAX_PAGE_SIZE = 100
_MAX_PAGES = 100
_MAX_ITEMS = 10_000
_MAX_INT64 = 9_223_372_036_854_775_807
_MAX_RECOVERY_REQUESTS = 1_536
_MAX_RECOVERY_ITEMS = 20_000
_RECOVERY_GET_ATTEMPT_CREDITS = 3
_PRICE_CREATE_CONFIRM_DELAYS = (0.1, 0.2, 0.4)
_CANONICAL_SIGNED_INTEGER_RE = re.compile(r"(?:0|[1-9][0-9]*|-[1-9][0-9]*)\Z")
_CLIENT_TAG_RE = re.compile(r"t-[A-Za-z0-9_.-]{1,28}\Z")


class GateTradingProtocolError(RuntimeError):
    """Gate returned a response that cannot be safely interpreted."""


class GatePreSendValidationError(GateTradingProtocolError):
    """Local/latest-trade validation proved that no Gate write may be sent."""


class GatePriceTriggerCrossed(GatePreSendValidationError):
    """The latest Gate trade already satisfies the planned trigger."""


class _PriceCreateFinalClaimError(RuntimeError):
    """Preserve a local final-claim failure across the transport boundary."""

    def __init__(self, original: Exception) -> None:
        self.original = original
        super().__init__("price create final claim failed locally")


class GatePaginationTruncated(GateTradingProtocolError):
    """A complete account-wide list could not be proven within local bounds."""


@dataclass
class _RecoveryReadBudget:
    max_requests: int
    max_items: int
    requests: int = 0
    items: int = 0

    def claim_request(self) -> None:
        if self.requests + _RECOVERY_GET_ATTEMPT_CREDITS > self.max_requests:
            raise GatePaginationTruncated(
                "Gate recovery transport-attempt request budget is exhausted"
            )
        self.requests += _RECOVERY_GET_ATTEMPT_CREDITS

    def claim_items(self, count: int) -> None:
        if type(count) is not int or count < 0:
            raise GateTradingProtocolError(
                "Gate recovery raw item count is invalid"
            )
        if self.items + count > self.max_items:
            raise GatePaginationTruncated(
                "Gate recovery item budget is exhausted"
            )
        self.items += count


class GatePreflightBlocked(RuntimeError):
    """Known exchange or local state makes strategy startup unsafe."""


class _SignedTransport(Protocol):
    async def get(
        self,
        endpoint: str,
        *,
        authenticated: bool,
        params: dict[str, str | int] | None = None,
        idempotent: bool = False,
    ) -> Any: ...

    async def post(
        self,
        endpoint: str,
        *,
        params: dict[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any: ...

    async def get_decimal_response(
        self,
        endpoint: str,
        *,
        authenticated: bool,
        params: dict[str, str | int] | None = None,
        idempotent: bool = False,
    ) -> Any: ...

    async def post_decimal_response(
        self,
        endpoint: str,
        *,
        params: dict[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any: ...

    async def delete_decimal_response(
        self,
        endpoint: str,
        *,
        params: dict[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any: ...

    async def delete(
        self,
        endpoint: str,
        *,
        params: dict[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class GateFuturesAccount:
    margin_mode: int
    position_mode: Literal["single", "dual"]
    enable_credit: bool


@dataclass(frozen=True)
class GateFuturesContract:
    name: str
    status: str
    enable_decimal: bool
    quanto_multiplier: Decimal | None = None
    order_size_min: Decimal | None = None
    market_order_slip_ratio: Decimal | None = None
    order_price_round: Decimal | None = None


@dataclass(frozen=True)
class GateFuturesPosition:
    contract: str
    mode: Literal["single", "dual_long", "dual_short"]
    size: Decimal
    pos_margin_mode: str
    leverage: Decimal
    cross_leverage_limit: Decimal
    lever: Decimal
    entry_price: Decimal | None = None
    mark_price: Decimal | None = None
    margin: Decimal | None = None
    unrealized_pnl: Decimal | None = None
    liquidation_price: Decimal | None = None


@dataclass(frozen=True)
class GateOpenOrder:
    gate_id: str
    contract: str
    status: str


@dataclass(frozen=True)
class GateFuturesOrder:
    gate_id: str
    client_tag: str
    contract: str
    signed_size: int
    left: int
    price: str
    tif: str
    reduce_only: bool
    exchange_status: str
    finish_as: str | None
    lifecycle_state: Literal[
        "open", "partially_filled", "filled", "canceled", "unknown"
    ]
    discrepancy: str | None = None


@dataclass(frozen=True)
class GateLatestTrade:
    trade_id: str
    contract: str
    price: Decimal
    occurred_at: datetime
    observed_at: datetime | None = None


@dataclass(frozen=True)
class GateFuturesFill:
    trade_id: str
    order_id: str
    contract: str
    text: str
    signed_size: int
    close_size: int
    price: Decimal
    fee: Decimal
    occurred_at: datetime


@dataclass(frozen=True)
class GatePriceOrderCreateAck:
    parent_id: str


@dataclass(frozen=True)
class GatePriceTriggeredOrder:
    parent_id: str
    contract: str
    signed_size: int
    price: str
    tif: str
    reduce_only: bool
    auto_size: str | None
    trigger_price: Decimal
    rule: int
    expiration: int
    strategy_type: int
    price_type: int
    exchange_status: str
    finish_as: str
    trade_id: str | None
    order_type: str | None
    created_at: datetime | None
    lifecycle_state: Literal["open", "triggered", "canceled", "failed", "unknown"]
    discrepancy: str | None = None


@dataclass(frozen=True)
class GateTradingSnapshot:
    account: GateFuturesAccount
    positions: tuple[GateFuturesPosition, ...]
    ordinary_orders: tuple[GateOpenOrder, ...]
    price_orders: tuple[GateOpenOrder, ...]
    contract: GateFuturesContract


@dataclass(frozen=True)
class GateRecoverySnapshot:
    source_namespace: str
    settle: str
    contract: str
    account: GateFuturesAccount
    positions: tuple[GateFuturesPosition, ...]
    ordinary_order_overview: tuple[GateOpenOrder, ...]
    price_order_overview: tuple[GateOpenOrder, ...]
    ordinary_orders: tuple[GateFuturesOrder, ...]
    price_orders: tuple[GatePriceTriggeredOrder, ...]
    fills: tuple[GateFuturesFill, ...]
    inspected_bindings: tuple[ManagedFillOrderBinding, ...]
    validated_fills: tuple[GateValidatedFill, ...]
    watermark: GateFillWatermarkSnapshot | None
    from_time: datetime
    to_time: datetime
    overlap_window_version: int
    clock_skew_ms: int
    discrepancies: tuple[str, ...]
    _permit: object = field(repr=False, compare=False)


@dataclass(frozen=True)
class GateValidatedFill:
    side_cycle_id: int
    managed_order_id: int
    gate_trade_id: str
    layer_no: int
    quantity: Decimal
    price: Decimal
    fee: Decimal
    occurred_at: datetime
    authority: ManagedFillOrderBinding

    def as_batch_item(self) -> dict[str, object]:
        return {
            "side_cycle_id": self.side_cycle_id,
            "managed_order_id": self.managed_order_id,
            "gate_trade_id": self.gate_trade_id,
            "layer_no": self.layer_no,
            "quantity": self.quantity,
            "price": self.price,
            "fee": self.fee,
            "occurred_at": self.occurred_at,
        }


@dataclass(frozen=True)
class GateFillWatermarkSnapshot:
    last_gate_time: datetime
    last_gate_trade_id: str | None
    overlap_window_version: int
    version: int


@dataclass(frozen=True)
class GateReconcileCandidate:
    status: Literal["confirmed", "unknown"]
    snapshot: GateTradingSnapshot
    reason: str


@dataclass(frozen=True)
class _GateClientBinding:
    environment: str
    purpose: str
    allowed_contracts: tuple[str, ...]
    api_connection_id: int | None
    account_identity: str | None
    write_lease_seconds: int
    execution_authority: object | None


def _bounded_positive_int(name: str, value: object, maximum: int) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"{name} is outside bounds")
    return value


def _canonical_contract(value: object, *, field: str = "contract") -> str:
    if not isinstance(value, str) or _CONTRACT_RE.fullmatch(value) is None:
        raise ValueError(f"{field} is invalid")
    return value


def _mapping(value: object, *, name: str) -> dict[str, Any]:
    if type(value) is not dict:
        raise GateTradingProtocolError(f"Gate {name} response is invalid")
    return value


def _decimal(value: object, *, field: str) -> Decimal:
    try:
        return parse_gate_decimal(value, field=field)
    except Exception as error:
        raise GateTradingProtocolError(f"Gate {field} is invalid") from error


def _position_size(value: object) -> Decimal:
    if type(value) is int:
        parsed = value
    elif isinstance(value, str) and _CANONICAL_SIGNED_INTEGER_RE.fullmatch(value):
        parsed = int(value)
    else:
        raise GateTradingProtocolError("Gate position size is invalid")
    if not -_MAX_INT64 - 1 <= parsed <= _MAX_INT64:
        raise GateTradingProtocolError("Gate position size is invalid")
    return Decimal(parsed)


def _client_tag(value: object) -> str:
    if not isinstance(value, str) or _CLIENT_TAG_RE.fullmatch(value) is None:
        raise ValueError("client tag is invalid")
    return value


def _canonical_order_integer(value: object, *, field: str) -> int:
    if type(value) is int:
        parsed = value
    elif isinstance(value, str) and _CANONICAL_SIGNED_INTEGER_RE.fullmatch(value):
        parsed = int(value)
    else:
        raise GateTradingProtocolError(f"Gate order {field} is invalid")
    if not -_MAX_INT64 <= parsed <= _MAX_INT64:
        raise GateTradingProtocolError(f"Gate order {field} is invalid")
    return parsed


def _latest_trade_size(value: object) -> int:
    if type(value) is int:
        parsed = value
    elif isinstance(value, str) and _CANONICAL_SIGNED_INTEGER_RE.fullmatch(value):
        parsed = int(value)
    else:
        raise GateTradingProtocolError("Gate latest trade fields are invalid")
    if parsed == 0 or not -_MAX_INT64 - 1 <= parsed <= _MAX_INT64:
        raise GateTradingProtocolError("Gate latest trade fields are invalid")
    return parsed


def _fill_integer(value: object, *, field: str, allow_zero: bool) -> int:
    if type(value) is int:
        parsed = value
    elif isinstance(value, str) and _CANONICAL_SIGNED_INTEGER_RE.fullmatch(value):
        parsed = int(value)
    else:
        raise GateTradingProtocolError(f"Gate fill {field} is invalid")
    if not -_MAX_INT64 - 1 <= parsed <= _MAX_INT64 or (
        not allow_zero and parsed == 0
    ):
        raise GateTradingProtocolError(f"Gate fill {field} is invalid")
    return parsed


def _fill_text(value: object) -> str:
    if (
        not isinstance(value, str)
        or len(value) > 64
        or not value.isascii()
        or any(ord(character) < 0x20 or ord(character) == 0x7F for character in value)
    ):
        raise GateTradingProtocolError("Gate fill text is invalid")
    return value


def _positive_timestamp(value: object) -> Decimal:
    if type(value) not in {int, Decimal}:
        raise GateTradingProtocolError("Gate latest trade fields are invalid")
    parsed = Decimal(value)
    if not parsed.is_finite() or parsed <= 0:
        raise GateTradingProtocolError("Gate latest trade fields are invalid")
    return parsed


def _timestamp_datetime(value: Decimal) -> datetime:
    seconds = int(value)
    microseconds = int((value - Decimal(seconds)) * Decimal(1_000_000))
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc) + timedelta(
            microseconds=microseconds
        )
    except (OverflowError, OSError, ValueError) as error:
        raise GateTradingProtocolError("Gate latest trade time is invalid") from error


def _terminal_fill_quantity(order: GateFuturesOrder) -> Decimal | None:
    if order.lifecycle_state not in {"filled", "canceled"}:
        return None
    return Decimal(abs(order.signed_size) - abs(order.left))


class GateTradingClient:
    """Strict protocol DTOs and bounded account-wide reads.

    The caller supplies a :class:`GateSignedTransport`; an injected HTTP client
    therefore retains its existing ownership and lifecycle semantics.
    """

    def __setattr__(self, name: str, value: object) -> None:
        if name in {"_transport", "_repository", "_binding"} and hasattr(self, name):
            raise AttributeError(f"{name} is immutable")
        super().__setattr__(name, value)

    @property
    def environment(self) -> str:
        return self._binding.environment

    @property
    def purpose(self) -> str:
        return self._binding.purpose

    @property
    def allowed_contracts(self) -> tuple[str, ...]:
        return self._binding.allowed_contracts

    @property
    def api_connection_id(self) -> int | None:
        return self._binding.api_connection_id

    @property
    def account_identity(self) -> str | None:
        return self._binding.account_identity

    async def aclose(self) -> None:
        close = getattr(self._transport, "aclose", None)
        if callable(close):
            await close()

    @staticmethod
    def _settle(value: object) -> str:
        if value != "usdt":
            raise ValueError("settle must be canonical usdt")
        return "usdt"

    def _allowed_contract(self, value: object) -> str:
        contract = _canonical_contract(value)
        if contract not in self.allowed_contracts:
            raise GatePreflightBlocked("contract is outside the connection allowlist")
        return contract

    async def get_account(
        self,
        settle: object = "usdt",
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> GateFuturesAccount:
        settle = self._settle(settle)
        if _budget is not None:
            _budget.claim_request()
        payload = _mapping(
            await self._transport.get(
                f"/futures/{settle}/accounts",
                authenticated=True,
                idempotent=True,
            ),
            name="futures account",
        )
        margin_mode = payload.get("margin_mode")
        position_mode = payload.get("position_mode")
        enable_credit = payload.get("enable_credit")
        if type(margin_mode) is not int:
            raise GateTradingProtocolError("Gate account margin mode is invalid")
        if position_mode not in {"single", "dual"}:
            raise GateTradingProtocolError("Gate account position mode is unsupported")
        if type(enable_credit) is not bool:
            raise GateTradingProtocolError("Gate account credit mode is unproven")
        return GateFuturesAccount(
            margin_mode=margin_mode,
            position_mode=position_mode,
            enable_credit=enable_credit,
        )

    async def get_server_time(
        self, *, _budget: _RecoveryReadBudget | None = None
    ) -> datetime:
        if _budget is not None:
            _budget.claim_request()
        payload = _mapping(
            await self._transport.get(
                "/spot/time", authenticated=False, idempotent=True
            ),
            name="server time",
        )
        if set(payload) != {"server_time"}:
            raise GateTradingProtocolError("Gate server time response is invalid")
        server_time = payload.get("server_time")
        if type(server_time) is not int or not 1 <= server_time <= _MAX_INT64:
            raise GateTradingProtocolError("Gate server time response is invalid")
        try:
            return datetime.fromtimestamp(
                server_time // 1_000, tz=timezone.utc
            ).replace(microsecond=(server_time % 1_000) * 1_000)
        except (OverflowError, OSError, ValueError) as error:
            raise GateTradingProtocolError("Gate server time is outside bounds") from error

    async def list_positions(
        self,
        settle: object = "usdt",
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateFuturesPosition, ...]:
        settle = self._settle(settle)
        pages = await self._all_pages(
            f"/futures/{settle}/positions",
            {},
            list_name="positions",
            _budget=_budget,
        )
        positions = tuple(self._parse_position(item) for item in pages)
        identities = [(item.contract, item.mode) for item in positions]
        if len(identities) != len(set(identities)):
            raise GateTradingProtocolError("Gate positions contain duplicate identities")
        return positions

    async def list_open_orders(
        self,
        settle: object = "usdt",
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateOpenOrder, ...]:
        settle = self._settle(settle)
        pages = await self._all_pages(
            f"/futures/{settle}/orders",
            {"status": "open"},
            list_name="ordinary orders",
            _budget=_budget,
            decimal_response=True,
        )
        orders = tuple(self._parse_open_order(item, kind="ordinary") for item in pages)
        if len(orders) != len({item.gate_id for item in orders}):
            raise GateTradingProtocolError("Gate ordinary orders contain duplicate IDs")
        return orders

    async def list_open_price_orders(
        self,
        settle: object = "usdt",
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateOpenOrder, ...]:
        settle = self._settle(settle)
        pages = await self._all_pages(
            f"/futures/{settle}/price_orders",
            {"status": "open"},
            list_name="price orders",
            _budget=_budget,
            decimal_response=True,
        )
        orders = tuple(self._parse_open_order(item, kind="price") for item in pages)
        if len(orders) != len({item.gate_id for item in orders}):
            raise GateTradingProtocolError("Gate price orders contain duplicate IDs")
        return orders

    async def get_contract(
        self, settle: object, contract: object
    ) -> GateFuturesContract:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        payload = _mapping(
            await self._transport.get(
                f"/futures/{settle}/contracts/{contract}",
                authenticated=False,
                idempotent=True,
            ),
            name="contract",
        )
        name = payload.get("name")
        status = payload.get("status")
        enable_decimal = payload.get("enable_decimal")
        if name != contract:
            raise GateTradingProtocolError("Gate contract identity is invalid")
        if not isinstance(status, str) or not status:
            raise GateTradingProtocolError("Gate contract status is invalid")
        if type(enable_decimal) is not bool:
            raise GateTradingProtocolError("Gate contract decimal-size mode is unproven")
        risk_values: dict[str, Decimal | None] = {}
        for response_name, result_name in (
            ("quanto_multiplier", "quanto_multiplier"),
            ("order_size_min", "order_size_min"),
            ("market_order_slip_ratio", "market_order_slip_ratio"),
            ("order_price_round", "order_price_round"),
        ):
            raw = payload.get(response_name)
            if raw is None:
                risk_values[result_name] = None
                continue
            if response_name == "order_size_min" and type(raw) is int:
                raw = str(raw)
            parsed = _decimal(raw, field=f"contract {response_name}")
            if parsed <= 0:
                raise GateTradingProtocolError(
                    f"Gate contract {response_name} is invalid"
                )
            risk_values[result_name] = parsed
        return GateFuturesContract(
            name,
            status,
            enable_decimal,
            **risk_values,
        )

    async def get_ordinary_order(
        self, settle: object, contract: object, order_ref: object
    ) -> GateFuturesOrder:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        try:
            if isinstance(order_ref, str) and _CLIENT_TAG_RE.fullmatch(order_ref):
                reference = order_ref
            else:
                reference = parse_gate_int64_id(order_ref, field="order id")
        except Exception as error:
            raise ValueError("order reference is invalid") from error
        payload = _mapping(
            await self._transport.get_decimal_response(
                f"/futures/{settle}/orders/{reference}",
                authenticated=True,
                idempotent=True,
            ),
            name="ordinary order",
        )
        parsed = self._parse_ordinary_order(payload, expected_contract=contract)
        if isinstance(order_ref, str) and _CLIENT_TAG_RE.fullmatch(order_ref):
            if parsed.client_tag != reference:
                raise GateTradingProtocolError("Gate ordinary order client tag conflicts")
        elif parsed.gate_id != reference:
            raise GateTradingProtocolError("Gate ordinary order ID conflicts")
        return parsed

    async def get_price_triggered_child_order(
        self,
        settle: object,
        contract: object,
        child_order_id: object,
        *,
        parent_order_id: object,
        expected_signed_size: object,
        expected_reduce_only: object,
    ) -> GateFuturesOrder:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        try:
            child_id = parse_gate_int64_id(child_order_id, field="child order id")
            parent_id = parse_gate_int64_id(parent_order_id, field="price order id")
            signed_size = _canonical_order_integer(
                expected_signed_size, field="expected child size"
            )
            if signed_size == 0 or type(expected_reduce_only) is not bool:
                raise ValueError
        except Exception as error:
            raise ValueError("price-triggered child identity is invalid") from error
        payload = _mapping(
            await self._transport.get_decimal_response(
                f"/futures/{settle}/orders/{child_id}",
                authenticated=True,
                idempotent=True,
            ),
            name="price-triggered child order",
        )
        return self._parse_ordinary_order(
            payload,
            expected_contract=contract,
            expected_gate_id=child_id,
            expected_size=signed_size,
            expected_reduce_only=expected_reduce_only,
            expected_price_parent_id=parent_id,
        )

    async def list_ordinary_orders(
        self,
        settle: object,
        contract: object,
        status: object,
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateFuturesOrder, ...]:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        if status not in {"open", "finished"}:
            raise ValueError("ordinary order list status is unsupported")
        pages = await self._all_pages(
            f"/futures/{settle}/orders",
            {"status": status, "contract": contract},
            list_name=f"{status} ordinary orders",
            decimal_response=True,
            _budget=_budget,
        )
        orders = tuple(
            self._parse_ordinary_order(item, expected_contract=contract)
            for item in pages
        )
        ids = [item.gate_id for item in orders]
        if len(ids) != len(set(ids)):
            raise GateTradingProtocolError("Gate ordinary order list contains duplicate IDs")
        if any(item.exchange_status != status for item in orders):
            raise GateTradingProtocolError("Gate ordinary order list status conflicts")
        return orders

    async def find_ordinary_order_by_client_tag(
        self, settle: object, contract: object, client_tag: object
    ) -> GateFuturesOrder | None:
        tag = _client_tag(client_tag)
        open_orders = await self.list_ordinary_orders(settle, contract, "open")
        finished_orders = await self.list_ordinary_orders(settle, contract, "finished")
        matches = [
            order
            for order in (*open_orders, *finished_orders)
            if order.client_tag == tag
        ]
        if len(matches) > 1:
            raise GateTradingProtocolError(
                "Gate client tag recovery has multiple or conflicting results"
            )
        return matches[0] if matches else None

    async def get_latest_trade(
        self, settle: object, contract: object
    ) -> GateLatestTrade:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        payload = await self._transport.get_decimal_response(
            f"/futures/{settle}/trades",
            authenticated=False,
            params={"contract": contract, "limit": 1},
            idempotent=True,
        )
        if not isinstance(payload, list) or len(payload) != 1:
            raise GateTradingProtocolError(
                "Gate latest trade response must contain exactly one item"
            )
        item = _mapping(payload[0], name="latest trade")
        try:
            trade_id = parse_gate_int64_id(item.get("id"), field="latest trade id")
            trade_contract = _canonical_contract(item.get("contract"))
            price = _decimal(item.get("price"), field="latest trade price")
        except Exception as error:
            raise GateTradingProtocolError("Gate latest trade identity is invalid") from error
        try:
            _latest_trade_size(item.get("size"))
            created = _positive_timestamp(item.get("create_time"))
            created_ms_value = item.get("create_time_ms")
            created_ms = (
                None
                if created_ms_value is None
                else _positive_timestamp(created_ms_value)
            )
        except GateTradingProtocolError:
            raise
        if trade_contract != contract or price <= 0:
            raise GateTradingProtocolError("Gate latest trade fields are invalid")
        if created_ms is not None:
            if created == created.to_integral_value():
                if int(created_ms) != int(created):
                    raise GateTradingProtocolError("Gate latest trade fields are invalid")
            elif abs(created_ms - created) > Decimal("0.001"):
                raise GateTradingProtocolError("Gate latest trade fields are invalid")
        occurred_at = _timestamp_datetime(created if created_ms is None else created_ms)
        observed_at = self._repository._now().astimezone(timezone.utc)
        return GateLatestTrade(
            trade_id,
            contract,
            price,
            occurred_at,
            observed_at=observed_at,
        )

    async def list_fills_timerange(
        self,
        settle: object,
        *,
        from_time: datetime,
        to_time: datetime,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateFuturesFill, ...]:
        settle = self._settle(settle)
        from_second = self._fill_window_second("from_time", from_time)
        to_second = self._fill_window_second("to_time", to_time)
        if from_second >= to_second:
            raise ValueError("fill time range must be increasing")
        return await self._all_fill_pages(
            f"/futures/{settle}/my_trades_timerange",
            {"from": from_second, "to": to_second},
            expected_contract=None,
            id_field="trade_id",
            list_name="time-range fills",
            ignore_disallowed_contracts=True,
            _budget=_budget,
        )

    async def list_order_fills(
        self,
        settle: object,
        contract: object,
        order_id: object,
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateFuturesFill, ...]:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        try:
            canonical_order_id = parse_gate_int64_id(order_id, field="order id")
        except Exception as error:
            raise ValueError("order ID is invalid") from error
        fills = await self._all_fill_pages(
            f"/futures/{settle}/my_trades",
            {"contract": contract, "order": canonical_order_id},
            expected_contract=contract,
            id_field="id",
            list_name="order fills",
            _budget=_budget,
        )
        if any(fill.order_id != canonical_order_id for fill in fills):
            raise GateTradingProtocolError("Gate fill order ID conflicts")
        return fills

    @staticmethod
    def validate_fill_for_order(
        fill: GateFuturesFill, binding: ManagedFillOrderBinding
    ) -> dict[str, object]:
        if not isinstance(fill, GateFuturesFill) or not isinstance(
            binding, ManagedFillOrderBinding
        ):
            raise ValueError("fill and managed-order binding are required")
        expected_reduce_only = binding.purpose in {
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }
        if (
            binding.reduce_only is not expected_reduce_only
            or binding.side not in {"long", "short"}
            or binding.kind not in {"ordinary", "price_triggered"}
            or binding.layer_no < 0
            or binding.contract != fill.contract
            or binding.gate_order_id != fill.order_id
            or (
                binding.kind == "ordinary"
                and binding.client_tag != fill.text
            )
        ):
            raise GateTradingProtocolError("Gate fill managed-order identity conflicts")
        size = fill.signed_size
        close_size = fill.close_size
        if not binding.reduce_only:
            pure = close_size == 0 and (
                (binding.side == "long" and size > 0)
                or (binding.side == "short" and size < 0)
            )
        elif binding.side == "long":
            pure = close_size < 0 and size < 0 and size >= close_size
        else:
            pure = close_size > 0 and size > 0 and size <= close_size
        quantity = Decimal(abs(size))
        if not pure:
            raise GateTradingProtocolError(
                "Gate fill is mixed, reversed, or has the wrong direction"
            )
        if quantity > binding.requested_quantity:
            raise GateTradingProtocolError("Gate fill quantity exceeds managed order")
        return {
            "side_cycle_id": binding.side_cycle_id,
            "managed_order_id": binding.managed_order_id,
            "gate_trade_id": fill.trade_id,
            "layer_no": binding.layer_no,
            "quantity": quantity,
            "price": fill.price,
            "fee": fill.fee,
            "occurred_at": fill.occurred_at,
        }

    async def get_price_order(
        self, settle: object, contract: object, order_id: object
    ) -> GatePriceTriggeredOrder:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        try:
            parent_id = parse_gate_int64_id(order_id, field="price order id")
        except Exception as error:
            raise ValueError("price order ID is invalid") from error
        payload = _mapping(
            await self._transport.get_decimal_response(
                f"/futures/{settle}/price_orders/{parent_id}",
                authenticated=True,
                idempotent=True,
            ),
            name="price order",
        )
        order = self._parse_price_order(payload, expected_contract=contract)
        if order.parent_id != parent_id:
            raise GateTradingProtocolError("Gate price order ID conflicts")
        return order

    async def list_price_orders(
        self,
        settle: object,
        contract: object,
        status: object,
        *,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GatePriceTriggeredOrder, ...]:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        if status not in {"open", "finished"}:
            raise ValueError("price order list status is unsupported")
        pages = await self._all_pages(
            f"/futures/{settle}/price_orders",
            {"status": status, "contract": contract},
            list_name=f"{status} price orders",
            _budget=_budget,
            decimal_response=True,
        )
        orders = tuple(
            self._parse_price_order(item, expected_contract=contract)
            for item in pages
        )
        ids = [item.parent_id for item in orders]
        if len(ids) != len(set(ids)):
            raise GateTradingProtocolError("Gate price order list contains duplicate IDs")
        if any(item.exchange_status != status for item in orders):
            raise GateTradingProtocolError("Gate price order list status conflicts")
        return orders

    async def snapshot(
        self, settle: object, contract: object
    ) -> GateTradingSnapshot:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        account = await self.get_account(settle)
        positions = await self.list_positions(settle)
        ordinary_orders = await self.list_open_orders(settle)
        price_orders = await self.list_open_price_orders(settle)
        contract_snapshot = await self.get_contract(settle, contract)
        return GateTradingSnapshot(
            account=account,
            positions=positions,
            ordinary_orders=ordinary_orders,
            price_orders=price_orders,
            contract=contract_snapshot,
        )

    async def _set_position_mode_dual(
        self,
        settle: object,
        contract: object,
        capability: ConsumedAccountActionDispatch,
    ) -> None:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        self._assert_trading_write()
        self._repository.claim_consumed_account_dispatch(
            capability,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=self.api_connection_id,
            expected_account_identity=self.account_identity,
            expected_contract=contract,
        )
        await self._transport.post(
            f"/futures/{settle}/set_position_mode",
            params={"position_mode": "dual"},
        )

    async def _create_ordinary_order(
        self,
        binding: IntentDispatchBinding,
        capability: ConsumedIntentDispatch,
        *,
        before_send: Callable[[], None] | None = None,
    ) -> GateFuturesOrder:
        self._assert_trading_write()
        if (
            binding.kind != "create_ordinary"
            or binding.environment != self.environment
            or binding.api_connection_id != self.api_connection_id
            or binding.account_identity != self.account_identity
        ):
            raise StateConflict("ordinary create client binding conflicts")
        settle = self._settle(binding.settle)
        contract = self._allowed_contract(binding.contract)
        try:
            payload = json.loads(binding.payload_json)
        except (TypeError, ValueError):
            raise StateConflict("ordinary create payload is invalid") from None
        if (
            not isinstance(payload, dict)
            or payload.get("managed_order_id") != binding.managed_order_id
            or payload.get("client_tag") != binding.client_tag
            or payload.get("operation") != binding.operation
            or payload.get("contract") != contract
            or payload.get("settle") != settle
            or payload.get("side") != binding.side
            or payload.get("order_kind") != "ordinary"
        ):
            raise StateConflict("ordinary create payload binding conflicts")
        size = payload.get("signed_size")
        _canonical_order_integer(size, field="size")
        reduce_only = payload.get("reduce_only")
        if type(reduce_only) is not bool:
            raise StateConflict("ordinary create reduce_only binding is invalid")
        tif = payload.get("tif")
        raw_price = payload.get("price")
        if tif not in {"ioc", "gtc"} or not isinstance(raw_price, str):
            raise StateConflict("ordinary create price binding is invalid")
        try:
            price = _decimal(raw_price, field="ordinary order price")
        except GateTradingProtocolError as error:
            raise StateConflict("ordinary create price binding is invalid") from error
        purpose = payload.get("purpose")
        if (
            (tif == "ioc" and price != 0)
            or (
                tif == "gtc"
                and (purpose != "base_refill" or reduce_only or price <= 0)
            )
        ):
            raise StateConflict("ordinary create price binding conflicts")
        slip_ratio = payload.get("market_order_slip_ratio")
        if slip_ratio is not None:
            try:
                parsed_slip_ratio = _decimal(
                    slip_ratio, field="market order slip ratio"
                )
            except GateTradingProtocolError as error:
                raise StateConflict(
                    "ordinary create slippage binding is invalid"
                ) from error
            if parsed_slip_ratio <= 0 or parsed_slip_ratio > Decimal("0.05"):
                raise StateConflict(
                    "ordinary create slippage binding is outside safety bounds"
                )
            if format(parsed_slip_ratio, "f") != slip_ratio:
                raise StateConflict(
                    "ordinary create slippage binding is not canonical"
                )
        self._repository.claim_consumed_intent_dispatch(
            capability, expected_binding=binding
        )
        body = {
            "contract": contract,
            "price": raw_price,
            "reduce_only": reduce_only,
            "size": size,
            "text": _client_tag(binding.client_tag),
            "tif": tif,
        }
        if slip_ratio is not None:
            body["market_order_slip_ratio"] = slip_ratio
        response = await self._transport.post_decimal_response(
            f"/futures/{settle}/orders",
            json_body=body,
            before_send=before_send,
        )
        return self._parse_ordinary_order(
            _mapping(response, name="ordinary create"),
            expected_contract=contract,
            expected_client_tag=binding.client_tag,
            expected_size=int(size),
            expected_reduce_only=reduce_only,
            expected_price=price,
            expected_tif=tif,
        )

    async def _cancel_ordinary_order(
        self,
        binding: IntentDispatchBinding,
        capability: ConsumedIntentDispatch,
        *,
        before_send: Callable[[], None] | None = None,
    ) -> GateFuturesOrder:
        self._assert_trading_write()
        if (
            binding.kind != "cancel_ordinary"
            or binding.environment != self.environment
            or binding.api_connection_id != self.api_connection_id
            or binding.account_identity != self.account_identity
        ):
            raise StateConflict("ordinary cancel client binding conflicts")
        settle = self._settle(binding.settle)
        contract = self._allowed_contract(binding.contract)
        try:
            payload = json.loads(binding.payload_json)
            gate_order_id = parse_gate_int64_id(
                payload.get("gate_order_id"), field="ordinary order id"
            )
        except Exception as error:
            raise StateConflict("ordinary cancel payload is invalid") from error
        if (
            payload.get("operation") != "cancel"
            or payload.get("managed_order_id") != binding.managed_order_id
            or payload.get("client_tag") != binding.client_tag
            or payload.get("contract") != contract
            or payload.get("settle") != settle
            or payload.get("side") != binding.side
            or payload.get("order_kind") != "ordinary"
        ):
            raise StateConflict("ordinary cancel payload binding conflicts")
        expected_size = _canonical_order_integer(
            payload.get("signed_size"), field="size"
        )
        expected_reduce_only = payload.get("reduce_only")
        if type(expected_reduce_only) is not bool:
            raise StateConflict("ordinary cancel reduce_only binding is invalid")
        self._repository.claim_consumed_intent_dispatch(
            capability, expected_binding=binding
        )
        response = await self._transport.delete_decimal_response(
            f"/futures/{settle}/orders/{gate_order_id}",
            before_send=before_send,
        )
        return self._parse_ordinary_order(
            _mapping(response, name="ordinary cancel"),
            expected_contract=contract,
            expected_client_tag=binding.client_tag,
            expected_gate_id=gate_order_id,
            expected_size=expected_size,
            expected_reduce_only=expected_reduce_only,
        )

    async def _create_price_order(
        self,
        binding: IntentDispatchBinding,
        capability: ConsumedIntentDispatch,
        latest: GateLatestTrade,
        *,
        now: datetime,
        before_send: Callable[[], None] | None = None,
    ) -> GatePriceOrderCreateAck:
        self._assert_trading_write()
        if (
            binding.kind != "create_price_triggered"
            or binding.environment != self.environment
            or binding.api_connection_id != self.api_connection_id
            or binding.account_identity != self.account_identity
        ):
            raise StateConflict("price create client binding conflicts")
        settle = self._settle(binding.settle)
        contract = self._allowed_contract(binding.contract)
        try:
            payload = json.loads(binding.payload_json)
            signed_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            trigger_price = _decimal(
                payload.get("trigger_price"), field="trigger price"
            )
        except Exception as error:
            raise StateConflict("price create payload is invalid") from error
        if (
            not isinstance(payload, dict)
            or payload.get("managed_order_id") != binding.managed_order_id
            or payload.get("client_tag") != binding.client_tag
            or payload.get("operation") != binding.operation
            or payload.get("contract") != contract
            or payload.get("settle") != settle
            or payload.get("side") != binding.side
            or payload.get("order_kind") != "price_triggered"
            or payload.get("strategy_type") != 0
            or payload.get("price_type") != 0
            or payload.get("initial_price") != "0"
            or payload.get("tif") != "ioc"
        ):
            raise StateConflict("price create payload binding conflicts")
        rule = payload.get("rule")
        expiration = payload.get("expiration")
        max_age = payload.get("max_trade_age_seconds")
        reduce_only = payload.get("reduce_only")
        full_close = payload.get("full_close")
        auto_size = payload.get("auto_size")
        order_type = payload.get("order_type")
        observed_at = latest.observed_at or latest.occurred_at
        if (
            rule not in {1, 2}
            or type(expiration) is not int
            or not 1 <= expiration <= 2_147_483_647
            or type(max_age) is not int
            or not 1 <= max_age <= 300
            or type(reduce_only) is not bool
            or type(full_close) is not bool
            or not isinstance(now, datetime)
            or now.tzinfo is None
            or latest.contract != contract
            or observed_at.tzinfo is None
        ):
            raise StateConflict("price create protocol fields are invalid")
        observed_at = observed_at.astimezone(timezone.utc)
        age = now.astimezone(timezone.utc) - observed_at
        if age.total_seconds() < 0 or age > timedelta(seconds=max_age):
            raise GatePreSendValidationError("Gate latest trade is stale or from the future")
        if (rule == 1 and trigger_price <= latest.price) or (
            rule == 2 and trigger_price >= latest.price
        ):
            raise GatePriceTriggerCrossed(
                "price trigger is not strictly beyond the latest trade"
            )
        if full_close:
            raise StateConflict("price full-close dispatch is disabled without authority")
        if auto_size is not None or signed_size == 0:
            raise StateConflict("partial price order binding conflicts")
        initial: dict[str, object] = {
            "contract": contract,
            "price": "0",
            "reduce_only": reduce_only,
            "size": signed_size,
            "tif": "ioc",
        }
        body: dict[str, object] = {
            "initial": initial,
            "trigger": {
                "expiration": expiration,
                "price": str(trigger_price),
                "price_type": 0,
                "rule": rule,
                "strategy_type": 0,
            },
        }
        if order_type is not None:
            body["order_type"] = order_type
        def final_claim() -> None:
            if before_send is not None:
                result = before_send()
                if result is not None:
                    raise TypeError("execution guard must be synchronous")
            try:
                claimed = self._repository.claim_price_create_dispatch(
                    capability,
                    expected_binding=binding,
                    latest_occurred_at=observed_at,
                    max_trade_age_seconds=max_age,
                )
            except Exception as error:
                raise _PriceCreateFinalClaimError(error) from error
            if not claimed:
                raise GatePreSendValidationError(
                    "Gate latest trade expired at final price-create claim"
                )

        response = _mapping(
            await self._transport.post_decimal_response(
                f"/futures/{settle}/price_orders",
                json_body=body,
                before_send=final_claim,
            ),
            name="price create",
        )
        return self._parse_price_create_ack(response)

    @staticmethod
    def _validate_price_create_latest(
        binding: IntentDispatchBinding,
        latest: GateLatestTrade,
        *,
        now: datetime,
    ) -> None:
        try:
            payload = json.loads(binding.payload_json)
            trigger_price = _decimal(
                payload.get("trigger_price"), field="trigger price"
            )
        except Exception as error:
            raise StateConflict("price create payload is invalid") from error
        rule = payload.get("rule")
        max_age = payload.get("max_trade_age_seconds")
        observed_at = latest.observed_at or latest.occurred_at
        if (
            rule not in {1, 2}
            or type(max_age) is not int
            or not 1 <= max_age <= 300
            or not isinstance(now, datetime)
            or now.tzinfo is None
            or latest.contract != binding.contract
            or observed_at.tzinfo is None
        ):
            raise StateConflict("price create latest-trade binding is invalid")
        observed_at = observed_at.astimezone(timezone.utc)
        age = now.astimezone(timezone.utc) - observed_at
        if age.total_seconds() < 0 or age > timedelta(seconds=max_age):
            raise GatePreSendValidationError("Gate latest trade is stale or from the future")
        if (rule == 1 and trigger_price <= latest.price) or (
            rule == 2 and trigger_price >= latest.price
        ):
            raise GatePriceTriggerCrossed(
                "price trigger is not strictly beyond the latest trade"
            )

    async def _cancel_price_order(
        self,
        binding: IntentDispatchBinding,
        capability: ConsumedIntentDispatch,
        *,
        before_send: Callable[[], None] | None = None,
    ) -> GatePriceTriggeredOrder:
        self._assert_trading_write()
        if (
            binding.kind != "cancel_price_triggered"
            or binding.environment != self.environment
            or binding.api_connection_id != self.api_connection_id
            or binding.account_identity != self.account_identity
        ):
            raise StateConflict("price cancel client binding conflicts")
        settle = self._settle(binding.settle)
        contract = self._allowed_contract(binding.contract)
        try:
            payload = json.loads(binding.payload_json)
            parent_id = parse_gate_int64_id(
                payload.get("gate_price_order_id"), field="price order id"
            )
        except Exception as error:
            raise StateConflict("price cancel payload is invalid") from error
        if (
            payload.get("operation") != "cancel"
            or payload.get("managed_order_id") != binding.managed_order_id
            or payload.get("contract") != contract
            or payload.get("settle") != settle
            or payload.get("side") != binding.side
            or payload.get("order_kind") != "price_triggered"
        ):
            raise StateConflict("price cancel payload binding conflicts")
        self._repository.claim_consumed_intent_dispatch(
            capability, expected_binding=binding
        )
        response = _mapping(
            await self._transport.delete_decimal_response(
                f"/futures/{settle}/price_orders/{parent_id}",
                before_send=before_send,
            ),
            name="price cancel",
        )
        parsed = self._parse_price_order(
            response,
            expected_contract=contract,
            parse_created_at=False,
        )
        if parsed.parent_id != parent_id:
            raise GateTradingProtocolError("Gate price cancel parent ID conflicts")
        try:
            expected_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            expected_trigger = _decimal(
                payload.get("trigger_price"), field="trigger price"
            )
        except Exception as error:
            raise StateConflict("price cancel identity payload is invalid") from error
        if (
            parsed.signed_size != expected_size
            or parsed.reduce_only is not payload.get("reduce_only")
            or parsed.auto_size != payload.get("auto_size")
            or parsed.trigger_price != expected_trigger
            or parsed.rule != payload.get("rule")
            or parsed.expiration != payload.get("expiration")
            or parsed.strategy_type != 0
            or parsed.price_type != 0
            or parsed.order_type != payload.get("order_type")
        ):
            raise GateTradingProtocolError(
                "Gate price cancel result conflicts with the durable order identity"
            )
        return parsed

    async def _set_dual_cross_leverage(
        self,
        settle: object,
        contract: object,
        target_leverage: Decimal,
        capability: ConsumedAccountActionDispatch,
        *,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> None:
        settle = self._settle(settle)
        contract = self._allowed_contract(contract)
        target = _target_leverage(target_leverage)
        managed = _canonical_managed_position_contracts(
            managed_position_contracts
        )
        if contract in managed:
            raise ValueError("target contract cannot be an existing managed position")
        payload = _leverage_action_payload(target, managed)
        self._assert_trading_write()
        self._repository.claim_consumed_account_dispatch(
            capability,
            expected_kind="set_leverage",
            expected_payload=payload,
            expected_api_connection_id=self.api_connection_id,
            expected_account_identity=self.account_identity,
            expected_contract=contract,
        )
        await self._transport.post(
            f"/futures/{settle}/dual_comp/positions/{contract}/leverage",
            params={"leverage": "0", "cross_leverage_limit": str(target)},
        )

    def _assert_trading_write(self) -> None:
        if self.environment == "live":
            from app.services.execution_authority import ExecutionAuthorityDenied

            authority = getattr(self._binding, "execution_authority", None)
            try:
                if authority is None:
                    raise ExecutionAuthorityDenied("live authority is absent")
                authority.assert_transport_write(environment="live")
            except ExecutionAuthorityDenied:
                raise LiveTradingDisabled("Gate live writes are disabled") from None
        elif self.environment != "testnet":
            raise GatePreflightBlocked("execution environment is unsupported")
        if self.purpose != "trading":
            raise GatePreflightBlocked("connection purpose is not trading")
        if self.api_connection_id is None or self.account_identity is None:
            raise GatePreflightBlocked("execution connection identity is unbound")
        if self._repository is None:
            raise GatePreflightBlocked("execution repository is unbound")

    async def _all_pages(
        self,
        endpoint: str,
        base_params: dict[str, str | int],
        *,
        list_name: str,
        _budget: _RecoveryReadBudget | None = None,
        decimal_response: bool = False,
    ) -> list[dict[str, Any]]:
        collected: list[dict[str, Any]] = []
        seen_page_fingerprints: set[str] = set()
        for page_index in range(self._max_pages):
            offset = page_index * self._page_size
            if _budget is not None:
                _budget.claim_request()
            read = (
                self._transport.get_decimal_response
                if decimal_response
                else self._transport.get
            )
            payload = await read(
                endpoint,
                authenticated=True,
                params={
                    **base_params,
                    "limit": self._page_size,
                    "offset": offset,
                },
                idempotent=True,
            )
            if not isinstance(payload, list):
                raise GateTradingProtocolError(
                    f"Gate {list_name} page is not a list"
                )
            if _budget is not None:
                _budget.claim_items(len(payload))
            if len(payload) > self._page_size:
                raise GatePaginationTruncated(
                    f"Gate {list_name} page exceeds the requested limit"
                )
            mapped_page = [
                _mapping(item, name=f"{list_name} item") for item in payload
            ]
            try:
                fingerprint = json.dumps(
                    mapped_page,
                    ensure_ascii=True,
                    allow_nan=False,
                    sort_keys=True,
                    separators=(",", ":"),
                    default=(
                        lambda value: format(value, "f")
                        if isinstance(value, Decimal)
                        else TypeError("unsupported pagination value")
                    ),
                )
            except (TypeError, ValueError) as error:
                raise GateTradingProtocolError(
                    f"Gate {list_name} page cannot be canonicalized"
                ) from error
            if mapped_page and fingerprint in seen_page_fingerprints:
                raise GatePaginationTruncated(
                    f"Gate {list_name} pagination returned a repeated page"
                )
            seen_page_fingerprints.add(fingerprint)
            if len(collected) + len(mapped_page) > self._max_items:
                raise GatePaginationTruncated(
                    f"Gate {list_name} exceeds the local item limit"
                )
            collected.extend(mapped_page)
            if len(payload) < self._page_size:
                return collected
        raise GatePaginationTruncated(
            f"Gate {list_name} pagination reached the local page limit"
        )

    @staticmethod
    def _fill_window_second(name: str, value: object) -> int:
        if (
            not isinstance(value, datetime)
            or value.tzinfo is None
            or value.utcoffset() is None
            or value.microsecond != 0
        ):
            raise ValueError(f"{name} must be an exact aware UTC second")
        normalized = value.astimezone(timezone.utc)
        second = int(normalized.timestamp())
        if second <= 0 or second > _MAX_INT64:
            raise ValueError(f"{name} is outside bounds")
        return second

    async def _all_fill_pages(
        self,
        endpoint: str,
        base_params: dict[str, str | int],
        *,
        expected_contract: str | None,
        id_field: Literal["id", "trade_id"],
        list_name: str,
        ignore_disallowed_contracts: bool = False,
        _budget: _RecoveryReadBudget | None = None,
    ) -> tuple[GateFuturesFill, ...]:
        collected: list[GateFuturesFill] = []
        seen_ids: set[str] = set()
        seen_pages: set[tuple[str, ...]] = set()
        for page_index in range(self._max_pages):
            if _budget is not None:
                _budget.claim_request()
            payload = await self._transport.get_decimal_response(
                endpoint,
                authenticated=True,
                params={
                    **base_params,
                    "limit": self._page_size,
                    "offset": page_index * self._page_size,
                },
                idempotent=True,
            )
            if not isinstance(payload, list) or len(payload) > self._page_size:
                raise GatePaginationTruncated(f"Gate {list_name} page is invalid")
            if _budget is not None:
                _budget.claim_items(len(payload))
            raw_page = tuple(
                self._parse_fill(
                    _mapping(item, name=f"{list_name} item"),
                    expected_contract=expected_contract,
                    id_field=id_field,
                )
                for item in payload
            )
            if any(
                fill.contract not in self.allowed_contracts for fill in raw_page
            ) and not ignore_disallowed_contracts:
                raise GateTradingProtocolError(
                    f"Gate {list_name} contains a contract outside the allowlist"
                )
            fingerprint = tuple(fill.trade_id for fill in raw_page)
            if raw_page and fingerprint in seen_pages:
                raise GatePaginationTruncated(
                    f"Gate {list_name} pagination returned a repeated page"
                )
            seen_pages.add(fingerprint)
            if len(seen_ids) + len(raw_page) > self._max_items:
                raise GatePaginationTruncated(
                    f"Gate {list_name} exceeds the local item limit"
                )
            for fill in raw_page:
                if fill.trade_id in seen_ids:
                    raise GateTradingProtocolError(
                        f"Gate {list_name} repeats a trade ID"
                    )
                seen_ids.add(fill.trade_id)
                if fill.contract in self.allowed_contracts:
                    collected.append(fill)
            if len(payload) < self._page_size:
                return tuple(collected)
        raise GatePaginationTruncated(
            f"Gate {list_name} pagination reached the local page limit"
        )

    @staticmethod
    def _parse_fill(
        item: dict[str, Any],
        *,
        expected_contract: str | None,
        id_field: Literal["id", "trade_id"],
    ) -> GateFuturesFill:
        alternate_field = "trade_id" if id_field == "id" else "id"
        try:
            trade_id = parse_gate_int64_id(item.get(id_field), field="fill trade id")
            alternate = item.get(alternate_field)
            if alternate is not None and (
                parse_gate_int64_id(alternate, field="fill trade id alias")
                != trade_id
            ):
                raise ValueError
            order_id = parse_gate_int64_id(item.get("order_id"), field="fill order id")
            contract = _canonical_contract(item.get("contract"))
            fill_text = _fill_text(item.get("text"))
        except Exception as error:
            raise GateTradingProtocolError("Gate fill identity is invalid") from error
        if expected_contract is not None and contract != expected_contract:
            raise GateTradingProtocolError("Gate fill contract conflicts")
        signed_size = _fill_integer(item.get("size"), field="size", allow_zero=False)
        close_size = _fill_integer(
            item.get("close_size"), field="close_size", allow_zero=True
        )
        price = _decimal(item.get("price"), field="fill price")
        fee = _decimal(item.get("fee"), field="fill fee")
        if price <= 0:
            raise GateTradingProtocolError("Gate fill price is invalid")
        created = _positive_timestamp(item.get("create_time"))
        if (created * Decimal(1_000_000)) != (
            created * Decimal(1_000_000)
        ).to_integral_value():
            raise GateTradingProtocolError(
                "Gate fill time exceeds exact microsecond precision"
            )
        created_ms_value = item.get("create_time_ms")
        if created_ms_value is not None:
            if (
                type(created_ms_value) is not int
                or not 1 <= created_ms_value <= _MAX_INT64
            ):
                raise GateTradingProtocolError("Gate fill time is invalid")
            milliseconds = Decimal(created_ms_value) / Decimal(1_000)
            if abs(created - milliseconds) > Decimal("0.001"):
                raise GateTradingProtocolError("Gate fill time fields conflict")
        occurred_at = _timestamp_datetime(created)
        return GateFuturesFill(
            trade_id=trade_id,
            order_id=order_id,
            contract=contract,
            text=fill_text,
            signed_size=signed_size,
            close_size=close_size,
            price=price,
            fee=fee,
            occurred_at=occurred_at,
        )

    @staticmethod
    def _parse_position(item: dict[str, Any]) -> GateFuturesPosition:
        try:
            contract = _canonical_contract(item.get("contract"))
        except ValueError as error:
            raise GateTradingProtocolError("Gate position contract is invalid") from error
        mode = item.get("mode")
        if mode not in {"single", "dual_long", "dual_short"}:
            raise GateTradingProtocolError("Gate position mode is unsupported")
        size = _position_size(item.get("size"))
        pos_margin_mode = item.get("pos_margin_mode")
        if not isinstance(pos_margin_mode, str) or not pos_margin_mode:
            raise GateTradingProtocolError("Gate position margin mode is invalid")

        def optional_decimal(*names: str) -> Decimal | None:
            for name in names:
                value = item.get(name)
                if value not in {None, ""}:
                    return _decimal(value, field=f"position {name}")
            return None

        return GateFuturesPosition(
            contract=contract,
            mode=mode,
            size=size,
            pos_margin_mode=pos_margin_mode,
            leverage=_decimal(item.get("leverage"), field="position leverage"),
            cross_leverage_limit=_decimal(
                item.get("cross_leverage_limit"),
                field="position cross leverage limit",
            ),
            lever=_decimal(item.get("lever"), field="position effective leverage"),
            entry_price=optional_decimal("entry_price"),
            mark_price=optional_decimal("mark_price"),
            margin=optional_decimal("margin"),
            unrealized_pnl=optional_decimal("unrealised_pnl", "unrealized_pnl"),
            liquidation_price=optional_decimal("liq_price"),
        )

    @staticmethod
    def _parse_open_order(item: dict[str, Any], *, kind: str) -> GateOpenOrder:
        try:
            gate_id = parse_gate_int64_id(item.get("id"), field=f"{kind} order id")
            contract_value = item.get("contract")
            if kind == "price":
                initial = _mapping(item.get("initial"), name="price order initial")
                contract_value = initial.get("contract")
            contract = _canonical_contract(contract_value)
        except Exception as error:
            raise GateTradingProtocolError(f"Gate {kind} order identity is invalid") from error
        status = item.get("status")
        if status != "open":
            raise GateTradingProtocolError(f"Gate {kind} order status is unsupported")
        return GateOpenOrder(gate_id=gate_id, contract=contract, status=status)

    @staticmethod
    def _parse_price_create_ack(item: dict[str, Any]) -> GatePriceOrderCreateAck:
        try:
            parent_id = parse_gate_int64_id(item.get("id"), field="price order id")
            id_string = item.get("id_string")
            if id_string is not None and (
                parse_gate_int64_id(id_string, field="price order id_string")
                != parent_id
            ):
                raise ValueError
        except Exception as error:
            raise GateTradingProtocolError("Gate price create ID is invalid") from error
        return GatePriceOrderCreateAck(parent_id)

    @staticmethod
    def _parse_price_order(
        item: dict[str, Any], *, expected_contract: str, parse_created_at: bool = True
    ) -> GatePriceTriggeredOrder:
        try:
            parent_id = parse_gate_int64_id(item.get("id"), field="price order id")
            id_string = item.get("id_string")
            if id_string is not None and (
                parse_gate_int64_id(id_string, field="price order id_string")
                != parent_id
            ):
                raise ValueError
            initial = _mapping(item.get("initial"), name="price order initial")
            trigger = _mapping(item.get("trigger"), name="price order trigger")
            contract = _canonical_contract(initial.get("contract"))
        except Exception as error:
            raise GateTradingProtocolError("Gate price order identity is invalid") from error
        if contract != expected_contract:
            raise GateTradingProtocolError("Gate price order contract conflicts")
        create_time = item.get("create_time")
        if not parse_created_at:
            created_at = None
        else:
            try:
                created_at = _timestamp_datetime(
                    _positive_timestamp(create_time)
                )
            except GateTradingProtocolError:
                raise GateTradingProtocolError(
                    "Gate price order create time is invalid"
                ) from None
        signed_size = initial.get("size")
        price = initial.get("price")
        tif = initial.get("tif")
        missing_reduce_only = object()
        reduce_only_echo = initial.get("reduce_only", missing_reduce_only)
        is_reduce_only = initial.get("is_reduce_only", missing_reduce_only)
        if is_reduce_only is missing_reduce_only:
            reduce_only = reduce_only_echo
        else:
            reduce_only = is_reduce_only
        if (
            reduce_only_echo is not missing_reduce_only
            and is_reduce_only is not missing_reduce_only
            and reduce_only_echo is not is_reduce_only
        ):
            raise GateTradingProtocolError(
                "Gate price order reduce_only fields conflict"
            )
        auto_size = initial.get("auto_size")
        # Gate currently serializes unset optional text fields as an empty
        # string on live futures price orders.
        if auto_size == "":
            auto_size = None
        if (
            type(signed_size) is not int
            or not -_MAX_INT64 <= signed_size <= _MAX_INT64
            or price != "0"
            or tif != "ioc"
            or type(reduce_only) is not bool
            or auto_size not in {None, "close_long", "close_short"}
        ):
            raise GateTradingProtocolError("Gate price order initial fields are invalid")
        strategy_type = trigger.get("strategy_type")
        price_type = trigger.get("price_type")
        rule = trigger.get("rule")
        expiration = trigger.get("expiration")
        trigger_price = _decimal(trigger.get("price"), field="trigger price")
        if (
            strategy_type != 0
            or price_type != 0
            or rule not in {1, 2}
            or type(expiration) is not int
            or not 1 <= expiration <= 2_147_483_647
            or trigger_price <= 0
        ):
            raise GateTradingProtocolError("Gate price order trigger fields are invalid")
        order_type = item.get("order_type")
        if isinstance(order_type, str):
            order_type = order_type.strip() or None
        if order_type is not None and order_type not in {
            "close-long-position",
            "close-short-position",
            "plan-close-long-position",
            "plan-close-short-position",
        }:
            raise GateTradingProtocolError("Gate price order type is unsupported")
        if signed_size == 0:
            inferred_auto_size = {
                "close-long-position": "close_long",
                "close-short-position": "close_short",
            }.get(order_type)
            if (
                not reduce_only
                or inferred_auto_size is None
                or auto_size not in {None, inferred_auto_size}
            ):
                raise GateTradingProtocolError("Gate full-close price order is invalid")
            auto_size = inferred_auto_size
        elif auto_size is not None:
            raise GateTradingProtocolError("Gate partial price order auto_size is invalid")
        if reduce_only and signed_size != 0:
            expected_type = (
                "plan-close-long-position"
                if signed_size < 0
                else "plan-close-short-position"
            )
            if order_type != expected_type:
                raise GateTradingProtocolError("Gate partial close order type conflicts")
        if not reduce_only and order_type is not None:
            raise GateTradingProtocolError("Gate replenishment order type conflicts")
        trade_value = item.get("trade_id", 0)
        if trade_value == 0 and type(trade_value) is int:
            trade_id = None
        else:
            try:
                trade_id = parse_gate_int64_id(
                    trade_value, field="price order trade id"
                )
            except Exception as error:
                raise GateTradingProtocolError(
                    "Gate price order child ID is invalid"
                ) from error
        status = item.get("status")
        finish_as = item.get("finish_as", "")
        if finish_as is None:
            finish_as = ""
        if (
            not isinstance(status, str)
            or not 1 <= len(status) <= 64
            or not status.isascii()
            or not isinstance(finish_as, str)
            or len(finish_as) > 64
            or not finish_as.isascii()
        ):
            raise GateTradingProtocolError("Gate price order status is invalid")
        discrepancy = None
        if status == "open" and finish_as == "" and trade_id is None:
            lifecycle = "open"
        elif status == "finished" and finish_as == "succeeded" and trade_id is not None:
            lifecycle = "triggered"
        elif status == "finished" and finish_as == "cancelled" and trade_id is None:
            lifecycle = "canceled"
        elif status == "finished" and finish_as in {"failed", "expired"} and trade_id is None:
            lifecycle = "failed"
            discrepancy = f"Gate price order finished as {finish_as}"
        elif status in {"inactive", "invalid"} and trade_id is None:
            lifecycle = "failed"
            discrepancy = f"Gate price order status is {status}"
        else:
            lifecycle = "unknown"
            discrepancy = "Gate price order status cannot be safely mapped"
        return GatePriceTriggeredOrder(
            parent_id=parent_id,
            contract=contract,
            signed_size=signed_size,
            price=price,
            tif=tif,
            reduce_only=reduce_only,
            auto_size=auto_size,
            trigger_price=trigger_price,
            rule=rule,
            expiration=expiration,
            strategy_type=strategy_type,
            price_type=price_type,
            exchange_status=status,
            finish_as=finish_as,
            trade_id=trade_id,
            order_type=order_type,
            created_at=created_at,
            lifecycle_state=lifecycle,
            discrepancy=discrepancy,
        )

    @staticmethod
    def _parse_ordinary_order(
        item: dict[str, Any],
        *,
        expected_contract: str,
        expected_client_tag: str | None = None,
        expected_gate_id: str | None = None,
        expected_size: int | None = None,
        expected_reduce_only: bool | None = None,
        expected_price_parent_id: str | None = None,
        expected_price: Decimal | None = None,
        expected_tif: str | None = None,
    ) -> GateFuturesOrder:
        try:
            gate_id = parse_gate_int64_id(item.get("id"), field="ordinary order id")
            if expected_price_parent_id is None:
                client_tag = _client_tag(item.get("text"))
            else:
                client_tag = item.get("text")
                if client_tag != f"ao-{expected_price_parent_id}":
                    raise ValueError("price parent lineage conflicts")
            contract = _canonical_contract(item.get("contract"))
        except Exception as error:
            raise GateTradingProtocolError("Gate ordinary order identity is invalid") from error
        if contract != expected_contract:
            raise GateTradingProtocolError("Gate ordinary order contract conflicts")
        if expected_client_tag is not None and client_tag != expected_client_tag:
            raise GateTradingProtocolError("Gate ordinary order client tag conflicts")
        if expected_gate_id is not None and gate_id != expected_gate_id:
            raise GateTradingProtocolError("Gate ordinary order ID conflicts")
        signed_size = _canonical_order_integer(item.get("size"), field="size")
        left = _canonical_order_integer(item.get("left"), field="left")
        if (
            signed_size == 0
            or abs(left) > abs(signed_size)
            or (left != 0 and (left > 0) != (signed_size > 0))
        ):
            raise GateTradingProtocolError("Gate ordinary order quantity is invalid")
        if expected_size is not None and signed_size != expected_size:
            raise GateTradingProtocolError("Gate ordinary order size conflicts")
        raw_price = item.get("price")
        tif = item.get("tif")
        reduce_only = item.get("is_reduce_only")
        status = item.get("status")
        finish_as = item.get("finish_as")
        if not isinstance(raw_price, str):
            raise GateTradingProtocolError("Gate ordinary order price is invalid")
        try:
            parsed_price = _decimal(raw_price, field="ordinary order price")
        except GateTradingProtocolError:
            raise GateTradingProtocolError(
                "Gate ordinary order price is invalid"
            ) from None
        if not isinstance(tif, str) or tif not in {"ioc", "gtc"}:
            raise GateTradingProtocolError("Gate ordinary order tif is invalid")
        if (tif == "ioc" and parsed_price != 0) or (
            tif == "gtc" and parsed_price <= 0
        ):
            raise GateTradingProtocolError(
                "Gate ordinary order price/tif combination is invalid"
            )
        if expected_price is not None and parsed_price != expected_price:
            raise GateTradingProtocolError("Gate ordinary order price conflicts")
        if expected_tif is not None and tif != expected_tif:
            raise GateTradingProtocolError("Gate ordinary order tif conflicts")
        if type(reduce_only) is not bool:
            raise GateTradingProtocolError("Gate ordinary order reduce_only is invalid")
        if expected_reduce_only is not None and reduce_only != expected_reduce_only:
            raise GateTradingProtocolError("Gate ordinary order reduce_only conflicts")
        if not isinstance(status, str) or not 1 <= len(status) <= 64 or not status.isascii():
            raise GateTradingProtocolError("Gate ordinary order status is invalid")
        if finish_as is not None and (
            not isinstance(finish_as, str)
            or len(finish_as) > 64
            or not finish_as.isascii()
        ):
            raise GateTradingProtocolError("Gate ordinary order finish_as is invalid")
        discrepancy = None
        if status == "open":
            lifecycle = (
                "open"
                if abs(left) == abs(signed_size)
                else "partially_filled"
            )
        elif status == "finished" and finish_as == "filled" and left == 0:
            lifecycle = "filled"
        elif status == "finished" and finish_as in {"cancelled", "ioc"}:
            lifecycle = "filled" if left == 0 else "canceled"
        else:
            lifecycle = "unknown"
            discrepancy = "Gate ordinary order status cannot be safely mapped"
        return GateFuturesOrder(
            gate_id=gate_id,
            client_tag=client_tag,
            contract=contract,
            signed_size=signed_size,
            left=left,
            price=raw_price,
            tif=tif,
            reduce_only=reduce_only,
            exchange_status=status,
            finish_as=finish_as,
            lifecycle_state=lifecycle,
            discrepancy=discrepancy,
        )


def _make_controlled_gate_client_construction():
    construction_secret = object()

    def controlled_init(
        self: GateTradingClient,
        transport: _SignedTransport,
        *,
        environment: str,
        purpose: str,
        allowed_contracts: tuple[str, ...],
        page_size: int = 100,
        max_pages: int = 20,
        max_items: int = 2_000,
        api_connection_id: int | None = None,
        account_identity: str | None = None,
        repository: ExecutionRepository | None = None,
        write_lease_seconds: int = 45,
        execution_authority: object | None = None,
        _construction_secret: object | None = None,
    ) -> None:
        if _construction_secret is not construction_secret:
            raise TypeError("GateTradingClient must be created by a controlled factory")
        if environment not in {"testnet", "live"}:
            raise ValueError("environment is invalid")
        if purpose not in {"read_only", "trading"}:
            raise ValueError("purpose is invalid")
        if not isinstance(allowed_contracts, tuple) or not allowed_contracts:
            raise ValueError("allowed_contracts must be a non-empty tuple")
        canonical = tuple(
            _canonical_contract(contract, field="allowed contract")
            for contract in allowed_contracts
        )
        if canonical != tuple(sorted(set(canonical))):
            raise ValueError("allowed_contracts must be sorted and unique")
        if execution_authority is not None:
            from app.services.execution_authority import (
                ExecutionAuthority,
                ExecutionAuthorityDenied,
            )

            if not isinstance(execution_authority, ExecutionAuthority):
                raise TypeError("execution_authority is invalid")
            try:
                execution_authority.assert_transport_write(environment=environment)
                if environment == "live" and not set(canonical) <= set(
                    execution_authority.allowed_contracts
                ):
                    raise ExecutionAuthorityDenied(
                        "connection allowlist exceeds live authority"
                    )
            except ExecutionAuthorityDenied:
                raise LiveTradingDisabled("Gate live writes are disabled") from None
        elif environment == "live":
            raise LiveTradingDisabled("Gate live writes are disabled")
        if (api_connection_id is None) != (account_identity is None):
            raise ValueError("execution connection identity must be supplied together")
        if api_connection_id is not None and (
            type(api_connection_id) is not int or api_connection_id <= 0
        ):
            raise ValueError("api_connection_id is invalid")
        if account_identity is not None and (
            not isinstance(account_identity, str)
            or _IDENTITY_HASH_RE.fullmatch(account_identity) is None
            or account_identity == "0" * 64
        ):
            raise ValueError("account_identity is invalid")
        if repository is not None and not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        self._transport = transport
        self._repository = repository
        self._binding = _GateClientBinding(
            environment=environment,
            purpose=purpose,
            allowed_contracts=canonical,
            api_connection_id=api_connection_id,
            account_identity=account_identity,
            write_lease_seconds=_bounded_positive_int(
                "write_lease_seconds", write_lease_seconds, 600
            ),
            execution_authority=execution_authority,
        )
        self._page_size = _bounded_positive_int(
            "page_size", page_size, _MAX_PAGE_SIZE
        )
        self._max_pages = _bounded_positive_int(
            "max_pages", max_pages, _MAX_PAGES
        )
        self._max_items = _bounded_positive_int(
            "max_items", max_items, _MAX_ITEMS
        )

    def controlled_build(
        repository: ExecutionRepository,
        secret_box: SecretBox,
        api_connection_id: int,
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
        execution_authority: object | None = None,
    ) -> GateTradingClient:
        """Build a client from one persisted connection and execution authority."""

        if not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        if not isinstance(secret_box, SecretBox):
            raise ValueError("secret_box must be a SecretBox")
        environment = "testnet"
        if execution_authority is not None:
            from app.services.execution_authority import ExecutionAuthority

            if not isinstance(execution_authority, ExecutionAuthority):
                raise TypeError("execution_authority is invalid")
            environment = execution_authority.mode
        connection = repository._load_trading_connection(
            api_connection_id, environment=environment
        )
        try:
            api_key = secret_box.decrypt(connection.api_key_encrypted)
            api_secret = secret_box.decrypt(connection.api_secret_encrypted)
        except Exception:
            raise GatePreflightBlocked(
                "Gate trading credentials could not be decrypted"
            ) from None
        transport = GateSignedTransport(
            api_key,
            api_secret,
            environment,
            http_client=http_client,
            timeout_seconds=timeout_seconds,
            execution_authority=execution_authority,
        )
        write_lease_seconds = math.ceil(float(timeout_seconds) * 4 + 2)
        return GateTradingClient(
            transport,
            environment=environment,
            purpose="trading",
            allowed_contracts=parse_allowed_contracts(
                connection.allowed_contracts_json
            ),
            api_connection_id=connection.id,
            account_identity=connection.account_identity,
            repository=repository,
            write_lease_seconds=write_lease_seconds,
            execution_authority=execution_authority,
            _construction_secret=construction_secret,
        )

    return controlled_init, controlled_build


_controlled_gate_client_init, build_gate_trading_client = (
    _make_controlled_gate_client_construction()
)
GateTradingClient.__init__ = _controlled_gate_client_init
del _controlled_gate_client_init, _make_controlled_gate_client_construction


def _target_leverage(value: object) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("target_leverage must be an exact Decimal")
    integral = value.to_integral_value()
    if value != integral or not Decimal("1") <= value <= Decimal("100"):
        raise ValueError("target_leverage is outside supported integer bounds")
    return Decimal(int(integral))


def _canonical_managed_position_contracts(value: object) -> frozenset[str]:
    if not isinstance(value, frozenset):
        raise ValueError("managed position contracts must be a frozenset")
    try:
        canonical = frozenset(
            _canonical_contract(item, field="managed position contract")
            for item in value
        )
    except (TypeError, ValueError):
        raise ValueError("managed position contracts are invalid") from None
    if canonical != value:
        raise ValueError("managed position contracts are invalid")
    return canonical


def _leverage_action_payload(
    target_leverage: object,
    managed_position_contracts: frozenset[str] = frozenset(),
) -> dict[str, str]:
    target = _target_leverage(target_leverage)
    managed = _canonical_managed_position_contracts(managed_position_contracts)
    payload = {"leverage": "0", "cross_leverage_limit": str(target)}
    if managed:
        payload["managed_position_contracts"] = ",".join(sorted(managed))
    return payload


class _RecoverySnapshotPermit:
    __slots__ = ("__weakref__",)


_recovery_snapshot_lock = threading.Lock()
_recovery_snapshot_authorities: WeakKeyDictionary[object, tuple[object, tuple[object, ...]]] = (
    WeakKeyDictionary()
)


def _recovery_snapshot_fingerprint(
    snapshot: GateRecoverySnapshot,
) -> tuple[object, ...]:
    return (
        snapshot.source_namespace,
        snapshot.settle,
        snapshot.contract,
        snapshot.account,
        snapshot.positions,
        snapshot.ordinary_order_overview,
        snapshot.price_order_overview,
        snapshot.ordinary_orders,
        snapshot.price_orders,
        snapshot.fills,
        snapshot.inspected_bindings,
        snapshot.validated_fills,
        snapshot.watermark,
        snapshot.from_time,
        snapshot.to_time,
        snapshot.overlap_window_version,
        snapshot.clock_skew_ms,
        snapshot.discrepancies,
    )


class GateFillRecovery:
    """Build bounded read-only recovery evidence, then ingest only complete batches."""

    _UNRESOLVED_ORDER_STATUSES = frozenset(
        {"submitted", "open", "partially_filled", "cancel_pending", "unknown"}
    )

    def __init__(
        self, client: GateTradingClient, repository: ExecutionRepository
    ) -> None:
        if not isinstance(client, GateTradingClient):
            raise ValueError("client must be a GateTradingClient")
        if not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        if client._repository is not repository:
            raise ValueError("client and recovery must share one repository")
        self._client = client
        self._repository = repository

    @staticmethod
    def _issued_snapshot_count() -> int:
        with _recovery_snapshot_lock:
            return len(_recovery_snapshot_authorities)

    async def snapshot(
        self,
        settle: object,
        contract: object,
        *,
        overlap_seconds: int = 60,
        bootstrap_window_seconds: int = 3_600,
        max_lookback_seconds: int = 86_400,
        max_recovery_requests: int = _MAX_RECOVERY_REQUESTS,
        max_recovery_items: int = _MAX_RECOVERY_ITEMS,
    ) -> GateRecoverySnapshot:
        settle = self._client._settle(settle)
        contract = self._client._allowed_contract(contract)
        if (
            type(overlap_seconds) is not int
            or type(bootstrap_window_seconds) is not int
            or type(max_lookback_seconds) is not int
            or not 1 <= overlap_seconds <= 3_600
            or not 1 <= bootstrap_window_seconds <= max_lookback_seconds
            or max_lookback_seconds > 2_592_000
        ):
            raise ValueError("fill recovery window configuration is invalid")
        if (
            type(max_recovery_requests) is not int
            or not 1 <= max_recovery_requests <= _MAX_RECOVERY_REQUESTS
        ):
            raise ValueError("fill recovery request budget is invalid")
        if (
            type(max_recovery_items) is not int
            or not 1 <= max_recovery_items <= _MAX_RECOVERY_ITEMS
        ):
            raise ValueError("fill recovery item budget is invalid")
        state = self._repository.inspect_fill_recovery(
            self._client.api_connection_id, settle
        )
        priority_order_count = sum(
            1
            for order in state.orders
            if order.status in self._UNRESOLVED_ORDER_STATUSES
            and order.gate_order_id is not None
        )
        minimum_requests = _RECOVERY_GET_ATTEMPT_CREDITS * (
            6 + 2 * len(state.allowed_contracts) + priority_order_count
        )
        if minimum_requests > max_recovery_requests:
            raise GatePaginationTruncated(
                "Gate recovery request budget cannot cover the known minimum"
            )
        budget = _RecoveryReadBudget(
            max_requests=max_recovery_requests,
            max_items=max_recovery_items,
        )
        local_before = self._repository._now().astimezone(timezone.utc)
        server_time = await self._client.get_server_time(_budget=budget)
        local_after = self._repository._now().astimezone(timezone.utc)
        if local_after < local_before or (
            local_after - local_before
        ) > timedelta(seconds=5):
            raise GateTradingProtocolError(
                "local clock interval is invalid during Gate time sampling"
            )
        to_time = server_time.replace(microsecond=0)
        local_time = local_before + (local_after - local_before) / 2
        clock_skew_ms = int(
            (server_time - local_time).total_seconds() * 1_000
        )
        if state.watermark is None:
            from_time = to_time - timedelta(seconds=bootstrap_window_seconds)
            overlap_version = 1
            if (
                state.earliest_linked_order_at is not None
                and state.earliest_linked_order_at.astimezone(timezone.utc)
                < from_time
            ):
                raise GatePaginationTruncated(
                    "initial fill window cannot cover the earliest unresolved order"
                )
        else:
            watermark_time = state.watermark.last_gate_time.astimezone(timezone.utc)
            if watermark_time > to_time:
                raise GateTradingProtocolError("fill watermark is ahead of Gate time")
            if (to_time - watermark_time).total_seconds() > max_lookback_seconds:
                raise GatePaginationTruncated(
                    "fill recovery exceeds the longest bounded downtime window"
                )
            from_time = watermark_time - timedelta(seconds=overlap_seconds)
            from_time = from_time.replace(microsecond=0)
            overlap_version = state.watermark.overlap_window_version

        account = await self._client.get_account(settle, _budget=budget)
        positions = await self._client.list_positions(settle, _budget=budget)
        ordinary_order_overview = await self._client.list_open_orders(
            settle, _budget=budget
        )
        price_order_overview = await self._client.list_open_price_orders(
            settle, _budget=budget
        )
        ordinary_order_list: list[GateFuturesOrder] = []
        price_order_list: list[GatePriceTriggeredOrder] = []
        for allowed_contract in state.allowed_contracts:
            ordinary_order_list.extend(
                await self._client.list_ordinary_orders(
                    settle, allowed_contract, "open", _budget=budget
                )
            )
            price_order_list.extend(
                await self._client.list_price_orders(
                    settle, allowed_contract, "open", _budget=budget
                )
            )
        ordinary_orders = tuple(ordinary_order_list)
        price_orders = tuple(price_order_list)
        active_evidence_discrepancies: list[str] = []
        ordinary_ids = [order.gate_id for order in ordinary_orders]
        price_ids = [order.parent_id for order in price_orders]
        if len(ordinary_ids) != len(set(ordinary_ids)):
            active_evidence_discrepancies.append(
                "duplicate active ordinary order ID across contract details"
            )
        if len(price_ids) != len(set(price_ids)):
            active_evidence_discrepancies.append(
                "duplicate active price order ID across contract details"
            )
        ordinary_overview_identities = {
            (order.gate_id, order.contract) for order in ordinary_order_overview
        }
        ordinary_detail_identities = {
            (order.gate_id, order.contract) for order in ordinary_orders
        }
        price_overview_identities = {
            (order.gate_id, order.contract) for order in price_order_overview
        }
        price_detail_identities = {
            (order.parent_id, order.contract) for order in price_orders
        }
        for gate_id, active_contract in sorted(
            ordinary_overview_identities - ordinary_detail_identities,
            key=lambda item: int(item[0]),
        ):
            active_evidence_discrepancies.append(
                "account-wide ordinary order "
                f"{gate_id} on {active_contract} is uncovered by managed contract details"
            )
        for gate_id, active_contract in sorted(
            ordinary_detail_identities - ordinary_overview_identities,
            key=lambda item: int(item[0]),
        ):
            active_evidence_discrepancies.append(
                "ordinary contract detail order "
                f"{gate_id} on {active_contract} is absent from the account-wide list"
            )
        for gate_id, active_contract in sorted(
            price_overview_identities - price_detail_identities,
            key=lambda item: int(item[0]),
        ):
            active_evidence_discrepancies.append(
                "account-wide price order "
                f"{gate_id} on {active_contract} is uncovered by managed contract details"
            )
        for gate_id, active_contract in sorted(
            price_detail_identities - price_overview_identities,
            key=lambda item: int(item[0]),
        ):
            active_evidence_discrepancies.append(
                "price contract detail order "
                f"{gate_id} on {active_contract} is absent from the account-wide list"
            )

        priority: list[GateFuturesFill] = []
        for order in state.orders:
            if (
                order.status in self._UNRESOLVED_ORDER_STATUSES
                and order.gate_order_id is not None
            ):
                priority.extend(
                    await self._client.list_order_fills(
                        settle,
                        order.contract,
                        order.gate_order_id,
                        _budget=budget,
                    )
                )
                if len(priority) > self._client._max_items:
                    raise GatePaginationTruncated(
                        "unresolved-order fills exceed the local item limit"
                    )
        window = await self._client.list_fills_timerange(
            settle, from_time=from_time, to_time=to_time, _budget=budget
        )
        union: dict[str, GateFuturesFill] = {}
        for fill in priority:
            if fill.occurred_at > to_time:
                continue
            previous = union.get(fill.trade_id)
            if previous is not None and previous != fill:
                raise GateTradingProtocolError(
                    "Gate fill trade ID has conflicting recovery content"
                )
            union[fill.trade_id] = fill
        for fill in window:
            if fill.occurred_at < from_time or fill.occurred_at > to_time:
                raise GateTradingProtocolError(
                    "time-range fill occurred outside the frozen recovery bounds"
                )
            previous = union.get(fill.trade_id)
            if previous is not None and previous != fill:
                raise GateTradingProtocolError(
                    "Gate fill trade ID has conflicting recovery content"
                )
            union[fill.trade_id] = fill
        if len(union) > self._client._max_items:
            raise GatePaginationTruncated("recovery fills exceed the local item limit")
        fills = tuple(sorted(union.values(), key=lambda item: int(item.trade_id)))

        discrepancies: list[str] = list(active_evidence_discrepancies)
        active_tag_counts: dict[str, int] = {}
        for order in ordinary_orders:
            active_tag_counts[order.client_tag] = (
                active_tag_counts.get(order.client_tag, 0) + 1
            )
        for tag, count in active_tag_counts.items():
            if count > 1:
                discrepancies.append(
                    f"multiple active ordinary orders use client tag {tag}"
                )
        resolved = self._repository.resolve_fill_order_bindings(
            self._client.api_connection_id,
            settle,
            sorted({fill.order_id for fill in fills}, key=int),
        )
        inspected_by_id: dict[int, ManagedFillOrderBinding] = {}
        for binding in (*state.orders, *resolved):
            previous = inspected_by_id.get(binding.managed_order_id)
            if previous is not None and previous != binding:
                discrepancies.append(
                    f"managed fill binding {binding.managed_order_id} conflicts within snapshot"
                )
                continue
            inspected_by_id[binding.managed_order_id] = binding
        inspected_bindings = tuple(
            inspected_by_id[managed_order_id]
            for managed_order_id in sorted(inspected_by_id)
        )
        bindings_by_order = {
            order.gate_order_id: order
            for order in inspected_bindings
            if order.gate_order_id is not None
        }
        bindings_by_parent = {
            order.gate_price_order_id: order
            for order in state.orders
            if order.gate_price_order_id is not None
        }
        for order in ordinary_orders:
            binding = bindings_by_order.get(order.gate_id)
            if binding is None:
                discrepancies.append(
                    f"unknown active ordinary order {order.gate_id}"
                )
            elif (
                order.contract != binding.contract
                or order.client_tag != binding.client_tag
                or order.signed_size != binding.signed_size
                or order.reduce_only is not binding.reduce_only
            ):
                discrepancies.append(
                    f"active ordinary order {order.gate_id} identity, size, or direction conflicts"
                )
        for order in price_orders:
            binding = bindings_by_parent.get(order.parent_id)
            if binding is None:
                discrepancies.append(
                    f"unknown active price order {order.parent_id}"
                )
            elif (
                order.contract != binding.contract
                or order.signed_size != binding.signed_size
                or order.reduce_only is not binding.reduce_only
            ):
                discrepancies.append(
                    f"active price order {order.parent_id} size or direction conflicts"
                )
        validated: list[GateValidatedFill] = []
        for fill in fills:
            binding = bindings_by_order.get(fill.order_id)
            if binding is None:
                discrepancies.append(f"unknown Gate fill order {fill.order_id}")
                continue
            try:
                item = self._client.validate_fill_for_order(fill, binding)
                validated.append(
                    GateValidatedFill(**item, authority=binding)
                )
            except GateTradingProtocolError as error:
                discrepancies.append(
                    f"Gate fill {fill.trade_id} conflicts: {error}"
                )

        watermark_snapshot = (
            None
            if state.watermark is None
            else GateFillWatermarkSnapshot(
                last_gate_time=state.watermark.last_gate_time,
                last_gate_trade_id=state.watermark.last_gate_trade_id,
                overlap_window_version=state.watermark.overlap_window_version,
                version=state.watermark.version,
            )
        )
        permit = _RecoverySnapshotPermit()
        snapshot = GateRecoverySnapshot(
            source_namespace=state.source_namespace,
            settle=settle,
            contract=contract,
            account=account,
            positions=positions,
            ordinary_order_overview=ordinary_order_overview,
            price_order_overview=price_order_overview,
            ordinary_orders=ordinary_orders,
            price_orders=price_orders,
            fills=fills,
            inspected_bindings=inspected_bindings,
            validated_fills=tuple(validated),
            watermark=watermark_snapshot,
            from_time=from_time,
            to_time=to_time,
            overlap_window_version=overlap_version,
            clock_skew_ms=clock_skew_ms,
            discrepancies=tuple(discrepancies),
            _permit=permit,
        )
        with _recovery_snapshot_lock:
            _recovery_snapshot_authorities[permit] = (
                self,
                _recovery_snapshot_fingerprint(snapshot),
            )
        return snapshot

    def ingest(self, snapshot: GateRecoverySnapshot):
        if not isinstance(snapshot, GateRecoverySnapshot):
            raise ValueError("snapshot must be a GateRecoverySnapshot")
        with _recovery_snapshot_lock:
            authority = _recovery_snapshot_authorities.pop(
                snapshot._permit, None
            )
        if (
            authority is None
            or authority[0] is not self
            or authority[1] != _recovery_snapshot_fingerprint(snapshot)
        ):
            raise StateConflict("recovery snapshot permit or binding is unavailable")
        if snapshot.discrepancies:
            raise GateTradingProtocolError(
                "recovery snapshot has a discrepancy and cannot advance watermark"
            )
        authorities = {
            binding.managed_order_id: binding
            for binding in snapshot.inspected_bindings
        }
        if len(authorities) != len(snapshot.inspected_bindings) or any(
            authorities.get(fill.managed_order_id) != fill.authority
            for fill in snapshot.validated_fills
        ):
            raise StateConflict("recovery snapshot authority binding is inconsistent")
        return self._repository.ingest_fill_batch(
            snapshot.source_namespace,
            snapshot.settle,
            [fill.as_batch_item() for fill in snapshot.validated_fills],
            complete_through=snapshot.to_time,
            overlap_window_version=snapshot.overlap_window_version,
            authorities=authorities,
        )


class GateOrdinaryOrderCoordinator:
    """Repository-first ordinary order create coordination without ORM access."""

    def __init__(
        self,
        client: GateTradingClient,
        repository: ExecutionRepository,
        *,
        execution_guard: Callable[[], None] | None = None,
    ) -> None:
        if not isinstance(client, GateTradingClient):
            raise ValueError("client must be a GateTradingClient")
        if not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        if client._repository is not repository:
            raise ValueError("client and coordinator must share one repository")
        if execution_guard is not None and not callable(execution_guard):
            raise ValueError("execution guard must be callable")
        self._client = client
        self._repository = repository
        self._execution_guard = execution_guard

    def _assert_execution_open(self) -> None:
        if self._execution_guard is not None:
            result = self._execution_guard()
            if result is not None:
                raise TypeError("execution guard must be synchronous")

    async def create_ordinary_order(
        self, permit: IntentDispatchPermit
    ) -> GateFuturesOrder:
        self._assert_execution_open()
        binding = self._repository.inspect_intent_dispatch(permit)
        capability = self._repository.consume_intent_dispatch(
            permit,
            expected_binding=binding,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        try:
            order = await self._client._create_ordinary_order(
                binding,
                capability,
                before_send=(
                    self._assert_execution_open
                    if self._execution_guard is not None
                    else None
                ),
            )
        except GateOutcomeUnknown:
            self._persist_unknown(binding)
            raise
        except GateTradingProtocolError:
            self._persist_unknown(binding)
            raise GateOutcomeUnknown(method="POST") from None
        except GateApiError:
            try:
                self._repository.mark_ordinary_create_dispatch_failed(
                    binding.intent_id,
                    binding.managed_order_id,
                    expected_intent_version=binding.intent_version,
                    expected_order_version=binding.managed_order_version,
                    error_code="gate_create_rejected",
                )
            except Exception:
                raise GateOutcomeUnknown(method="POST") from None
            raise
        if order.lifecycle_state == "unknown":
            self._persist_unknown(binding, error_code="gate_status_unknown")
            raise GateTradingProtocolError(order.discrepancy or "Gate status is unknown")
        try:
            self._repository.complete_ordinary_create_dispatch(
                binding.intent_id,
                binding.managed_order_id,
                expected_intent_version=binding.intent_version,
                expected_order_version=binding.managed_order_version,
                gate_order_id=order.gate_id,
                order_status=order.lifecycle_state,
                terminal_fill_quantity=_terminal_fill_quantity(order),
            )
        except Exception:
            # Gate has accepted and identified the order. Durable dispatching is
            # intentionally retained for query-only recovery; never mint/retry.
            raise GateOutcomeUnknown(method="POST") from None
        return order

    async def recover_ordinary_create(
        self, intent_id: int, managed_order_id: int
    ) -> GateFuturesOrder | None:
        binding = self._repository.inspect_ordinary_create_for_reconcile(
            intent_id, managed_order_id
        )
        order = await self._client.find_ordinary_order_by_client_tag(
            binding.settle, binding.contract, binding.client_tag
        )
        if order is None:
            self._persist_unknown(binding, error_code="gate_order_not_found_ambiguous")
            return None
        try:
            payload = json.loads(binding.payload_json)
            expected_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            expected_reduce_only = payload.get("reduce_only")
            expected_tif = payload.get("tif")
            raw_expected_price = payload.get("price")
            if type(expected_reduce_only) is not bool:
                raise ValueError
            if expected_tif not in {"ioc", "gtc"} or not isinstance(
                raw_expected_price, str
            ):
                raise ValueError
            expected_price = _decimal(
                raw_expected_price, field="ordinary order price"
            )
        except (TypeError, ValueError, AttributeError, GateTradingProtocolError):
            raise StateConflict("ordinary recovery payload is invalid") from None
        try:
            recovered_price = _decimal(order.price, field="ordinary order price")
        except GateTradingProtocolError:
            recovered_price = Decimal("-1")
        if (
            order.signed_size != expected_size
            or order.reduce_only is not expected_reduce_only
            or order.contract != binding.contract
            or order.client_tag != binding.client_tag
            or order.tif != expected_tif
            or recovered_price != expected_price
            or order.lifecycle_state == "unknown"
        ):
            self._persist_unknown(binding, error_code="gate_recovery_discrepancy")
            raise GateTradingProtocolError(
                "Gate ordinary recovery result conflicts with the intent"
            )
        self._repository.complete_ordinary_create_recovery(
            binding,
            gate_order_id=order.gate_id,
            order_status=order.lifecycle_state,
            terminal_fill_quantity=_terminal_fill_quantity(order),
        )
        return order

    async def cancel_ordinary_order(
        self, permit: IntentDispatchPermit
    ) -> GateFuturesOrder:
        self._assert_execution_open()
        binding = self._repository.inspect_intent_dispatch(permit)
        capability = self._repository.consume_intent_dispatch(
            permit,
            expected_binding=binding,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        try:
            deleted = await self._client._cancel_ordinary_order(
                binding,
                capability,
                before_send=(
                    self._assert_execution_open
                    if self._execution_guard is not None
                    else None
                ),
            )
            payload = json.loads(binding.payload_json)
            expected_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            expected_reduce_only = payload.get("reduce_only")
            if type(expected_reduce_only) is not bool:
                raise GateTradingProtocolError("cancel identity is invalid")
            if (
                deleted.gate_id != payload.get("gate_order_id")
                or deleted.client_tag != binding.client_tag
                or deleted.contract != binding.contract
                or deleted.signed_size != expected_size
                or deleted.reduce_only != expected_reduce_only
            ):
                raise GateTradingProtocolError("Gate cancel result identity conflicts")
            final = await self._client.get_ordinary_order(
                binding.settle, binding.contract, payload.get("gate_order_id")
            )
        except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError):
            self._persist_unknown(binding, error_code="gate_cancel_unknown")
            raise GateOutcomeUnknown(method="DELETE") from None
        if (
            final.gate_id != payload.get("gate_order_id")
            or final.client_tag != binding.client_tag
            or final.contract != binding.contract
            or final.signed_size != expected_size
            or final.reduce_only != expected_reduce_only
            or final.lifecycle_state not in {"filled", "canceled"}
        ):
            self._persist_unknown(binding, error_code="gate_cancel_unconfirmed")
            raise GateOutcomeUnknown(method="DELETE")
        try:
            self._repository.complete_ordinary_cancel_dispatch(
                binding,
                order_status=final.lifecycle_state,
                terminal_fill_quantity=_terminal_fill_quantity(final),
            )
        except Exception:
            raise GateOutcomeUnknown(method="DELETE") from None
        return final

    async def recover_ordinary_cancel(
        self, intent_id: int, managed_order_id: int
    ) -> GateFuturesOrder:
        """Confirm a prior DELETE using one durable ordinary-order ID only."""

        binding = self._repository.inspect_ordinary_cancel_for_reconcile(
            intent_id, managed_order_id
        )
        try:
            payload = json.loads(binding.payload_json)
            gate_order_id = parse_gate_int64_id(
                payload.get("gate_order_id"), field="order id"
            )
            expected_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            expected_reduce_only = payload.get("reduce_only")
            if type(expected_reduce_only) is not bool:
                raise ValueError
        except (TypeError, ValueError, GateTradingProtocolError):
            raise StateConflict("ordinary cancel recovery payload is invalid") from None
        final = await self._client.get_ordinary_order(
            binding.settle, binding.contract, gate_order_id
        )
        if (
            final.gate_id != gate_order_id
            or final.client_tag != binding.client_tag
            or final.contract != binding.contract
            or final.signed_size != expected_size
            or final.reduce_only is not expected_reduce_only
            or final.lifecycle_state not in {"filled", "canceled"}
        ):
            raise GateOutcomeUnknown(method="GET")
        self._repository.complete_ordinary_cancel_dispatch(
            binding,
            order_status=final.lifecycle_state,
            terminal_fill_quantity=_terminal_fill_quantity(final),
        )
        return final

    def _persist_unknown(
        self,
        binding: IntentDispatchBinding,
        *,
        error_code: str = "gate_outcome_unknown",
    ) -> None:
        try:
            self._repository.mark_ordinary_dispatch_unknown(
                binding.intent_id,
                binding.managed_order_id,
                expected_intent_version=binding.intent_version,
                expected_order_version=binding.managed_order_version,
                error_code=error_code,
            )
        except Exception:
            # The pre-I/O dispatching commit remains the recovery authority.
            pass


class GatePriceOrderCoordinator:
    """Repository-first price-triggered order lifecycle coordination."""

    def __init__(
        self,
        client: GateTradingClient,
        repository: ExecutionRepository,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        execution_guard: Callable[[], None] | None = None,
    ) -> None:
        if not isinstance(client, GateTradingClient):
            raise ValueError("client must be a GateTradingClient")
        if not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        if client._repository is not repository:
            raise ValueError("client and coordinator must share one repository")
        if not callable(sleep):
            raise ValueError("sleep must be an async callable")
        if execution_guard is not None and not callable(execution_guard):
            raise ValueError("execution guard must be callable")
        self._client = client
        self._repository = repository
        self._sleep = sleep
        self._execution_guard = execution_guard

    def _assert_execution_open(self) -> None:
        if self._execution_guard is not None:
            result = self._execution_guard()
            if result is not None:
                raise TypeError("execution guard must be synchronous")

    @staticmethod
    def _assert_order_matches_binding(
        order: GatePriceTriggeredOrder,
        binding: IntentDispatchBinding | UnknownPriceParentRecoveryBinding,
    ) -> None:
        try:
            payload = json.loads(binding.payload_json)
            signed_size = _canonical_order_integer(
                payload.get("signed_size"), field="size"
            )
            trigger_price = _decimal(
                payload.get("trigger_price"), field="trigger price"
            )
        except Exception as error:
            raise StateConflict("price order binding payload is invalid") from error
        if (
            order.contract != binding.contract
            or order.signed_size != signed_size
            or order.price != "0"
            or order.tif != "ioc"
            or order.reduce_only is not payload.get("reduce_only")
            or order.auto_size != payload.get("auto_size")
            or order.trigger_price != trigger_price
            or order.rule != payload.get("rule")
            or order.expiration != payload.get("expiration")
            or order.strategy_type != 0
            or order.price_type != 0
            or order.order_type != payload.get("order_type")
        ):
            raise GateTradingProtocolError(
                "Gate price order conflicts with the durable create intent"
            )

    @staticmethod
    def _utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    async def recover_unknown_price_parent(
        self,
        intent_id: int,
        managed_order_id: int,
        gate_price_order_id: str,
    ) -> GatePriceTriggeredOrder:
        """Recover one unknown create by an operator-supplied exact parent ID."""

        parent_id = parse_gate_int64_id(
            gate_price_order_id, field="price order id"
        )
        binding = self._repository.inspect_unknown_price_parent_recovery(
            intent_id, managed_order_id
        )
        observed = await self._client.get_price_order(
            binding.settle, binding.contract, parent_id
        )
        if observed.parent_id != parent_id:
            raise GateTradingProtocolError(
                "Gate price recovery parent identity conflicts"
            )
        self._assert_order_matches_binding(observed, binding)
        if observed.created_at is None:
            raise GateTradingProtocolError(
                "Gate price order create time is missing for recovery"
            )
        lower_bound = self._utc(binding.created_at) - timedelta(seconds=2)
        upper_bound = self._utc(binding.unknown_at) + timedelta(seconds=2)
        if not lower_bound <= observed.created_at <= upper_bound:
            raise GateTradingProtocolError(
                "Gate price order create time is outside the recovery window"
            )
        self._repository.complete_unknown_price_parent_recovery(
            binding, gate_price_order_id=parent_id
        )
        return observed

    async def _confirm_created_price_order(
        self, binding: IntentDispatchBinding, parent_id: str
    ) -> GatePriceTriggeredOrder:
        for attempt in range(len(_PRICE_CREATE_CONFIRM_DELAYS) + 1):
            try:
                observed = await self._client.get_price_order(
                    binding.settle, binding.contract, parent_id
                )
            except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError):
                if attempt == len(_PRICE_CREATE_CONFIRM_DELAYS):
                    raise GateOutcomeUnknown(method="GET") from None
                await self._sleep(_PRICE_CREATE_CONFIRM_DELAYS[attempt])
                continue

            # A parsed order with conflicting identity is definitive evidence,
            # not eventual-visibility noise. Fail closed without another read.
            self._assert_order_matches_binding(observed, binding)
            if observed.lifecycle_state != "unknown":
                return observed
            if attempt == len(_PRICE_CREATE_CONFIRM_DELAYS):
                raise GateOutcomeUnknown(method="GET") from None
            await self._sleep(_PRICE_CREATE_CONFIRM_DELAYS[attempt])
        raise AssertionError("price create confirmation loop exhausted")

    async def create_price_order(
        self, permit: IntentDispatchPermit
    ) -> GatePriceOrderCreateAck:
        self._assert_execution_open()
        binding = self._repository.inspect_intent_dispatch(permit)
        if binding.kind != "create_price_triggered":
            raise StateConflict("price create permit kind conflicts")
        latest = await self._client.get_latest_trade(
            binding.settle, binding.contract
        )
        try:
            self._client._validate_price_create_latest(
                binding, latest, now=self._repository._now()
            )
        except GatePriceTriggerCrossed:
            self._repository.cancel_crossed_price_create_before_send(
                permit,
                expected_binding=binding,
            )
            raise
        capability = self._repository.consume_intent_dispatch(
            permit,
            expected_binding=binding,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        try:
            ack = await self._client._create_price_order(
                binding,
                capability,
                latest,
                # Read the real clock after consume.  The client validates this
                # value before it claims the irreversible POST capability.
                now=self._repository._now(),
                before_send=(
                    self._assert_execution_open
                    if self._execution_guard is not None
                    else None
                ),
            )
        except _PriceCreateFinalClaimError as error:
            try:
                self._repository.abort_price_create_dispatch(
                    capability, expected_binding=binding
                )
            except (RepositoryValidationError, StateConflict):
                pass
            raise error.original from None
        except (
            GateClockError,
            GatePreSendValidationError,
            RepositoryValidationError,
            StateConflict,
        ):
            try:
                self._repository.abort_price_create_dispatch(
                    capability, expected_binding=binding
                )
            except (RepositoryValidationError, StateConflict):
                # A deadline-expired final claim already re-armed atomically;
                # a claimed/tampered capability remains fail-closed.
                pass
            raise
        except GateOutcomeUnknown:
            self._persist_unknown(binding, "gate_price_create_unknown")
            raise
        except GateTradingProtocolError:
            self._persist_unknown(binding, "gate_price_create_protocol_unknown")
            raise
        except GateApiError:
            try:
                self._repository.mark_price_create_failed(
                    binding, error_code="gate_price_create_rejected"
                )
            except Exception:
                raise GateOutcomeUnknown(method="POST") from None
            raise
        try:
            completed = self._repository.complete_price_create_dispatch(
                binding, gate_price_order_id=ack.parent_id
            )
        except Exception:
            # Numeric parent ID is known externally. Never POST again; the
            # dispatching journal remains the manual/query recovery authority.
            raise GateOutcomeUnknown(method="POST") from None
        try:
            observed = await self._confirm_created_price_order(
                binding, ack.parent_id
            )
            self._repository.apply_price_order_snapshot(
                binding.intent_id,
                binding.managed_order_id,
                expected_intent_version=completed.intent.version,
                expected_order_version=completed.order.version,
                gate_price_order_id=ack.parent_id,
                lifecycle_state=observed.lifecycle_state,
                gate_order_id=observed.trade_id,
            )
        except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError):
            # The numeric parent is durable, so a later query by ID is safe;
            # creation is never retried and list/text absence proves nothing.
            raise GateOutcomeUnknown(method="GET") from None
        except Exception:
            raise GateOutcomeUnknown(method="GET") from None
        return ack

    async def cancel_price_order(
        self, permit: IntentDispatchPermit
    ) -> GatePriceTriggeredOrder:
        self._assert_execution_open()
        binding = self._repository.inspect_intent_dispatch(permit)
        if binding.kind != "cancel_price_triggered":
            raise StateConflict("price cancel permit kind conflicts")
        capability = self._repository.consume_intent_dispatch(
            permit,
            expected_binding=binding,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        try:
            deleted = await self._client._cancel_price_order(
                binding,
                capability,
                before_send=(
                    self._assert_execution_open
                    if self._execution_guard is not None
                    else None
                ),
            )
            payload = json.loads(binding.payload_json)
            parent_id = parse_gate_int64_id(
                payload.get("gate_price_order_id"), field="price order id"
            )
            self._assert_order_matches_binding(deleted, binding)
            if deleted.parent_id != parent_id:
                raise GateTradingProtocolError(
                    "Gate price cancel parent identity conflicts"
                )
            for attempt in range(20):
                final = await self._client.get_price_order(
                    binding.settle, binding.contract, parent_id
                )
                self._assert_order_matches_binding(final, binding)
                if final.parent_id != parent_id:
                    raise GateTradingProtocolError(
                        "Gate price cancel parent identity conflicts"
                    )
                if final.lifecycle_state in {"canceled", "triggered"}:
                    break
                if attempt != 19:
                    await asyncio.sleep(0.25)
        except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError):
            self._persist_unknown(binding, "gate_price_cancel_unknown")
            raise GateOutcomeUnknown(method="DELETE") from None
        # Gate may echo the pre-cancel lifecycle in its DELETE response.  The
        # authenticated follow-up GET is the terminal proof; both responses
        # still have to match the exact durable order identity above.
        if final.lifecycle_state not in {"canceled", "triggered"}:
            self._persist_unknown(binding, "gate_price_cancel_unconfirmed")
            raise GateOutcomeUnknown(method="DELETE")
        try:
            self._repository.complete_price_cancel_dispatch(
                binding,
                lifecycle_state=final.lifecycle_state,
                gate_order_id=final.trade_id,
            )
        except Exception:
            raise GateOutcomeUnknown(method="DELETE") from None
        return final

    async def reconcile_price_order(
        self, intent_id: int, managed_order_id: int
    ) -> GatePriceTriggeredOrder:
        """Recover a known parent strictly by its durable numeric ID."""

        binding = self._repository.inspect_price_order_for_reconcile(
            intent_id, managed_order_id
        )
        observed = await self._client.get_price_order(
            binding.settle, binding.contract, binding.gate_price_order_id
        )
        self._assert_order_matches_binding(observed, binding)  # type: ignore[arg-type]
        if observed.lifecycle_state == "unknown":
            raise GateTradingProtocolError(
                observed.discrepancy or "Gate price status is unknown"
            )
        self._repository.apply_price_order_snapshot(
            binding.intent_id,
            binding.managed_order_id,
            expected_intent_version=binding.intent_version,
            expected_order_version=binding.managed_order_version,
            gate_price_order_id=binding.gate_price_order_id,
            lifecycle_state=observed.lifecycle_state,
            gate_order_id=observed.trade_id,
        )
        return observed

    async def recover_price_cancel(
        self, intent_id: int, managed_order_id: int
    ) -> GatePriceTriggeredOrder:
        """Confirm a prior DELETE using one durable price-parent ID only."""

        binding = self._repository.inspect_price_cancel_for_reconcile(
            intent_id, managed_order_id
        )
        try:
            payload = json.loads(binding.payload_json)
            parent_id = parse_gate_int64_id(
                payload.get("gate_price_order_id"), field="price order id"
            )
        except (TypeError, ValueError, GateTradingProtocolError):
            raise StateConflict("price cancel recovery payload is invalid") from None
        observed = await self._client.get_price_order(
            binding.settle, binding.contract, parent_id
        )
        self._assert_order_matches_binding(observed, binding)
        if observed.lifecycle_state not in {"canceled", "triggered"}:
            raise GateOutcomeUnknown(method="GET")
        self._repository.complete_price_cancel_dispatch(
            binding,
            lifecycle_state=observed.lifecycle_state,
            gate_order_id=observed.trade_id,
        )
        return observed

    def _persist_unknown(
        self, binding: IntentDispatchBinding, error_code: str
    ) -> None:
        try:
            self._repository.mark_price_dispatch_unknown(
                binding, error_code=error_code
            )
        except Exception:
            pass


class GateTradingPreflight:
    """Validate exchange state before any strategy run is created."""

    def __init__(self, client: GateTradingClient, repository: object | None = None) -> None:
        if not isinstance(client, GateTradingClient):
            raise ValueError("client must be a GateTradingClient")
        if repository is not None and not isinstance(repository, ExecutionRepository):
            raise ValueError("repository must be an ExecutionRepository")
        if repository is not None and client._repository is not repository:
            raise ValueError("client and preflight must share one ExecutionRepository")
        self._client = client
        self._repository = repository

    def inspect_account_action_reconcile_status(
        self,
        action_id: int,
        *,
        kind: str,
        target_leverage: Decimal | None = None,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> str:
        """Inspect a strictly bound durable route without any Gate request."""

        if self._repository is None:
            raise StateConflict("account reconciliation requires a repository")
        managed = _canonical_managed_position_contracts(
            managed_position_contracts
        )
        if kind == "set_position_mode":
            if managed:
                raise ValueError("position mode recovery cannot allow managed positions")
            payload = {"position_mode": "dual"}
        elif kind == "set_leverage" and target_leverage is not None:
            payload = _leverage_action_payload(target_leverage, managed)
        else:
            raise ValueError("account reconcile route request is invalid")
        route = self._repository.inspect_account_action_reconcile_route(
            action_id,
            expected_kind=kind,
            expected_payload=payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        return route.status

    async def ensure_dual_mode(
        self,
        permit: AccountActionDispatchPermit,
    ) -> GateTradingSnapshot:
        self._client._assert_trading_write()
        binding = self._repository.inspect_account_action_dispatch_permit(
            permit,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        snapshot = await self._client.snapshot(binding.settle, binding.contract)
        self._assert_empty_supported_snapshot(snapshot, require_dual=False)
        if snapshot.account.position_mode != "single":
            raise GatePreflightBlocked("Gate position mode cannot be changed safely")
        consumed = self._repository.consume_account_action_dispatch(
            permit,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
            expected_contract=binding.contract,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        await self._client._set_position_mode_dual(
            binding.settle, binding.contract, consumed
        )
        after = await self._client.snapshot(binding.settle, binding.contract)
        self._assert_empty_supported_snapshot(after, require_dual=True)
        return after

    async def ensure_dual_cross_leverage(
        self,
        permit: AccountActionDispatchPermit,
        *,
        target_leverage: Decimal,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> GateTradingSnapshot:
        target = _target_leverage(target_leverage)
        payload = _leverage_action_payload(target, managed_position_contracts)
        managed = self._managed_position_contracts(managed_position_contracts)
        self._client._assert_trading_write()
        binding = self._repository.inspect_account_action_dispatch_permit(
            permit,
            expected_kind="set_leverage",
            expected_payload=payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        if binding.contract in managed:
            raise ValueError("target contract cannot be an existing managed position")
        before = await self._client.snapshot(binding.settle, binding.contract)
        self._assert_empty_supported_snapshot(
            before,
            require_dual=True,
            managed_position_contracts=managed,
        )
        if any(position.mode == "single" for position in before.positions):
            raise GatePreflightBlocked("single-mode position data is unsupported")
        consumed = self._repository.consume_account_action_dispatch(
            permit,
            expected_kind="set_leverage",
            expected_payload=payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
            expected_contract=binding.contract,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )
        await self._client._set_dual_cross_leverage(
            binding.settle,
            binding.contract,
            target,
            consumed,
            managed_position_contracts=managed,
        )
        # Reuse the query-only proof path: a valid snapshot must also settle
        # the durable action before startup continues. Never retry the POST.
        result = await self.reconcile_dual_cross_leverage(
            binding.action_id,
            target_leverage=target,
            managed_position_contracts=managed,
        )
        if result.status != "confirmed":
            raise GatePreflightBlocked(result.reason)
        return result.snapshot

    @staticmethod
    def validate_startup_snapshot(
        snapshot: GateTradingSnapshot,
        *,
        target_leverage: Decimal,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> GateTradingSnapshot:
        if not isinstance(snapshot, GateTradingSnapshot):
            raise ValueError("snapshot must be a GateTradingSnapshot")
        target = _target_leverage(target_leverage)
        managed = GateTradingPreflight._managed_position_contracts(
            managed_position_contracts
        )
        if snapshot.contract.name in managed:
            raise ValueError("target contract cannot be an existing managed position")
        GateTradingPreflight._assert_empty_supported_snapshot(
            snapshot,
            require_dual=True,
            managed_position_contracts=managed,
        )
        if any(position.mode == "single" for position in snapshot.positions):
            raise GatePreflightBlocked("single-mode position data is unsupported")

        selected = GateTradingPreflight._assert_dual_cross_position_pair(snapshot)
        for position in selected:
            if (
                position.leverage != 0
                or position.cross_leverage_limit != target
                or position.lever != target
            ):
                raise GatePreflightBlocked("Gate dual cross leverage is unproven")
        return snapshot

    @staticmethod
    def _assert_dual_cross_position_pair(
        snapshot: GateTradingSnapshot,
    ) -> list[GateFuturesPosition]:
        selected = [
            position
            for position in snapshot.positions
            if position.contract == snapshot.contract.name
        ]
        by_mode = {position.mode: position for position in selected}
        if (
            len(selected) != 2
            or len(by_mode) != 2
            or set(by_mode) != {"dual_long", "dual_short"}
        ):
            raise GatePreflightBlocked("Gate dual position pair is unproven")
        if any(position.pos_margin_mode != "cross" for position in selected):
            raise GatePreflightBlocked("Gate dual position cross mode is unproven")
        return selected

    @staticmethod
    def _assert_empty_supported_snapshot(
        snapshot: GateTradingSnapshot,
        *,
        require_dual: bool,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> None:
        managed = GateTradingPreflight._managed_position_contracts(
            managed_position_contracts
        )
        GateTradingPreflight._assert_classic_account(
            snapshot.account, require_dual=require_dual
        )
        if snapshot.contract.status != "trading":
            raise GatePreflightBlocked("contract status is not trading")
        if snapshot.contract.enable_decimal:
            raise GatePreflightBlocked("contract decimal size is unsupported")
        if snapshot.ordinary_orders:
            raise GatePreflightBlocked("account has open ordinary orders")
        if snapshot.price_orders:
            raise GatePreflightBlocked("account has open price orders")
        if any(
            position.size != 0 and position.contract not in managed
            for position in snapshot.positions
        ):
            raise GatePreflightBlocked("account has an existing futures position")
        if require_dual and any(
            position.mode == "single" for position in snapshot.positions
        ):
            raise GatePreflightBlocked("single-mode position data is unsupported")

    @staticmethod
    def _managed_position_contracts(value: object) -> frozenset[str]:
        return _canonical_managed_position_contracts(value)

    @staticmethod
    def _leverage_action_payload(
        target_leverage: object,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> dict[str, str]:
        return _leverage_action_payload(
            target_leverage, managed_position_contracts
        )

    @staticmethod
    def _assert_classic_account(
        account: GateFuturesAccount, *, require_dual: bool
    ) -> None:
        if account.margin_mode != 0:
            raise GatePreflightBlocked("only Gate Classic futures accounts are supported")
        if account.enable_credit:
            raise GatePreflightBlocked("Gate futures credit mode is unsupported")
        if require_dual and account.position_mode != "dual":
            raise GatePreflightBlocked("Gate dual position mode is required")


def _make_validated_gate_attestation_protocol():
    @dataclass(frozen=True, slots=True)
    class StartupAttestationBinding:
        repository: ExecutionRepository
        permit: AccountActionDispatchPermit
        action_id: int
        action_version: int
        api_connection_id: int
        account_identity: str
        contract: str
        target_leverage: str

    @dataclass(frozen=True, slots=True)
    class ReconcileAttestationBinding:
        repository: ExecutionRepository
        action_id: int
        action_version: int
        api_connection_id: int
        account_identity: str
        contract: str
        kind: str
        payload_json: str

    issued: WeakKeyDictionary[object, object] = WeakKeyDictionary()
    issued_lock = threading.Lock()
    missing = object()

    def claim(attestation: object) -> object:
        with issued_lock:
            binding = issued.pop(attestation, missing)
        if binding is missing:
            raise StateConflict(
                "validated Gate attestation was not issued or was consumed"
            )
        return binding

    class StartupAttestation:
        """Opaque one-shot evidence minted after a startup snapshot validates."""

        __slots__ = ("__weakref__",)

        def __new__(cls, *args: object, **kwargs: object):
            raise TypeError("validated Gate snapshot attestation is opaque")

        def _claim_for_repository(
            self,
            *,
            repository: ExecutionRepository,
        ) -> StartupAttestationBinding:
            binding = claim(self)
            if (
                not isinstance(binding, StartupAttestationBinding)
                or repository is not binding.repository
            ):
                raise StateConflict(
                    "validated Gate snapshot attestation binding conflicts"
                )
            return binding

    class ReconcileAttestation:
        """Opaque one-shot evidence that query-only reconciliation matched."""

        __slots__ = ("__weakref__",)

        def __new__(cls, *args: object, **kwargs: object):
            raise TypeError("validated Gate reconcile attestation is opaque")

        def _claim_for_repository(
            self,
            *,
            repository: ExecutionRepository,
        ) -> ReconcileAttestationBinding:
            binding = claim(self)
            if (
                not isinstance(binding, ReconcileAttestationBinding)
                or repository is not binding.repository
            ):
                raise StateConflict(
                    "validated Gate reconcile attestation binding conflicts"
                )
            return binding

    def issue_startup(
        *,
        repository: ExecutionRepository,
        permit: AccountActionDispatchPermit,
        action_id: int,
        action_version: int,
        api_connection_id: int,
        account_identity: str,
        contract: str,
        target_leverage: str,
    ) -> StartupAttestation:
        attestation = object.__new__(StartupAttestation)
        with issued_lock:
            issued[attestation] = StartupAttestationBinding(
                repository=repository,
                permit=permit,
                action_id=action_id,
                action_version=action_version,
                api_connection_id=api_connection_id,
                account_identity=account_identity,
                contract=contract,
                target_leverage=target_leverage,
            )
        return attestation

    def issue_reconcile(
        *,
        repository: ExecutionRepository,
        action_id: int,
        action_version: int,
        api_connection_id: int,
        account_identity: str,
        contract: str,
        kind: str,
        payload: dict[str, str],
    ) -> ReconcileAttestation:
        attestation = object.__new__(ReconcileAttestation)
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        with issued_lock:
            issued[attestation] = ReconcileAttestationBinding(
                repository=repository,
                action_id=action_id,
                action_version=action_version,
                api_connection_id=api_connection_id,
                account_identity=account_identity,
                contract=contract,
                kind=kind,
                payload_json=payload_json,
            )
        return attestation

    async def inspect_startup(
        self: GateTradingPreflight,
        permit: AccountActionDispatchPermit,
        *,
        target_leverage: Decimal,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> ValidatedPreflightProof:
        target = _target_leverage(target_leverage)
        managed = self._managed_position_contracts(managed_position_contracts)
        expected_payload = {"target_leverage": str(target)}
        if managed:
            expected_payload["managed_position_contracts"] = ",".join(
                sorted(managed)
            )
        self._client._assert_trading_write()
        binding = self._repository.inspect_account_action_dispatch_permit(
            permit,
            expected_kind="preflight",
            expected_payload=expected_payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        snapshot = await self._client.snapshot(binding.settle, binding.contract)
        self.validate_startup_snapshot(
            snapshot,
            target_leverage=target,
            managed_position_contracts=managed,
        )
        attestation = issue_startup(
            repository=self._repository,
            permit=permit,
            action_id=binding.action_id,
            action_version=binding.action_version,
            api_connection_id=binding.api_connection_id,
            account_identity=binding.account_identity,
            contract=binding.contract,
            target_leverage=str(target),
        )
        return self._repository._complete_validated_preflight(
            permit,
            attestation=attestation,
            expected_payload=expected_payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
            expected_contract=binding.contract,
            lease_ttl_seconds=self._client._binding.write_lease_seconds,
        )

    async def reconcile_position_mode(
        self: GateTradingPreflight, action_id: int
    ) -> GateReconcileCandidate:
        """Observe a prior mode write without creating any retry authority."""

        self._client._assert_trading_write()
        binding = self._repository.inspect_account_action_for_reconcile(
            action_id,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        snapshot = await self._client.snapshot(binding.settle, binding.contract)
        try:
            self._assert_empty_supported_snapshot(snapshot, require_dual=True)
            self._assert_dual_cross_position_pair(snapshot)
        except GatePreflightBlocked as error:
            self._repository.mark_account_action_reconcile_unknown(binding)
            return GateReconcileCandidate("unknown", snapshot, str(error))
        payload = {"position_mode": "dual"}
        attestation = issue_reconcile(
            repository=self._repository,
            action_id=binding.action_id,
            action_version=binding.action_version,
            api_connection_id=binding.api_connection_id,
            account_identity=binding.account_identity,
            contract=binding.contract,
            kind="set_position_mode",
            payload=payload,
        )
        self._repository.confirm_reconciled_account_action(
            binding.action_id,
            attestation=attestation,
            expected_kind="set_position_mode",
            expected_payload=payload,
            expected_api_connection_id=binding.api_connection_id,
            expected_account_identity=binding.account_identity,
            expected_contract=binding.contract,
        )
        return GateReconcileCandidate(
            "confirmed", snapshot, "Gate position mode exactly matches dual"
        )

    async def reconcile_dual_cross_leverage(
        self: GateTradingPreflight,
        action_id: int,
        *,
        target_leverage: Decimal,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> GateReconcileCandidate:
        """Observe a prior leverage write without issuing or retrying a POST."""

        target = _target_leverage(target_leverage)
        managed = self._managed_position_contracts(managed_position_contracts)
        payload = _leverage_action_payload(target, managed)
        self._client._assert_trading_write()
        binding = self._repository.inspect_account_action_for_reconcile(
            action_id,
            expected_kind="set_leverage",
            expected_payload=payload,
            expected_api_connection_id=self._client.api_connection_id,
            expected_account_identity=self._client.account_identity,
        )
        snapshot = await self._client.snapshot(binding.settle, binding.contract)
        try:
            self.validate_startup_snapshot(
                snapshot,
                target_leverage=target,
                managed_position_contracts=managed,
            )
        except GatePreflightBlocked as error:
            self._repository.mark_account_action_reconcile_unknown(binding)
            return GateReconcileCandidate("unknown", snapshot, str(error))
        attestation = issue_reconcile(
            repository=self._repository,
            action_id=binding.action_id,
            action_version=binding.action_version,
            api_connection_id=binding.api_connection_id,
            account_identity=binding.account_identity,
            contract=binding.contract,
            kind="set_leverage",
            payload=payload,
        )
        self._repository.confirm_reconciled_account_action(
            binding.action_id,
            attestation=attestation,
            expected_kind="set_leverage",
            expected_payload=payload,
            expected_api_connection_id=binding.api_connection_id,
            expected_account_identity=binding.account_identity,
            expected_contract=binding.contract,
        )
        return GateReconcileCandidate(
            "confirmed",
            snapshot,
            "Gate leverage exactly matches the requested target",
        )

    return (
        StartupAttestation,
        ReconcileAttestation,
        inspect_startup,
        reconcile_position_mode,
        reconcile_dual_cross_leverage,
    )


(
    ValidatedGateStartupSnapshotAttestation,
    ValidatedGateReconcileAttestation,
    _validated_inspect_startup,
    _validated_reconcile_position_mode,
    _validated_reconcile_dual_cross_leverage,
) = _make_validated_gate_attestation_protocol()
GateTradingPreflight.inspect_startup = _validated_inspect_startup
GateTradingPreflight.reconcile_position_mode = _validated_reconcile_position_mode
GateTradingPreflight.reconcile_dual_cross_leverage = (
    _validated_reconcile_dual_cross_leverage
)
del (
    _make_validated_gate_attestation_protocol,
    _validated_inspect_startup,
    _validated_reconcile_position_mode,
    _validated_reconcile_dual_cross_leverage,
)
