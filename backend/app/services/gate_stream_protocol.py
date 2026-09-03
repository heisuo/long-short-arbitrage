"""Strict, credential-safe Gate futures observer WebSocket protocol boundary."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import re
from typing import Literal, cast

from app.services.gate_client import GateApiError, parse_gate_decimal, parse_gate_int64_id


AllowedChannel = Literal[
    "futures.trades",
    "futures.tickers",
    "futures.book_ticker",
    "futures.orders",
    "futures.usertrades",
    "futures.positions",
    "futures.autoorders",
    "futures.balances",
]
EventKind = Literal["ack", "pong", "trade", "ticker", "book_ticker", "private"]

PUBLIC_CHANNELS = frozenset(
    {"futures.trades", "futures.tickers", "futures.book_ticker"}
)
PRIVATE_CHANNELS = frozenset(
    {
        "futures.orders",
        "futures.usertrades",
        "futures.positions",
        "futures.autoorders",
        "futures.balances",
    }
)
ALLOWED_CHANNELS = PUBLIC_CHANNELS | PRIVATE_CHANNELS
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_CREDENTIAL_RE = re.compile(r"[A-Za-z0-9_-]+\Z")
_CONNECTION_ID_RE = re.compile(r"[0-9a-f]{16}\Z")
_TRACE_ID_RE = re.compile(r"[0-9a-f]{32}\Z")
_MAX_MESSAGE_BYTES = 1_048_576
_MAX_DEPTH = 20
_MAX_ITEMS = 10_000
_MAX_STRING = 16_384
_MAX_KEY = 128
_MAX_INT64 = 9_223_372_036_854_775_807
_MAX_DECIMAL_TEXT = 96
_TOP_LEVEL_KEYS = frozenset(
    {
        "id",
        "time",
        "time_ms",
        "conn_id",
        "trace_id",
        "channel",
        "event",
        "payload",
        "error",
        "result",
    }
)


class GateStreamProtocolError(RuntimeError):
    """A local request or remote message is outside the observer contract."""


class GateStreamReconnect(RuntimeError):
    """Gate sent a validated transient frame that requires a clean reconnect."""


@dataclass(frozen=True, slots=True)
class GateStreamEvent:
    kind: EventKind
    channel: str
    event: str
    occurred_at: datetime
    contract: str | None = None
    price: Decimal | None = None
    mark_price: Decimal | None = None
    identifier: str | None = None
    payload: dict[str, object] = field(default_factory=dict)
    received_at: datetime | None = None


def _protocol_error() -> GateStreamProtocolError:
    return GateStreamProtocolError("Gate WebSocket message is invalid")


def _canonical_contract(value: object) -> str:
    if not isinstance(value, str) or _CONTRACT_RE.fullmatch(value) is None:
        raise _protocol_error()
    return value


def _canonical_user_id(value: object) -> str:
    try:
        return parse_gate_int64_id(value, field="user id")
    except (GateApiError, ValueError) as error:
        raise _protocol_error() from None


def _canonical_id(value: object, *, field: str) -> str:
    try:
        return parse_gate_int64_id(value, field=field)
    except (GateApiError, ValueError) as error:
        raise _protocol_error() from None


def _positive_decimal(value: object, *, field: str) -> Decimal:
    try:
        parsed = parse_gate_decimal(value, field=field)
    except (GateApiError, ValueError) as error:
        raise _protocol_error() from None
    if parsed <= 0:
        raise _protocol_error()
    return parsed


def _decimal(value: object, *, field: str) -> Decimal:
    if type(value) is int:
        value = str(value)
    elif isinstance(value, Decimal):
        value = format(value, "f")
    try:
        return parse_gate_decimal(value, field=field)
    except (GateApiError, ValueError):
        raise _protocol_error() from None


def _boolean(value: object) -> bool:
    if type(value) is not bool:
        raise _protocol_error()
    return value


def _bounded_text(
    value: object,
    *,
    allowed: frozenset[str] | None = None,
    allow_empty: bool = False,
) -> str:
    if (
        not isinstance(value, str)
        or (not value and not allow_empty)
        or len(value) > 128
        or "\x00" in value
    ):
        raise _protocol_error()
    if allowed is not None and value not in allowed:
        raise _protocol_error()
    return value


def _side_for_size(size: Decimal) -> str:
    if size > 0:
        return "buy"
    if size < 0:
        return "sell"
    return "flat"


def _unix_seconds(value: object) -> int:
    if type(value) is not int or not 1 <= value <= _MAX_INT64:
        raise _protocol_error()
    return value


def _credential(value: object, *, maximum: int) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= maximum
        or _CREDENTIAL_RE.fullmatch(value) is None
    ):
        raise _protocol_error()
    return value


def build_subscription(
    channel: str,
    payload: tuple[str, ...],
    *,
    now_seconds: int,
    api_key: str | None = None,
    api_secret: str | None = None,
) -> str:
    """Build an allowed subscription; order-management channels cannot pass."""

    if not isinstance(channel, str) or channel not in ALLOWED_CHANNELS:
        raise _protocol_error()
    now_seconds = _unix_seconds(now_seconds)
    if type(payload) is not tuple:
        raise _protocol_error()

    if channel in PUBLIC_CHANNELS:
        if api_key is not None or api_secret is not None:
            raise _protocol_error()
        if not 1 <= len(payload) <= 30:
            raise _protocol_error()
        canonical_payload = tuple(_canonical_contract(item) for item in payload)
        if len(set(canonical_payload)) != len(canonical_payload):
            raise _protocol_error()
        request: dict[str, object] = {
            "time": now_seconds,
            "channel": channel,
            "event": "subscribe",
            "payload": list(canonical_payload),
        }
    else:
        key = _credential(api_key, maximum=128)
        secret = _credential(api_secret, maximum=256)
        if channel in {"futures.orders", "futures.usertrades", "futures.positions"}:
            if len(payload) != 2:
                raise _protocol_error()
            canonical_payload = (
                _canonical_user_id(payload[0]),
                _canonical_contract(payload[1]),
            )
        elif channel == "futures.autoorders":
            if len(payload) != 1:
                raise _protocol_error()
            canonical_payload = (_canonical_contract(payload[0]),)
        else:
            if len(payload) != 1:
                raise _protocol_error()
            canonical_payload = (_canonical_user_id(payload[0]),)
        signature_text = (
            f"channel={channel}&event=subscribe&time={now_seconds}"
        )
        signature = hmac.new(
            secret.encode("ascii"), signature_text.encode("ascii"), hashlib.sha512
        ).hexdigest()
        request = {
            "time": now_seconds,
            "channel": channel,
            "event": "subscribe",
            "payload": list(canonical_payload),
            "auth": {"method": "api_key", "KEY": key, "SIGN": signature},
        }
    return json.dumps(request, ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def build_ping(*, now_seconds: int) -> str:
    request = {"time": _unix_seconds(now_seconds), "channel": "futures.ping"}
    return json.dumps(request, separators=(",", ":"), sort_keys=True)


def _duplicate_safe_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _json_int(value: str) -> int:
    if re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})", value) is None:
        raise ValueError("integer is outside lexical bounds")
    result = int(value)
    if not -_MAX_INT64 <= result <= _MAX_INT64:
        raise ValueError("integer is outside int64 bounds")
    return result


def _json_decimal(value: str) -> Decimal:
    if (
        len(value) > _MAX_DECIMAL_TEXT
        or re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", value) is None
    ):
        raise ValueError("decimal is outside lexical bounds")
    try:
        result = Decimal(value)
    except InvalidOperation as error:
        raise ValueError("decimal is invalid") from error
    if not result.is_finite():
        raise ValueError("decimal is not finite")
    return result


def _bounded_structure(value: object, *, depth: int = 0) -> int:
    if depth > _MAX_DEPTH:
        raise ValueError("JSON is too deep")
    if isinstance(value, str):
        if len(value) > _MAX_STRING or "\x00" in value:
            raise ValueError("JSON string is outside bounds")
        return 1
    if isinstance(value, dict):
        total = 1
        for key, item in value.items():
            if not isinstance(key, str) or not 1 <= len(key) <= _MAX_KEY:
                raise ValueError("JSON key is outside bounds")
            total += _bounded_structure(item, depth=depth + 1)
            if total > _MAX_ITEMS:
                raise ValueError("JSON has too many items")
        return total
    if isinstance(value, list):
        total = 1
        for item in value:
            total += _bounded_structure(item, depth=depth + 1)
            if total > _MAX_ITEMS:
                raise ValueError("JSON has too many items")
        return total
    if value is None or type(value) in {bool, int, Decimal}:
        return 1
    raise ValueError("JSON type is unsupported")


def _decode(raw: object) -> dict[str, object]:
    if not isinstance(raw, str):
        raise _protocol_error()
    encoded = raw.encode("utf-8", errors="strict")
    if not 1 <= len(encoded) <= _MAX_MESSAGE_BYTES:
        raise _protocol_error()
    try:
        result = json.loads(
            raw,
            object_pairs_hook=_duplicate_safe_object,
            parse_int=_json_int,
            parse_float=_json_decimal,
            parse_constant=lambda _value: (_ for _ in ()).throw(
                ValueError("JSON constant is unsupported")
            ),
        )
        _bounded_structure(result)
    except (UnicodeError, ValueError, TypeError, json.JSONDecodeError):
        raise _protocol_error() from None
    if not isinstance(result, dict) or not set(result) <= _TOP_LEVEL_KEYS:
        raise _protocol_error()
    conn_id = result.get("conn_id")
    if conn_id is not None and (
        not isinstance(conn_id, str) or _CONNECTION_ID_RE.fullmatch(conn_id) is None
    ):
        raise _protocol_error()
    trace_id = result.get("trace_id")
    if trace_id is not None and (
        not isinstance(trace_id, str) or _TRACE_ID_RE.fullmatch(trace_id) is None
    ):
        raise _protocol_error()
    if "payload" in result:
        payload = result["payload"]
        if (
            result.get("event") != "subscribe"
            or not isinstance(payload, list)
            or not 1 <= len(payload) <= 30
        ):
            raise _protocol_error()
        for item in payload:
            if not isinstance(item, str) or not (
                _CONTRACT_RE.fullmatch(item) is not None
                or (item.isascii() and item.isdigit() and 1 <= len(item) <= 32)
            ):
                raise _protocol_error()
    return result


def _timestamp_ms(value: object) -> datetime:
    if type(value) is not int or not 1 <= value <= _MAX_INT64:
        raise _protocol_error()
    seconds, milliseconds = divmod(value, 1_000)
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc) + timedelta(
            milliseconds=milliseconds
        )
    except (OverflowError, OSError, ValueError):
        raise _protocol_error() from None


def _message_time(message: dict[str, object]) -> datetime:
    seconds = _unix_seconds(message.get("time"))
    milliseconds = message.get("time_ms")
    timestamp = _timestamp_ms(milliseconds)
    if abs(int(timestamp.timestamp()) - seconds) > 1:
        raise _protocol_error()
    return timestamp


def _result_list(message: dict[str, object]) -> list[dict[str, object]]:
    result = message.get("result")
    if not isinstance(result, list) or len(result) > 1_000:
        raise _protocol_error()
    if any(not isinstance(item, dict) for item in result):
        raise _protocol_error()
    return cast(list[dict[str, object]], result)


def _result_object(message: dict[str, object]) -> dict[str, object]:
    result = message.get("result")
    if not isinstance(result, dict):
        raise _protocol_error()
    return result


def _optional_timestamp(
    item: dict[str, object], keys: tuple[str, ...], fallback: datetime
) -> datetime:
    for key in keys:
        if key not in item:
            continue
        value = item[key]
        if type(value) is not int or value <= 0:
            raise _protocol_error()
        if value >= 100_000_000_000:
            return _timestamp_ms(value)
        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            raise _protocol_error() from None
    return fallback


def _optional_decimal(
    item: dict[str, object], key: str, payload: dict[str, object]
) -> Decimal | None:
    if key not in item:
        return None
    value = _decimal(item[key], field=key)
    payload[key] = value
    return value


def _private_payload(
    channel: str,
    item: dict[str, object],
    *,
    identifier: str | None,
) -> dict[str, object]:
    payload: dict[str, object] = {}
    if channel == "futures.orders":
        if identifier is not None:
            payload["order_id"] = identifier
        size = _optional_decimal(item, "size", payload)
        if size is not None:
            payload["side"] = _side_for_size(size)
        _optional_decimal(item, "price", payload)
        _optional_decimal(item, "left", payload)
        _optional_decimal(item, "fill_price", payload)
        for source, target, allowed in (
            ("status", "status", frozenset({"open", "finished"})),
            ("finish_as", "finish_as", None),
            ("text", "text", None),
        ):
            if source in item:
                payload[target] = _bounded_text(
                    item[source],
                    allowed=allowed,
                    allow_empty=source == "finish_as",
                )
        if "is_reduce_only" in item:
            payload["reduce_only"] = _boolean(item["is_reduce_only"])
        if "is_close" in item:
            payload["is_close"] = _boolean(item["is_close"])
    elif channel == "futures.usertrades":
        if identifier is not None:
            payload["trade_id"] = identifier
        payload["order_id"] = _canonical_id(item.get("order_id"), field="order id")
        size = _optional_decimal(item, "size", payload)
        if size is not None:
            payload["side"] = _side_for_size(size)
        _optional_decimal(item, "price", payload)
        if "role" in item:
            payload["role"] = _bounded_text(
                item["role"], allowed=frozenset({"maker", "taker"})
            )
        if "text" in item:
            payload["text"] = _bounded_text(item["text"])
    elif channel == "futures.positions":
        if identifier is not None:
            payload["update_id"] = identifier
        size = _optional_decimal(item, "size", payload)
        if size is not None:
            payload["side"] = _side_for_size(size)
        _optional_decimal(item, "entry_price", payload)
        if "mode" in item:
            payload["mode"] = _bounded_text(item["mode"])
    return payload


def _event(
    *,
    kind: EventKind,
    channel: str,
    event: str,
    occurred_at: datetime,
    contract: str | None = None,
    price: Decimal | None = None,
    mark_price: Decimal | None = None,
    identifier: str | None = None,
    payload: dict[str, object] | None = None,
) -> GateStreamEvent:
    return GateStreamEvent(
        kind=kind,
        channel=channel,
        event=event,
        occurred_at=occurred_at,
        contract=contract,
        price=price,
        mark_price=mark_price,
        identifier=identifier,
        payload={} if payload is None else payload,
    )


def decode_gate_message(raw: str | bytes) -> tuple[GateStreamEvent, ...]:
    message = _decode(raw)
    channel = message.get("channel")
    event = message.get("event")
    if not isinstance(channel, str) or not isinstance(event, str):
        raise _protocol_error()
    occurred_at = _message_time(message)
    if message.get("error") is not None:
        raise GateStreamProtocolError("Gate WebSocket request was rejected")

    if channel == "futures.pong":
        if event != "" or message.get("result") is not None:
            raise _protocol_error()
        return (_event(kind="pong", channel=channel, event=event, occurred_at=occurred_at),)
    if channel == "futures.system":
        result = _result_object(message)
        if (
            event != "update"
            or not set(result) <= {"type", "msg", "data"}
            or _bounded_text(result.get("type"), allowed=frozenset({"upgrade"}))
            != "upgrade"
            or not isinstance(result.get("msg"), str)
            or not 1 <= len(cast(str, result["msg"])) <= 1_024
            or "\x00" in cast(str, result["msg"])
            or ("data" in result and not isinstance(result["data"], dict))
        ):
            raise _protocol_error()
        raise GateStreamReconnect("Gate requested WebSocket reconnect")
    if channel not in ALLOWED_CHANNELS:
        raise _protocol_error()
    if event == "subscribe":
        if message.get("result") != {"status": "success"}:
            raise _protocol_error()
        return (_event(kind="ack", channel=channel, event=event, occurred_at=occurred_at),)
    if event not in {"update", "all"}:
        raise _protocol_error()

    if channel == "futures.book_ticker":
        item = _result_object(message)
        bid_size = _decimal(item.get("B"), field="best bid size")
        ask_size = _decimal(item.get("A"), field="best ask size")
        bid_empty = item.get("b") == ""
        ask_empty = item.get("a") == ""
        if bid_empty or ask_empty:
            _timestamp_ms(item.get("t"))
            _canonical_contract(item.get("s"))
            _canonical_id(item.get("u"), field="book update id")
            if (
                bid_size < 0
                or ask_size < 0
                or bid_empty != (bid_size == 0)
                or ask_empty != (ask_size == 0)
            ):
                raise _protocol_error()
            if not bid_empty:
                _positive_decimal(item.get("b"), field="best bid")
            if not ask_empty:
                _positive_decimal(item.get("a"), field="best ask")
            raise GateStreamReconnect("Gate order book is temporarily one-sided")
        return (
            _event(
                kind="book_ticker",
                channel=channel,
                event=event,
                occurred_at=_timestamp_ms(item.get("t")),
                contract=_canonical_contract(item.get("s")),
                identifier=_canonical_id(item.get("u"), field="book update id"),
                payload={
                    "bid": _positive_decimal(item.get("b"), field="best bid"),
                    "bid_size": _positive_decimal(item.get("B"), field="best bid size"),
                    "ask": _positive_decimal(item.get("a"), field="best ask"),
                    "ask_size": _positive_decimal(item.get("A"), field="best ask size"),
                },
            ),
        )

    items = _result_list(message)
    events: list[GateStreamEvent] = []
    if channel == "futures.trades":
        for item in items:
            item_time = _timestamp_ms(item.get("create_time_ms"))
            events.append(
                _event(
                    kind="trade",
                    channel=channel,
                    event=event,
                    occurred_at=item_time,
                    contract=_canonical_contract(item.get("contract")),
                    price=_positive_decimal(item.get("price"), field="trade price"),
                    identifier=_canonical_id(item.get("id"), field="trade id"),
                )
            )
    elif channel == "futures.tickers":
        for item in items:
            events.append(
                _event(
                    kind="ticker",
                    channel=channel,
                    event=event,
                    occurred_at=_timestamp_ms(item.get("t", message.get("time_ms"))),
                    contract=_canonical_contract(item.get("contract")),
                    price=_positive_decimal(item.get("last"), field="last price"),
                    mark_price=_positive_decimal(
                        item.get("mark_price"), field="mark price"
                    ),
                )
            )
    else:
        for item in items:
            contract: str | None = None
            identifier: str | None = None
            private_time = occurred_at
            if channel == "futures.orders":
                contract = _canonical_contract(item.get("contract"))
                identifier = _canonical_id(item.get("id"), field="order id")
                private_time = _optional_timestamp(
                    item,
                    ("update_time", "finish_time_ms", "create_time_ms"),
                    occurred_at,
                )
            elif channel == "futures.usertrades":
                contract = _canonical_contract(item.get("contract"))
                identifier = _canonical_id(item.get("id"), field="user trade id")
                _canonical_id(item.get("order_id"), field="order id")
                private_time = _timestamp_ms(item.get("create_time_ms"))
            elif channel == "futures.positions":
                contract = _canonical_contract(item.get("contract"))
                if "update_id" in item:
                    identifier = _canonical_id(item["update_id"], field="position update id")
                private_time = _optional_timestamp(item, ("time_ms", "time"), occurred_at)
            elif channel == "futures.autoorders":
                initial = item.get("initial")
                if not isinstance(initial, dict):
                    raise _protocol_error()
                contract = _canonical_contract(initial.get("contract"))
                if "id" in item:
                    identifier = _canonical_id(item["id"], field="auto order id")
            else:
                if "user" in item:
                    _canonical_user_id(item["user"])
                if "time_ms" in item:
                    private_time = _timestamp_ms(item["time_ms"])
            events.append(
                _event(
                    kind="private",
                    channel=channel,
                    event=event,
                    occurred_at=private_time,
                    contract=contract,
                    identifier=identifier,
                    payload=_private_payload(
                        channel,
                        item,
                        identifier=identifier,
                    ),
                )
            )
    return tuple(events)


def decode_public_market_message(raw: str) -> tuple[GateStreamEvent, ...]:
    """Decode one capture-safe public update and reject every private envelope."""

    events = decode_gate_message(raw)
    if not events or any(
        event.channel not in PUBLIC_CHANNELS
        or event.kind not in {"trade", "ticker", "book_ticker"}
        for event in events
    ):
        raise _protocol_error()
    return events


class MarketSnapshotStore:
    """One latest validated event per active contract/channel."""

    def __init__(self, active_contracts: frozenset[str]) -> None:
        if (
            type(active_contracts) is not frozenset
            or not 1 <= len(active_contracts) <= 1_000
        ):
            raise _protocol_error()
        contracts = frozenset(_canonical_contract(item) for item in active_contracts)
        self._active_contracts = contracts
        self._trades: dict[str, GateStreamEvent] = {}
        self._tickers: dict[str, GateStreamEvent] = {}
        self._book_tickers: dict[str, GateStreamEvent] = {}
        self._private: dict[tuple[str, str | None], GateStreamEvent] = {}

    def apply(self, event: GateStreamEvent) -> bool:
        if not isinstance(event, GateStreamEvent):
            raise _protocol_error()
        if event.kind in {"ack", "pong"}:
            return False
        if event.contract is not None and event.contract not in self._active_contracts:
            raise _protocol_error()
        if event.kind == "trade":
            if event.contract is None:
                raise _protocol_error()
            target = self._trades
            key = event.contract
        elif event.kind == "ticker":
            if event.contract is None:
                raise _protocol_error()
            target = self._tickers
            key = event.contract
        elif event.kind == "book_ticker":
            if event.contract is None:
                raise _protocol_error()
            target = self._book_tickers
            key = event.contract
        elif event.kind == "private":
            private_key = (event.channel, event.contract)
            previous = self._private.get(private_key)
            if previous is not None and event.occurred_at <= previous.occurred_at:
                return False
            self._private[private_key] = event
            return True
        else:
            raise _protocol_error()
        previous = target.get(key)
        if previous is not None:
            if event.occurred_at < previous.occurred_at:
                return False
            if (
                event.occurred_at == previous.occurred_at
                and event.price == previous.price
                and event.mark_price == previous.mark_price
                and event.payload == previous.payload
            ):
                return False
        target[key] = event
        return True

    def trade(self, contract: str) -> GateStreamEvent | None:
        return self._trades.get(_canonical_contract(contract))

    def ticker(self, contract: str) -> GateStreamEvent | None:
        return self._tickers.get(_canonical_contract(contract))

    def book_ticker(self, contract: str) -> GateStreamEvent | None:
        return self._book_tickers.get(_canonical_contract(contract))

    def private(self, channel: str, contract: str | None) -> GateStreamEvent | None:
        if channel not in PRIVATE_CHANNELS:
            raise _protocol_error()
        canonical = None if contract is None else _canonical_contract(contract)
        return self._private.get((channel, canonical))
