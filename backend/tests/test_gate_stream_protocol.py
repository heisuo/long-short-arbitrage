from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import hmac
import json

import pytest

from app.services.gate_stream_protocol import (
    GateStreamReconnect,
    GateStreamProtocolError,
    MarketSnapshotStore,
    build_ping,
    build_subscription,
    decode_gate_message,
    decode_public_market_message,
)


NOW_MS = 1_786_330_923_123
NOW_SECONDS = NOW_MS // 1_000


def _message(channel: str, event: str, result: object, **extra: object) -> str:
    return json.dumps(
        {
            "time": NOW_SECONDS,
            "time_ms": NOW_MS,
            "channel": channel,
            "event": event,
            "result": result,
            **extra,
        },
        separators=(",", ":"),
    )


def test_builds_public_subscriptions_without_auth_and_application_ping() -> None:
    request = json.loads(
        build_subscription(
            "futures.trades", ("BTC_USDT", "ETH_USDT"), now_seconds=NOW_SECONDS
        )
    )
    assert request == {
        "time": NOW_SECONDS,
        "channel": "futures.trades",
        "event": "subscribe",
        "payload": ["BTC_USDT", "ETH_USDT"],
    }
    assert json.loads(build_ping(now_seconds=NOW_SECONDS)) == {
        "time": NOW_SECONDS,
        "channel": "futures.ping",
    }

    bbo = json.loads(
        build_subscription(
            "futures.book_ticker", ("BTC_USDT",), now_seconds=NOW_SECONDS
        )
    )
    assert bbo["channel"] == "futures.book_ticker"
    assert bbo["payload"] == ["BTC_USDT"]


@pytest.mark.parametrize(
    ("channel", "payload"),
    [
        ("futures.orders", ("20011", "BTC_USDT")),
        ("futures.usertrades", ("20011", "BTC_USDT")),
        ("futures.positions", ("20011", "BTC_USDT")),
        ("futures.autoorders", ("BTC_USDT",)),
        ("futures.balances", ("20011",)),
    ],
)
def test_builds_private_subscription_with_exact_gate_signature(
    channel: str,
    payload: tuple[str, ...],
) -> None:
    request = json.loads(
        build_subscription(
            channel,
            payload,
            now_seconds=NOW_SECONDS,
            api_key="fixture_key_1234",
            api_secret="fixture_secret_5678",
        )
    )
    signature_text = f"channel={channel}&event=subscribe&time={NOW_SECONDS}"
    expected = hmac.new(
        b"fixture_secret_5678", signature_text.encode(), hashlib.sha512
    ).hexdigest()
    assert request["auth"] == {
        "method": "api_key",
        "KEY": "fixture_key_1234",
        "SIGN": expected,
    }
    assert request["payload"] == list(payload)


@pytest.mark.parametrize(
    ("channel", "payload", "key", "secret"),
    [
        ("futures.order_place", ("BTC_USDT",), None, None),
        ("futures.order_cancel", ("BTC_USDT",), None, None),
        ("futures.tickers", ("bad-contract",), None, None),
        ("futures.orders", ("20011", "BTC_USDT"), None, None),
        ("futures.balances", ("not-a-user",), "fixture_key", "fixture_secret"),
    ],
)
def test_subscription_builder_rejects_write_channels_and_invalid_scope(
    channel: str,
    payload: tuple[str, ...],
    key: str | None,
    secret: str | None,
) -> None:
    with pytest.raises(GateStreamProtocolError):
        build_subscription(
            channel,
            payload,
            now_seconds=NOW_SECONDS,
            api_key=key,
            api_secret=secret,
        )


def test_decodes_subscription_ack_and_pong_without_retaining_payload() -> None:
    ack = decode_gate_message(
        _message("futures.trades", "subscribe", {"status": "success"})
    )
    assert len(ack) == 1
    assert ack[0].kind == "ack"
    assert ack[0].channel == "futures.trades"
    assert ack[0].contract is None
    assert not hasattr(ack[0], "raw")

    pong = decode_gate_message(_message("futures.pong", "", None))
    assert len(pong) == 1
    assert pong[0].kind == "pong"


def test_decodes_current_gate_subscription_envelope_metadata() -> None:
    ack = decode_gate_message(
        _message(
            "futures.tickers",
            "subscribe",
            {"status": "success"},
            conn_id="c6fc7ac9e240c89e",
            trace_id="42136f350b9e44ca9f463925dce5c73a",
            payload=["BTC_USDT"],
        )
    )

    assert len(ack) == 1
    assert ack[0].kind == "ack"
    assert ack[0].channel == "futures.tickers"
    assert not hasattr(ack[0], "conn_id")
    assert not hasattr(ack[0], "trace_id")


def test_decodes_latest_trades_and_tickers_into_bounded_snapshot() -> None:
    store = MarketSnapshotStore(frozenset({"BTC_USDT"}))
    trades = decode_gate_message(
        _message(
            "futures.trades",
            "update",
            [
                {
                    "size": "-108.5",
                    "id": 27753479,
                    "create_time": NOW_SECONDS,
                    "create_time_ms": NOW_MS,
                    "price": "96.4",
                    "contract": "BTC_USDT",
                    "is_internal": False,
                }
            ],
        )
    )
    tickers = decode_gate_message(
        _message(
            "futures.tickers",
            "update",
            [
                {
                    "contract": "BTC_USDT",
                    "last": "96.5",
                    "mark_price": "96.45",
                    "t": NOW_MS + 1,
                }
            ],
        )
    )
    assert trades[0].kind == "trade"
    assert trades[0].price == Decimal("96.4")
    assert trades[0].identifier == "27753479"
    assert tickers[0].kind == "ticker"
    assert tickers[0].price == Decimal("96.5")
    assert tickers[0].mark_price == Decimal("96.45")
    assert store.apply(trades[0]) is True
    assert store.apply(tickers[0]) is True
    assert store.trade("BTC_USDT") == trades[0]
    assert store.ticker("BTC_USDT") == tickers[0]

    older = decode_gate_message(
        _message(
            "futures.trades",
            "update",
            [{
                "size": "1",
                "id": 27753478,
                "create_time": NOW_SECONDS - 1,
                "create_time_ms": NOW_MS - 1,
                "price": "95",
                "contract": "BTC_USDT",
            }],
        )
    )[0]
    assert store.apply(older) is False
    assert store.trade("BTC_USDT") == trades[0]


def test_snapshot_accepts_changed_public_value_at_same_exchange_timestamp() -> None:
    store = MarketSnapshotStore(frozenset({"BTC_USDT"}))
    first = decode_gate_message(
        _message(
            "futures.trades",
            "update",
            [{
                "size": "1",
                "id": 27753479,
                "create_time": NOW_SECONDS,
                "create_time_ms": NOW_MS,
                "price": "96.4",
                "contract": "BTC_USDT",
            }],
        )
    )[0]
    changed = replace(first, price=Decimal("96.5"), identifier="27753480")

    assert store.apply(first) is True
    assert store.apply(changed) is True
    assert store.trade("BTC_USDT") == changed


def test_public_capture_decoder_rejects_private_channels() -> None:
    raw = _message(
        "futures.positions",
        "update",
        [{"contract": "BTC_USDT", "update_id": 170919}],
    )

    with pytest.raises(GateStreamProtocolError):
        decode_public_market_message(raw)


def test_decodes_actionable_best_bid_and_ask() -> None:
    events = decode_gate_message(
        _message(
            "futures.book_ticker",
            "update",
            {
                "t": NOW_MS,
                "u": 2517661076,
                "s": "BTC_USDT",
                "b": "68000",
                "B": "2.5",
                "a": "68001",
                "A": "3.5",
            },
        )
    )

    assert len(events) == 1
    assert events[0].kind == "book_ticker"
    assert events[0].contract == "BTC_USDT"
    assert events[0].identifier == "2517661076"
    assert events[0].occurred_at == datetime.fromtimestamp(
        NOW_MS / 1_000, tz=timezone.utc
    )
    assert events[0].payload == {
        "bid": Decimal("68000"),
        "bid_size": Decimal("2.5"),
        "ask": Decimal("68001"),
        "ask_size": Decimal("3.5"),
    }


def test_complete_private_events_preserve_execution_fields() -> None:
    order = decode_gate_message(
        _message(
            "futures.orders",
            "update",
            [
                {
                    "id": "4872460",
                    "contract": "BTC_USDT",
                    "size": "-2",
                    "price": "68000",
                    "left": "0",
                    "fill_price": "67999.5",
                    "status": "finished",
                    "finish_as": "filled",
                    "is_reduce_only": True,
                    "is_close": False,
                    "text": "t-local-tp",
                    "update_time": NOW_MS,
                }
            ],
        )
    )[0]
    assert order.occurred_at == datetime.fromtimestamp(NOW_MS / 1_000, tz=timezone.utc)
    assert order.payload == {
        "order_id": "4872460",
        "size": Decimal("-2"),
        "side": "sell",
        "price": Decimal("68000"),
        "left": Decimal("0"),
        "fill_price": Decimal("67999.5"),
        "status": "finished",
        "finish_as": "filled",
        "reduce_only": True,
        "is_close": False,
        "text": "t-local-tp",
    }

    open_order = decode_gate_message(
        _message(
            "futures.orders",
            "update",
            [
                {
                    "id": "4872461",
                    "contract": "BTC_USDT",
                    "size": "1",
                    "status": "open",
                    "finish_as": "",
                }
            ],
        )
    )[0]
    assert open_order.payload["finish_as"] == ""

    fill = decode_gate_message(
        _message(
            "futures.usertrades",
            "update",
            [
                {
                    "id": "3335259",
                    "order_id": "4872460",
                    "contract": "BTC_USDT",
                    "create_time_ms": NOW_MS,
                    "size": "-2",
                    "price": "67999.5",
                    "role": "taker",
                    "text": "t-local-tp",
                }
            ],
        )
    )[0]
    assert fill.payload == {
        "trade_id": "3335259",
        "order_id": "4872460",
        "size": Decimal("-2"),
        "side": "sell",
        "price": Decimal("67999.5"),
        "role": "taker",
        "text": "t-local-tp",
    }

    position = decode_gate_message(
        _message(
            "futures.positions",
            "update",
            [
                {
                    "contract": "BTC_USDT",
                    "update_id": 170919,
                    "size": "3",
                    "entry_price": "67000.25",
                    "mode": "dual_long",
                    "time_ms": NOW_MS,
                }
            ],
        )
    )[0]
    assert position.occurred_at == datetime.fromtimestamp(
        NOW_MS / 1_000, tz=timezone.utc
    )
    assert position.payload == {
        "update_id": "170919",
        "size": Decimal("3"),
        "side": "buy",
        "entry_price": Decimal("67000.25"),
        "mode": "dual_long",
    }


def test_private_execution_decimals_accept_official_json_numbers() -> None:
    order = decode_gate_message(
        _message(
            "futures.orders",
            "update",
            [
                {
                    "id": 7_857_016,
                    "contract": "SOXL_USDT",
                    "size": "-25",
                    "price": 0,
                    "left": "0",
                    "fill_price": 121.86,
                    "status": "finished",
                    "finish_as": "filled",
                    "is_reduce_only": False,
                    "is_close": False,
                    "text": "t-r12-s-repl-3",
                    "update_time": NOW_MS,
                }
            ],
        )
    )[0]
    fill = decode_gate_message(
        _message(
            "futures.usertrades",
            "update",
            [
                {
                    "id": 7_857_017,
                    "order_id": 7_857_016,
                    "contract": "SOXL_USDT",
                    "create_time_ms": NOW_MS,
                    "size": "-25",
                    "price": 121.86,
                    "role": "taker",
                    "text": "t-r12-s-repl-3",
                }
            ],
        )
    )[0]

    assert order.payload["price"] == Decimal("0")
    assert order.payload["fill_price"] == Decimal("121.86")
    assert fill.payload["price"] == Decimal("121.86")


@pytest.mark.parametrize(
    "raw",
    [
        _message(
            "futures.system",
            "update",
            {
                "type": "upgrade",
                "msg": "The connection will soon be closed for a service upgrade.",
            },
        ),
        _message(
            "futures.book_ticker",
            "update",
            {
                "t": NOW_MS,
                "u": 2_517_661_076,
                "s": "SOXL_USDT",
                "b": "",
                "B": "0",
                "a": "101",
                "A": "3.5",
            },
        ),
    ],
    ids=["service-upgrade", "documented-empty-book"],
)
def test_documented_transient_gate_frames_request_reconnect(raw: str) -> None:
    with pytest.raises(GateStreamReconnect):
        decode_gate_message(raw)


@pytest.mark.parametrize(
    ("channel", "result", "contract", "identifier"),
    [
        (
            "futures.orders",
            [{"id": "4872460", "contract": "BTC_USDT"}],
            "BTC_USDT",
            "4872460",
        ),
        (
            "futures.usertrades",
            [{
                "id": "3335259",
                "order_id": "4872460",
                "contract": "BTC_USDT",
                "create_time_ms": NOW_MS,
            }],
            "BTC_USDT",
            "3335259",
        ),
        (
            "futures.positions",
            [{"contract": "BTC_USDT", "update_id": 170919}],
            "BTC_USDT",
            "170919",
        ),
        (
            "futures.autoorders",
            [{"id": "991", "initial": {"contract": "BTC_USDT"}}],
            "BTC_USDT",
            "991",
        ),
        (
            "futures.balances",
            [{"user": "20011", "currency": "usdt", "time_ms": NOW_MS}],
            None,
            None,
        ),
    ],
)
def test_decodes_private_channels_as_metadata_only(
    channel: str,
    result: list[dict],
    contract: str | None,
    identifier: str | None,
) -> None:
    events = decode_gate_message(_message(channel, "update", result))
    assert len(events) == 1
    assert events[0].kind == "private"
    assert events[0].contract == contract
    assert events[0].identifier == identifier
    assert events[0].price is None
    assert events[0].mark_price is None


@pytest.mark.parametrize(
    "raw",
    [
        b"{}",
        '{"time":1,"time":2}',
        "{" + '"x":"' + ("a" * 1_048_577) + '"}',
        json.dumps([[[[[[[[[[[[[[[[[[[[[0]]]]]]]]]]]]]]]]]]]]]),
        _message("futures.unknown", "update", []),
        _message("futures.trades", "subscribe", {"status": "failed"}),
        _message(
            "futures.trades",
            "subscribe",
            None,
            error={"code": 4, "message": "authentication fail"},
        ),
        _message(
            "futures.trades",
            "update",
            [{
                "size": "1",
                "id": 1,
                "create_time": NOW_SECONDS,
                "create_time_ms": NOW_MS,
                "price": "NaN",
                "contract": "BTC_USDT",
            }],
        ),
        _message("futures.orders", "update", [{"id": "01", "contract": "BTC_USDT"}]),
        _message(
            "futures.tickers",
            "subscribe",
            {"status": "success"},
            conn_id="not-hex",
            trace_id="42136f350b9e44ca9f463925dce5c73a",
            payload=["BTC_USDT"],
        ),
        _message(
            "futures.tickers",
            "subscribe",
            {"status": "success"},
            conn_id="c6fc7ac9e240c89e",
            trace_id="42136f350b9e44ca9f463925dce5c73a",
            payload={"contract": "BTC_USDT"},
        ),
    ],
    ids=[
        "empty-object",
        "duplicate-key",
        "oversized-message",
        "excessive-depth",
        "unknown-channel",
        "failed-subscription",
        "authentication-error",
        "non-finite-price",
        "invalid-order-id",
        "invalid-connection-id",
        "invalid-subscription-payload",
    ],
)
def test_decoder_fails_closed_on_malformed_or_untrusted_messages(raw: str | bytes) -> None:
    with pytest.raises(GateStreamProtocolError):
        decode_gate_message(raw)


def test_snapshot_rejects_unsubscribed_contracts_and_invalid_contract_sets() -> None:
    with pytest.raises(GateStreamProtocolError):
        MarketSnapshotStore(frozenset())
    with pytest.raises(GateStreamProtocolError):
        MarketSnapshotStore(frozenset({"bad-contract"}))

    store = MarketSnapshotStore(frozenset({"ETH_USDT"}))
    event = decode_gate_message(
        _message(
            "futures.tickers",
            "update",
            [{"contract": "BTC_USDT", "last": "1", "mark_price": "1", "t": NOW_MS}],
        )
    )[0]
    with pytest.raises(GateStreamProtocolError):
        store.apply(event)
