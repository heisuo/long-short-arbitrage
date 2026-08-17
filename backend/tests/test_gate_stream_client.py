from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timezone
import json

import pytest

from app.services.gate_stream_client import (
    TESTNET_WS_URL,
    GateStreamClient,
    GateStreamFailure,
    reconnect_delay,
)
from app.services.gate_stream_protocol import MarketSnapshotStore


NOW_SECONDS = 1_786_330_923
NOW_MS = NOW_SECONDS * 1_000


def _message(channel: str, event: str, result: object, **extra: object) -> str:
    return json.dumps(
        {
            "time": NOW_SECONDS,
            "time_ms": NOW_MS,
            "channel": channel,
            "event": event,
            "result": result,
            **extra,
        }
    )


def _acks() -> list[str]:
    return [
        _message(channel, "subscribe", {"status": "success"})
        for channel in (
            "futures.trades",
            "futures.tickers",
            "futures.orders",
            "futures.usertrades",
            "futures.positions",
            "futures.autoorders",
            "futures.balances",
        )
    ]


class FakeSocket:
    def __init__(self, messages: list[str | BaseException]) -> None:
        self.messages: asyncio.Queue[str | BaseException] = asyncio.Queue()
        for item in messages:
            self.messages.put_nowait(item)
        self.sent: list[str] = []
        self.closed = False

    async def send(self, message: str) -> None:
        self.sent.append(message)

    async def recv(self) -> str:
        item = await self.messages.get()
        if isinstance(item, BaseException):
            raise item
        return item


class FakeConnection:
    def __init__(self, socket: FakeSocket) -> None:
        self.socket = socket

    async def __aenter__(self) -> FakeSocket:
        return self.socket

    async def __aexit__(self, *_exc: object) -> None:
        self.socket.closed = True


class FakeConnector:
    def __init__(self, socket: FakeSocket) -> None:
        self.socket = socket
        self.calls: list[tuple[str, dict[str, object]]] = []

    def __call__(self, url: str, **kwargs: object) -> FakeConnection:
        self.calls.append((url, kwargs))
        return FakeConnection(self.socket)


def _client(
    socket: FakeSocket,
    *,
    ack_timeout: float = 0.1,
    stale_seconds: float = 0.1,
    ping_interval: float = 10.0,
) -> tuple[GateStreamClient, FakeConnector]:
    connector = FakeConnector(socket)
    return (
        GateStreamClient(
            connector=connector,
            wall_clock=lambda: float(NOW_SECONDS),
            acknowledgement_timeout_seconds=ack_timeout,
            stale_after_seconds=stale_seconds,
            application_ping_interval_seconds=ping_interval,
        ),
        connector,
    )


async def _observe(
    client: GateStreamClient,
    stop: asyncio.Event,
    *,
    on_ready: Callable[[], None] | None = None,
    on_message: Callable[[datetime], None] | None = None,
) -> MarketSnapshotStore:
    store = MarketSnapshotStore(frozenset({"BTC_USDT"}))
    await client.observe(
        user_id="20011",
        api_key="fixture_key_1234",
        api_secret="fixture_secret_5678",
        contracts=("BTC_USDT",),
        store=store,
        on_ready=on_ready or (lambda: None),
        on_message=on_message or (lambda _at: None),
        stop=stop,
    )
    return store


@pytest.mark.asyncio
async def test_connects_only_to_fixed_testnet_origin_and_subscribes_observer_channels() -> None:
    socket = FakeSocket(_acks())
    client, connector = _client(socket)
    stop = asyncio.Event()

    await _observe(client, stop, on_ready=stop.set)

    assert connector.calls == [
        (
            TESTNET_WS_URL,
            {
                "additional_headers": {"X-Gate-Size-Decimal": "1"},
                "max_size": 1_048_576,
                "ping_interval": 5.0,
                "ping_timeout": 5.0,
                "close_timeout": 3.0,
            },
        )
    ]
    sent = [json.loads(item) for item in socket.sent]
    assert len(sent) == 7
    assert {item["channel"] for item in sent} == {
        "futures.trades",
        "futures.tickers",
        "futures.orders",
        "futures.usertrades",
        "futures.positions",
        "futures.autoorders",
        "futures.balances",
    }
    assert not any("place" in item["channel"] or "cancel" in item["channel"] for item in sent)
    assert socket.closed is True


@pytest.mark.asyncio
async def test_applies_updates_after_all_acknowledgements_and_reports_message_time() -> None:
    trade = _message(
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
    socket = FakeSocket(_acks() + [trade])
    client, _connector = _client(socket)
    stop = asyncio.Event()
    seen: list[datetime] = []

    def on_message(at: datetime) -> None:
        seen.append(at)
        stop.set()

    store = await _observe(client, stop, on_message=on_message)

    assert store.trade("BTC_USDT") is not None
    assert seen == [datetime.fromtimestamp(NOW_SECONDS, tz=timezone.utc)]


@pytest.mark.asyncio
async def test_acknowledgement_timeout_is_stable_and_secret_safe() -> None:
    socket = FakeSocket([])
    client, _connector = _client(socket, ack_timeout=0.01)
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(client, asyncio.Event())
    assert caught.value.code == "STREAM_SUBSCRIBE_TIMEOUT"
    assert "fixture_key_1234" not in str(caught.value)
    assert "fixture_secret_5678" not in str(caught.value)
    assert socket.closed is True


@pytest.mark.asyncio
async def test_stream_becomes_stale_without_valid_messages() -> None:
    socket = FakeSocket(_acks())
    client, _connector = _client(socket, stale_seconds=0.01)
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(client, asyncio.Event())
    assert caught.value.code == "STREAM_STALE"


@pytest.mark.asyncio
async def test_sends_application_ping_before_later_stale_failure() -> None:
    socket = FakeSocket(_acks())
    client, _connector = _client(
        socket, stale_seconds=0.04, ping_interval=0.01
    )
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(client, asyncio.Event())
    assert caught.value.code == "STREAM_STALE"
    assert any(json.loads(item)["channel"] == "futures.ping" for item in socket.sent)


@pytest.mark.asyncio
async def test_gate_subscription_error_and_disconnect_are_local_stable_codes() -> None:
    rejected = _message(
        "futures.trades",
        "subscribe",
        None,
        error={"code": 4, "message": "do-not-log-upstream-body"},
    )
    first, _connector = _client(FakeSocket([rejected]))
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(first, asyncio.Event())
    assert caught.value.code == "STREAM_PROTOCOL"
    assert "do-not-log-upstream-body" not in str(caught.value)

    second, _connector = _client(FakeSocket(_acks() + [ConnectionError("remote secret")]))
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(second, asyncio.Event())
    assert caught.value.code == "STREAM_DISCONNECTED"
    assert "remote secret" not in str(caught.value)


def test_reconnect_schedule_is_bounded() -> None:
    assert [reconnect_delay(attempt) for attempt in range(8)] == [
        1.0,
        2.0,
        5.0,
        10.0,
        30.0,
        30.0,
        30.0,
        30.0,
    ]
    with pytest.raises(ValueError):
        reconnect_delay(-1)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"acknowledgement_timeout_seconds": 0},
        {"stale_after_seconds": 0},
        {"application_ping_interval_seconds": 0},
    ],
)
def test_client_rejects_unsafe_timing_configuration(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        GateStreamClient(**kwargs)
