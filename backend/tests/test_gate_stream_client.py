from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timezone
import json

import pytest

from app.services.gate_stream_client import (
    LIVE_WS_URL,
    TESTNET_WS_URL,
    GateStreamClient,
    GateStreamFailure,
    reconnect_delay,
)
from app.services.gate_stream_protocol import GateStreamEvent, MarketSnapshotStore
from app.services.market_event_pump import MarketEventPump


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


def _acks(
    *, include_book_ticker: bool = False, include_public_channels: bool = True
) -> list[str]:
    channels = [
        "futures.orders",
        "futures.usertrades",
        "futures.positions",
        "futures.autoorders",
        "futures.balances",
    ]
    if include_public_channels:
        channels[0:0] = ["futures.trades", "futures.tickers"]
    if include_book_ticker and include_public_channels:
        channels.insert(2, "futures.book_ticker")
    return [
        _message(channel, "subscribe", {"status": "success"})
        for channel in channels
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
    on_event: Callable[[GateStreamEvent], None] | None = None,
    endpoint: str = TESTNET_WS_URL,
    include_public_channels: bool = True,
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
        on_event=on_event,
        endpoint=endpoint,
        include_public_channels=include_public_channels,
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
async def test_private_only_observer_subscribes_no_public_market_channels() -> None:
    socket = FakeSocket(_acks(include_public_channels=False))
    client, _connector = _client(socket)
    stop = asyncio.Event()

    await _observe(
        client,
        stop,
        include_public_channels=False,
        on_ready=stop.set,
    )

    assert {json.loads(item)["channel"] for item in socket.sent} == {
        "futures.orders",
        "futures.usertrades",
        "futures.positions",
        "futures.autoorders",
        "futures.balances",
    }


@pytest.mark.asyncio
async def test_live_endpoint_subscribes_bbo_and_delivers_strict_events() -> None:
    bbo = _message(
        "futures.book_ticker",
        "update",
        {
            "t": NOW_MS,
            "u": 99,
            "s": "BTC_USDT",
            "b": "68000",
            "B": "1",
            "a": "68001",
            "A": "2",
        },
    )
    socket = FakeSocket(_acks(include_book_ticker=True) + [bbo])
    client, connector = _client(socket)
    stop = asyncio.Event()
    events: list[GateStreamEvent] = []

    def on_event(event: GateStreamEvent) -> None:
        events.append(event)
        stop.set()

    await _observe(
        client,
        stop,
        endpoint=LIVE_WS_URL,
        on_event=on_event,
    )

    assert connector.calls[0][0] == LIVE_WS_URL
    assert "futures.book_ticker" in {
        json.loads(item)["channel"] for item in socket.sent
    }
    assert [event.kind for event in events] == ["book_ticker"]


@pytest.mark.asyncio
async def test_rejects_non_allowlisted_websocket_endpoint() -> None:
    client, connector = _client(FakeSocket([]))
    with pytest.raises(ValueError, match="endpoint"):
        await _observe(
            client,
            asyncio.Event(),
            endpoint="wss://attacker.invalid/ws",
        )
    assert connector.calls == []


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
async def test_preserves_update_interleaved_with_subscription_acknowledgements() -> None:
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
    acknowledgements = _acks()
    socket = FakeSocket(acknowledgements[:1] + [trade] + acknowledgements[1:])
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
async def test_reports_monotonic_message_time_across_out_of_order_channels() -> None:
    def bbo(timestamp_ms: int, update_id: int) -> str:
        return _message(
            "futures.book_ticker",
            "update",
            {
                "t": timestamp_ms,
                "u": update_id,
                "s": "BTC_USDT",
                "b": "68000",
                "B": "1",
                "a": "68001",
                "A": "2",
            },
        )

    newest_ms = NOW_MS + 500
    socket = FakeSocket(
        _acks(include_book_ticker=True)
        + [bbo(newest_ms, 2), bbo(NOW_MS + 200, 1)]
    )
    client, _connector = _client(socket)
    stop = asyncio.Event()
    seen: list[datetime] = []

    def on_message(at: datetime) -> None:
        seen.append(at)
        if len(seen) == 2:
            stop.set()

    await _observe(
        client,
        stop,
        endpoint=LIVE_WS_URL,
        on_message=on_message,
    )

    newest = datetime.fromtimestamp(newest_ms / 1_000, tz=timezone.utc)
    assert seen == [newest, newest]


@pytest.mark.asyncio
@pytest.mark.parametrize("include_public_channels", (True, False))
async def test_same_timestamp_private_orders_are_all_forwarded(
    include_public_channels: bool,
) -> None:
    orders = [
        _message(
            "futures.orders",
            "update",
            [
                {
                    "id": order_id,
                    "contract": "BTC_USDT",
                    "size": "-1",
                    "status": "open",
                    "finish_as": "",
                    "text": text,
                    "update_time": NOW_SECONDS,
                }
            ],
        )
        for order_id, text in (
            ("4872460", "t-local-order"),
            ("4872461", "web-manual-order"),
        )
    ]
    socket = FakeSocket(
        _acks(include_public_channels=include_public_channels) + orders
    )
    client, _connector = _client(socket)
    stop = asyncio.Event()
    seen: list[str] = []

    def on_event(event: GateStreamEvent) -> None:
        seen.append(event.identifier)
        if len(seen) == 2:
            stop.set()

    await _observe(
        client,
        stop,
        on_event=on_event,
        include_public_channels=include_public_channels,
    )

    assert seen == ["4872460", "4872461"]


@pytest.mark.asyncio
async def test_public_event_carries_websocket_ingress_time() -> None:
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
    seen: list[GateStreamEvent] = []

    def on_event(event: GateStreamEvent) -> None:
        seen.append(event)
        stop.set()

    await _observe(client, stop, on_event=on_event)

    assert len(seen) == 1
    assert seen[0].received_at == datetime.fromtimestamp(
        NOW_SECONDS, tz=timezone.utc
    )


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
@pytest.mark.parametrize("async_callback", [False, True])
async def test_callback_exception_is_not_reported_as_disconnect(
    async_callback: bool,
) -> None:
    trade = _message(
        "futures.trades",
        "update",
        [
            {
                "size": "1",
                "id": 27753479,
                "create_time": NOW_SECONDS,
                "create_time_ms": NOW_MS,
                "price": "96.4",
                "contract": "BTC_USDT",
            }
        ],
    )

    def fail_sync(_event: GateStreamEvent) -> None:
        raise RuntimeError("internal detail")

    async def fail_async(_event: GateStreamEvent) -> None:
        raise RuntimeError("internal detail")

    client, _connector = _client(FakeSocket(_acks() + [trade]))
    callback = fail_async if async_callback else fail_sync
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(client, asyncio.Event(), on_event=callback)

    assert caught.value.code == "STREAM_CALLBACK"
    assert "internal detail" not in str(caught.value)


@pytest.mark.asyncio
async def test_private_backpressure_keeps_its_fail_closed_error_code() -> None:
    orders = [
        _message(
            "futures.orders",
            "update",
            [
                {
                    "id": order_id,
                    "contract": "BTC_USDT",
                    "size": "1",
                    "status": "open",
                    "finish_as": "",
                }
            ],
        )
        for order_id in ("4872460", "4872461")
    ]
    pump = MarketEventPump(private_capacity=1)
    client, _connector = _client(FakeSocket(_acks() + orders))

    with pytest.raises(GateStreamFailure) as caught:
        await _observe(client, asyncio.Event(), on_event=pump.offer)

    assert caught.value.code == "PRIVATE_EVENT_BACKPRESSURE"


@pytest.mark.asyncio
async def test_idle_stream_probes_liveness_before_declaring_stale() -> None:
    stop = asyncio.Event()

    class PongSocket(FakeSocket):
        async def send(self, message: str) -> None:
            await super().send(message)
            if json.loads(message)["channel"] == "futures.ping":
                self.messages.put_nowait(_message("futures.pong", "", None))

    socket = PongSocket(_acks())
    client, _connector = _client(
        socket,
        ack_timeout=0.05,
        stale_seconds=0.01,
        ping_interval=0.02,
    )

    await _observe(client, stop, on_message=lambda _at: stop.set())

    assert any(json.loads(item)["channel"] == "futures.ping" for item in socket.sent)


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
    assert caught.value.diagnostic_code == "CONNECTION_ERROR"
    assert "remote secret" not in str(caught.value)


@pytest.mark.asyncio
async def test_service_upgrade_is_a_recoverable_disconnect() -> None:
    upgrade = _message(
        "futures.system",
        "update",
        {
            "type": "upgrade",
            "msg": "The connection will soon be closed for a service upgrade.",
        },
    )
    client, _connector = _client(
        FakeSocket(_acks(include_public_channels=False) + [upgrade])
    )

    with pytest.raises(GateStreamFailure) as caught:
        await _observe(
            client,
            asyncio.Event(),
            include_public_channels=False,
        )

    assert caught.value.code == "STREAM_DISCONNECTED"
    assert caught.value.diagnostic_code == "SERVICE_UPGRADE"


@pytest.mark.asyncio
async def test_cancelling_observer_reaps_pending_receive_task() -> None:
    class CancellationSocket(FakeSocket):
        def __init__(self) -> None:
            super().__init__(_acks(include_public_channels=False))
            self.pending_started = asyncio.Event()
            self.pending_cancelled = asyncio.Event()

        async def recv(self) -> str:
            if not self.messages.empty():
                return await super().recv()
            self.pending_started.set()
            try:
                await asyncio.Future()
            finally:
                self.pending_cancelled.set()

    socket = CancellationSocket()
    client, _connector = _client(socket)
    ready = asyncio.Event()
    observer = asyncio.create_task(
        _observe(
            client,
            asyncio.Event(),
            on_ready=ready.set,
            include_public_channels=False,
        )
    )
    await ready.wait()
    await socket.pending_started.wait()

    observer.cancel()
    await asyncio.gather(observer, return_exceptions=True)

    await asyncio.wait_for(socket.pending_cancelled.wait(), timeout=0.05)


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
