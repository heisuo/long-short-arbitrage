"""One authenticated, observation-only Gate TestNet WebSocket session."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import datetime, timezone
import inspect
import math
import re
import time
from typing import Any

from websockets.asyncio.client import connect

from app.services.gate_stream_protocol import (
    GateStreamReconnect,
    GateStreamProtocolError,
    GateStreamEvent,
    MarketSnapshotStore,
    build_ping,
    build_subscription,
    decode_gate_message,
)


TESTNET_WS_URL = "wss://ws-testnet.gate.com/v4/ws/futures/usdt"
LIVE_WS_URL = "wss://fx-ws.gateio.ws/v4/ws/usdt"
ALLOWED_WS_URLS = frozenset({TESTNET_WS_URL, LIVE_WS_URL})
_RECONNECT_DELAYS = (1.0, 2.0, 5.0, 10.0, 30.0)
_DIAGNOSTIC_CODE_RE = re.compile(r"[A-Z][A-Z0-9_]{0,79}\Z")


class GateStreamFailure(RuntimeError):
    def __init__(self, code: str, *, diagnostic_code: str | None = None) -> None:
        self.code = code
        self.diagnostic_code = (
            diagnostic_code
            if isinstance(diagnostic_code, str)
            and _DIAGNOSTIC_CODE_RE.fullmatch(diagnostic_code) is not None
            else None
        )
        super().__init__(code)


def exception_diagnostic_code(error: BaseException) -> str:
    """Return bounded exception metadata without copying exception messages."""

    explicit = getattr(error, "diagnostic_code", None)
    if isinstance(explicit, str) and _DIAGNOSTIC_CODE_RE.fullmatch(explicit):
        return explicit
    name = type(error).__name__
    words = re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()
    safe_name = re.sub(r"[^A-Z0-9_]", "_", words).strip("_") or "EXCEPTION"
    close_code: int | None = None
    for attribute in ("rcvd", "sent"):
        frame = getattr(error, attribute, None)
        candidate = getattr(frame, "code", None)
        if type(candidate) is int and 1000 <= candidate <= 4999:
            close_code = candidate
            break
    diagnostic = safe_name if close_code is None else f"{safe_name}_{close_code}"
    diagnostic = diagnostic[:80].rstrip("_")
    return diagnostic if _DIAGNOSTIC_CODE_RE.fullmatch(diagnostic) else "EXCEPTION"


def reconnect_delay(attempt: int) -> float:
    if type(attempt) is not int or attempt < 0:
        raise ValueError("reconnect attempt must be a nonnegative integer")
    return _RECONNECT_DELAYS[min(attempt, len(_RECONNECT_DELAYS) - 1)]


def _bounded_seconds(name: str, value: object, *, maximum: float) -> float:
    if (
        type(value) not in {int, float}
        or not math.isfinite(float(value))
        or not 0 < float(value) <= maximum
    ):
        raise ValueError(f"{name} is outside bounds")
    return float(value)


async def _cancel_task(task: asyncio.Task[Any]) -> None:
    if not task.done():
        task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):
        pass


async def _invoke_callback(callback: Callable[..., object], *args: object) -> None:
    try:
        result = callback(*args)
        if inspect.isawaitable(result):
            result = await result
        if result is not None:
            raise RuntimeError("callback returned a value")
    except asyncio.CancelledError:
        raise
    except GateStreamFailure:
        raise
    except Exception as error:
        raise GateStreamFailure(
            "STREAM_CALLBACK",
            diagnostic_code=exception_diagnostic_code(error),
        ) from None


class GateStreamClient:
    def __init__(
        self,
        *,
        connector: Callable[..., Any] = connect,
        wall_clock: Callable[[], float] = time.time,
        acknowledgement_timeout_seconds: float = 5.0,
        stale_after_seconds: float = 5.0,
        application_ping_interval_seconds: float = 10.0,
    ) -> None:
        if not callable(connector) or not callable(wall_clock):
            raise ValueError("stream dependencies are invalid")
        self._connector = connector
        self._wall_clock = wall_clock
        self._ack_timeout = _bounded_seconds(
            "acknowledgement timeout",
            acknowledgement_timeout_seconds,
            maximum=30.0,
        )
        self._stale_after = _bounded_seconds(
            "stale timeout", stale_after_seconds, maximum=60.0
        )
        self._ping_interval = _bounded_seconds(
            "application ping interval",
            application_ping_interval_seconds,
            maximum=300.0,
        )

    def _now_seconds(self) -> int:
        value = self._wall_time()
        seconds = int(value)
        if seconds <= 0:
            raise GateStreamFailure("STREAM_CLOCK")
        return seconds

    def _wall_time(self) -> float:
        value = self._wall_clock()
        if type(value) not in {int, float} or not math.isfinite(float(value)):
            raise GateStreamFailure("STREAM_CLOCK")
        result = float(value)
        if result <= 0:
            raise GateStreamFailure("STREAM_CLOCK")
        return result

    def _decode_received(self, raw: str | bytes) -> tuple[GateStreamEvent, ...]:
        received_at = datetime.fromtimestamp(self._wall_time(), tz=timezone.utc)
        return tuple(
            replace(event, received_at=received_at)
            for event in decode_gate_message(raw)
        )

    @staticmethod
    def _subscriptions(
        *,
        user_id: str,
        api_key: str,
        api_secret: str,
        contracts: tuple[str, ...],
        now_seconds: int,
        include_book_ticker: bool = False,
        include_public_channels: bool = True,
    ) -> tuple[tuple[str, str], ...]:
        requests: list[tuple[str, str]] = []
        public_channels: list[str] = []
        if include_public_channels:
            public_channels.extend(("futures.trades", "futures.tickers"))
            if include_book_ticker:
                public_channels.append("futures.book_ticker")
        for channel in public_channels:
            requests.append(
                (
                    channel,
                    build_subscription(
                        channel, contracts, now_seconds=now_seconds
                    ),
                )
            )
        for contract in contracts:
            for channel in (
                "futures.orders",
                "futures.usertrades",
                "futures.positions",
            ):
                requests.append(
                    (
                        channel,
                        build_subscription(
                            channel,
                            (user_id, contract),
                            now_seconds=now_seconds,
                            api_key=api_key,
                            api_secret=api_secret,
                        ),
                    )
                )
            requests.append(
                (
                    "futures.autoorders",
                    build_subscription(
                        "futures.autoorders",
                        (contract,),
                        now_seconds=now_seconds,
                        api_key=api_key,
                        api_secret=api_secret,
                    ),
                )
            )
        requests.append(
            (
                "futures.balances",
                build_subscription(
                    "futures.balances",
                    (user_id,),
                    now_seconds=now_seconds,
                    api_key=api_key,
                    api_secret=api_secret,
                ),
            )
        )
        return tuple(requests)

    async def _await_acknowledgements(
        self,
        websocket: Any,
        expected_channels: tuple[str, ...],
    ) -> tuple[GateStreamEvent, ...]:
        expected = Counter(expected_channels)
        received: Counter[str] = Counter()
        pending_events: list[GateStreamEvent] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._ack_timeout
        while received != expected:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise GateStreamFailure("STREAM_SUBSCRIBE_TIMEOUT")
            try:
                raw = await asyncio.wait_for(websocket.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                raise GateStreamFailure("STREAM_SUBSCRIBE_TIMEOUT") from None
            events = self._decode_received(raw)
            for event in events:
                if event.kind != "ack":
                    pending_events.append(event)
                    continue
                channel = event.channel
                if channel not in expected or received[channel] >= expected[channel]:
                    raise GateStreamFailure("STREAM_PROTOCOL")
                received[channel] += 1
        return tuple(pending_events)

    async def _consume(
        self,
        websocket: Any,
        *,
        store: MarketSnapshotStore,
        on_message: Callable[[datetime], None],
        on_event: Callable[[GateStreamEvent], None | Awaitable[None]] | None,
        stop: asyncio.Event,
        initial_events: tuple[GateStreamEvent, ...] = (),
    ) -> None:
        loop = asyncio.get_running_loop()
        last_valid = loop.time()
        probe_interval = min(self._ping_interval, self._stale_after)
        next_ping = last_valid + probe_interval
        ping_sent_at: float | None = None
        latest_event_at: datetime | None = None
        if initial_events:
            for event in initial_events:
                accepted = store.apply(event)
                if (
                    (accepted or event.kind == "private")
                    and on_event is not None
                ):
                    await _invoke_callback(on_event, event)
            latest_event_at = max(event.occurred_at for event in initial_events)
            await _invoke_callback(on_message, latest_event_at)
        while not stop.is_set():
            now = loop.time()
            deadline = (
                ping_sent_at + self._ack_timeout
                if ping_sent_at is not None
                else next_ping
            )
            timeout = max(0.0, deadline - now)
            recv_task = asyncio.create_task(websocket.recv())
            stop_task = asyncio.create_task(stop.wait())
            try:
                done, _pending = await asyncio.wait(
                    {recv_task, stop_task},
                    timeout=timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stop_task in done and stop_task.result():
                    return
                if recv_task in done:
                    raw = recv_task.result()
                    events = self._decode_received(raw)
                    last_valid = loop.time()
                    ping_sent_at = None
                    next_ping = last_valid + probe_interval
                    if events:
                        for event in events:
                            accepted = store.apply(event)
                            # Private account events are an execution evidence
                            # stream, not a latest-value market snapshot.  Two
                            # distinct orders can legitimately share Gate's
                            # second-level timestamp, so snapshot coalescing must
                            # never suppress their identity/recovery callbacks.
                            if (
                                (accepted or event.kind == "private")
                                and on_event is not None
                            ):
                                await _invoke_callback(on_event, event)
                        message_at = max(event.occurred_at for event in events)
                        if latest_event_at is None or message_at > latest_event_at:
                            latest_event_at = message_at
                        await _invoke_callback(on_message, latest_event_at)
                    continue
                now = loop.time()
                if (
                    ping_sent_at is not None
                    and now - ping_sent_at >= self._ack_timeout
                ):
                    raise GateStreamFailure("STREAM_STALE")
                if ping_sent_at is None and now >= next_ping:
                    await websocket.send(build_ping(now_seconds=self._now_seconds()))
                    ping_sent_at = now
            finally:
                await _cancel_task(recv_task)
                await _cancel_task(stop_task)

    async def observe(
        self,
        *,
        user_id: str,
        api_key: str,
        api_secret: str,
        contracts: tuple[str, ...],
        store: MarketSnapshotStore,
        on_ready: Callable[[], None],
        on_message: Callable[[datetime], None],
        on_event: Callable[[GateStreamEvent], None | Awaitable[None]] | None = None,
        endpoint: str = TESTNET_WS_URL,
        include_public_channels: bool = True,
        stop: asyncio.Event,
    ) -> None:
        if (
            type(contracts) is not tuple
            or not isinstance(store, MarketSnapshotStore)
            or not callable(on_ready)
            or not callable(on_message)
            or (on_event is not None and not callable(on_event))
            or type(include_public_channels) is not bool
            or not isinstance(stop, asyncio.Event)
        ):
            raise ValueError("stream observer arguments are invalid")
        if endpoint not in ALLOWED_WS_URLS:
            raise ValueError("stream endpoint is not allowlisted")
        try:
            subscriptions = self._subscriptions(
                user_id=user_id,
                api_key=api_key,
                api_secret=api_secret,
                contracts=contracts,
                now_seconds=self._now_seconds(),
                include_book_ticker=endpoint == LIVE_WS_URL,
                include_public_channels=include_public_channels,
            )
            async with self._connector(
                endpoint,
                additional_headers={"X-Gate-Size-Decimal": "1"},
                max_size=1_048_576,
                ping_interval=5.0,
                ping_timeout=5.0,
                close_timeout=3.0,
            ) as websocket:
                for _channel, request in subscriptions:
                    await websocket.send(request)
                initial_events = await self._await_acknowledgements(
                    websocket, tuple(channel for channel, _request in subscriptions)
                )
                await _invoke_callback(on_ready)
                await self._consume(
                    websocket,
                    store=store,
                    on_message=on_message,
                    on_event=on_event,
                    stop=stop,
                    initial_events=initial_events,
                )
        except asyncio.CancelledError:
            raise
        except GateStreamFailure:
            raise
        except GateStreamReconnect:
            raise GateStreamFailure(
                "STREAM_DISCONNECTED", diagnostic_code="SERVICE_UPGRADE"
            ) from None
        except GateStreamProtocolError:
            raise GateStreamFailure("STREAM_PROTOCOL") from None
        except Exception as error:
            raise GateStreamFailure(
                "STREAM_DISCONNECTED",
                diagnostic_code=exception_diagnostic_code(error),
            ) from None
