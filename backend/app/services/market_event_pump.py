"""Cheap WebSocket ingress with public coalescing and lossless private FIFO."""

from __future__ import annotations

import asyncio

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.gate_stream_client import GateStreamFailure


class MarketEventBackpressure(GateStreamFailure):
    pass


class MarketEventPump:
    def __init__(self, *, private_capacity: int) -> None:
        if type(private_capacity) is not int or not 1 <= private_capacity <= 100_000:
            raise ValueError("private event capacity is invalid")
        self._private: asyncio.Queue[GateStreamEvent] = asyncio.Queue(
            maxsize=private_capacity
        )
        self._public: dict[
            tuple[str, str], tuple[int, GateStreamEvent]
        ] = {}
        self._public_ready = asyncio.Event()
        self._sequence = 0

    async def offer(self, event: GateStreamEvent) -> None:
        if not isinstance(event, GateStreamEvent):
            raise ValueError("market event is invalid")
        if event.kind == "private":
            try:
                self._private.put_nowait(event)
            except asyncio.QueueFull:
                raise MarketEventBackpressure(
                    "PRIVATE_EVENT_BACKPRESSURE"
                ) from None
            return
        if event.kind not in {"trade", "ticker", "book_ticker"}:
            raise ValueError("market event kind is invalid")
        if event.contract is None:
            raise ValueError("public market event contract is missing")
        self._sequence += 1
        self._public[(event.contract, event.kind)] = (self._sequence, event)
        self._public_ready.set()

    async def next_private(self) -> GateStreamEvent:
        return await self._private.get()

    async def wait_public(self) -> None:
        await self._public_ready.wait()

    def drain_public(self) -> tuple[GateStreamEvent, ...]:
        rows = tuple(
            event
            for _sequence, event in sorted(
                self._public.values(),
                key=lambda item: item[0],
            )
        )
        self._public.clear()
        self._public_ready.clear()
        return rows
