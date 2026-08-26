"""Cheap WebSocket ingress with lossless hot-path and private FIFOs."""

from __future__ import annotations

import asyncio

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.gate_stream_client import GateStreamFailure


class MarketEventBackpressure(GateStreamFailure):
    pass


class MarketEventPump:
    def __init__(
        self,
        *,
        private_capacity: int,
        public_capacity: int = 16_384,
    ) -> None:
        if type(private_capacity) is not int or not 1 <= private_capacity <= 100_000:
            raise ValueError("private event capacity is invalid")
        if type(public_capacity) is not int or not 1 <= public_capacity <= 100_000:
            raise ValueError("public event capacity is invalid")
        self._private: asyncio.Queue[GateStreamEvent] = asyncio.Queue(
            maxsize=private_capacity
        )
        self._public: asyncio.Queue[GateStreamEvent] = asyncio.Queue(
            maxsize=public_capacity
        )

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
        try:
            self._public.put_nowait(event)
        except asyncio.QueueFull:
            raise MarketEventBackpressure(
                "PUBLIC_EVENT_BACKPRESSURE"
            ) from None

    async def next_private(self) -> GateStreamEvent:
        return await self._private.get()

    def private_done(self) -> None:
        self._private.task_done()

    async def join_private(self) -> None:
        await self._private.join()

    async def next_public(self) -> GateStreamEvent:
        return await self._public.get()

    @property
    def public_queue_depth(self) -> int:
        return self._public.qsize()

    def public_done(self) -> None:
        self._public.task_done()

    async def join_public(self) -> None:
        await self._public.join()
