"""Deterministic replay of sanitized public market captures."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
import json
from pathlib import Path


@dataclass(frozen=True, slots=True)
class ReplayEvent:
    raw: str
    replay_offset_ms: int


async def replay_events(path: Path, speed: Decimal) -> AsyncIterator[ReplayEvent]:
    if speed <= 0:
        raise ValueError("replay speed must be positive")
    previous = -1
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if not isinstance(row, dict) or set(row) != {"received_offset_ms", "raw"}:
            raise ValueError("capture row is invalid")
        offset_value = row["received_offset_ms"]
        raw = row["raw"]
        if type(offset_value) is not int or not isinstance(raw, str) or not raw:
            raise ValueError("capture row is invalid")
        offset = offset_value
        if offset < 0:
            raise ValueError("capture offset must be non-negative")
        if offset < previous:
            raise ValueError("capture offsets are not monotonic")
        previous = offset
        yield ReplayEvent(
            raw=raw,
            replay_offset_ms=int(Decimal(offset) / speed),
        )
