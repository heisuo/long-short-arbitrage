"""Offline public-market replay performance gate."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from pathlib import Path
import time
from typing import Sequence

from app.domain.execution.types import Side
from app.services.gate_stream_protocol import decode_public_market_message
from app.services.live_market_hub import LiveMarketHub
from app.services.local_trigger_engine import (
    LocalTriggerEngine,
    LocalTriggerState,
    MarketSignal,
)
from app.services.market_event_pump import MarketEventPump
from app.services.trigger_candidate import (
    TriggerCandidate,
    TriggerCandidateState,
    validate_candidate,
)


_ITERATIONS = 64
_BASE_TIME = datetime(2026, 8, 26, tzinfo=timezone.utc)
_GOLDEN_CONTRACT_ORDER = (
    "SOXL_USDT",
    "BNB_USDT",
    "CRCLX_USDT",
    "RKLB_USDT",
)


def _speed(value: object) -> Decimal:
    try:
        speed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as error:
        raise ValueError("replay speed is invalid") from error
    if not speed.is_finite() or speed <= 0:
        raise ValueError("replay speed is invalid")
    return speed


def _percentile(rows: list[float], percentile: float) -> float:
    ordered = sorted(rows)
    index = max(0, math.ceil(percentile * len(ordered)) - 1)
    return ordered[index]


def _capture_rows(path: Path) -> tuple[tuple[int, str], ...]:
    if not isinstance(path, Path) or not path.is_file():
        raise ValueError("replay capture is invalid")
    prior_offset = -1
    rows: list[tuple[int, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if not isinstance(row, dict) or set(row) != {"received_offset_ms", "raw"}:
            raise ValueError("capture row is invalid")
        offset = row["received_offset_ms"]
        raw = row["raw"]
        if (
            type(offset) is not int
            or offset < prior_offset
            or not isinstance(raw, str)
            or not raw
        ):
            raise ValueError("capture row is invalid")
        prior_offset = offset
        rows.append((offset, raw))
    if not rows or rows[-1][0] <= 0:
        raise ValueError("replay capture contains no timed public market events")
    return tuple(rows)


def _trigger_state() -> LocalTriggerState:
    return LocalTriggerState(
        trigger_price=Decimal("100"),
        trigger_rule="gte",
        signal=MarketSignal(
            purpose="take_profit",
            side=Side.LONG,
            quantity=Decimal("1"),
            reduce_only=True,
            layer_no=1,
        ),
    )


async def _benchmark_hot_path(
    rows: tuple[tuple[int, str], ...],
    *,
    multiplier: Decimal,
) -> dict[str, object]:
    contracts = tuple(
        sorted(
            {
                event.contract
                for _offset, raw in rows
                for event in decode_public_market_message(raw)
                if event.contract is not None
            }
        )
    )
    if not contracts:
        raise ValueError("replay capture contains no public market contracts")
    if set(contracts) != set(_GOLDEN_CONTRACT_ORDER):
        raise ValueError("replay capture contract set changed")
    virtual_now = [_BASE_TIME]
    hub = LiveMarketHub(
        set(contracts),
        stale_after=timedelta(seconds=60),
        clock=lambda: virtual_now[0],
    )
    pump = MarketEventPump(private_capacity=1, public_capacity=100_000)
    engine = LocalTriggerEngine()
    span = rows[-1][0]
    scaled_span = int(Decimal(span) / multiplier)
    events = 0
    hot_path_events = 0
    quotes = 0
    candidate_ids: list[str] = []
    candidate_latencies: list[float] = []

    for iteration in range(_ITERATIONS):
        triggers = {contract: _trigger_state() for contract in contracts}
        cycle_origin = iteration * scaled_span
        for offset, raw in rows:
            started = time.perf_counter_ns()
            decoded = decode_public_market_message(raw)
            scheduled_ms = cycle_origin + int(Decimal(offset) / multiplier)
            virtual_now[0] = _BASE_TIME + timedelta(milliseconds=scheduled_ms)
            for decoded_event in decoded:
                event = replace(
                    decoded_event,
                    occurred_at=virtual_now[0],
                    received_at=virtual_now[0],
                )
                await pump.offer(event)
                accepted = await pump.next_public()
                events += 1
                hot_path_events += 1
                quote = await hub.publish(accepted)
                if quote is None:
                    continue
                quotes += 1
                decision = engine.advance(triggers[quote.contract], quote)
                triggers[quote.contract] = decision.state
                if decision.market_signal is None:
                    continue
                identity = f"benchmark:{iteration}:{quote.contract}"
                candidate = TriggerCandidate(
                    kind="take_profit",
                    contract=quote.contract,
                    quote_sequence=quote.sequence,
                    received_at=quote.received_at,
                    config_version=1,
                    position_version=1,
                    identity=identity,
                )
                validate_candidate(
                    candidate,
                    TriggerCandidateState(
                        quote_sequence=hub.latest_sequence,
                        config_version=1,
                        position_version=1,
                        identity=identity,
                    ),
                    virtual_now[0],
                )
                candidate_ids.append(identity)
                candidate_latencies.append(
                    (time.perf_counter_ns() - started) / 1_000_000
                )

    expected = tuple(
        f"benchmark:{iteration}:{contract}"
        for iteration in range(_ITERATIONS)
        for contract in _GOLDEN_CONTRACT_ORDER
    )
    if tuple(candidate_ids) != expected:
        raise RuntimeError("replay trigger candidate golden mismatch")
    if not candidate_latencies:
        raise ValueError("replay capture produced no trigger candidates")
    digest = hashlib.sha256("\n".join(candidate_ids).encode("ascii")).hexdigest()
    return {
        "events": events,
        "hot_path_events": hot_path_events,
        "quotes": quotes,
        "candidates": len(candidate_ids),
        "candidate_digest": digest,
        "replay_span_ms": _ITERATIONS * scaled_span,
        "latencies": candidate_latencies,
    }


def benchmark_capture(path: Path, *, speed: object = 2) -> dict[str, object]:
    multiplier = _speed(speed)
    rows = _capture_rows(path)
    cpu_started = time.process_time()
    measured = asyncio.run(_benchmark_hot_path(rows, multiplier=multiplier))
    cpu_seconds = time.process_time() - cpu_started
    latencies = measured.pop("latencies")
    assert isinstance(latencies, list)
    p50 = _percentile(latencies, 0.50)
    p99 = _percentile(latencies, 0.99)
    return {
        **measured,
        "p50_ms": round(p50, 6),
        "p99_ms": round(p99, 6),
        "max_ms": round(max(latencies), 6),
        "cpu_seconds": round(cpu_seconds, 6),
    }


def benchmark_exit_code(
    result: dict[str, object], *, max_p99_ms: float
) -> int:
    value = result.get("p99_ms")
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not isinstance(max_p99_ms, (int, float))
        or isinstance(max_p99_ms, bool)
        or max_p99_ms <= 0
    ):
        raise ValueError("replay performance gate is invalid")
    return 0 if float(value) <= float(max_p99_ms) else 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--speed", default="2")
    parser.add_argument("--max-p99-ms", type=float, default=100.0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    result = benchmark_capture(args.capture, speed=args.speed)
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return benchmark_exit_code(result, max_p99_ms=args.max_p99_ms)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
