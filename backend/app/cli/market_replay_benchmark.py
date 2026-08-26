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
    hub = LiveMarketHub(
        set(contracts),
        stale_after=timedelta(seconds=60),
        clock=lambda: _BASE_TIME,
    )
    pump = MarketEventPump(private_capacity=1, public_capacity=100_000)
    engine = LocalTriggerEngine()
    span = rows[-1][0]
    scaled_span = int(Decimal(span) / multiplier)
    if scaled_span < 1:
        raise ValueError("replay speed is too high for capture resolution")
    expected_events = sum(
        len(decode_public_market_message(raw)) for _offset, raw in rows
    )
    events = 0
    quotes = 0
    candidate_ids: list[str] = []
    candidate_latencies: list[float] = []
    queue_waits: list[float] = []
    hot_path_latencies: list[float] = []
    ingress_times: dict[int, int] = {}
    max_public_queue_depth = 0
    triggers = {contract: _trigger_state() for contract in contracts}

    async def produce() -> None:
        nonlocal max_public_queue_depth
        loop = asyncio.get_running_loop()
        started_at = loop.time()
        for offset, raw in rows:
            scheduled_at = started_at + float(
                Decimal(offset) / multiplier / Decimal(1_000)
            )
            delay = scheduled_at - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            ingress_ns = time.perf_counter_ns()
            decoded = decode_public_market_message(raw)
            received_at = _BASE_TIME + timedelta(
                milliseconds=int(Decimal(offset) / multiplier)
            )
            for decoded_event in decoded:
                event = replace(
                    decoded_event,
                    received_at=received_at,
                )
                ingress_times[id(event)] = ingress_ns
                await pump.offer(event)
                max_public_queue_depth = max(
                    max_public_queue_depth, pump.public_queue_depth
                )
        await pump.join_public()

    async def consume() -> None:
        nonlocal events, quotes
        for _index in range(expected_events):
            accepted = await pump.next_public()
            try:
                ingress_ns = ingress_times.pop(id(accepted))
                dequeued_ns = time.perf_counter_ns()
                queue_waits.append((dequeued_ns - ingress_ns) / 1_000_000)
                quote = await hub.publish(accepted)
                events += 1
                if quote is None:
                    continue
                quotes += 1
                decision = engine.advance(triggers[quote.contract], quote)
                triggers[quote.contract] = decision.state
                if decision.market_signal is None:
                    continue
                identity = (
                    f"benchmark:take_profit:{quote.contract}:position:1"
                )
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
                    accepted.received_at
                    + timedelta(
                        microseconds=(time.perf_counter_ns() - ingress_ns) / 1_000
                    ),
                )
                candidate_ids.append(
                    "|".join(
                        (
                            candidate.kind,
                            candidate.contract,
                            str(candidate.quote_sequence),
                            candidate.identity,
                        )
                    )
                )
                candidate_latencies.append(
                    (time.perf_counter_ns() - ingress_ns) / 1_000_000
                )
            finally:
                hot_path_latencies.append(
                    (time.perf_counter_ns() - ingress_ns) / 1_000_000
                )
                pump.public_done()

    wall_started = time.perf_counter()
    consumer_task = asyncio.create_task(consume())
    producer_task = asyncio.create_task(produce())
    await asyncio.gather(producer_task, consumer_task)
    wall_seconds = time.perf_counter() - wall_started
    if not candidate_latencies:
        raise ValueError("replay capture produced no trigger candidates")
    if not queue_waits or not hot_path_latencies or ingress_times:
        raise RuntimeError("replay queue accounting mismatch")
    digest = hashlib.sha256("\n".join(candidate_ids).encode("ascii")).hexdigest()
    return {
        "events": events,
        "hot_path_events": events,
        "quotes": quotes,
        "candidates": len(candidate_ids),
        "candidate_ids": candidate_ids,
        "candidate_digest": digest,
        "replay_span_ms": scaled_span,
        "max_public_queue_depth": max_public_queue_depth,
        "capture_rate_per_second": events / (span / 1_000),
        "replay_rate_per_second": events / (scaled_span / 1_000),
        "wall_seconds": wall_seconds,
        "latencies": candidate_latencies,
        "queue_waits": queue_waits,
        "hot_path_latencies": hot_path_latencies,
    }


def _validate_golden(path: Path, measured: dict[str, object]) -> None:
    golden_path = path.with_name("live_group_market_candidates.json")
    if not golden_path.is_file():
        raise ValueError("replay candidate golden is missing")
    golden = json.loads(golden_path.read_text(encoding="utf-8"))
    if not isinstance(golden, dict) or set(golden) != {
        "capture_sha256",
        "candidates",
        "sha256",
    }:
        raise ValueError("replay candidate golden is invalid")
    capture_digest = hashlib.sha256(
        path.read_text(encoding="utf-8").encode("utf-8")
    ).hexdigest()
    if golden["capture_sha256"] != capture_digest:
        raise RuntimeError("replay capture golden digest mismatch")
    if (
        measured.get("candidate_ids") != golden["candidates"]
        or measured.get("candidate_digest") != golden["sha256"]
    ):
        raise RuntimeError("replay trigger candidate golden mismatch")


def benchmark_capture(path: Path, *, speed: object = 2) -> dict[str, object]:
    multiplier = _speed(speed)
    rows = _capture_rows(path)
    cpu_started = time.process_time()
    measured = asyncio.run(_benchmark_hot_path(rows, multiplier=multiplier))
    cpu_seconds = time.process_time() - cpu_started
    _validate_golden(path, measured)
    measured.pop("candidate_ids")
    latencies = measured.pop("latencies")
    queue_waits = measured.pop("queue_waits")
    hot_path_latencies = measured.pop("hot_path_latencies")
    assert isinstance(latencies, list)
    assert isinstance(queue_waits, list)
    assert isinstance(hot_path_latencies, list)
    p50 = _percentile(latencies, 0.50)
    p99 = _percentile(latencies, 0.99)
    return {
        **measured,
        "p50_ms": round(p50, 6),
        "p99_ms": round(p99, 6),
        "max_ms": round(max(latencies), 6),
        "p50_queue_wait_ms": round(_percentile(queue_waits, 0.50), 6),
        "p99_queue_wait_ms": round(_percentile(queue_waits, 0.99), 6),
        "max_queue_wait_ms": round(max(queue_waits), 6),
        "p50_hot_path_ms": round(
            _percentile(hot_path_latencies, 0.50), 6
        ),
        "p99_hot_path_ms": round(
            _percentile(hot_path_latencies, 0.99), 6
        ),
        "max_hot_path_ms": round(max(hot_path_latencies), 6),
        "capture_rate_per_second": round(
            float(measured["capture_rate_per_second"]), 6
        ),
        "replay_rate_per_second": round(
            float(measured["replay_rate_per_second"]), 6
        ),
        "wall_seconds": round(float(measured["wall_seconds"]), 6),
        "cpu_seconds": round(cpu_seconds, 6),
    }


def benchmark_exit_code(
    result: dict[str, object], *, max_p99_ms: float
) -> int:
    candidate_value = result.get("p99_ms")
    hot_path_value = result.get("p99_hot_path_ms")
    if (
        not isinstance(candidate_value, (int, float))
        or isinstance(candidate_value, bool)
        or not isinstance(hot_path_value, (int, float))
        or isinstance(hot_path_value, bool)
        or not isinstance(max_p99_ms, (int, float))
        or isinstance(max_p99_ms, bool)
        or max_p99_ms <= 0
    ):
        raise ValueError("replay performance gate is invalid")
    return (
        0
        if max(float(candidate_value), float(hot_path_value))
        <= float(max_p99_ms)
        else 2
    )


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
