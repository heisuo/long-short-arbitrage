"""Offline public-market replay performance gate."""

from __future__ import annotations

import argparse
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import time
from typing import Sequence

from app.services.gate_stream_protocol import decode_public_market_message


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


def benchmark_capture(path: Path, *, speed: object = 2) -> dict[str, int | float]:
    if not isinstance(path, Path) or not path.is_file():
        raise ValueError("replay capture is invalid")
    multiplier = _speed(speed)
    prior_offset = -1
    events = 0
    candidates = 0
    latencies: list[float] = []
    cpu_started = time.process_time()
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
        _replay_offset_ms = int(Decimal(offset) / multiplier)
        started = time.perf_counter_ns()
        decoded = decode_public_market_message(raw)
        events += len(decoded)
        # The benchmark candidate represents the O(1) routing decision made
        # for each decoded public event. Strategy-specific validation remains
        # in Python immediately before a repository-first Gate write.
        candidates += sum(
            1
            for item in decoded
            if item.kind in {"ticker", "trade", "book_ticker"}
        )
        latencies.append((time.perf_counter_ns() - started) / 1_000_000)
    if not latencies or events < 1:
        raise ValueError("replay capture contains no public market events")
    cpu_seconds = time.process_time() - cpu_started
    p50 = _percentile(latencies, 0.50)
    p99 = _percentile(latencies, 0.99)
    return {
        "events": events,
        "candidates": candidates,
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
