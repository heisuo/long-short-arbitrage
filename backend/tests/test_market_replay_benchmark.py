from __future__ import annotations

import hashlib
import json
from pathlib import Path

from app.cli.market_replay_benchmark import (
    benchmark_capture,
    benchmark_exit_code,
    main,
)


CAPTURE = Path(__file__).parent / "fixtures" / "live_group_market_capture.ndjson"
GOLDEN = Path(__file__).parent / "fixtures" / "live_group_market_candidates.json"


def test_replay_golden_uses_cross_platform_canonical_capture_digest() -> None:
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    canonical = CAPTURE.read_text(encoding="utf-8").encode("utf-8")

    assert golden["capture_sha256"] == hashlib.sha256(canonical).hexdigest()


def test_replay_benchmark_reports_required_performance_fields() -> None:
    result = benchmark_capture(CAPTURE, speed=200)

    assert set(result) == {
        "events",
        "hot_path_events",
        "quotes",
        "candidates",
        "candidate_digest",
        "replay_span_ms",
        "p50_ms",
        "p99_ms",
        "max_ms",
        "p50_queue_wait_ms",
        "p99_queue_wait_ms",
        "max_queue_wait_ms",
        "p50_hot_path_ms",
        "p99_hot_path_ms",
        "max_hot_path_ms",
        "max_public_queue_depth",
        "capture_rate_per_second",
        "replay_rate_per_second",
        "wall_seconds",
        "cpu_seconds",
    }
    assert result["events"] >= 3_000
    assert result["hot_path_events"] == result["events"]
    assert result["quotes"] > 0
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    assert result["candidates"] == len(golden["candidates"])
    assert result["candidate_digest"] == golden["sha256"]
    assert result["replay_span_ms"] > 0
    assert 0 <= result["p50_ms"] <= result["p99_ms"] <= result["max_ms"]
    assert (
        0
        <= result["p50_queue_wait_ms"]
        <= result["p99_queue_wait_ms"]
        <= result["max_queue_wait_ms"]
    )
    assert (
        0
        <= result["p50_hot_path_ms"]
        <= result["p99_hot_path_ms"]
        <= result["max_hot_path_ms"]
    )
    assert result["max_public_queue_depth"] >= 1
    assert result["capture_rate_per_second"] >= 50
    assert result["replay_rate_per_second"] >= 10_000
    assert result["wall_seconds"] >= 0.25
    assert result["cpu_seconds"] >= 0


def test_replay_benchmark_speed_scales_virtual_capture_timing() -> None:
    normal = benchmark_capture(CAPTURE, speed=100)
    doubled = benchmark_capture(CAPTURE, speed=200)

    assert doubled["replay_span_ms"] * 2 == normal["replay_span_ms"]
    assert doubled["candidate_digest"] == normal["candidate_digest"]
    assert normal["wall_seconds"] > doubled["wall_seconds"] * 1.5


def test_replay_benchmark_gate_returns_nonzero_above_threshold() -> None:
    assert (
        benchmark_exit_code(
            {"p99_ms": 99.9, "p99_hot_path_ms": 99.8}, max_p99_ms=100
        )
        == 0
    )
    assert (
        benchmark_exit_code(
            {"p99_ms": 100.1, "p99_hot_path_ms": 1}, max_p99_ms=100
        )
        != 0
    )
    assert (
        benchmark_exit_code(
            {"p99_ms": 1, "p99_hot_path_ms": 100.1}, max_p99_ms=100
        )
        != 0
    )


def test_replay_benchmark_cli_prints_one_json_object(capsys) -> None:
    code = main(
        [
            "--capture",
            str(CAPTURE),
            "--speed",
            "200",
            "--max-p99-ms",
            "100",
        ]
    )

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["p99_ms"] <= 100
