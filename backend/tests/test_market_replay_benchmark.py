from __future__ import annotations

import json
from pathlib import Path

from app.cli.market_replay_benchmark import (
    benchmark_capture,
    benchmark_exit_code,
    main,
)


CAPTURE = Path(__file__).parent / "fixtures" / "live_group_market_capture.ndjson"


def test_replay_benchmark_reports_required_performance_fields() -> None:
    result = benchmark_capture(CAPTURE, speed=2)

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
        "cpu_seconds",
    }
    assert result["events"] >= 1_000
    assert result["hot_path_events"] == result["events"]
    assert result["quotes"] > 0
    assert result["candidates"] >= 128
    assert len(result["candidate_digest"]) == 64
    assert result["replay_span_ms"] > 0
    assert 0 <= result["p50_ms"] <= result["p99_ms"] <= result["max_ms"]
    assert result["cpu_seconds"] >= 0


def test_replay_benchmark_speed_scales_virtual_capture_timing() -> None:
    normal = benchmark_capture(CAPTURE, speed=1)
    doubled = benchmark_capture(CAPTURE, speed=2)

    assert doubled["replay_span_ms"] * 2 == normal["replay_span_ms"]
    assert doubled["candidate_digest"] == normal["candidate_digest"]


def test_replay_benchmark_gate_returns_nonzero_above_threshold() -> None:
    assert benchmark_exit_code({"p99_ms": 99.9}, max_p99_ms=100) == 0
    assert benchmark_exit_code({"p99_ms": 100.1}, max_p99_ms=100) != 0


def test_replay_benchmark_cli_prints_one_json_object(capsys) -> None:
    code = main(
        [
            "--capture",
            str(CAPTURE),
            "--speed",
            "2",
            "--max-p99-ms",
            "100",
        ]
    )

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["p99_ms"] <= 100
