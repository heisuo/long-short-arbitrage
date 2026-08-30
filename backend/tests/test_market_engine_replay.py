from __future__ import annotations

import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from subprocess import CompletedProcess

import pytest

from app.cli.market_engine_replay import (
    RustReplayError,
    compare_decision_traces,
    enforce_performance_report,
    enforce_replay_report,
    main,
    python_replay_oracle,
    run_rust_replay,
)
from app.services.market_engine_shadow import DecisionEvidence, DecisionTrace


FIXTURES = Path(__file__).parent / "fixtures"
CAPTURE = FIXTURES / "live_group_market_capture.ndjson"
SNAPSHOT = FIXTURES / "live_group_market_capture.snapshot.json"
REPLAY_CAPTURE = FIXTURES / "live_group_market_replay.ndjson"
REPLAY_SCENARIO = FIXTURES / "live_group_market_replay.scenario.json"


def _category_candidates() -> list[dict[str, object]]:
    return [
        {"purpose": "initial", "aggregate_plan": None},
        {"purpose": "take_profit", "aggregate_plan": None},
        {"purpose": "replenishment", "aggregate_plan": None},
        {
            "purpose": "cross_take_profit",
            "aggregate_plan": {"kind": "same_symbol", "role": "initiator"},
        },
        {
            "purpose": "cross_take_profit",
            "aggregate_plan": {"kind": "same_symbol", "role": "opposite"},
        },
        {
            "purpose": "cross_take_profit",
            "aggregate_plan": {"kind": "cross_symbol", "role": "source"},
        },
        {
            "purpose": "cross_take_profit",
            "aggregate_plan": {"kind": "cross_symbol", "role": "target"},
        },
    ]


def _binary(tmp_path: Path) -> Path:
    binary = tmp_path / "market-engine-replay"
    binary.write_bytes(b"rust-binary-placeholder")
    return binary


def _valid_report() -> dict[str, object]:
    return {
        "producer": "market-engine-rust-replay-v1",
        "protocol": "gate-public-stream+strategy-engine",
        "test_harness": False,
        "speed": "2",
        "event_count": 4,
        "candidate_count": 0,
        "candidates": [],
        "batch_count": 2,
        "max_batch_events": 3,
        "p50_ms": 50.0,
        "p99_ms": 100.0,
        "cpu_ms": 1.0,
        "max_batch_ms": 0.5,
        "buffer_high_water": 3,
        "evaluation_mode": "event_driven",
        "market_event_count": 4,
        "evaluation_count": 4,
        "market_queue_high_water": 3,
        "market_queue_capacity": 16_384,
        "queue_latency_us_p50": 100,
        "queue_latency_us_p99": 500,
        "queue_latency_us_max": 900,
        "evaluation_duration_us_p50": 50,
        "evaluation_duration_us_p99": 250,
        "evaluation_duration_us_max": 400,
        "overflow": False,
        "stage_count": 5,
        "category_counts": {
            "initial": 1,
            "take_profit": 1,
            "replenishment": 1,
            "same_symbol_aggregate": 2,
            "cross_symbol_source": 1,
            "cross_symbol_target": 1,
        },
    }


@pytest.mark.parametrize(
    "mutation",
    (
        {"market_event_count": 3},
        {"evaluation_count": 3},
        {"market_queue_high_water": 16_385},
        {"queue_latency_us_p99": 5_001},
        {"evaluation_duration_us_p99": 1_001},
    ),
)
def test_rust_replay_rejects_unsafe_event_driven_metrics(tmp_path, mutation) -> None:
    binary = _binary(tmp_path)
    payload = _valid_report() | mutation

    def unsafe(*_args, **_kwargs):
        return CompletedProcess([], 0, stdout=json.dumps(payload), stderr="")

    with pytest.raises(RustReplayError, match="output is invalid"):
        run_rust_replay(
            binary=binary,
            fixture=tmp_path / "capture.ndjson",
            snapshot=tmp_path / "snapshot.json",
            speed="2",
            _runner=unsafe,
        )


def test_rust_replay_missing_binary_fails_closed(tmp_path) -> None:
    with pytest.raises(RustReplayError, match="binary is unavailable"):
        run_rust_replay(
            binary=tmp_path / "missing",
            fixture=tmp_path / "capture.ndjson",
            snapshot=tmp_path / "snapshot.json",
            speed="2",
        )


def test_rust_replay_nonzero_exit_fails_closed(tmp_path) -> None:
    binary = _binary(tmp_path)

    def failed(*_args, **_kwargs):
        return CompletedProcess([], 2, stdout="", stderr="engine rejected snapshot")

    with pytest.raises(RustReplayError, match="engine rejected snapshot"):
        run_rust_replay(
            binary=binary,
            fixture=tmp_path / "capture.ndjson",
            snapshot=tmp_path / "snapshot.json",
            speed="2",
            _runner=failed,
        )


@pytest.mark.parametrize("stdout", ("not-json", "{}\n{}", "[]"))
def test_rust_replay_malformed_json_fails_closed(tmp_path, stdout) -> None:
    binary = _binary(tmp_path)

    def malformed(*_args, **_kwargs):
        return CompletedProcess([], 0, stdout=stdout, stderr="")

    with pytest.raises(RustReplayError, match="output is invalid"):
        run_rust_replay(
            binary=binary,
            fixture=tmp_path / "capture.ndjson",
            snapshot=tmp_path / "snapshot.json",
            speed="2",
            _runner=malformed,
        )


@pytest.mark.parametrize(
    "mutation",
    (
        {"producer": "python-replay"},
        {"protocol": "precomputed-json"},
        {"test_harness": True},
    ),
)
def test_rust_replay_rejects_nonproduction_identity(tmp_path, mutation) -> None:
    binary = _binary(tmp_path)
    payload = _valid_report() | mutation

    def impostor(*_args, **_kwargs):
        return CompletedProcess([], 0, stdout=json.dumps(payload), stderr="")

    with pytest.raises(RustReplayError, match="identity is invalid"):
        run_rust_replay(
            binary=binary,
            fixture=tmp_path / "capture.ndjson",
            snapshot=tmp_path / "snapshot.json",
            speed="2",
            _runner=impostor,
        )


def test_test_runner_output_is_never_marked_as_production_evidence(tmp_path) -> None:
    binary = _binary(tmp_path)

    def fake(*_args, **_kwargs):
        return CompletedProcess([], 0, stdout=json.dumps(_valid_report()), stderr="")

    report = run_rust_replay(
        binary=binary,
        fixture=tmp_path / "capture.ndjson",
        snapshot=tmp_path / "snapshot.json",
        speed="2",
        _runner=fake,
    )

    assert report["production_evidence"] is False
    assert report["binary_sha256"]


def test_python_oracle_uses_capture_order_and_production_execution_engine() -> None:
    first = python_replay_oracle(fixture=CAPTURE, snapshot=SNAPSHOT)
    second = python_replay_oracle(fixture=CAPTURE, snapshot=SNAPSHOT)

    assert first == second
    assert [trace.contract for trace in first] == [
        "SOXL_USDT",
        "BNB_USDT",
        "CRCLX_USDT",
        "RKLB_USDT",
    ]
    assert [trace.purpose for trace in first] == ["initial"] * 4
    assert [trace.side for trace in first] == ["buy"] * 4
    assert [trace.quantity for trace in first] == [
        "2.000000000000000000"
    ] * 4
    assert [trace.evidence.ask for trace in first] == [
        "99.010000000000000000"
    ] * 4
    assert [trace.trigger_identity for trace in first] == [
        "trg:57c073261d61b64f636f0ef92b51782d3db64f03cf443764b1e5f5c76ca19e4a",
        "trg:7b79288dfbc28cf7d8164254105e2cf3cbb6a8d4a8d42637ee2dd6a2c90e33c8",
        "trg:5f346fd407b50bc190c1b0f10b767b0ecb031d2a14f441e3066fa4854eb339da",
        "trg:bd25bafa704622f34d8eea42b8f4d36feb1ddb2a6ad4b471524a5e8aa6c7fc1a",
    ]


def test_python_oracle_exercises_every_real_strategy_stage_deterministically() -> None:
    first = python_replay_oracle(
        fixture=REPLAY_CAPTURE,
        snapshot=REPLAY_SCENARIO,
    )
    second = python_replay_oracle(
        fixture=REPLAY_CAPTURE,
        snapshot=REPLAY_SCENARIO,
    )

    assert first == second
    categories = {
        "initial": sum(trace.purpose == "initial" for trace in first),
        "take_profit": sum(
            trace.purpose == "take_profit" and not trace.allocations
            for trace in first
        ),
        "replenishment": sum(trace.purpose == "replenishment" for trace in first),
        "same_symbol_aggregate": sum(
            trace.leg_identity.startswith("same_symbol:") for trace in first
        ),
        "cross_symbol_source": sum(
            trace.leg_identity.startswith("cross_symbol:")
            and ":source:" in trace.leg_identity
            for trace in first
        ),
        "cross_symbol_target": sum(
            trace.leg_identity.startswith("cross_symbol:")
            and ":target:" in trace.leg_identity
            for trace in first
        ),
    }
    assert categories == {
        "initial": 5,
        "take_profit": 1,
        "replenishment": 1,
        "same_symbol_aggregate": 2,
        "cross_symbol_source": 1,
        "cross_symbol_target": 1,
    }
    soxl_initial = [
        trace
        for trace in first
        if trace.contract == "SOXL_USDT" and trace.purpose == "initial"
    ]
    assert [
        (trace.side, trace.quantity, trace.evidence.bid, trace.evidence.ask)
        for trace in soxl_initial
    ] == [
        (
            "buy",
            "1.000000000000000000",
            "90.000000000000000000",
            "110.000000000000000000",
        ),
        (
            "sell",
            "2.000000000000000000",
            "90.000000000000000000",
            "110.000000000000000000",
        ),
    ]
    non_initial = [trace for trace in first if trace.purpose != "initial"]
    assert len(non_initial) == 6
    assert all(
        Decimal(trace.evidence.bid) < Decimal(trace.evidence.ask)
        for trace in non_initial
    )
    take_profit = next(trace for trace in first if trace.purpose == "take_profit")
    assert take_profit.evidence.interval_peak == "5.000000000000000000"


def test_python_oracle_prices_dual_side_initial_from_nonzero_bbo(tmp_path) -> None:
    scenario = json.loads(REPLAY_SCENARIO.read_text(encoding="utf-8"))
    scenario["stages"] = [scenario["stages"][0]]
    scenario_path = tmp_path / "dual-side.scenario.json"
    scenario_path.write_text(json.dumps(scenario), encoding="utf-8")

    row = json.loads(REPLAY_CAPTURE.read_text(encoding="utf-8").splitlines()[0])
    raw = json.loads(row["raw"])
    raw["result"].update(b="90", a="110")
    row["raw"] = json.dumps(raw, separators=(",", ":"))
    capture_path = tmp_path / "dual-side.ndjson"
    capture_path.write_text(json.dumps(row), encoding="utf-8")

    traces = python_replay_oracle(fixture=capture_path, snapshot=scenario_path)

    assert [(trace.side, trace.quantity) for trace in traces] == [
        ("buy", "1.000000000000000000"),
        ("sell", "2.000000000000000000"),
    ]
    assert [(trace.evidence.bid, trace.evidence.ask) for trace in traces] == [
        ("90.000000000000000000", "110.000000000000000000"),
        ("90.000000000000000000", "110.000000000000000000"),
    ]


def test_scenario_rejects_changed_config_under_same_version(tmp_path) -> None:
    scenario = json.loads(REPLAY_SCENARIO.read_text(encoding="utf-8"))
    scenario["stages"][2]["snapshot"]["symbols"][0]["leverage"] = (
        "6.000000000000000000"
    )
    invalid = tmp_path / "invalid.scenario.json"
    invalid.write_text(json.dumps(scenario), encoding="utf-8")

    with pytest.raises(RustReplayError, match="config"):
        python_replay_oracle(fixture=REPLAY_CAPTURE, snapshot=invalid)


def _trace(*, source: str, trigger: str = "trg:abc") -> DecisionTrace:
    return DecisionTrace(
        source=source,  # type: ignore[arg-type]
        trigger_identity=trigger,
        config_version=1,
        position_version=1,
        aggregate_group_version=1,
        leg_identity="cycle:SOXL_USDT:buy",
        purpose="initial",
        contract="SOXL_USDT",
        side="buy",
        quantity="2",
        reduce_only=False,
        layer_no=1,
        target_identity=None,
        allocations=(),
        evidence=DecisionEvidence(
            trigger_price="99.01",
            bid="98.99",
            ask="99.01",
            callback_price="99.01",
            actual_layer=1,
            quantity_before_rounding="2",
            quantity_after_rounding="2",
        ),
    )


def test_trace_comparison_pairs_by_trigger_and_versions_not_arrival_order() -> None:
    python = (_trace(source="python", trigger="trg:a"), _trace(source="python", trigger="trg:b"))
    rust = (_trace(source="rust", trigger="trg:b"), _trace(source="rust", trigger="trg:a"))

    mismatches, details = compare_decision_traces(python, rust)

    assert mismatches == 0
    assert details == []


def test_trace_comparison_reports_exact_evidence_mutation() -> None:
    python = _trace(source="python")
    rust = replace(
        python,
        source="rust",
        evidence=DecisionEvidence(
            trigger_price="99.01",
            bid="98.99",
            ask="99.02",
            callback_price="99.01",
            actual_layer=1,
            quantity_before_rounding="2",
            quantity_after_rounding="2",
        ),
    )

    mismatches, details = compare_decision_traces((python,), (rust,))

    assert mismatches == 1
    assert details[0]["python"] != details[0]["rust"]


@pytest.mark.parametrize(
    ("mutation", "message"),
    (
        ({"production_evidence": False}, "production evidence"),
        ({"candidate_count": 0, "candidates": []}, "no candidates"),
        ({"overflow": True}, "overflow"),
    ),
)
def test_two_x_replay_gate_fails_closed(mutation, message) -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
    } | mutation

    with pytest.raises(RustReplayError, match=message):
        enforce_replay_report(report, speed="2", mismatch_count=0)


def test_parity_gate_does_not_apply_full_capture_latency_thresholds() -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
        "p50_ms": 70.091,
        "p99_ms": 100.091,
    }

    enforce_replay_report(report, speed="2", mismatch_count=0)


def test_replay_gate_rejects_any_cross_language_mismatch() -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
    }

    with pytest.raises(RustReplayError, match="mismatch"):
        enforce_replay_report(report, speed="1", mismatch_count=1)


@pytest.mark.parametrize(
    "missing_category",
    (
        "initial",
        "take_profit",
        "replenishment",
        "same_symbol_aggregate",
        "cross_symbol_source",
        "cross_symbol_target",
    ),
)
def test_replay_gate_requires_every_strategy_category(missing_category) -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
    }
    report["category_counts"] = dict(report["category_counts"])
    del report["category_counts"][missing_category]

    with pytest.raises(RustReplayError, match=missing_category):
        enforce_replay_report(report, speed="1", mismatch_count=0)


def test_replay_gate_requires_all_five_state_evolution_stages() -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
        "stage_count": 4,
    }

    with pytest.raises(RustReplayError, match="stage"):
        enforce_replay_report(report, speed="1", mismatch_count=0)


def test_replay_gate_recomputes_categories_from_actual_candidates() -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": [{"purpose": "initial", "aggregate_plan": None}] * 7,
        "production_evidence": True,
    }

    with pytest.raises(RustReplayError, match="category evidence"):
        enforce_replay_report(report, speed="1", mismatch_count=0)


def test_replay_gate_requires_report_stage_count_to_match_static_scenario() -> None:
    report = _valid_report() | {
        "candidate_count": 7,
        "candidates": _category_candidates(),
        "production_evidence": True,
    }

    with pytest.raises(RustReplayError, match="stage"):
        enforce_replay_report(
            report,
            speed="1",
            mismatch_count=0,
            expected_stage_count=6,
        )


@pytest.mark.parametrize(
    ("fixture_rows", "event_count", "message"),
    ((15, 15, "3000"), (3001, 1499, "1500")),
)
def test_performance_gate_rejects_tiny_or_underdecoded_capture(
    fixture_rows, event_count, message
) -> None:
    report = _valid_report() | {
        "candidate_count": 1,
        "candidates": [{"purpose": "initial", "aggregate_plan": None}],
        "category_counts": {"initial": 1},
        "stage_count": 1,
        "event_count": event_count,
        "production_evidence": True,
    }

    with pytest.raises(RustReplayError, match=message):
        enforce_performance_report(
            report,
            speed="2",
            mismatch_count=0,
            fixture_row_count=fixture_rows,
        )


@pytest.mark.parametrize(
    ("mutation", "message"),
    (({"p50_ms": 60.001}, "p50"), ({"p99_ms": 120.001}, "p99")),
)
def test_full_capture_two_x_performance_gate_enforces_latency(
    mutation, message
) -> None:
    report = _valid_report() | {
        "candidate_count": 1,
        "candidates": [{"purpose": "initial", "aggregate_plan": None}],
        "category_counts": {"initial": 1},
        "stage_count": 1,
        "event_count": 1500,
        "production_evidence": True,
    } | mutation

    with pytest.raises(RustReplayError, match=message):
        enforce_performance_report(
            report,
            speed="2",
            mismatch_count=0,
            fixture_row_count=3001,
        )


def test_cli_refuses_a_partial_speed_set_before_claiming_gate_evidence(tmp_path) -> None:
    with pytest.raises(RustReplayError, match="speed set"):
        main(
            [
                "--fixture",
                str(CAPTURE),
                "--snapshot",
                str(SNAPSHOT),
                "--speeds",
                "2",
                "--rust-binary",
                str(_binary(tmp_path)),
                "--json-output",
                str(tmp_path / "report.json"),
            ]
        )


def test_cli_requires_the_full_performance_capture_separately(tmp_path) -> None:
    with pytest.raises(RustReplayError, match="performance capture"):
        main(
            [
                "--fixture",
                str(REPLAY_CAPTURE),
                "--snapshot",
                str(REPLAY_SCENARIO),
                "--speeds",
                "1,2,burst",
                "--rust-binary",
                str(_binary(tmp_path)),
                "--json-output",
                str(tmp_path / "report.json"),
            ]
        )
