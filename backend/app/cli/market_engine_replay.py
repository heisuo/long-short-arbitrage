"""Cross-language replay gate for the real Rust Gate decoder and engine."""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from typing import Callable, Sequence

from app.domain.execution.take_profit import advance_take_profit
from app.domain.execution.types import Side, TakeProfitTracker, VirtualBatchView
from app.services.execution_engine import (
    CreateOrdinaryAction,
    ExecutionDecision,
    ExecutionEngine,
)
from app.services.execution_state import (
    ActiveCrossAggregateGroup,
    ContractRules,
    CrossAggregateAllocationView,
    ExecutionState,
    MarketState,
    ReplenishmentRule,
    SideExecutionState,
)
from app.services.gate_stream_protocol import decode_public_market_message
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import LocalTriggerEngine
from app.services.cross_symbol_price_index import LinearAggregateFormula
from app.services.market_engine_protocol import (
    _decode_order_candidate,
    _validate_state_snapshot_payload,
)
from app.services.market_engine_shadow import (
    DecisionTrace,
    DecisionAllocation,
    DecisionEvidence,
    PythonDecisionBatch,
    PythonShadowContext,
    decision_trace_from_rust_candidate,
    decision_traces_from_python_batch,
    rust_trigger_identity,
)


RUST_REPLAY_PRODUCER = "market-engine-rust-replay-v1"
RUST_REPLAY_PROTOCOL = "gate-public-stream+strategy-engine"
REQUIRED_REPLAY_CATEGORIES = {
    "initial": 1,
    "take_profit": 1,
    "replenishment": 1,
    "same_symbol_aggregate": 2,
    "cross_symbol_source": 1,
    "cross_symbol_target": 1,
}
REQUIRED_REPLAY_STAGE_COUNT = 5


class RustReplayError(RuntimeError):
    """The offline Rust evidence is unavailable or cannot be trusted."""


def _candidate_category_counts(
    candidates: Sequence[object],
) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    for candidate in candidates:
        if not isinstance(candidate, dict):
            raise RustReplayError("Rust replay category evidence is invalid")
        purpose = candidate.get("purpose")
        plan = candidate.get("aggregate_plan")
        if plan is None and purpose in {"initial", "take_profit", "replenishment"}:
            category = purpose
        elif isinstance(plan, dict) and plan.get("kind") == "same_symbol":
            if plan.get("role") not in {"initiator", "opposite"}:
                raise RustReplayError("Rust replay category evidence is invalid")
            category = "same_symbol_aggregate"
        elif isinstance(plan, dict) and plan.get("kind") == "cross_symbol":
            role = plan.get("role")
            if role not in {"source", "target"}:
                raise RustReplayError("Rust replay category evidence is invalid")
            category = f"cross_symbol_{role}"
        else:
            raise RustReplayError("Rust replay category evidence is invalid")
        counts[category] += 1
    return dict(sorted(counts.items()))


def _trace_category_counts(traces: Sequence[DecisionTrace]) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    for trace in traces:
        if trace.leg_identity.startswith("same_symbol:"):
            category = "same_symbol_aggregate"
        elif trace.leg_identity.startswith("cross_symbol:"):
            if ":source:" in trace.leg_identity:
                category = "cross_symbol_source"
            elif ":target:" in trace.leg_identity:
                category = "cross_symbol_target"
            else:
                raise RustReplayError("Python replay category evidence is invalid")
        elif trace.purpose in {"initial", "take_profit", "replenishment"}:
            category = trace.purpose
        else:
            raise RustReplayError("Python replay category evidence is invalid")
        counts[category] += 1
    return dict(sorted(counts.items()))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_rust_report(payload: object, *, speed: str) -> dict[str, object]:
    if not isinstance(payload, dict):
        raise RustReplayError("Rust replay output is invalid")
    expected = {
        "producer",
        "protocol",
        "test_harness",
        "speed",
        "event_count",
        "candidate_count",
        "candidates",
        "batch_count",
        "max_batch_events",
        "p50_ms",
        "p99_ms",
        "cpu_ms",
        "max_batch_ms",
        "buffer_high_water",
        "evaluation_mode",
        "market_event_count",
        "evaluation_count",
        "market_queue_high_water",
        "market_queue_capacity",
        "queue_latency_us_p50",
        "queue_latency_us_p99",
        "queue_latency_us_max",
        "evaluation_duration_us_p50",
        "evaluation_duration_us_p99",
        "evaluation_duration_us_max",
        "overflow",
        "stage_count",
        "category_counts",
    }
    if set(payload) != expected:
        raise RustReplayError("Rust replay output is invalid")
    if (
        payload["producer"] != RUST_REPLAY_PRODUCER
        or payload["protocol"] != RUST_REPLAY_PROTOCOL
        or payload["test_harness"] is not False
    ):
        raise RustReplayError("Rust replay identity is invalid")
    if payload["speed"] != speed:
        raise RustReplayError("Rust replay output is invalid")
    candidates = payload["candidates"]
    if (
        type(payload["event_count"]) is not int
        or payload["event_count"] <= 0
        or type(payload["candidate_count"]) is not int
        or payload["candidate_count"] < 0
        or not isinstance(candidates, list)
        or payload["candidate_count"] != len(candidates)
        or type(payload["batch_count"]) is not int
        or payload["batch_count"] <= 0
        or type(payload["max_batch_events"]) is not int
        or payload["max_batch_events"] <= 0
        or type(payload["buffer_high_water"]) is not int
        or payload["buffer_high_water"] <= 0
        or payload["evaluation_mode"] != "event_driven"
        or type(payload["market_event_count"]) is not int
        or payload["market_event_count"] != payload["event_count"]
        or type(payload["evaluation_count"]) is not int
        or payload["evaluation_count"] != payload["event_count"]
        or type(payload["market_queue_high_water"]) is not int
        or payload["market_queue_high_water"] <= 0
        or type(payload["market_queue_capacity"]) is not int
        or payload["market_queue_capacity"] <= 0
        or payload["market_queue_high_water"] > payload["market_queue_capacity"]
        or type(payload["overflow"]) is not bool
        or type(payload["stage_count"]) is not int
        or payload["stage_count"] <= 0
        or not isinstance(payload["category_counts"], dict)
    ):
        raise RustReplayError("Rust replay output is invalid")
    category_counts = payload["category_counts"]
    if any(
        not isinstance(name, str)
        or not name
        or type(count) is not int
        or count < 0
        for name, count in category_counts.items()
    ):
        raise RustReplayError("Rust replay output is invalid")
    for name in (
        "p50_ms",
        "p99_ms",
        "cpu_ms",
        "max_batch_ms",
        "queue_latency_us_p50",
        "queue_latency_us_p99",
        "queue_latency_us_max",
        "evaluation_duration_us_p50",
        "evaluation_duration_us_p99",
        "evaluation_duration_us_max",
    ):
        value = payload[name]
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or value < 0
        ):
            raise RustReplayError("Rust replay output is invalid")
    if (
        payload["queue_latency_us_p99"] > 5_000
        or payload["evaluation_duration_us_p99"] > 1_000
    ):
        raise RustReplayError("Rust replay output is invalid")
    return dict(payload)


def run_rust_replay(
    *,
    binary: Path,
    fixture: Path,
    snapshot: Path,
    speed: str,
    _runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, object]:
    """Run one Rust replay. Injected runners are permanently non-production."""

    if not isinstance(binary, Path) or not binary.is_file():
        raise RustReplayError("Rust replay binary is unavailable")
    if speed not in {"1", "2", "burst"}:
        raise RustReplayError("Rust replay speed is invalid")
    runner = _runner or subprocess.run
    command = (
        str(binary.resolve()),
        "--snapshot",
        str(snapshot.resolve()),
        "--fixture",
        str(fixture.resolve()),
        "--speed",
        speed,
    )
    try:
        completed = runner(
            command,
            capture_output=True,
            text=True,
            check=False,
            timeout=300,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise RustReplayError(f"Rust replay failed: {type(error).__name__}") from None
    if completed.returncode != 0:
        diagnostic = (completed.stderr or "Rust engine returned nonzero").strip()
        raise RustReplayError(f"Rust replay failed: {diagnostic[:500]}")
    try:
        payload = json.loads(completed.stdout)
    except (json.JSONDecodeError, TypeError):
        raise RustReplayError("Rust replay output is invalid") from None
    report = _validate_rust_report(payload, speed=speed)
    report["binary_sha256"] = _sha256(binary)
    report["production_evidence"] = _runner is None
    return report


def _load_json_object(path: Path, *, label: str) -> dict[str, object]:
    if not isinstance(path, Path) or not path.is_file():
        raise RustReplayError(f"{label} is unavailable")

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        value: dict[str, object] = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value

    try:
        value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
        raise RustReplayError(f"{label} is invalid") from None
    if not isinstance(value, dict):
        raise RustReplayError(f"{label} is invalid")
    return value


_CONFIG_SURFACE = (
    "cross_symbol_aggregate_enabled",
    "desired_contracts",
    "replenishment_rules",
    "take_profit_tiers",
    "symbols",
    "contracts",
)


def _snapshot_stages(payload: dict[str, object]) -> tuple[dict[str, object], ...]:
    if "schema" not in payload:
        try:
            _validate_state_snapshot_payload(payload)
        except (TypeError, ValueError):
            raise RustReplayError("replay snapshot is invalid") from None
        return ({"name": "snapshot", "start_offset_ms": 0, "snapshot": payload},)
    if set(payload) != {"schema", "stages"} or payload.get("schema") != (
        "market-engine-replay-scenario-v1"
    ):
        raise RustReplayError("replay scenario is invalid")
    raw_stages = payload.get("stages")
    if not isinstance(raw_stages, list) or not raw_stages:
        raise RustReplayError("replay scenario is invalid")
    result: list[dict[str, object]] = []
    prior: dict[str, object] | None = None
    prior_start = -1
    position_versions: dict[int, int] = {}
    generation = None
    strategy_group_id = None
    names: set[str] = set()
    for index, stage in enumerate(raw_stages):
        if (
            not isinstance(stage, dict)
            or set(stage) != {"name", "start_offset_ms", "snapshot"}
            or not isinstance(stage.get("name"), str)
            or not stage["name"]
            or stage["name"] in names
            or type(stage.get("start_offset_ms")) is not int
            or stage["start_offset_ms"] <= prior_start
            or (index == 0 and stage["start_offset_ms"] != 0)
            or not isinstance(stage.get("snapshot"), dict)
        ):
            raise RustReplayError("replay scenario is invalid")
        snapshot = stage["snapshot"]
        try:
            _validate_state_snapshot_payload(snapshot)
        except (TypeError, ValueError):
            raise RustReplayError("replay scenario snapshot is invalid") from None
        if index == 0:
            generation = snapshot["engine_generation"]
            strategy_group_id = snapshot["strategy_group_id"]
        elif (
            snapshot["engine_generation"] != generation
            or snapshot["strategy_group_id"] != strategy_group_id
            or snapshot["state_version"] <= prior["state_version"]
            or snapshot["config_version"] < prior["config_version"]
        ):
            raise RustReplayError("replay scenario version is invalid")
        if (
            prior is not None
            and snapshot["config_version"] == prior["config_version"]
            and any(snapshot[field] != prior[field] for field in _CONFIG_SURFACE)
        ):
            raise RustReplayError("replay scenario config changed without a version")
        for position in snapshot["positions"]:
            identity = position["id"]
            version = position["position_version"]
            if identity in position_versions and version <= position_versions[identity]:
                raise RustReplayError("replay scenario position version is invalid")
            position_versions[identity] = version
        names.add(stage["name"])
        prior_start = stage["start_offset_ms"]
        prior = snapshot
        result.append(stage)
    return tuple(result)


def _oracle_state(
    snapshot: dict[str, object],
    *,
    contract: str,
    quote: ExecutableQuote,
    occurred_at: datetime,
) -> tuple[ExecutionState, dict[str, int], dict[str, int], int]:
    symbols = [
        item
        for item in snapshot["symbols"]
        if isinstance(item, dict) and item.get("contract") == contract
    ]
    metadata = [
        item
        for item in snapshot["contracts"]
        if isinstance(item, dict) and item.get("contract") == contract
    ]
    runs = [
        item
        for item in snapshot["runs"]
        if isinstance(item, dict) and item.get("contract") == contract
    ]
    if len(symbols) != 1 or len(metadata) != 1 or len(runs) != 1:
        raise RustReplayError("replay snapshot oracle identity is ambiguous")
    symbol, rules, run = symbols[0], metadata[0], runs[0]
    run_id = run["id"]
    cycles = [
        item
        for item in snapshot["cycles"]
        if isinstance(item, dict) and item.get("run_id") == run_id
    ]
    positions = [
        item
        for item in snapshot["positions"]
        if isinstance(item, dict) and item.get("run_id") == run_id
    ]
    if not cycles or len(positions) != 1:
        raise RustReplayError("replay snapshot oracle state is incomplete")
    if snapshot["pending_order_locks"]:
        raise RustReplayError("replay oracle pending orders are unsupported")
    tier_rows = tuple(
        (
            item["tier_no"],
            Decimal(item["activation_profit_rate"]),
            Decimal(item["peak_drawdown_rate"]),
        )
        for item in snapshot["take_profit_tiers"]
    )
    tracker_by_cycle = {
        item["cycle_id"]: item for item in snapshot["cycle_trackers"]
    }
    batches_by_cycle: dict[int, tuple[VirtualBatchView, ...]] = {}
    for cycle in cycles:
        batches_by_cycle[cycle["id"]] = tuple(
            VirtualBatchView(
                id=item["id"],
                sequence_no=item["sequence_no"],
                original_quantity=Decimal(item["original_quantity"]),
                remaining_quantity=Decimal(item["remaining_quantity"]),
                average_price=Decimal(item["average_price"]),
            )
            for item in sorted(
                (
                    row
                    for row in snapshot["virtual_batches"]
                    if row["cycle_id"] == cycle["id"]
                ),
                key=lambda row: (row["sequence_no"], row["id"]),
            )
        )
    same_groups = [
        row
        for row in snapshot["same_symbol_aggregate_groups"]
        if row["run_id"] == run_id
    ]
    if len(same_groups) > 1:
        raise RustReplayError("replay same-symbol state is ambiguous")
    same_group = None
    if same_groups:
        row = same_groups[0]
        allocations = [
            item
            for item in snapshot["same_symbol_allocations"]
            if item["aggregate_group_id"] == row["id"]
        ]

        def allocation_views(role: str) -> tuple[CrossAggregateAllocationView, ...]:
            return tuple(
                CrossAggregateAllocationView(
                    batch_id=item["batch_id"],
                    planned_quantity=Decimal(item["planned_quantity"]),
                    applied_quantity=Decimal(item["applied_quantity"]),
                    allocation_id=item["id"],
                )
                for item in allocations
                if item["leg"] == role
            )

        same_group = ActiveCrossAggregateGroup(
            id=row["id"],
            version=row["version"],
            status=row["status"],
            initiator_side=Side(row["initiator_side"]),
            opposite_side=next(
                Side(item["side"])
                for item in cycles
                if item["id"] == row["opposite_cycle_id"]
            ),
            opposite_layer_count=row["opposite_layer_count"],
            total_layer_count=row["total_layer_count"],
            replan_requested=row["replan_requested"],
            selection_share=Decimal(row["selection_share"]),
            initiator_quantity=Decimal(row["initiator_quantity"]),
            aggregate_quantity=Decimal(row["aggregate_quantity"]),
            net_quantity=Decimal(row["net_quantity"]),
            initiator_reference_price=Decimal(row["initiator_reference_price"]),
            opposite_reference_quantity=(
                None
                if row["opposite_reference_quantity"] is None
                else Decimal(row["opposite_reference_quantity"])
            ),
            opposite_reference_price=Decimal(row["opposite_reference_price"]),
            virtual_price=Decimal(row["virtual_price"]),
            active_tier=row["active_tier"],
            peak_profit_rate=Decimal(row["peak_profit_rate"]),
            trigger_price=(
                None
                if row["trigger_price"] is None
                else Decimal(row["trigger_price"])
            ),
            initiator_allocations=allocation_views("initiator"),
            opposite_allocations=allocation_views("opposite"),
        )
    sides: list[SideExecutionState] = []
    cycle_ids: dict[str, int] = {}
    cycle_versions: dict[str, int] = {}
    for cycle in cycles:
        try:
            side = Side(cycle["side"])
        except (ValueError, TypeError):
            raise RustReplayError("replay snapshot oracle side is invalid") from None
        cycle_ids[side.value] = cycle["id"]
        cycle_versions[side.value] = cycle["version"]
        tracker = tracker_by_cycle.get(cycle["id"])
        if tracker is None:
            raise RustReplayError("replay cycle tracker is missing")
        take_profit = advance_take_profit(
            None,
            Decimal(cycle["peak_profit_rate"]),
            tier_rows,
        )
        sides.append(
            SideExecutionState(
                side=side,
                cycle_no=cycle["cycle_no"],
                status=cycle["status"],
                next_layer=cycle["next_layer"],
                last_fill_price=(
                    None
                    if cycle["last_fill_price"] is None
                    else Decimal(cycle["last_fill_price"])
                ),
                replenishment_armed=cycle["armed"],
                replenishment_extremum=(
                    None
                    if cycle["extremum_price"] is None
                    else Decimal(cycle["extremum_price"])
                ),
                take_profit_tracker=take_profit,
                base_exit_entitlement_carry=Decimal(
                    tracker["base_exit_entitlement_carry"]
                ),
                rolling_base_batch_id=tracker["rolling_base_batch_id"],
                rolling_base_reference_quantity=(
                    None
                    if tracker["rolling_base_reference_quantity"] is None
                    else Decimal(tracker["rolling_base_reference_quantity"])
                ),
                rolling_base_reference_average_price=(
                    None
                    if tracker["rolling_base_reference_average_price"] is None
                    else Decimal(tracker["rolling_base_reference_average_price"])
                ),
                rolling_base_refill_order_id=tracker["rolling_base_refill_order_id"],
                rolling_base_reference_version=tracker[
                    "rolling_base_reference_version"
                ],
                batches=batches_by_cycle[cycle["id"]],
                cross_aggregate_group=(
                    same_group
                    if same_group is not None
                    and cycle["id"] == same_groups[0]["initiator_cycle_id"]
                    else None
                ),
            )
        )
    replenishment = tuple(
        ReplenishmentRule(
            item["layer_no"],
            Decimal(item["quantity_multiple"]),
            Decimal(item["price_gap_rate"]),
            Decimal(item["callback_rate"]),
        )
        for item in snapshot["replenishment_rules"]
    )
    state = ExecutionState(
        run_id=run_id,
        contract=contract,
        leverage=Decimal(symbol["leverage"]),
        base_margin_usdt=Decimal(symbol["base_margin_usdt"]),
        opening_double_enabled=symbol["opening_double_enabled"],
        cycle_mode=symbol["cycle_mode"],
        market=MarketState(
            quote.last,
            quote.last,
            occurred_at,
            bid_price=quote.bid,
            ask_price=quote.ask,
        ),
        now=occurred_at,
        contract_rules=ContractRules(
            quanto_multiplier=Decimal(rules["multiplier"]),
            size_step=Decimal(rules["quantity_step"]),
            size_min=Decimal(rules["quantity_min"]),
            size_max=(
                None
                if rules["quantity_max"] is None
                else Decimal(rules["quantity_max"])
            ),
            price_tick=Decimal(rules["price_step"]),
        ),
        replenishment_rules=replenishment,
        sides=tuple(sides),
        take_profit_tiers=tier_rows,
        cross_first_order_aggregate_enabled=symbol[
            "cross_first_order_aggregate_enabled"
        ],
    )
    position_version = positions[0]["position_version"]
    if type(position_version) is not int:
        raise RustReplayError("replay snapshot position version is invalid")
    return state, cycle_ids, cycle_versions, position_version


def _project_oracle_state(
    state: ExecutionState, decision: ExecutionDecision
) -> ExecutionState:
    sides = []
    for projection in decision.projections:
        side = replace(
            projection.side_state,
            replenishment_armed=projection.replenishment_tracker.armed,
            replenishment_extremum=projection.replenishment_tracker.extremum_price,
            take_profit_tracker=projection.take_profit_tracker,
        )
        group = side.cross_aggregate_group
        tracker = projection.cross_group_tracker
        if group is not None and tracker is not None:
            side = replace(
                side,
                cross_aggregate_group=replace(
                    group,
                    active_tier=tracker.active_tier,
                    peak_profit_rate=tracker.peak_rate,
                    trigger_price=projection.desired_cross_take_profit_trigger,
                ),
            )
        sides.append(side)
    return state.with_sides(*sides)


def _direct_stage_oracle(
    *,
    snapshot: dict[str, object],
    events: list[tuple[object, ExecutableQuote]],
) -> tuple[DecisionTrace, ...]:
    context = PythonShadowContext(
        engine_generation=snapshot["engine_generation"],
        strategy_group_id=snapshot["strategy_group_id"],
        config_version=snapshot["config_version"],
        state_version=snapshot["state_version"],
    )
    engine = ExecutionEngine(runtime_mode="group_websocket")
    local_engine = LocalTriggerEngine(side_aware_open_prices=True)
    states: dict[str, ExecutionState] = {}
    loaded_metadata: dict[str, tuple[dict[str, int], dict[str, int], int]] = {}
    retained: dict[tuple[object, ...], object] = {}
    emitted_cycles: set[tuple[str, Side]] = set()
    emitted_aggregates: set[tuple[str, int]] = set()
    traces: list[DecisionTrace] = []
    for event, quote in events:
        cycles = [
            cycle
            for cycle in snapshot["cycles"]
            if any(
                run["id"] == cycle["run_id"]
                and run["contract"] == event.contract
                for run in snapshot["runs"]
            )
        ]
        if not cycles:
            raise RustReplayError("replay oracle cycle is missing")
        state = states.get(event.contract)
        if state is None:
            state, cycle_ids, cycle_versions, position_version = _oracle_state(
                snapshot,
                contract=event.contract,
                quote=quote,
                occurred_at=event.occurred_at,
            )
            loaded_metadata[event.contract] = (
                cycle_ids,
                cycle_versions,
                position_version,
            )
        else:
            state = replace(
                state,
                market=MarketState(
                    quote.last,
                    quote.last,
                    event.occurred_at,
                    bid_price=quote.bid,
                    ask_price=quote.ask,
                ),
                now=event.occurred_at,
            )
        decision = engine.decide(state)
        def available(action: CreateOrdinaryAction) -> bool:
            if action.cross_aggregate_group_id is not None:
                return (
                    event.contract,
                    action.cross_aggregate_group_id,
                ) not in emitted_aggregates
            return (event.contract, action.side) not in emitted_cycles

        actions = [
            action
            for action in decision.actions
            if isinstance(action, CreateOrdinaryAction) and available(action)
        ]
        trigger_states: list[object | None] = [None] * len(actions)
        next_retained: dict[tuple[object, ...], object] = {
            key: value for key, value in retained.items() if key[0] != event.contract
        }
        for trigger in decision.local_triggers:
            signal = trigger.signal
            if (
                signal.cross_aggregate_group_id is not None
                and (
                    event.contract,
                    signal.cross_aggregate_group_id,
                )
                in emitted_aggregates
            ) or (
                signal.cross_aggregate_group_id is None
                and (event.contract, signal.side) in emitted_cycles
            ):
                continue
            key = (
                event.contract,
                signal.side.value,
                signal.purpose,
                signal.layer_no,
                signal.cross_aggregate_group_id,
                signal.cross_aggregate_leg,
            )
            prior = retained.get(key)
            trigger_state = (
                prior
                if prior is not None
                and prior.trigger_price == trigger.trigger_price
                and prior.trigger_rule == trigger.trigger_rule
                and prior.signal == trigger.signal
                else trigger
            )
            local = local_engine.advance(trigger_state, quote)
            if local.market_signal is None:
                next_retained[key] = local.state
                continue
            fired = local.market_signal
            actions.append(
                CreateOrdinaryAction(
                    side=fired.side,
                    quantity=fired.quantity,
                    purpose=fired.purpose,
                    reduce_only=fired.reduce_only,
                    layer_no=fired.layer_no,
                    entitlement_carry_after_fill=fired.entitlement_carry_after_fill,
                    allocation_mode=fired.allocation_mode,
                    base_allocation_quantity=fired.base_allocation_quantity,
                    reference_version=fired.reference_version,
                    cross_aggregate_group_id=fired.cross_aggregate_group_id,
                    cross_aggregate_leg=fired.cross_aggregate_leg,
                    cross_aggregate_group_version=fired.cross_aggregate_group_version,
                )
            )
            trigger_states.append(trigger_state)
        retained = next_retained
        if actions:
            cycle_ids, cycle_versions, position_version = loaded_metadata[event.contract]
            loaded = SimpleNamespace(
                state=state,
                run_version=position_version,
                cycle_ids=cycle_ids,
                cycle_versions=cycle_versions,
            )
            traces.extend(
                decision_traces_from_python_batch(
                    PythonDecisionBatch(
                        loaded=loaded,
                        quote=quote,
                        decision=ExecutionDecision(tuple(actions), decision.projections),
                        trigger_states=tuple(trigger_states),
                    ),
                    context,
                )
            )
            for action in actions:
                if action.cross_aggregate_group_id is None:
                    emitted_cycles.add((event.contract, action.side))
                else:
                    emitted_aggregates.add(
                        (event.contract, action.cross_aggregate_group_id)
                    )
        states[event.contract] = _project_oracle_state(state, decision)
    return tuple(traces)


def _cross_stage_oracle(
    *,
    snapshot: dict[str, object],
    events: list[tuple[object, ExecutableQuote]],
) -> tuple[DecisionTrace, ...]:
    groups = snapshot["cross_symbol_aggregate_groups"]
    if len(groups) != 1:
        raise RustReplayError("replay cross-symbol state is ambiguous")
    group = groups[0]
    formula_group = SimpleNamespace(
        id=group["id"],
        version=group["version"],
        source_side=group["source_side"],
        source_quantity=Decimal(group["source_quantity"]),
        source_contract_multiplier=Decimal(group["source_contract_multiplier"]),
        source_entry_price=Decimal(group["source_entry_price"]),
        source_notional_usdt=Decimal(group["source_notional_usdt"]),
        target_side=group["target_side"],
        target_quantity=Decimal(group["target_quantity"]),
        target_contract_multiplier=Decimal(group["target_contract_multiplier"]),
        target_reference_price=Decimal(group["target_reference_price"]),
    )
    formula = LinearAggregateFormula.from_group(formula_group)
    tiers = tuple(
        (
            row["tier_no"],
            Decimal(row["activation_profit_rate"]),
            Decimal(row["peak_drawdown_rate"]),
        )
        for row in snapshot["take_profit_tiers"]
    )
    tracker = TakeProfitTracker(
        active_tier=group["active_tier"],
        peak_rate=Decimal(group["peak_profit_rate"]),
        trigger_rate=(
            None
            if group["trigger_profit_rate"] is None
            else Decimal(group["trigger_profit_rate"])
        ),
    )
    latest: dict[str, ExecutableQuote] = {}
    target_batches = sorted(
        (
            row
            for row in snapshot["virtual_batches"]
            if row["cycle_id"] == group["target_cycle_id"]
            and Decimal(row["remaining_quantity"]) > 0
        ),
        key=lambda row: (row["sequence_no"], row["id"]),
    )
    target_plan: list[tuple[dict[str, object], Decimal]] = []
    remaining = Decimal(group["target_quantity"])
    for batch in target_batches:
        applied = min(remaining, Decimal(batch["remaining_quantity"]))
        if applied > 0:
            target_plan.append((batch, applied))
            remaining -= applied
    if remaining != 0:
        raise RustReplayError("replay cross-symbol target inventory is insufficient")
    legs = {row["role"]: row for row in snapshot["cross_symbol_legs"]}
    cycles = {row["id"]: row for row in snapshot["cycles"]}
    runs = {row["id"]: row for row in snapshot["runs"]}
    positions = {row["run_id"]: row for row in snapshot["positions"]}
    context = PythonShadowContext(
        snapshot["engine_generation"],
        snapshot["strategy_group_id"],
        snapshot["config_version"],
        snapshot["state_version"],
    )
    traces: list[DecisionTrace] = []
    for _event, quote in events:
        latest[quote.contract] = quote
        source_quote = latest.get(group["source_contract"])
        target_quote = latest.get(group["target_contract"])
        if source_quote is None or target_quote is None:
            continue
        target_close = (
            target_quote.bid if group["target_side"] == "long" else target_quote.ask
        )
        loss_layers = sum(
            (
                Decimal(batch["average_price"]) > target_close
                if group["target_side"] == "long"
                else Decimal(batch["average_price"]) < target_close
            )
            for batch in target_batches
        )
        if loss_layers != group["target_loss_layers"]:
            continue
        source_close = (
            source_quote.bid if group["source_side"] == "long" else source_quote.ask
        )
        metric = formula.evaluate(source_close, target_close)
        tracker = advance_take_profit(tracker, metric.rate, tiers)
        if tracker.trigger_rate is None or metric.rate > tracker.trigger_rate:
            continue
        conflict_versions = tuple(
            sorted(
                (
                    (
                        cycles[group["source_cycle_id"]]["run_id"],
                        positions[cycles[group["source_cycle_id"]]["run_id"]][
                            "position_version"
                        ],
                    ),
                    (
                        cycles[group["target_cycle_id"]]["run_id"],
                        positions[cycles[group["target_cycle_id"]]["run_id"]][
                            "position_version"
                        ],
                    ),
                )
            )
        )
        trigger_identity = rust_trigger_identity(
            engine_generation=context.engine_generation,
            strategy_group_id=context.strategy_group_id,
            config_version=context.config_version,
            state_version=context.state_version,
            conflict_position_versions=conflict_versions,
            aggregate_version=group["version"],
            receive_sequence=quote.bbo_sequence,
            conflict_identity=f"aggregate:cross_symbol:{group['id']}",
            purpose="cross_take_profit",
            layer_no=group["target_loss_layers"],
        )
        batch_ids = tuple(
            sorted(
                (
                    str(group["source_batch_id"]),
                    *(str(batch["id"]) for batch, _quantity in target_plan),
                )
            )
        )
        for role in ("source", "target"):
            leg = legs[role]
            quantity = Decimal(leg["planned_quantity"]) - Decimal(
                leg["filled_quantity"]
            )
            if quantity <= 0:
                continue
            leg_quote = source_quote if role == "source" else target_quote
            allocations = (
                (
                    DecisionAllocation(
                        allocation_id=None,
                        installed_at_candidate=False,
                        batch_id=group["source_batch_id"],
                        planned_quantity=quantity,
                        applied_quantity=Decimal("0"),
                    ),
                )
                if role == "source"
                else tuple(
                    DecisionAllocation(
                        allocation_id=None,
                        installed_at_candidate=False,
                        batch_id=batch["id"],
                        planned_quantity=applied,
                        applied_quantity=Decimal("0"),
                    )
                    for batch, applied in target_plan
                )
            )
            order_side = "sell" if leg["side"] == "long" else "buy"
            run_id = cycles[leg["cycle_id"]]["run_id"]
            traces.append(
                DecisionTrace(
                    source="python",
                    trigger_identity=trigger_identity,
                    config_version=context.config_version,
                    position_version=positions[run_id]["position_version"],
                    aggregate_group_version=group["version"],
                    leg_identity=(
                        f"cross_symbol:{group['id']}:{role}:{leg['id']}:"
                        f"{leg['contract']}:{order_side}"
                    ),
                    purpose="cross_take_profit",
                    contract=leg["contract"],
                    side=order_side,
                    quantity=quantity,
                    reduce_only=True,
                    layer_no=group["target_loss_layers"],
                    target_identity=(
                        f"{leg['contract']}:{leg['side']}:cycle:{leg['cycle_id']}"
                    ),
                    allocations=allocations,
                    evidence=DecisionEvidence(
                        trigger_price=tracker.trigger_rate,
                        bid=leg_quote.bid,
                        ask=leg_quote.ask,
                        interval_peak=tracker.peak_rate,
                        callback_price=metric.rate,
                        actual_layer=group["target_loss_layers"],
                        share=Decimal(group["selection_share"]),
                        source_value=Decimal(group["source_notional_usdt"]),
                        target_reference_price=Decimal(
                            group["target_reference_price"]
                        ),
                        quantity_before_rounding=Decimal(
                            group["raw_target_quantity"]
                        ),
                        quantity_after_rounding=Decimal(group["target_quantity"]),
                        batch_ids=batch_ids,
                    ),
                )
            )
        break
    return tuple(traces)


def python_replay_oracle(
    *, fixture: Path, snapshot: Path
) -> tuple[DecisionTrace, ...]:
    """Build independent traces from staged snapshots and real Gate envelopes."""

    payload = _load_json_object(snapshot, label="replay snapshot")
    stages = _snapshot_stages(payload)
    if not isinstance(fixture, Path) or not fixture.is_file():
        raise RustReplayError("replay fixture is unavailable")
    prior_offset = -1
    receive_sequence = 0
    stage_index = 0
    stage_events: list[list[tuple[object, ExecutableQuote]]] = [
        [] for _stage in stages
    ]
    try:
        lines = fixture.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        raise RustReplayError("replay fixture is invalid") from None
    for line in lines:
        try:
            row = json.loads(line)
        except (json.JSONDecodeError, TypeError):
            raise RustReplayError("replay fixture is invalid") from None
        if (
            not isinstance(row, dict)
            or set(row) != {"received_offset_ms", "raw"}
            or type(row["received_offset_ms"]) is not int
            or row["received_offset_ms"] < prior_offset
            or not isinstance(row["raw"], str)
            or not row["raw"]
        ):
            raise RustReplayError("replay fixture is invalid")
        prior_offset = row["received_offset_ms"]
        while (
            stage_index + 1 < len(stages)
            and row["received_offset_ms"] >= stages[stage_index + 1]["start_offset_ms"]
        ):
            stage_index += 1
        try:
            events = decode_public_market_message(row["raw"])
        except Exception:
            raise RustReplayError("replay fixture is invalid") from None
        for event in events:
            if event.kind != "book_ticker":
                continue
            desired = frozenset(stages[stage_index]["snapshot"]["desired_contracts"])
            if event.contract not in desired:
                raise RustReplayError("replay BBO is outside the active snapshot")
            receive_sequence += 1
            bid = event.payload.get("bid")
            ask = event.payload.get("ask")
            if not isinstance(bid, Decimal) or not isinstance(ask, Decimal):
                raise RustReplayError("replay BBO is invalid")
            received_at = datetime.fromtimestamp(
                1_786_330_923 + row["received_offset_ms"] / 1_000,
                tz=timezone.utc,
            )
            last = (bid + ask) / Decimal("2")
            quote = ExecutableQuote(
                contract=event.contract,
                last=last,
                bid=bid,
                ask=ask,
                exchange_at=event.occurred_at,
                received_at=received_at,
                sequence=receive_sequence,
                bbo_sequence=receive_sequence,
            )
            stage_events[stage_index].append((event, quote))
    if stage_index + 1 != len(stages) or any(not rows for rows in stage_events):
        raise RustReplayError("replay fixture does not cover every stage")
    traces: list[DecisionTrace] = []
    for stage, events in zip(stages, stage_events, strict=True):
        stage_snapshot = stage["snapshot"]
        if stage_snapshot["cross_symbol_aggregate_groups"]:
            traces.extend(
                _cross_stage_oracle(snapshot=stage_snapshot, events=events)
            )
        else:
            traces.extend(
                _direct_stage_oracle(snapshot=stage_snapshot, events=events)
            )
    if not traces:
        raise RustReplayError("Python replay oracle produced no candidates")
    return tuple(traces)


def compare_decision_traces(
    python: tuple[DecisionTrace, ...], rust: tuple[DecisionTrace, ...]
) -> tuple[int, list[dict[str, object]]]:
    """Compare both languages by trigger/state identity, never arrival order."""

    if any(trace.source != "python" for trace in python) or any(
        trace.source != "rust" for trace in rust
    ):
        raise ValueError("replay comparison source is invalid")
    left: dict[tuple[object, ...], list[DecisionTrace]] = defaultdict(list)
    right: dict[tuple[object, ...], list[DecisionTrace]] = defaultdict(list)
    for trace in python:
        left[trace.match_key].append(trace)
    for trace in rust:
        right[trace.match_key].append(trace)
    details: list[dict[str, object]] = []
    for key in sorted(set(left) | set(right), key=repr):
        python_rows = left.get(key, [])
        rust_rows = right.get(key, [])
        count = max(len(python_rows), len(rust_rows))
        for index in range(count):
            python_trace = python_rows[index] if index < len(python_rows) else None
            rust_trace = rust_rows[index] if index < len(rust_rows) else None
            if (
                python_trace is not None
                and rust_trace is not None
                and python_trace.comparison_payload()
                == rust_trace.comparison_payload()
            ):
                continue
            details.append(
                {
                    "match_key": list(key),
                    "python": None if python_trace is None else asdict(python_trace),
                    "rust": None if rust_trace is None else asdict(rust_trace),
                }
            )
    return len(details), details


def _rust_report_traces(report: dict[str, object]) -> tuple[DecisionTrace, ...]:
    try:
        return tuple(
            decision_trace_from_rust_candidate(_decode_order_candidate(item))
            for item in report["candidates"]
        )
    except (KeyError, TypeError, ValueError):
        raise RustReplayError("Rust replay candidates are invalid") from None


def enforce_replay_report(
    report: dict[str, object],
    *,
    speed: str,
    mismatch_count: int,
    expected_stage_count: int | None = None,
) -> None:
    """Apply staged equivalence and overflow gates to the parity scenario."""

    if report.get("production_evidence") is not True:
        raise RustReplayError("Rust replay lacks production evidence")
    candidates = report.get("candidates")
    candidate_count = report.get("candidate_count")
    if (
        type(candidate_count) is not int
        or candidate_count <= 0
        or not isinstance(candidates, list)
        or len(candidates) != candidate_count
    ):
        raise RustReplayError("Rust replay produced no candidates")
    if report.get("overflow") is not False:
        raise RustReplayError("Rust replay buffer overflow")
    if type(mismatch_count) is not int or mismatch_count != 0:
        raise RustReplayError("Rust/Python replay mismatch")
    stage_count = report.get("stage_count")
    if type(stage_count) is not int or stage_count < REQUIRED_REPLAY_STAGE_COUNT:
        raise RustReplayError("Rust replay did not exercise every state stage")
    if (
        expected_stage_count is not None
        and (
            type(expected_stage_count) is not int
            or expected_stage_count < REQUIRED_REPLAY_STAGE_COUNT
            or stage_count != expected_stage_count
        )
    ):
        raise RustReplayError("Rust replay stage count differs from the scenario")
    category_counts = report.get("category_counts")
    if not isinstance(category_counts, dict):
        raise RustReplayError("Rust replay category evidence is invalid")
    actual_categories = _candidate_category_counts(candidates)
    if actual_categories != category_counts:
        differing = sorted(
            category
            for category in set(actual_categories) | set(category_counts)
            if actual_categories.get(category) != category_counts.get(category)
        )
        detail = differing[0] if differing else "unknown"
        raise RustReplayError(
            f"Rust replay category evidence is inconsistent for {detail}"
        )
    for category, minimum in REQUIRED_REPLAY_CATEGORIES.items():
        count = category_counts.get(category)
        if type(count) is not int or count < minimum:
            raise RustReplayError(f"Rust replay category {category} is missing")


def enforce_performance_report(
    report: dict[str, object],
    *,
    speed: str,
    mismatch_count: int,
    fixture_row_count: int,
) -> None:
    """Require the full 3001-row capture and its 1500 decoded BBOs."""

    if report.get("production_evidence") is not True:
        raise RustReplayError("Rust replay lacks production evidence")
    if type(fixture_row_count) is not int or fixture_row_count < 3_000:
        raise RustReplayError("performance capture has fewer than 3000 rows")
    event_count = report.get("event_count")
    if type(event_count) is not int or event_count < 1_500:
        raise RustReplayError("performance replay decoded fewer than 1500 BBO events")
    if report.get("overflow") is not False:
        raise RustReplayError("Rust replay buffer overflow")
    if type(mismatch_count) is not int or mismatch_count != 0:
        raise RustReplayError("Rust/Python replay mismatch")
    candidates = report.get("candidates")
    candidate_count = report.get("candidate_count")
    if (
        type(candidate_count) is not int
        or candidate_count <= 0
        or not isinstance(candidates, list)
        or len(candidates) != candidate_count
    ):
        raise RustReplayError("Rust replay produced no candidates")
    if speed == "2":
        p50 = report.get("p50_ms")
        p99 = report.get("p99_ms")
        if not isinstance(p50, (int, float)) or isinstance(p50, bool) or p50 > 60:
            raise RustReplayError("2x replay p50 exceeds 60ms")
        if not isinstance(p99, (int, float)) or isinstance(p99, bool) or p99 > 120:
            raise RustReplayError("2x replay p99 exceeds 120ms")


def run_replay_gates(
    *,
    binary: Path,
    fixture: Path,
    snapshot: Path,
    performance_fixture: Path,
    performance_snapshot: Path,
    speeds: tuple[str, ...],
) -> dict[str, object]:
    oracle = python_replay_oracle(fixture=fixture, snapshot=snapshot)
    oracle_categories = _trace_category_counts(oracle)
    scenario_stage_count = len(
        _snapshot_stages(_load_json_object(snapshot, label="replay snapshot"))
    )
    performance_oracle = python_replay_oracle(
        fixture=performance_fixture,
        snapshot=performance_snapshot,
    )
    try:
        performance_row_count = len(
            performance_fixture.read_text(encoding="utf-8").splitlines()
        )
    except (OSError, UnicodeError):
        raise RustReplayError("performance capture is invalid") from None
    parity_runs: list[dict[str, object]] = []
    performance_runs: list[dict[str, object]] = []
    for speed in speeds:
        report = run_rust_replay(
            binary=binary,
            fixture=fixture,
            snapshot=snapshot,
            speed=speed,
        )
        rust = _rust_report_traces(report)
        mismatch_count, details = compare_decision_traces(oracle, rust)
        report["mismatches"] = mismatch_count
        report["mismatch_details"] = details
        if report.get("category_counts") != oracle_categories:
            raise RustReplayError(
                "Rust/Python replay category evidence is inconsistent"
            )
        enforce_replay_report(
            report,
            speed=speed,
            mismatch_count=mismatch_count,
            expected_stage_count=scenario_stage_count,
        )
        parity_runs.append(report)

        performance = run_rust_replay(
            binary=binary,
            fixture=performance_fixture,
            snapshot=performance_snapshot,
            speed=speed,
        )
        performance_rust = _rust_report_traces(performance)
        performance_mismatches, performance_details = compare_decision_traces(
            performance_oracle, performance_rust
        )
        performance["mismatches"] = performance_mismatches
        performance["mismatch_details"] = performance_details
        enforce_performance_report(
            performance,
            speed=speed,
            mismatch_count=performance_mismatches,
            fixture_row_count=performance_row_count,
        )
        performance_runs.append(performance)
    return {
        "producer": "python-rust-replay-gate-v1",
        "parity_fixture_sha256": _sha256(fixture),
        "parity_snapshot_sha256": _sha256(snapshot),
        "performance_fixture_sha256": _sha256(performance_fixture),
        "performance_snapshot_sha256": _sha256(performance_snapshot),
        "binary_sha256": _sha256(binary),
        "oracle_candidate_count": len(oracle),
        "oracle_category_counts": oracle_categories,
        "stage_count": scenario_stage_count,
        "parity_event_count": parity_runs[0]["event_count"],
        "performance_row_count": performance_row_count,
        "performance_event_count": performance_runs[0]["event_count"],
        "mismatches": sum(
            int(item["mismatches"])
            for item in (*parity_runs, *performance_runs)
        ),
        "parity_runs": parity_runs,
        "performance_runs": performance_runs,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--performance-fixture", type=Path)
    parser.add_argument("--performance-snapshot", type=Path)
    parser.add_argument("--speeds", default="1,2,burst")
    parser.add_argument("--rust-binary", type=Path)
    parser.add_argument("--json-output", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    fixture = args.fixture
    snapshot = args.snapshot or fixture.with_suffix(".snapshot.json")
    configured = args.rust_binary or os.environ.get("MARKET_ENGINE_REPLAY_BIN")
    if configured is None:
        raise RustReplayError("Rust replay binary is unavailable")
    binary = Path(configured)
    speeds = tuple(item.strip() for item in args.speeds.split(",") if item.strip())
    if len(speeds) != 3 or set(speeds) != {"1", "2", "burst"}:
        raise RustReplayError("Rust replay speed set must be exactly 1,2,burst")
    if args.performance_fixture is None or args.performance_snapshot is None:
        raise RustReplayError("full performance capture and snapshot are required")
    output = run_replay_gates(
        binary=binary,
        fixture=fixture,
        snapshot=snapshot,
        performance_fixture=args.performance_fixture,
        performance_snapshot=args.performance_snapshot,
        speeds=speeds,
    )
    args.json_output.parent.mkdir(parents=True, exist_ok=True)
    args.json_output.write_text(
        json.dumps(output, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(output, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
