from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from app.core.database import Database
from app.models import AuditLog
from app.services.cross_symbol_executor import CrossSymbolDecisionObservation
from app.services.cross_symbol_price_index import AggregateMetric
from app.services.group_aggregation_repository import GroupAggregationRepository
from app.services.market_engine_shadow import (
    DecisionAllocation,
    DecisionEvidence,
    DecisionTrace,
    DatabaseShadowSink,
    PythonDecisionBatch,
    PythonShadowContext,
    MarketEngineShadowRuntime,
    QueuedShadowSink,
    ShadowComparator,
    decision_traces_from_python_batch,
    decision_traces_from_cross_symbol_observation,
    decision_trace_from_rust_candidate,
    rust_trigger_identity,
)
from tests.cross_symbol_fixtures import cross_symbol_context
from tests.test_group_aggregation_repository import plan
from app.domain.execution.types import Side
from app.services.execution_engine import CreateOrdinaryAction, ExecutionDecision
from app.services.execution_state import (
    ActiveCrossAggregateGroup,
    CrossAggregateAllocationView,
    SideExecutionState,
)
from app.services.live_market_hub import ExecutableQuote
from app.services.live_market_hub import LiveMarketHub
from app.services.gate_stream_protocol import decode_public_market_message
from app.services.market_engine_protocol import (
    AggregateAllocationDemand,
    AggregatePreparationPlan,
    CalculationEvidence,
    OrderCandidate,
)


CAPTURE = Path(__file__).parent / "fixtures" / "live_group_market_capture.ndjson"


class _Sink:
    def __init__(self) -> None:
        self.mismatches = []
        self.summaries = []

    def record_mismatch(self, mismatch) -> None:
        self.mismatches.append(mismatch)

    def record_summary(self, summary) -> None:
        self.summaries.append(summary)


def _trace(source: str, **changes) -> DecisionTrace:
    trace = DecisionTrace(
        source=source,
        trigger_identity="trg:abc123",
        config_version=7,
        position_version=11,
        aggregate_group_version=13,
        leg_identity="cross_symbol:29:target:53:BTC_USDT:sell",
        purpose="cross_take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="2.000000000000000000",
        reduce_only=True,
        layer_no=4,
        target_identity="BTC_USDT:long:cycle:41",
        allocations=(
            DecisionAllocation(
                allocation_id=101,
                installed_at_candidate=True,
                batch_id=71,
                planned_quantity="2.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
        evidence=DecisionEvidence(
            trigger_price="1.250000000000000000",
            bid="99.000000000000000000",
            ask="101.000000000000000000",
            interval_peak="1.500000000000000000",
            callback_price="1.250000000000000000",
            actual_layer=4,
            share="0.050000000000000000",
            source_value="30.000000000000000000",
            target_reference_price="95.000000000000000000",
            quantity_before_rounding="1.600000000000000000",
            quantity_after_rounding="2.000000000000000000",
            batch_ids=("71",),
        ),
    )
    return replace(trace, **changes)


def test_shadow_pairs_out_of_order_by_trigger_and_versions_and_compares_exact_payload() -> None:
    sink = _Sink()
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)

    comparator.observe(_trace("rust"), observed_at_ms=2_000)
    comparator.observe(
        _trace(
            "python",
            trigger_identity="trg:unrelated",
            quantity="9.000000000000000000",
        ),
        observed_at_ms=2_001,
    )
    outcome = comparator.observe(_trace("python"), observed_at_ms=2_002)

    assert outcome == "matched"
    assert comparator.matched == 1
    assert comparator.mismatched == 0
    assert comparator.promotion_eligible is True
    assert sink.mismatches == []
    assert len(sink.summaries) == 1


def test_identity_mismatch_persists_one_record_with_both_traces_and_clears_pending() -> None:
    sink = _Sink()
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)
    python = _trace("python", trigger_identity="trg:python")
    rust = _trace("rust", trigger_identity="trg:rust")
    comparator.observe(python, observed_at_ms=1)
    comparator.observe(rust, observed_at_ms=2)

    comparator.resolve_identity_mismatch(
        python_identities=(python.trigger_identity,),
        rust_identities=(rust.trigger_identity,),
        observed_at_ms=3,
    )

    assert len(sink.mismatches) == 1
    assert sink.mismatches[0].python is python
    assert sink.mismatches[0].rust is rust
    assert comparator.mismatched == 1
    assert comparator.finalize(observed_at_ms=4) is False
    assert len(sink.mismatches) == 1


def test_pair_timeout_persists_the_actual_one_sided_trace_and_clears_pending() -> None:
    sink = _Sink()
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)
    python = _trace("python", trigger_identity="trg:orphan")
    comparator.observe(python, observed_at_ms=1)

    comparator.resolve_pair_timeout(
        python_identities=(python.trigger_identity,),
        rust_identities=(),
        observed_at_ms=2,
    )

    assert len(sink.mismatches) == 1
    assert sink.mismatches[0].python is python
    assert sink.mismatches[0].rust is None
    assert comparator.finalize(observed_at_ms=3) is False
    assert len(sink.mismatches) == 1


def test_shadow_exact_mismatch_persists_both_sides_and_does_not_stop_python() -> None:
    mutations = (
        {"purpose": "take_profit"},
        {"quantity": "2.000000000000000001"},
        {"target_identity": "ETH_USDT:short:cycle:42"},
        {
            "allocations": (
                DecisionAllocation(
                    allocation_id=101,
                    installed_at_candidate=True,
                    batch_id=71,
                    planned_quantity="1.000000000000000000",
                    applied_quantity="0.000000000000000000",
                ),
            )
        },
    )
    for mutation in mutations:
        sink = _Sink()
        comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)
        active_python_calls = []

        comparator.observe(_trace("rust"), observed_at_ms=5_000)
        outcome = comparator.observe(
            _trace("python", **mutation), observed_at_ms=5_001
        )
        active_python_calls.append("executed")

        assert outcome == "mismatched"
        assert comparator.promotion_eligible is False
        assert comparator.mismatched == 1
        assert active_python_calls == ["executed"]
        assert len(sink.mismatches) == 1
        mismatch = sink.mismatches[0]
        assert mismatch.python is not None
        assert mismatch.rust is not None
        assert mismatch.python.source == "python"
        assert mismatch.rust.source == "rust"


def test_shadow_rejects_decimal_precision_that_would_round_into_false_match() -> None:
    with pytest.raises(ValueError, match="decision decimal is not exact"):
        _trace("python", quantity="2.0000000000000000001")


def test_shadow_persistence_failure_closes_promotion_without_stopping_observation() -> None:
    class BrokenSink:
        def record_mismatch(self, _mismatch) -> None:
            raise OSError("disk unavailable")

        def record_summary(self, _summary) -> None:
            raise OSError("disk unavailable")

    comparator = ShadowComparator(sink=BrokenSink(), summary_interval_ms=1_000)

    assert comparator.observe(_trace("rust"), observed_at_ms=0) == "pending"
    assert comparator.observe(
        _trace("python", quantity="3"), observed_at_ms=1
    ) == "mismatched"
    assert comparator.persistence_errors == 1
    assert comparator.promotion_eligible is False


def test_shadow_pending_trace_is_ineligible_and_finalize_persists_missing_side() -> None:
    sink = _Sink()
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)

    comparator.observe(_trace("rust"), observed_at_ms=0)

    assert sink.summaries[-1].promotion_eligible is False
    assert comparator.finalize(observed_at_ms=2_000) is False
    assert comparator.promotion_eligible is False
    assert len(sink.mismatches) == 1
    assert sink.mismatches[0].python is None
    assert sink.mismatches[0].rust == _trace("rust")


def test_shadow_checkpoint_coalesces_health_and_never_persists_quotes() -> None:
    sink = _Sink()
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)

    for observed_at_ms in range(0, 2_000, 20):
        comparator.checkpoint(
            observed_at_ms=observed_at_ms,
            event_count=observed_at_ms // 20 + 1,
            buffer_high_water=7,
        )

    assert [item.observed_at_ms for item in sink.summaries] == [0, 1_000]
    assert sink.summaries[-1].event_count == 51
    assert sink.summaries[-1].buffer_high_water == 7
    assert sink.mismatches == []


def test_rust_order_candidate_maps_to_exact_canonical_decision_trace() -> None:
    candidate = OrderCandidate(
        candidate_id="cand:abc",
        trigger_identity="trg:abc123",
        purpose="cross_take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="2",
        reduce_only=True,
        layer_no=4,
        quote_sequence=99,
        quote_received_at=1_786_330_923_000,
        config_version=7,
        position_version=11,
        aggregate_group_version=13,
        aggregate_plan=AggregatePreparationPlan(
            kind="cross_symbol",
            aggregate_group_id=29,
            role="target",
            cycle_id=41,
            side="long",
            leg_id=53,
            allocations=(
                AggregateAllocationDemand(
                    allocation_id=101,
                    installed_at_candidate=True,
                    batch_id=71,
                    planned_quantity="2",
                    applied_quantity="0",
                ),
            ),
        ),
        calculation_evidence=CalculationEvidence(
            trigger_price="1.25",
            bid="99",
            ask="101",
            interval_peak="1.5",
            callback_price="1.25",
            actual_layer=4,
            share="0.05",
            source_value="30",
            target_reference_price="95",
            quantity_before_rounding="1.6",
            quantity_after_rounding="2",
            batch_ids=("71",),
        ),
    )

    trace = decision_trace_from_rust_candidate(candidate)

    assert trace == _trace("rust")


def test_python_cross_symbol_observation_projects_two_exact_rust_legs(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repository = GroupAggregationRepository(database)
    group = repository.upsert_tracking_group(plan(ids))
    source_leg = repository.leg(group.id, "source")
    target_leg = repository.leg(group.id, "target")
    metric = AggregateMetric(
        group_id=group.id,
        group_version=group.version,
        source_pnl_usdt=Decimal("0.0034"),
        target_pnl_usdt=Decimal("-0.00005"),
        combined_pnl_usdt=Decimal("0.00335"),
        source_notional_usdt=group.source_notional_usdt,
        rate=Decimal("1.35"),
        quote_sequence=99,
        observed_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        active_tier=1,
        peak_profit_rate=Decimal("1.5"),
        trigger_profit_rate=Decimal("1.35"),
    )
    source_quote = SimpleNamespace(bid=Decimal("84"), ask=Decimal("85"))
    target_quote = SimpleNamespace(bid=Decimal("99"), ask=Decimal("100"))
    observation = CrossSymbolDecisionObservation(
        group=group,
        metric=metric,
        source_quote=source_quote,
        target_quote=target_quote,
        receive_sequence=99,
        observed_at=metric.observed_at,
    )
    context = PythonShadowContext(
        engine_generation="gen-cross",
        strategy_group_id=ids["group"],
        config_version=3,
        state_version=5,
    )
    position_material = ",".join(
        f"{identity}:1"
        for identity in sorted((ids["ETH_USDT:run"], ids["BTC_USDT:run"]))
    )
    trigger_material = "|".join(
        (
            "gen-cross",
            str(ids["group"]),
            "3",
            "5",
            position_material,
            str(group.version),
            "99",
            f"aggregate:cross_symbol:{group.id}",
            "cross_take_profit",
            "2",
        )
    )
    import hashlib

    trigger_identity = "trg:" + hashlib.sha256(
        trigger_material.encode("ascii")
    ).hexdigest()
    target_batches = (
        ids["BTC_USDT:batch:1"],
        ids["BTC_USDT:batch:2"],
    )
    evidence = DecisionEvidence(
        trigger_price="1.35",
        bid="0",  # replaced independently per leg below
        ask="0",
        interval_peak="1.5",
        callback_price="1.35",
        actual_layer=2,
        share=group.selection_share,
        source_value=group.source_notional_usdt,
        target_reference_price=group.target_reference_price,
        quantity_before_rounding=group.raw_target_quantity,
        quantity_after_rounding=group.target_quantity,
        batch_ids=tuple(
            sorted(
                str(item)
                for item in (
                    group.source_batch_id,
                    *target_batches,
                )
            )
        ),
    )

    traces = decision_traces_from_cross_symbol_observation(
        observation, context, database
    )

    assert traces == (
        DecisionTrace(
            source="python",
            trigger_identity=trigger_identity,
            config_version=3,
            position_version=1,
            aggregate_group_version=group.version,
            leg_identity=(
                f"cross_symbol:{group.id}:source:{source_leg.id}:ETH_USDT:buy"
            ),
            purpose="cross_take_profit",
            contract="ETH_USDT",
            side="buy",
            quantity="2",
            reduce_only=True,
            layer_no=2,
            target_identity=f"ETH_USDT:short:cycle:{group.source_cycle_id}",
            allocations=(
                DecisionAllocation(
                    allocation_id=None,
                    installed_at_candidate=False,
                    batch_id=group.source_batch_id,
                    planned_quantity="2",
                    applied_quantity="0",
                ),
            ),
            evidence=replace(evidence, bid="84", ask="85"),
        ),
        DecisionTrace(
            source="python",
            trigger_identity=trigger_identity,
            config_version=3,
            position_version=1,
            aggregate_group_version=group.version,
            leg_identity=(
                f"cross_symbol:{group.id}:target:{target_leg.id}:BTC_USDT:sell"
            ),
            purpose="cross_take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="2",
            reduce_only=True,
            layer_no=2,
            target_identity=f"BTC_USDT:long:cycle:{group.target_cycle_id}",
            allocations=(
                DecisionAllocation(
                    allocation_id=None,
                    installed_at_candidate=False,
                    batch_id=target_batches[0],
                    planned_quantity="1",
                    applied_quantity="0",
                ),
                DecisionAllocation(
                    allocation_id=None,
                    installed_at_candidate=False,
                    batch_id=target_batches[1],
                    planned_quantity="1",
                    applied_quantity="0",
                ),
            ),
            evidence=replace(evidence, bid="99", ask="100"),
        ),
    )


def test_python_trigger_identity_reproduces_rust_candidate_material_exactly() -> None:
    identity = rust_trigger_identity(
        engine_generation="gen-a",
        strategy_group_id=7,
        config_version=3,
        state_version=5,
        conflict_position_versions=((102, 13), (101, 11)),
        aggregate_version=17,
        receive_sequence=99,
        conflict_identity="aggregate:cross_symbol:29",
        purpose="cross_take_profit",
        layer_no=4,
    )

    assert identity == (
        "trg:79979e2cb35585100fc3bc4aeb597166d648f3a9f3e857a2b90b3d31fe4987b6"
    )


def test_python_trigger_identity_binds_every_rust_material_component() -> None:
    base = {
        "engine_generation": "gen-a",
        "strategy_group_id": 7,
        "config_version": 3,
        "state_version": 5,
        "conflict_position_versions": ((101, 11), (102, 13)),
        "aggregate_version": 17,
        "receive_sequence": 99,
        "conflict_identity": "aggregate:cross_symbol:29",
        "purpose": "cross_take_profit",
        "layer_no": 4,
    }
    expected = rust_trigger_identity(**base)
    mutations = (
        {"engine_generation": "gen-b"},
        {"strategy_group_id": 8},
        {"config_version": 4},
        {"state_version": 6},
        {"conflict_position_versions": ((101, 12), (102, 13))},
        {"aggregate_version": 18},
        {"receive_sequence": 100},
        {"conflict_identity": "aggregate:cross_symbol:30"},
        {"purpose": "take_profit"},
        {"layer_no": 5},
    )

    assert all(
        rust_trigger_identity(**(base | mutation)) != expected
        for mutation in mutations
    )


def test_python_initial_action_reproduces_rust_trace_and_direct_leg_identity() -> None:
    quote = ExecutableQuote(
        contract="SOXL_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        received_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        sequence=99,
        bbo_sequence=99,
    )
    side = SimpleNamespace(side=Side.LONG, active_batches=lambda: ())
    loaded = SimpleNamespace(
        state=SimpleNamespace(
            run_id=101,
            contract="SOXL_USDT",
            sides=(side,),
        ),
        cycle_ids={"long": 201},
        cycle_versions={"long": 19},
        run_version=11,
    )
    decision = ExecutionDecision(
        actions=(
            CreateOrdinaryAction(
                side=Side.LONG,
                quantity=Decimal("1"),
                purpose="initial",
                reduce_only=False,
                layer_no=0,
            ),
        ),
        projections=(),
    )
    batch = PythonDecisionBatch(
        loaded=loaded,
        quote=quote,
        decision=decision,
        trigger_states=(None,),
    )

    traces = decision_traces_from_python_batch(
        batch,
        PythonShadowContext(
            engine_generation="gen-a",
            strategy_group_id=7,
            config_version=3,
            state_version=5,
        ),
    )

    assert traces == (
        DecisionTrace(
            source="python",
            trigger_identity=(
                "trg:b260ccd559911b45c1f2d92732da4be0793a6e8913978c34d632d732f4c83d70"
            ),
            config_version=3,
            position_version=11,
            aggregate_group_version=19,
            leg_identity="cycle:SOXL_USDT:buy",
            purpose="initial",
            contract="SOXL_USDT",
            side="buy",
            quantity="1",
            reduce_only=False,
            layer_no=1,
            target_identity=None,
            allocations=(),
            evidence=DecisionEvidence(
                trigger_price="101",
                bid="99",
                ask="101",
                callback_price="101",
                actual_layer=1,
                quantity_before_rounding="1",
                quantity_after_rounding="1",
            ),
        ),
    )


@pytest.mark.asyncio
async def test_python_trace_uses_real_capture_bbo_sequence_not_mixed_hub_sequence() -> None:
    rows = [json.loads(line) for line in CAPTURE.read_text().splitlines()[:2]]
    hub = LiveMarketHub(
        {"SOXL_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: datetime(2026, 8, 29, tzinfo=timezone.utc),
    )
    quote = None
    for row in rows:
        for event in decode_public_market_message(row["raw"]):
            quote = await hub.publish(event)
    assert quote is not None
    assert quote.sequence == 2
    assert quote.bbo_sequence == 1
    side = SimpleNamespace(side=Side.LONG, active_batches=lambda: ())
    batch = PythonDecisionBatch(
        loaded=SimpleNamespace(
            state=SimpleNamespace(
                run_id=101,
                contract="SOXL_USDT",
                sides=(side,),
            ),
            cycle_ids={"long": 201},
            cycle_versions={"long": 19},
            run_version=11,
        ),
        quote=quote,
        decision=ExecutionDecision(
            actions=(
                CreateOrdinaryAction(
                    Side.LONG, Decimal("1"), "initial", False, 0
                ),
            ),
            projections=(),
        ),
        trigger_states=(None,),
    )

    trace = decision_traces_from_python_batch(
        batch,
        PythonShadowContext("gen-a", 7, 3, 5),
    )[0]

    expected = rust_trigger_identity(
        engine_generation="gen-a",
        strategy_group_id=7,
        config_version=3,
        state_version=5,
        conflict_position_versions=((101, 11),),
        aggregate_version=19,
        receive_sequence=1,
        conflict_identity="cycle:201",
        purpose="initial",
        layer_no=1,
    )
    assert trace.trigger_identity == expected


def test_python_same_symbol_batch_projects_exact_aggregate_legs() -> None:
    group = ActiveCrossAggregateGroup(
        id=7,
        version=13,
        status="active",
        initiator_side=Side.LONG,
        opposite_side=Side.SHORT,
        opposite_layer_count=1,
        total_layer_count=2,
        replan_requested=False,
        selection_share=Decimal("0.5"),
        initiator_quantity=Decimal("2"),
        aggregate_quantity=Decimal("1"),
        net_quantity=Decimal("1"),
        initiator_reference_price=Decimal("100"),
        opposite_reference_quantity=Decimal("1"),
        opposite_reference_price=Decimal("110"),
        virtual_price=Decimal("100"),
        active_tier=4,
        peak_profit_rate=Decimal("5"),
        trigger_price=Decimal("104.5"),
        initiator_allocations=(
            CrossAggregateAllocationView(
                batch_id=401,
                planned_quantity=Decimal("2"),
                applied_quantity=Decimal("1"),
                allocation_id=901,
            ),
        ),
        opposite_allocations=(
            CrossAggregateAllocationView(
                batch_id=402,
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0.25"),
                allocation_id=902,
            ),
        ),
    )
    long = SideExecutionState(side=Side.LONG, cross_aggregate_group=group)
    short = SideExecutionState(side=Side.SHORT)
    loaded = SimpleNamespace(
        state=SimpleNamespace(
            run_id=101,
            contract="SOXL_USDT",
            sides=(long, short),
        ),
        run_version=11,
        cycle_ids={"long": 201, "short": 202},
        cycle_versions={"long": 21, "short": 22},
    )
    quote = ExecutableQuote(
        contract="SOXL_USDT",
        last=Decimal("102"),
        bid=Decimal("102"),
        ask=Decimal("102.01"),
        exchange_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        received_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        sequence=99,
        bbo_sequence=99,
    )
    actions = (
        CreateOrdinaryAction(
            side=Side.LONG,
            quantity=Decimal("1"),
            purpose="cross_take_profit",
            reduce_only=True,
            layer_no=0,
            cross_aggregate_group_id=7,
            cross_aggregate_leg="initiator",
            cross_aggregate_group_version=13,
        ),
        CreateOrdinaryAction(
            side=Side.SHORT,
            quantity=Decimal("0.75"),
            purpose="cross_take_profit",
            reduce_only=True,
            layer_no=0,
            cross_aggregate_group_id=7,
            cross_aggregate_leg="opposite",
            cross_aggregate_group_version=13,
        ),
    )
    decision = ExecutionDecision(actions=actions, projections=())
    context = PythonShadowContext("gen-same", 1, 7, 9)

    traces = decision_traces_from_python_batch(
        PythonDecisionBatch(
            loaded=loaded,
            quote=quote,
            decision=decision,
            trigger_states=(
                SimpleNamespace(trigger_price=Decimal("104.5")),
                SimpleNamespace(trigger_price=Decimal("104.5")),
            ),
        ),
        context,
    )

    assert [trace.leg_identity for trace in traces] == [
        "same_symbol:7:initiator:none:SOXL_USDT:sell",
        "same_symbol:7:opposite:none:SOXL_USDT:buy",
    ]
    assert {trace.trigger_identity for trace in traces} == {
        rust_trigger_identity(
            engine_generation="gen-same",
            strategy_group_id=1,
            config_version=7,
            state_version=9,
            conflict_position_versions=((101, 11),),
            aggregate_version=13,
            receive_sequence=99,
            conflict_identity="aggregate:same_symbol:7",
            purpose="cross_take_profit",
            layer_no=1,
        )
    }
    assert [trace.target_identity for trace in traces] == [
        "SOXL_USDT:long:cycle:201",
        "SOXL_USDT:short:cycle:202",
    ]
    assert [[item.allocation_id for item in trace.allocations] for trace in traces] == [
        [901],
        [902],
    ]
    assert all(trace.evidence.callback_price == "102.000000000000000000" for trace in traces)
    assert all(trace.evidence.batch_ids == ("401", "402") for trace in traces)


def test_database_shadow_sink_persists_only_summary_and_full_mismatch(tmp_path) -> None:
    database = Database(f"sqlite:///{tmp_path / 'shadow.db'}")
    database.create_all()
    sink = DatabaseShadowSink(database=database, strategy_group_id=7)
    comparator = ShadowComparator(sink=sink, summary_interval_ms=1_000)

    comparator.observe(_trace("rust"), observed_at_ms=0)
    comparator.observe(_trace("python", quantity="3"), observed_at_ms=1)
    for observed_at_ms in range(20, 1_000, 20):
        comparator.checkpoint(
            observed_at_ms=observed_at_ms,
            event_count=observed_at_ms // 20,
        )
    comparator.checkpoint(observed_at_ms=1_000, event_count=50)

    with database.session() as session:
        rows = tuple(session.scalars(select(AuditLog).order_by(AuditLog.id)))
    assert [row.event_type for row in rows] == [
        "market_engine.shadow_summary",
        "market_engine.shadow_mismatch",
        "market_engine.shadow_summary",
    ]
    assert '"python"' in rows[1].redacted_detail
    assert '"rust"' in rows[1].redacted_detail
    assert '"2.000000000000000000"' in rows[1].redacted_detail
    assert '"3.000000000000000000"' in rows[1].redacted_detail


def test_queued_shadow_sink_never_waits_for_a_blocked_database_writer() -> None:
    import threading

    entered = threading.Event()
    release = threading.Event()

    class SlowSink(_Sink):
        def record_summary(self, summary) -> None:
            entered.set()
            release.wait()
            super().record_summary(summary)

    queued = QueuedShadowSink(SlowSink(), capacity=2)
    comparator = ShadowComparator(sink=queued, summary_interval_ms=1_000)
    queued.set_failure_callback(comparator.mark_persistence_failure)

    comparator.checkpoint(observed_at_ms=0)

    assert entered.wait(0.2)
    assert comparator.promotion_eligible is True
    release.set()
    assert queued.flush(0.2)
    assert queued.close()
    assert queued.worker_alive is False


def test_queued_shadow_sink_full_disqualifies_without_raising() -> None:
    import threading

    entered = threading.Event()
    release = threading.Event()

    class SlowSink(_Sink):
        def record_summary(self, summary) -> None:
            entered.set()
            release.wait()
            super().record_summary(summary)

    queued = QueuedShadowSink(SlowSink(), capacity=1)
    comparator = ShadowComparator(sink=queued, summary_interval_ms=1)
    queued.set_failure_callback(comparator.mark_persistence_failure)
    comparator.checkpoint(observed_at_ms=0)
    assert entered.wait(0.2)
    comparator.checkpoint(observed_at_ms=1)

    comparator.checkpoint(observed_at_ms=2)

    assert comparator.promotion_eligible is False
    assert comparator.persistence_errors == 1
    release.set()
    assert queued.close()
    assert queued.worker_alive is False


def test_queued_shadow_sink_write_failure_asynchronously_closes_promotion() -> None:
    class BrokenSink(_Sink):
        def record_summary(self, _summary) -> None:
            raise RuntimeError("sqlite locked")

    queued = QueuedShadowSink(BrokenSink(), capacity=2)
    comparator = ShadowComparator(sink=queued, summary_interval_ms=1_000)
    queued.set_failure_callback(comparator.mark_persistence_failure)

    comparator.checkpoint(observed_at_ms=0)

    assert queued.wait_failed(0.2)
    assert comparator.promotion_eligible is False
    assert comparator.persistence_errors == 1
    assert queued.close()
    assert queued.worker_alive is False


def test_runtime_finalize_flushes_final_pending_mismatch_and_stops_sink_thread(
    tmp_path,
) -> None:
    database = Database(f"sqlite:///{tmp_path / 'queued-finalize.db'}")
    database.create_all()
    runtime = MarketEngineShadowRuntime(strategy_group_id=7, database=database)
    runtime.comparator.observe(_trace("python"), observed_at_ms=0)

    assert runtime.finalize() is False

    assert runtime._queued_sink.worker_alive is False
    with database.session() as session:
        rows = tuple(session.scalars(select(AuditLog).order_by(AuditLog.id)))
    mismatches = [
        row for row in rows if row.event_type == "market_engine.shadow_mismatch"
    ]
    assert len(mismatches) == 1
    assert '"python"' in mismatches[0].redacted_detail


def test_runtime_finalize_is_bounded_when_writer_stays_blocked() -> None:
    import threading

    entered = threading.Event()
    release = threading.Event()
    completed = threading.Event()
    result = []

    class SlowSink(_Sink):
        def record_summary(self, summary) -> None:
            entered.set()
            release.wait()
            super().record_summary(summary)

    queued = QueuedShadowSink(SlowSink(), capacity=4)
    runtime = MarketEngineShadowRuntime(strategy_group_id=7, sink=queued)
    runtime.comparator.checkpoint(observed_at_ms=0)
    assert entered.wait(0.2)

    def finalize() -> None:
        result.append(runtime.finalize())
        completed.set()

    thread = threading.Thread(target=finalize)
    thread.start()
    assert completed.wait(0.7)
    assert result == [False]
    assert runtime.comparator.promotion_eligible is False
    release.set()
    assert queued.close(0.3)
    thread.join(0.2)
    assert queued.worker_alive is False


def test_live_shadow_runtime_pairs_real_rust_candidate_with_python_pre_execute_batch() -> None:
    sink = _Sink()
    runtime = MarketEngineShadowRuntime(
        strategy_group_id=7,
        sink=sink,
        clock_ms=iter((0, 1, 2)).__next__,
    )
    runtime.install_snapshot(
        SimpleNamespace(
            engine_generation="gen-a",
            strategy_group_id=7,
            config_version=3,
            state_version=5,
        )
    )
    quote = ExecutableQuote(
        contract="SOXL_USDT",
        last=Decimal("100"),
        bid=Decimal("99"),
        ask=Decimal("101"),
        exchange_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        received_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
        sequence=99,
        bbo_sequence=99,
    )
    side = SimpleNamespace(side=Side.LONG, active_batches=lambda: ())
    loaded = SimpleNamespace(
        state=SimpleNamespace(
            run_id=101,
            contract="SOXL_USDT",
            sides=(side,),
        ),
        cycle_ids={"long": 201},
        cycle_versions={"long": 19},
        run_version=11,
    )
    python_batch = PythonDecisionBatch(
        loaded=loaded,
        quote=quote,
        decision=ExecutionDecision(
            actions=(
                CreateOrdinaryAction(
                    Side.LONG, Decimal("1"), "initial", False, 0
                ),
            ),
            projections=(),
        ),
        trigger_states=(None,),
    )
    rust_candidate = OrderCandidate(
        candidate_id="cand:initial",
        trigger_identity=(
            "trg:b260ccd559911b45c1f2d92732da4be0793a6e8913978c34d632d732f4c83d70"
        ),
        purpose="initial",
        contract="SOXL_USDT",
        side="buy",
        quantity="1",
        reduce_only=False,
        layer_no=1,
        quote_sequence=99,
        quote_received_at=1_786_330_923_000,
        config_version=3,
        position_version=11,
        aggregate_group_version=19,
        aggregate_plan=None,
        calculation_evidence=CalculationEvidence(
            trigger_price="101",
            bid="99",
            ask="101",
            callback_price="101",
            actual_layer=1,
            quantity_before_rounding="1",
            quantity_after_rounding="1",
        ),
    )

    runtime.observe_rust_frame(
        SimpleNamespace(
            message_type="order_candidate",
            order_candidate=rust_candidate,
        )
    )
    assert runtime.python_trigger_identities(python_batch) == (
        rust_candidate.trigger_identity,
    )
    runtime.observe_python_batch(python_batch)

    assert sink.summaries[-1].engine_generation == "gen-a"
    assert runtime.comparator.matched == 1
    assert runtime.comparator.mismatched == 0
    assert runtime.comparator.promotion_eligible is True


def test_live_shadow_runtime_transform_error_disqualifies_without_raising() -> None:
    sink = _Sink()
    runtime = MarketEngineShadowRuntime(
        strategy_group_id=7,
        sink=sink,
        clock_ms=lambda: 0,
    )

    runtime.observe_rust_frame(
        SimpleNamespace(message_type="order_candidate", order_candidate=None)
    )

    assert runtime.comparator.promotion_eligible is False
    assert runtime.comparator.mismatched == 1
    assert len(sink.mismatches) == 1
