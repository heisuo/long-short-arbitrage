from __future__ import annotations

from dataclasses import asdict, replace
import pytest
import json

from app.services.market_engine_protocol import (
    AggregateAllocationDemand,
    AggregatePreparationPlan,
    AggregateAllocationFillProof,
    AggregateBatchActivePostProof,
    AggregateBatchFillProof,
    AggregateBatchConsumedPostProof,
    AggregateFillTransitionProof,
    AggregateLegFillProof,
    AggregateQuantityLockFillProof,
    AggregateRootExpectation,
    CandidatePrepared,
    CandidatePreparedAccepted,
    CalculationEvidence,
    CrossSymbolTransitionRequest,
    FrameHeader,
    FillAccepted,
    OrderCandidate,
    PositionVersionExpectation,
    PreparedAggregateAllocationBinding,
    RecoveryRequired,
    ResnapshotRequest,
    TransitionSourceIdentity,
    TransitionTargetIdentity,
    decode_engine_frame,
    candidate_prepared,
    candidate_prepared_accepted,
    decode_client_frame,
    encode_frame,
    fill_accepted,
    order_candidate,
    recovery_required,
    resnapshot_required,
    validate_aggregate_fill_transition_proof,
    FrameTracker,
)


PYTHON_ORDER_CANDIDATE_BODY = (
    b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,'
    b'"message_id":"123e4567-e89b-12d3-a456-426614174000",'
    b'"sent_at":1786330923123,"type":"order_candidate","payload":'
    b'{"candidate_id":"cand-7","trigger_identity":"trigger-7",'
    b'"purpose":"entry","contract":"BTC_USDT","side":"buy",'
    b'"quantity":"1.250000000000000000","reduce_only":false,'
    b'"layer_no":2,"quote_sequence":17,"quote_received_at":1786330923123,'
    b'"config_version":4,"position_version":8,"aggregate_group_version":3,'
    b'"aggregate_plan":null,"cancel_managed_order_id":null,'
    b'"calculation_evidence":{"trigger_price":"101.000000000000000000",'
    b'"bid":"100.000000000000000000","ask":"101.000000000000000000",'
    b'"batch_ids":["batch-1"]}}}'
)

PYTHON_RECOVERY_REQUIRED_BODY = (
    b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,'
    b'"message_id":"123e4567-e89b-12d3-a456-426614174002",'
    b'"sent_at":1786330923125,"type":"recovery_required","payload":'
    b'{"request_id":"recovery:batch-7","reason":"private_event_recovery",'
    b'"engine_generation":"gen-1","strategy_group_id":7,'
    b'"expected_config_version":4,"expected_state_version":9}}'
)


def test_order_candidate_golden_frame_is_length_prefixed_and_decimal_safe() -> None:
    candidate = OrderCandidate(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        purpose="entry",
        contract="BTC_USDT",
        side="buy",
        quantity="1.250000000000000000",
        reduce_only=False,
        layer_no=2,
        quote_sequence=17,
        quote_received_at=1_786_330_923_123,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
            batch_ids=("batch-1",),
        ),
    )
    encoded = encode_frame(
        order_candidate(
            FrameHeader(
                protocol_version=1,
                engine_generation="gen-1",
                strategy_group_id=7,
                message_id="123e4567-e89b-12d3-a456-426614174000",
                sent_at=1_786_330_923_123,
            ),
            candidate,
        )
    )

    assert int.from_bytes(encoded[:4], "big") == len(encoded) - 4
    assert b'"quantity":"1.250000000000000000"' in encoded
    assert encoded[4:] == PYTHON_ORDER_CANDIDATE_BODY
    assert decode_engine_frame(encoded[4:]).candidate_id == "cand-7"


def test_recovery_required_matches_rust_and_binds_exact_recovery_floors() -> None:
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=7,
        message_id="123e4567-e89b-12d3-a456-426614174002",
        sent_at=1_786_330_923_125,
    )
    required = RecoveryRequired(
        request_id="recovery:batch-7",
        reason="private_event_recovery",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
    )

    encoded = encode_frame(recovery_required(header, required))

    assert encoded[4:] == PYTHON_RECOVERY_REQUIRED_BODY
    assert decode_client_frame(encoded[4:]).payload == json.loads(
        PYTHON_RECOVERY_REQUIRED_BODY
    )["payload"]
    with pytest.raises(ValueError):
        recovery_required(header, replace(required, reason="version_gap"))
    with pytest.raises(ValueError):
        recovery_required(header, replace(required, expected_state_version=0))
    with pytest.raises(ValueError):
        recovery_required(
            replace(header, engine_generation="gen-2"),
            required,
        )


def test_candidate_prepared_binds_persisted_allocation_and_matches_rust() -> None:
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=7,
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=1_786_330_923_123,
    )
    prepared = CandidatePrepared(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        intent_id="intent-7",
        aggregate_allocations=(
            PreparedAggregateAllocationBinding(
                allocation_id=1001,
                kind="cross_symbol",
                aggregate_group_id=31,
                candidate_id="cand-7",
                trigger_identity="trigger-7",
                role="source",
                batch_id=401,
                intent_id="intent-7",
            ),
        ),
    )
    encoded = encode_frame(candidate_prepared(header, prepared))
    expected = (
        b'{"protocol_version":1,"engine_generation":"gen-1",'
        b'"strategy_group_id":7,'
        b'"message_id":"123e4567-e89b-12d3-a456-426614174000",'
        b'"sent_at":1786330923123,"type":"candidate_prepared","payload":'
        b'{"candidate_id":"cand-7","trigger_identity":"trigger-7",'
        b'"intent_id":"intent-7","aggregate_allocations":'
        b'[{"allocation_id":1001,"kind":"cross_symbol",'
        b'"aggregate_group_id":31,"candidate_id":"cand-7",'
        b'"trigger_identity":"trigger-7","role":"source",'
        b'"batch_id":401,"intent_id":"intent-7"}]}}'
    )
    assert encoded[4:] == expected
    assert decode_client_frame(encoded[4:]).payload == json.loads(expected)["payload"]

    direct = replace(prepared, aggregate_allocations=())
    assert decode_client_frame(encode_frame(candidate_prepared(header, direct))[4:])
    with pytest.raises(ValueError):
        candidate_prepared(
            header,
            replace(
                prepared,
                aggregate_allocations=(
                    replace(
                        prepared.aggregate_allocations[0],
                        candidate_id="cand-other",
                    ),
                ),
            ),
        )


def test_order_candidate_round_trips_rust_frozen_aggregate_preparation_plan() -> None:
    plan = AggregatePreparationPlan(
        kind="cross_symbol",
        aggregate_group_id=31,
        role="source",
        cycle_id=201,
        side="long",
        leg_id=301,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=None,
                installed_at_candidate=False,
                batch_id=401,
                planned_quantity="2.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
            AggregateAllocationDemand(
                allocation_id=1002,
                installed_at_candidate=True,
                batch_id=402,
                planned_quantity="1.000000000000000000",
                applied_quantity="0.250000000000000000",
            ),
        ),
    )
    candidate = OrderCandidate(
        candidate_id="cand-aggregate",
        trigger_identity="trigger-aggregate",
        purpose="cross_take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="2.750000000000000000",
        reduce_only=True,
        layer_no=2,
        quote_sequence=17,
        quote_received_at=1_786_330_923_123,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
            batch_ids=("401", "402"),
        ),
        aggregate_plan=plan,
    )

    decoded = decode_engine_frame(
        encode_frame(
            order_candidate(
                FrameHeader(
                    protocol_version=1,
                    engine_generation="gen-1",
                    strategy_group_id=7,
                    message_id="123e4567-e89b-12d3-a456-426614174010",
                    sent_at=1_786_330_923_123,
                ),
                candidate,
            )
        )[4:]
    )

    assert decoded.order_candidate == candidate
    with pytest.raises(ValueError):
        encode_frame(
            order_candidate(
                decoded.header,
                replace(
                    candidate,
                    aggregate_plan=replace(
                        plan,
                        allocations=(
                            replace(
                                plan.allocations[0],
                                installed_at_candidate=True,
                            ),
                        ),
                    ),
                ),
            )
        )


def test_aggregate_plan_may_bind_one_leg_while_evidence_names_full_scope() -> None:
    plan = AggregatePreparationPlan(
        kind="cross_symbol",
        aggregate_group_id=31,
        role="source",
        cycle_id=201,
        side="short",
        leg_id=301,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=None,
                installed_at_candidate=False,
                batch_id=401,
                planned_quantity="2.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
    )
    candidate = OrderCandidate(
        candidate_id="cand-full-scope",
        trigger_identity="trigger-full-scope",
        purpose="cross_take_profit",
        contract="ETH_USDT",
        side="buy",
        quantity="2.000000000000000000",
        reduce_only=True,
        layer_no=2,
        quote_sequence=17,
        quote_received_at=1_786_330_923_123,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
            batch_ids=("401", "402", "403"),
        ),
        aggregate_plan=plan,
    )

    decoded = decode_engine_frame(
        encode_frame(
            order_candidate(
                FrameHeader(
                    protocol_version=1,
                    engine_generation="gen-1",
                    strategy_group_id=7,
                    message_id="123e4567-e89b-12d3-a456-426614174011",
                    sent_at=1_786_330_923_123,
                ),
                candidate,
            )
        )[4:]
    )

    assert decoded.order_candidate == candidate


def test_candidate_prepared_accepted_echoes_the_exact_ordered_request_binding() -> None:
    allocation = PreparedAggregateAllocationBinding(
        allocation_id=1001,
        kind="cross_symbol",
        aggregate_group_id=31,
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        role="source",
        batch_id=401,
        intent_id="intent-7",
    )
    accepted = CandidatePreparedAccepted(
        request_message_id="123e4567-e89b-12d3-a456-426614174000",
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        intent_id="intent-7",
        aggregate_allocations=(allocation,),
    )
    frame = candidate_prepared_accepted(
        FrameHeader(
            protocol_version=1,
            engine_generation="gen-1",
            strategy_group_id=7,
            message_id="123e4567-e89b-12d3-a456-426614174001",
            sent_at=1_786_330_923_124,
        ),
        accepted,
    )

    decoded = decode_engine_frame(encode_frame(frame)[4:])

    assert decoded.candidate_prepared_accepted == accepted
    assert decoded.payload["aggregate_allocations"][0]["allocation_id"] == 1001
    with pytest.raises(ValueError):
        candidate_prepared_accepted(
            frame.header,
            replace(accepted, request_message_id="not-a-uuid"),
        )


def test_fill_accepted_echoes_exact_request_outcome_and_committed_versions() -> None:
    accepted = FillAccepted(
        request_message_id="123e4567-e89b-12d3-a456-426614174000",
        candidate_id="cand-7",
        intent_id="intent-7",
        outcome_identity="order:51:cumulative:3",
        post_position_version=9,
        post_state_version=10,
    )
    frame = fill_accepted(
        FrameHeader(
            protocol_version=1,
            engine_generation="gen-1",
            strategy_group_id=7,
            message_id="123e4567-e89b-12d3-a456-426614174002",
            sent_at=1_786_330_923_125,
        ),
        accepted,
    )

    decoded = decode_engine_frame(encode_frame(frame)[4:])

    assert decoded.fill_accepted == accepted
    with pytest.raises(ValueError):
        fill_accepted(
            frame.header,
            replace(accepted, request_message_id="not-a-uuid"),
        )
    with pytest.raises(ValueError):
        fill_accepted(
            frame.header,
            replace(accepted, post_position_version=0),
        )


def test_protocol_rejects_duplicate_keys_floats_bad_ids_and_unknown_types() -> None:
    invalid_bodies = (
        b'{"protocol_version":1,"protocol_version":1}',
        b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"bad","sent_at":1,"type":"engine_ready","payload":{}}',
        b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1,"type":"not_a_message","payload":{}}',
        b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1,"type":"order_candidate","payload":{"candidate_id":"cand-7","trigger_identity":"trigger-7","purpose":"entry","contract":"BTC_USDT","side":"buy","quantity":1.25,"reduce_only":false,"layer_no":2,"quote_sequence":17,"quote_received_at":1,"config_version":4,"position_version":8,"aggregate_group_version":3,"calculation_evidence":{"trigger_price":"1.000000000000000000","bid":"1.000000000000000000","ask":"1.000000000000000000","batch_ids":[]}}}',
    )

    for body in invalid_bodies:
        try:
            decode_engine_frame(body)
        except ValueError:
            continue
        raise AssertionError(f"accepted invalid protocol body: {body!r}")


def test_encoder_rejects_floats_in_decimal_fields() -> None:
    candidate = OrderCandidate(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        purpose="entry",
        contract="BTC_USDT",
        side="buy",
        quantity=1.25,  # type: ignore[arg-type]
        reduce_only=False,
        layer_no=2,
        quote_sequence=17,
        quote_received_at=1,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="1.000000000000000000",
            bid="1.000000000000000000",
            ask="1.000000000000000000",
        ),
    )

    with pytest.raises(ValueError):
        encode_frame(
            order_candidate(
                FrameHeader(
                    1,
                    "gen-1",
                    7,
                    "123e4567-e89b-12d3-a456-426614174000",
                    1,
                ),
                candidate,
            )
        )


def test_protocol_boundary_and_tracker_guards() -> None:
    body = PYTHON_ORDER_CANDIDATE_BODY
    for invalid in (body + b" ", body.replace(b'"cand-7"', b'"bad id"'), body.replace(b'"buy"', b'"hold"'), body.replace(b'"BTC_USDT"', b'"bad"'), body.replace(b'"batch-1"', b'"bad id"'), body.replace(b'"layer_no":2', b'"layer_no":0'), body.replace(b'"quote_sequence":17', b'"quote_sequence":0'), body.replace(b'"strategy_group_id":7', b'"strategy_group_id":18446744073709551616'), body.replace(b'"ask":"101.000000000000000000"', b'"ask":NaN')):
        with pytest.raises(ValueError): decode_engine_frame(invalid)
    tracker = FrameTracker()
    tracker.observe_payload(json.loads(body))
    with pytest.raises(ValueError): tracker.observe_payload(json.loads(body.replace(b'"config_version":4', b'"config_version":3')))


def test_tracker_rolls_back_mixed_version_frame() -> None:
    tracker = FrameTracker()
    tracker.observe_payload({"config_version": 4, "position_version": 8})
    with pytest.raises(ValueError):
        tracker.observe_payload({"config_version": 5, "position_version": 7})
    tracker.observe_payload({"config_version": 4, "position_version": 8})


def _snapshot_version_probe(symbols, dependencies=()):
    return {
        "type": "state_snapshot",
        "config_version": 4,
        "payload": {
            "state_version": 9,
            "symbols": list(symbols),
            "aggregate_dependencies": list(dependencies),
        },
    }


def test_snapshot_tracker_uses_record_identity_across_reorder_add_and_remove() -> None:
    tracker = FrameTracker()
    tracker.observe_payload(
        _snapshot_version_probe(
            ({"id": 1, "version": 10}, {"id": 2, "version": 20})
        )
    )

    tracker.observe_payload(
        _snapshot_version_probe(
            (
                {"id": 3, "version": 1},
                {"id": 2, "version": 21},
                {"id": 1, "version": 11},
            )
        )
    )
    tracker.observe_payload(
        _snapshot_version_probe(({"id": 1, "version": 12},))
    )


def test_snapshot_tracker_cannot_hide_record_rollback_behind_addition() -> None:
    tracker = FrameTracker()
    tracker.observe_payload(
        _snapshot_version_probe(({"id": 1, "version": 10},))
    )

    with pytest.raises(ValueError, match="non-monotonic"):
        tracker.observe_payload(
            _snapshot_version_probe(
                ({"id": 2, "version": 11}, {"id": 1, "version": 9})
            )
        )


def test_snapshot_tracker_keys_dependencies_by_kind_and_id() -> None:
    tracker = FrameTracker()
    tracker.observe_payload(
        _snapshot_version_probe(
            (),
            (
                {"kind": "same_symbol", "id": 1, "version": 8},
                {"kind": "cross_symbol", "id": 1, "version": 3},
            ),
        )
    )
    tracker.observe_payload(
        _snapshot_version_probe(
            (),
            (
                {"kind": "cross_symbol", "id": 1, "version": 4},
                {"kind": "same_symbol", "id": 1, "version": 9},
            ),
        )
    )

    with pytest.raises(ValueError, match="non-monotonic"):
        tracker.observe_payload(
            _snapshot_version_probe(
                (),
                (
                    {"kind": "same_symbol", "id": 1, "version": 8},
                    {"kind": "cross_symbol", "id": 1, "version": 5},
                ),
            )
        )


def test_resnapshot_required_payload_is_typed_strict_and_header_bound() -> None:
    body = (
        b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,'
        b'"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,'
        b'"type":"resnapshot_required","payload":{"request_id":"rs:abc",'
        b'"reason":"version_gap","engine_generation":"gen-1","strategy_group_id":7,'
        b'"expected_config_version":4,"expected_state_version":9,'
        b'"aggregate":null,"transition":null}}'
    )
    frame = decode_engine_frame(body)
    assert isinstance(frame.resnapshot_request, ResnapshotRequest)
    assert frame.resnapshot_request.reason == "version_gap"
    assert frame.resnapshot_request.expected_state_version == 9

    with pytest.raises(ValueError):
        decode_engine_frame(
            body.replace(b'"transition":null', b'"transition":null,"extra":1')
        )
    with pytest.raises(ValueError):
        decode_engine_frame(
            body.replace(
                b'"engine_generation":"gen-1"',
                b'"engine_generation":"gen-2"',
                1,
            )
        )


def test_public_ws_reconnect_resnapshot_reason_is_shared_with_rust() -> None:
    body = (
        b'{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,'
        b'"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,'
        b'"type":"resnapshot_required","payload":{"request_id":"rs:ws:abc",'
        b'"reason":"public_ws_reconnect","engine_generation":"gen-1","strategy_group_id":7,'
        b'"expected_config_version":4,"expected_state_version":9,'
        b'"aggregate":null,"transition":null}}'
    )

    frame = decode_engine_frame(body)

    assert frame.resnapshot_request is not None
    assert frame.resnapshot_request.reason == "public_ws_reconnect"


def test_resnapshot_required_factory_round_trips_the_typed_request() -> None:
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=7,
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=1_786_330_923_123,
    )
    request = ResnapshotRequest(
        request_id="rs:abc",
        reason="version_gap",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=None,
        transition=None,
    )

    encoded = encode_frame(resnapshot_required(header, request))
    decoded = decode_engine_frame(encoded[4:])

    assert decoded.resnapshot_request == request
    with pytest.raises(ValueError, match="identity conflicts"):
        resnapshot_required(
            FrameHeader(
                protocol_version=1,
                engine_generation="other-generation",
                strategy_group_id=7,
                message_id="123e4567-e89b-12d3-a456-426614174000",
                sent_at=1_786_330_923_123,
            ),
            request,
        )


def test_cross_symbol_transition_request_round_trips_without_recomputation() -> None:
    transition = CrossSymbolTransitionRequest(
        expected_selection_version=3,
        expected_target_reference_version=5,
        expected_position_versions=(
            PositionVersionExpectation(position_id=101, position_version=7),
            PositionVersionExpectation(position_id=103, position_version=11),
        ),
        source=TransitionSourceIdentity(
            symbol_id=1,
            run_id=101,
            cycle_id=201,
            batch_id=401,
            contract="SOXL_USDT",
            side="long",
        ),
        old_target=TransitionTargetIdentity(
            symbol_id=2,
            cycle_id=202,
            contract="BTC_USDT",
            side="long",
        ),
        proposed_target=TransitionTargetIdentity(
            symbol_id=3,
            cycle_id=203,
            contract="SOL_USDT",
            side="long",
        ),
        proposed_target_reference_version=8,
        candidate_digest="12c8ae98b84337f5216d783d482e74b75af12366095ca204ed8ee51e5998f542",
        selection_seed=1,
        candidate_material="BTC_USDT:long|SOL_USDT:long",
        real_loss_layers=3,
        selection_share="0.166666666666666667",
        source_quantity="1.000000000000000000",
        source_contract_multiplier="1.000000000000000000",
        source_entry_price="100.000000000000000000",
        source_notional_usdt="100.000000000000000000",
        target_reference_quantity="50.000000000000000000",
        target_reference_price="90.000000000000000000",
        target_contract_multiplier="0.010000000000000000",
        raw_target_quantity="18.518518518518518519",
        target_quantity="19.000000000000000000",
        quote_sequence=77,
        quote_received_at=1234,
        fallback_mode="cross_symbol",
    )
    request = ResnapshotRequest(
        request_id="rs:transition",
        reason="cross_symbol_transition",
        engine_generation="gen-1",
        strategy_group_id=7,
        expected_config_version=4,
        expected_state_version=9,
        aggregate=AggregateRootExpectation(
            kind="cross_symbol", id=31, version=6, status="tracking"
        ),
        transition=transition,
    )
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=7,
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=1_786_330_923_123,
    )

    encoded = encode_frame(resnapshot_required(header, request))

    assert decode_engine_frame(encoded[4:]).resnapshot_request == request


def test_aggregate_fill_transition_proof_is_strict_and_rust_symmetric() -> None:
    with pytest.raises(TypeError):
        AggregateBatchActivePostProof(outcome="active")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        AggregateBatchConsumedPostProof(outcome="consumed")  # type: ignore[call-arg]

    proof = AggregateFillTransitionProof(
        kind="cross_symbol",
        aggregate_group_id=7,
        expected_root_version=1,
        outcome="terminal",
        leg="source",
        cycle_id=201,
        cycle_version_before=1,
        cycle_version=2,
        position_id=101,
        position_version_before=1,
        position_version=2,
        position_size_before="1.000000000000000000",
        position_size_after="0.000000000000000000",
        position_average_price_before="100.000000000000000000",
        position_average_price_after=None,
        actual_fill_quantity="1.000000000000000000",
        leg_fill=AggregateLegFillProof(
            leg_id=801,
            version_before=1,
            version_after=2,
            planned_quantity="1.000000000000000000",
            filled_quantity_before="0.000000000000000000",
            filled_quantity_after="1.000000000000000000",
        ),
        allocation_fills=(
            AggregateAllocationFillProof(
                allocation_id=1001,
                leg_id=801,
                batch_id=401,
                applied_quantity_before="0.000000000000000000",
                applied_quantity_after="1.000000000000000000",
            ),
        ),
        quantity_lock_fill=AggregateQuantityLockFillProof(
            lock_id=901,
            version_before=0,
            version_after=1,
            quantity="1.000000000000000000",
            consumed_quantity_before="0.000000000000000000",
            consumed_quantity_after="1.000000000000000000",
        ),
        batch_fills=(
            AggregateBatchFillProof(
                batch_id=401,
                cycle_id=201,
                sequence_no=1,
                remaining_quantity_before="1.000000000000000000",
                remaining_quantity_after="0.000000000000000000",
                average_price_before="100.000000000000000000",
                after=AggregateBatchConsumedPostProof(
                    outcome="consumed",
                    average_price_after=None,
                ),
            ),
        ),
    )
    validate_aggregate_fill_transition_proof(proof)
    assert json.dumps(
        asdict(proof.batch_fills[0]), separators=(",", ":")
    ).encode() == (
        b'{"batch_id":401,"cycle_id":201,"sequence_no":1,'
        b'"remaining_quantity_before":"1.000000000000000000",'
        b'"remaining_quantity_after":"0.000000000000000000",'
        b'"average_price_before":"100.000000000000000000",'
        b'"after":{"outcome":"consumed","average_price_after":null}}'
    )

    with pytest.raises(ValueError, match="incomplete"):
        validate_aggregate_fill_transition_proof(replace(proof, quantity_lock_fill=None))
    with pytest.raises(ValueError):
        validate_aggregate_fill_transition_proof(
            replace(proof, actual_fill_quantity="1")
        )
    with pytest.raises(ValueError, match="batch"):
        validate_aggregate_fill_transition_proof(
            replace(
                proof,
                batch_fills=(
                    replace(
                        proof.batch_fills[0],
                        remaining_quantity_after="0.500000000000000000",
                        after=AggregateBatchActivePostProof(
                            outcome="active",
                            average_price_after="101.000000000000000000",
                        ),
                    ),
                ),
                actual_fill_quantity="0.500000000000000000",
                position_size_after="0.500000000000000000",
                position_average_price_after="100.000000000000000000",
                leg_fill=replace(
                    proof.leg_fill,
                    filled_quantity_after="0.500000000000000000",
                ),
                quantity_lock_fill=replace(
                    proof.quantity_lock_fill,
                    consumed_quantity_after="0.500000000000000000",
                ),
                allocation_fills=(
                    replace(
                        proof.allocation_fills[0],
                        applied_quantity_after="0.500000000000000000",
                    ),
                ),
            )
        )
