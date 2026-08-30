use market_engine::{
    Fixed18,
    protocol::{
        AggregateAllocationDemand, AggregateBatchFillProof, AggregateBatchPostStateProof,
        AggregatePreparationPlan, CalculationEvidence, CandidatePrepared,
        CandidatePreparedAccepted, ClientFrame, ClientMessage, EngineFrame, EngineMessage,
        FillAccepted, FrameHeader, FrameTracker, OrderCandidate,
        PreparedAggregateAllocationBinding, RecoveryRequired, ResnapshotRequest, decode_frame,
        encode_frame,
    },
};

const PYTHON_ORDER_CANDIDATE_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,"type":"order_candidate","payload":{"candidate_id":"cand-7","trigger_identity":"trigger-7","purpose":"entry","contract":"BTC_USDT","side":"buy","quantity":"1.250000000000000000","reduce_only":false,"layer_no":2,"quote_sequence":17,"quote_received_at":1786330923123,"config_version":4,"position_version":8,"aggregate_group_version":3,"aggregate_plan":null,"cancel_managed_order_id":null,"calculation_evidence":{"trigger_price":"101.000000000000000000","bid":"100.000000000000000000","ask":"101.000000000000000000","batch_ids":["batch-1"]}}}"#;
const PYTHON_CANDIDATE_PREPARED_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,"type":"candidate_prepared","payload":{"candidate_id":"cand-7","trigger_identity":"trigger-7","intent_id":"intent-7","aggregate_allocations":[{"allocation_id":1001,"kind":"cross_symbol","aggregate_group_id":31,"candidate_id":"cand-7","trigger_identity":"trigger-7","role":"source","batch_id":401,"intent_id":"intent-7"}]}}"#;
const PYTHON_CANDIDATE_PREPARED_ACCEPTED_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174001","sent_at":1786330923124,"type":"candidate_prepared_accepted","payload":{"request_message_id":"123e4567-e89b-12d3-a456-426614174000","candidate_id":"cand-7","trigger_identity":"trigger-7","intent_id":"intent-7","aggregate_allocations":[{"allocation_id":1001,"kind":"cross_symbol","aggregate_group_id":31,"candidate_id":"cand-7","trigger_identity":"trigger-7","role":"source","batch_id":401,"intent_id":"intent-7"}]}}"#;
const PYTHON_FILL_ACCEPTED_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174002","sent_at":1786330923125,"type":"fill_accepted","payload":{"request_message_id":"123e4567-e89b-12d3-a456-426614174000","candidate_id":"cand-7","intent_id":"intent-7","outcome_identity":"order:51:cumulative:3","post_position_version":9,"post_state_version":10}}"#;
const PYTHON_RECOVERY_REQUIRED_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174002","sent_at":1786330923125,"type":"recovery_required","payload":{"request_id":"recovery:batch-7","reason":"private_event_recovery","engine_generation":"gen-1","strategy_group_id":7,"expected_config_version":4,"expected_state_version":9}}"#;

#[test]
fn python_order_candidate_fixture_decodes_exactly() {
    let frame: EngineFrame = decode_frame(PYTHON_ORDER_CANDIDATE_BODY).unwrap();

    assert_eq!(
        frame.order_candidate().quantity.to_string(),
        "1.250000000000000000"
    );
    assert_eq!(frame.order_candidate().candidate_id, "cand-7");
}

#[test]
fn strict_candidate_validation_and_tracker_are_atomic() {
    for (name, replacement) in [
        (
            "leading identifier punctuation",
            (br#""cand-7""# as &[u8], br#""-cand""# as &[u8]),
        ),
        ("short contract", (br#""BTC_USDT""#, br#""A_USDT""#)),
        (
            "long contract",
            (br#""BTC_USDT""#, br#""BTC_ABCDEFGHIJKLMNOPQRSTU""#),
        ),
        (
            "leading batch punctuation",
            (br#""batch-1""#, br#"".batch""#),
        ),
        ("side", (br#""buy""#, br#""hold""#)),
        ("layer", (br#""layer_no":2,""#, br#""layer_no":0,""#)),
    ] {
        let body = std::str::from_utf8(PYTHON_ORDER_CANDIDATE_BODY)
            .unwrap()
            .replacen(
                std::str::from_utf8(replacement.0).unwrap(),
                std::str::from_utf8(replacement.1).unwrap(),
                1,
            );
        assert!(
            decode_frame::<EngineFrame>(body.as_bytes()).is_err(),
            "{name}"
        );
    }
    assert!(decode_frame::<EngineFrame>(&[PYTHON_ORDER_CANDIDATE_BODY, b" "].concat()).is_err());
    assert!(encode_frame(&serde_json::json!({"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1,"type":"unknown","payload":{}})).is_err());
    let mut tracker = FrameTracker::default();
    let valid =
        serde_json::json!({"config_version": 4, "position_version": 8, "quote_sequence": 17});
    let mixed =
        serde_json::json!({"config_version": 5, "position_version": 7, "quote_sequence": 18});
    tracker.observe(&valid).unwrap();
    assert!(tracker.observe(&mixed).is_err());
    tracker.observe(&valid).unwrap();
}

#[test]
fn optional_health_sequence_may_be_null_but_not_zero_or_text() {
    let health = |sequence: serde_json::Value| {
        serde_json::json!({
            "protocol_version": 1,
            "engine_generation": "gen-1",
            "strategy_group_id": 7,
            "message_id": "123e4567-e89b-12d3-a456-426614174000",
            "sent_at": 1_786_330_923_123_u64,
            "type": "engine_health",
            "payload": {"last_evaluated_sequence": sequence}
        })
    };

    assert!(encode_frame(&health(serde_json::Value::Null)).is_ok());
    assert!(encode_frame(&health(serde_json::json!(17))).is_ok());
    assert!(encode_frame(&health(serde_json::json!(0))).is_err());
    assert!(encode_frame(&health(serde_json::json!("17"))).is_err());
}

#[test]
fn rust_order_candidate_encoding_matches_python_golden_body() {
    let frame = EngineFrame {
        header: FrameHeader {
            protocol_version: 1,
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 7,
            message_id: "123e4567-e89b-12d3-a456-426614174000".to_owned(),
            sent_at: 1_786_330_923_123,
        },
        message: EngineMessage::OrderCandidate(Box::new(OrderCandidate {
            candidate_id: "cand-7".to_owned(),
            trigger_identity: "trigger-7".to_owned(),
            purpose: "entry".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "buy".to_owned(),
            quantity: Fixed18::parse("1.250000000000000000").unwrap(),
            reduce_only: false,
            layer_no: 2,
            quote_sequence: 17,
            quote_received_at: 1_786_330_923_123,
            config_version: 4,
            position_version: 8,
            aggregate_group_version: 3,
            aggregate_plan: None,
            cancel_managed_order_id: None,
            calculation_evidence: CalculationEvidence {
                trigger_price: Fixed18::parse("101.000000000000000000").unwrap(),
                bid: Fixed18::parse("100.000000000000000000").unwrap(),
                ask: Fixed18::parse("101.000000000000000000").unwrap(),
                interval_peak: None,
                callback_price: None,
                actual_layer: None,
                share: None,
                source_value: None,
                target_reference_price: None,
                quantity_before_rounding: None,
                quantity_after_rounding: None,
                batch_ids: vec!["batch-1".to_owned()],
            },
        })),
    };

    let encoded = encode_frame(&frame).unwrap();
    assert_eq!(&encoded[4..], PYTHON_ORDER_CANDIDATE_BODY);
}

#[test]
fn aggregate_candidate_carries_the_exact_frozen_preparation_plan() {
    let plan = AggregatePreparationPlan {
        kind: "cross_symbol".to_owned(),
        aggregate_group_id: 31,
        role: "source".to_owned(),
        cycle_id: 201,
        side: "long".to_owned(),
        leg_id: Some(301),
        allocations: vec![AggregateAllocationDemand {
            allocation_id: None,
            installed_at_candidate: false,
            batch_id: 401,
            planned_quantity: Fixed18::parse("2").unwrap(),
            applied_quantity: Fixed18::parse("0").unwrap(),
        }],
    };
    plan.validate().unwrap();
    let encoded = serde_json::to_vec(&plan).unwrap();
    assert_eq!(
        serde_json::from_slice::<AggregatePreparationPlan>(&encoded).unwrap(),
        plan
    );

    let mut forged = plan;
    forged.allocations[0].installed_at_candidate = true;
    assert!(forged.validate().is_err());
}

#[test]
fn protocol_rejects_duplicate_keys_unknown_types_and_decimal_floats() {
    let duplicate = br#"{"protocol_version":1,"protocol_version":1}"#;
    let unknown = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1,"type":"not_a_message","payload":{}}"#;
    let decimal_float = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1,"type":"order_candidate","payload":{"candidate_id":"cand-7","trigger_identity":"trigger-7","purpose":"entry","contract":"BTC_USDT","side":"buy","quantity":1.25,"reduce_only":false,"layer_no":2,"quote_sequence":17,"quote_received_at":1,"config_version":4,"position_version":8,"aggregate_group_version":3,"calculation_evidence":{"trigger_price":"1.000000000000000000","bid":"1.000000000000000000","ask":"1.000000000000000000","batch_ids":[]}}}"#;

    assert!(decode_frame::<EngineFrame>(duplicate).is_err());
    assert!(decode_frame::<EngineFrame>(unknown).is_err());
    assert!(decode_frame::<EngineFrame>(decimal_float).is_err());
}

#[test]
fn fixed18_wire_format_requires_exactly_eighteen_canonical_fractional_digits() {
    for rejected in [r#""1""#, r#""01.0""#, r#""-0""#] {
        assert!(
            serde_json::from_str::<Fixed18>(rejected).is_err(),
            "accepted noncanonical decimal {rejected}"
        );
    }
    assert_eq!(
        serde_json::from_str::<Fixed18>(r#""1.000000000000000000""#).unwrap(),
        Fixed18::parse("1").unwrap()
    );
}

#[test]
fn resnapshot_required_payload_is_typed_strict_and_header_bound() {
    let body = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,"type":"resnapshot_required","payload":{"request_id":"rs:abc","reason":"version_gap","engine_generation":"gen-1","strategy_group_id":7,"expected_config_version":4,"expected_state_version":9,"aggregate":null,"transition":null}}"#;
    let frame: EngineFrame = decode_frame(body).unwrap();
    let request: &ResnapshotRequest = match &frame.message {
        EngineMessage::ResnapshotRequired(request) => request,
        _ => panic!("wrong frame type"),
    };
    assert_eq!(request.reason, "version_gap");
    assert_eq!(request.expected_state_version, 9);

    let unknown = String::from_utf8(body.to_vec()).unwrap().replacen(
        "\"transition\":null",
        "\"transition\":null,\"extra\":1",
        1,
    );
    assert!(decode_frame::<EngineFrame>(unknown.as_bytes()).is_err());
    let mismatch = String::from_utf8(body.to_vec()).unwrap().replacen(
        "\"engine_generation\":\"gen-1\"",
        "\"engine_generation\":\"gen-2\"",
        1,
    );
    assert!(decode_frame::<EngineFrame>(mismatch.as_bytes()).is_err());
}

#[test]
fn recovery_required_matches_python_and_binds_exact_recovery_floors() {
    let required = RecoveryRequired {
        request_id: "recovery:batch-7".to_owned(),
        reason: "private_event_recovery".to_owned(),
        engine_generation: "gen-1".to_owned(),
        strategy_group_id: 7,
        expected_config_version: 4,
        expected_state_version: 9,
    };
    required.validate().unwrap();
    let frame = ClientFrame {
        header: FrameHeader {
            protocol_version: 1,
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 7,
            message_id: "123e4567-e89b-12d3-a456-426614174002".to_owned(),
            sent_at: 1_786_330_923_125,
        },
        message: ClientMessage::RecoveryRequired(required.clone()),
    };

    let encoded = encode_frame(&frame).unwrap();

    assert_eq!(&encoded[4..], PYTHON_RECOVERY_REQUIRED_BODY);
    assert_eq!(decode_frame::<ClientFrame>(&encoded[4..]).unwrap(), frame);
    let mut wrong_reason = required.clone();
    wrong_reason.reason = "version_gap".to_owned();
    assert!(wrong_reason.validate().is_err());
    let mut zero_floor = required;
    zero_floor.expected_state_version = 0;
    assert!(zero_floor.validate().is_err());
}

#[test]
fn aggregate_batch_post_state_requires_an_exact_active_average_or_consumed_tombstone() {
    let active = br#"{"outcome":"active","average_price_after":"100.000000000000000000"}"#;
    assert_eq!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(active).unwrap(),
        AggregateBatchPostStateProof::Active {
            average_price_after: Fixed18::parse("100").unwrap(),
        }
    );
    assert!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(br#"{"outcome":"active"}"#).is_err()
    );
    assert!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(
            br#"{"outcome":"active","average_price_after":"100.000000000000000000","extra":1}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(
            br#"{"outcome":"active","average_price_after":null}"#
        )
        .is_err()
    );
    assert_eq!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(
            br#"{"outcome":"consumed","average_price_after":null}"#
        )
        .unwrap(),
        AggregateBatchPostStateProof::Consumed {
            average_price_after: (),
        }
    );
    assert!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(br#"{"outcome":"consumed"}"#)
            .is_err()
    );
    assert!(
        serde_json::from_slice::<AggregateBatchPostStateProof>(
            br#"{"outcome":"consumed","average_price_after":"100.000000000000000000"}"#
        )
        .is_err()
    );
    let proof = AggregateBatchFillProof {
        batch_id: 401,
        cycle_id: 201,
        sequence_no: 1,
        remaining_quantity_before: Fixed18::parse("1").unwrap(),
        remaining_quantity_after: Fixed18::parse("0").unwrap(),
        average_price_before: Fixed18::parse("100").unwrap(),
        after: AggregateBatchPostStateProof::Consumed {
            average_price_after: (),
        },
    };
    assert_eq!(
        serde_json::to_vec(&proof).unwrap(),
        br#"{"batch_id":401,"cycle_id":201,"sequence_no":1,"remaining_quantity_before":"1.000000000000000000","remaining_quantity_after":"0.000000000000000000","average_price_before":"100.000000000000000000","after":{"outcome":"consumed","average_price_after":null}}"#
    );
}

#[test]
fn candidate_prepared_requires_exact_persisted_allocation_identity_and_matches_python() {
    let prepared = CandidatePrepared {
        candidate_id: "cand-7".to_owned(),
        trigger_identity: "trigger-7".to_owned(),
        intent_id: "intent-7".to_owned(),
        aggregate_allocations: vec![PreparedAggregateAllocationBinding {
            allocation_id: 1_001,
            kind: "cross_symbol".to_owned(),
            aggregate_group_id: 31,
            candidate_id: "cand-7".to_owned(),
            trigger_identity: "trigger-7".to_owned(),
            role: "source".to_owned(),
            batch_id: 401,
            intent_id: "intent-7".to_owned(),
        }],
    };
    prepared.validate().unwrap();
    let frame = ClientFrame {
        header: FrameHeader {
            protocol_version: 1,
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 7,
            message_id: "123e4567-e89b-12d3-a456-426614174000".to_owned(),
            sent_at: 1_786_330_923_123,
        },
        message: ClientMessage::CandidatePrepared(prepared.clone()),
    };
    let encoded = encode_frame(&frame).unwrap();
    assert_eq!(&encoded[4..], PYTHON_CANDIDATE_PREPARED_BODY);
    assert_eq!(decode_frame::<ClientFrame>(&encoded[4..]).unwrap(), frame);

    let mut missing = prepared.clone();
    missing.aggregate_allocations.clear();
    assert_eq!(
        missing.validate(),
        Ok(()),
        "direct candidates carry no binding"
    );
    let mut mismatched = prepared.clone();
    mismatched.aggregate_allocations[0].candidate_id = "cand-other".to_owned();
    assert!(mismatched.validate().is_err());
    let mut duplicate = prepared;
    duplicate
        .aggregate_allocations
        .push(duplicate.aggregate_allocations[0].clone());
    assert!(duplicate.validate().is_err());
}

#[test]
fn candidate_prepared_accepted_matches_python_and_echoes_the_exact_request() {
    let allocation = PreparedAggregateAllocationBinding {
        allocation_id: 1_001,
        kind: "cross_symbol".to_owned(),
        aggregate_group_id: 31,
        candidate_id: "cand-7".to_owned(),
        trigger_identity: "trigger-7".to_owned(),
        role: "source".to_owned(),
        batch_id: 401,
        intent_id: "intent-7".to_owned(),
    };
    let accepted = CandidatePreparedAccepted {
        request_message_id: "123e4567-e89b-12d3-a456-426614174000".to_owned(),
        candidate_id: "cand-7".to_owned(),
        trigger_identity: "trigger-7".to_owned(),
        intent_id: "intent-7".to_owned(),
        aggregate_allocations: vec![allocation],
    };
    accepted.validate().unwrap();
    let frame = EngineFrame {
        header: FrameHeader {
            protocol_version: 1,
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 7,
            message_id: "123e4567-e89b-12d3-a456-426614174001".to_owned(),
            sent_at: 1_786_330_923_124,
        },
        message: EngineMessage::CandidatePreparedAccepted(accepted),
    };
    let encoded = encode_frame(&frame).unwrap();
    assert_eq!(&encoded[4..], PYTHON_CANDIDATE_PREPARED_ACCEPTED_BODY);
    assert_eq!(decode_frame::<EngineFrame>(&encoded[4..]).unwrap(), frame);
}

#[test]
fn fill_accepted_matches_python_and_echoes_exact_committed_versions() {
    let accepted = FillAccepted {
        request_message_id: "123e4567-e89b-12d3-a456-426614174000".to_owned(),
        candidate_id: "cand-7".to_owned(),
        intent_id: "intent-7".to_owned(),
        outcome_identity: "order:51:cumulative:3".to_owned(),
        post_position_version: 9,
        post_state_version: 10,
    };
    accepted.validate().unwrap();
    let frame = EngineFrame {
        header: FrameHeader {
            protocol_version: 1,
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 7,
            message_id: "123e4567-e89b-12d3-a456-426614174002".to_owned(),
            sent_at: 1_786_330_923_125,
        },
        message: EngineMessage::FillAccepted(accepted),
    };
    let encoded = encode_frame(&frame).unwrap();
    assert_eq!(&encoded[4..], PYTHON_FILL_ACCEPTED_BODY);
    assert_eq!(decode_frame::<EngineFrame>(&encoded[4..]).unwrap(), frame);
}
