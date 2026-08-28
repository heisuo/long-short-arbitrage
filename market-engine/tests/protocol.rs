use market_engine::{
    Fixed18,
    protocol::{
        AggregateBatchFillProof, AggregateBatchPostStateProof, CalculationEvidence, EngineFrame,
        EngineMessage, FrameHeader, FrameTracker, OrderCandidate, ResnapshotRequest, decode_frame,
        encode_frame,
    },
};

const PYTHON_ORDER_CANDIDATE_BODY: &[u8] = br#"{"protocol_version":1,"engine_generation":"gen-1","strategy_group_id":7,"message_id":"123e4567-e89b-12d3-a456-426614174000","sent_at":1786330923123,"type":"order_candidate","payload":{"candidate_id":"cand-7","trigger_identity":"trigger-7","purpose":"entry","contract":"BTC_USDT","side":"buy","quantity":"1.250000000000000000","reduce_only":false,"layer_no":2,"quote_sequence":17,"quote_received_at":1786330923123,"config_version":4,"position_version":8,"aggregate_group_version":3,"calculation_evidence":{"trigger_price":"101.000000000000000000","bid":"100.000000000000000000","ask":"101.000000000000000000","batch_ids":["batch-1"]}}}"#;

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
