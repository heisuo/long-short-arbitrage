use market_engine::{
    Fixed18,
    engine::{DispatchOutcome, DispatchUpdate, EngineFault, FillUpdate, StrategyEngine},
    protocol::{ClientFrame, decode_frame},
    state::{
        ContractMetadataSnapshot, CycleTrackerSnapshot, PositionSnapshot, RunTrackerSnapshot,
        SideCycleSnapshot, StateSnapshot, StrategyRunSnapshot, StrategySymbolSnapshot,
        TakeProfitTierSnapshot, VirtualBatchSnapshot,
    },
};

fn fixed(value: &str) -> Fixed18 {
    Fixed18::parse(value).unwrap()
}

fn snapshot(generation: &str) -> StateSnapshot {
    StateSnapshot {
        engine_generation: generation.to_owned(),
        strategy_group_id: 1,
        config_version: 1,
        state_version: 1,
        group_status: "running".to_owned(),
        cross_symbol_aggregate_enabled: false,
        desired_contracts: vec!["SOXL_USDT".to_owned()],
        replenishment_rules: vec![],
        take_profit_tiers: [
            (1, "1.5", "15"),
            (2, "2.2", "10"),
            (3, "3.5", "10"),
            (4, "4", "10"),
        ]
        .into_iter()
        .map(|(tier_no, activation, drawdown)| TakeProfitTierSnapshot {
            id: tier_no,
            tier_no: tier_no as u8,
            activation_profit_rate: fixed(activation),
            peak_drawdown_rate: fixed(drawdown),
        })
        .collect(),
        symbols: vec![StrategySymbolSnapshot {
            id: 1,
            strategy_id: 11,
            contract: "SOXL_USDT".to_owned(),
            lifecycle_state: "running".to_owned(),
            direction: "long".to_owned(),
            cycle_mode: "cycle".to_owned(),
            leverage: fixed("5"),
            base_margin_usdt: fixed("30"),
            opening_double_enabled: false,
            cross_first_order_aggregate_enabled: false,
            first_order_share: fixed("0.10"),
            max_layers: 30,
            risk_warning_layer: 20,
            replenishment_enabled: true,
            source_enabled: true,
            target_enabled: true,
            version: 1,
        }],
        contracts: vec![ContractMetadataSnapshot {
            id: 1,
            contract: "SOXL_USDT".to_owned(),
            status: "trading".to_owned(),
            multiplier: fixed("1"),
            quantity_min: fixed("1"),
            quantity_max: Some(fixed("1000")),
            quantity_step: fixed("1"),
            price_step: fixed("0.01"),
            leverage_max: fixed("5"),
            contract_revision: None,
        }],
        runs: vec![StrategyRunSnapshot {
            id: 101,
            symbol_id: 1,
            strategy_id: 11,
            contract: "SOXL_USDT".to_owned(),
            status: "running".to_owned(),
            desired_state: "running".to_owned(),
            position_version: 1,
        }],
        cycles: vec![SideCycleSnapshot {
            id: 201,
            run_id: 101,
            side: "long".to_owned(),
            cycle_no: 1,
            status: "running".to_owned(),
            next_layer: 2,
            last_fill_price: Some(fixed("100")),
            armed: false,
            extremum_price: None,
            peak_profit_rate: fixed("0"),
            active_tier: None,
            version: 1,
        }],
        run_trackers: vec![RunTrackerSnapshot {
            id: 251,
            run_id: 101,
            command_kind: "start".to_owned(),
            command_sequence: 1,
            risk_action: "normal".to_owned(),
            consecutive_rest_failures: 0,
            cross_first_order_aggregate_status: "disabled".to_owned(),
            last_market_at_ms: None,
            version: 1,
        }],
        cycle_trackers: vec![CycleTrackerSnapshot {
            id: 301,
            cycle_id: 201,
            replenishment_armed: false,
            replenishment_target_price: None,
            active_tier_snapshot: None,
            take_profit_target_price: None,
            base_exit_entitlement_carry: fixed("0"),
            rolling_base_batch_id: Some(401),
            rolling_base_reference_quantity: Some(fixed("1")),
            rolling_base_reference_average_price: Some(fixed("100")),
            rolling_base_refill_order_id: None,
            rolling_base_reference_version: 1,
            last_market_at_ms: None,
            version: 1,
        }],
        positions: vec![PositionSnapshot {
            id: 101,
            run_id: 101,
            contract: "SOXL_USDT".to_owned(),
            position_version: 1,
            local_long_size: fixed("1"),
            local_long_average_price: Some(fixed("100")),
            local_short_size: fixed("0"),
            local_short_average_price: None,
            gate_observation_id: Some(501),
            gate_long_size: Some(fixed("1")),
            gate_long_entry_price: Some(fixed("100")),
            gate_short_size: Some(fixed("0")),
            gate_short_entry_price: None,
        }],
        virtual_batches: vec![VirtualBatchSnapshot {
            id: 401,
            cycle_id: 201,
            sequence_no: 1,
            layer_no: 0,
            source_order_id: 601,
            original_quantity: fixed("1"),
            remaining_quantity: fixed("1"),
            average_price: fixed("100"),
        }],
        pending_order_locks: vec![],
        same_symbol_aggregate_groups: vec![],
        same_symbol_allocations: vec![],
        target_selections: vec![],
        cross_symbol_aggregate_groups: vec![],
        cross_symbol_legs: vec![],
        cross_symbol_allocations: vec![],
        quantity_locks: vec![],
        aggregate_dependencies: vec![],
    }
}

fn terminal_close_fill(initial: &StateSnapshot, candidate_id: &str, intent_id: &str) -> FillUpdate {
    let mut position = initial.positions[0].clone();
    position.position_version = 2;
    position.local_long_size = fixed("0");
    position.local_long_average_price = None;
    position.gate_long_size = Some(fixed("0"));
    position.gate_long_entry_price = None;
    let mut cycle = initial.cycles[0].clone();
    cycle.status = "complete".to_owned();
    cycle.last_fill_price = None;
    cycle.peak_profit_rate = fixed("0");
    cycle.active_tier = None;
    cycle.version = 2;
    let mut tracker = initial.cycle_trackers[0].clone();
    tracker.active_tier_snapshot = None;
    tracker.take_profit_target_price = None;
    tracker.rolling_base_batch_id = None;
    tracker.rolling_base_reference_quantity = None;
    tracker.rolling_base_reference_average_price = None;
    tracker.version = 2;
    FillUpdate {
        engine_generation: initial.engine_generation.clone(),
        candidate_id: candidate_id.to_owned(),
        intent_id: intent_id.to_owned(),
        position_id: 101,
        position_version: 2,
        state_version: 2,
        terminal: true,
        aggregate_transition: None,
        position: Some(position),
        cycles: vec![cycle],
        cycle_trackers: vec![tracker],
        virtual_batches: vec![],
        same_symbol_aggregate_groups: vec![],
        same_symbol_allocations: vec![],
        cross_symbol_aggregate_groups: vec![],
        cross_symbol_legs: vec![],
        cross_symbol_allocations: vec![],
        quantity_locks: vec![],
        aggregate_dependencies: vec![],
    }
}

#[test]
fn snapshot_rejection_is_atomic_and_full_snapshot_recovers_a_version_gap() {
    let initial = snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let mut invalid = snapshot("gen-b");
    invalid.positions[0].position_version = 2;
    assert_eq!(
        engine.install_snapshot(invalid),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(engine.engine_generation(), Some("gen-a"));

    let mut skipped = snapshot("gen-a");
    skipped.config_version = 3;
    skipped.state_version = 2;
    assert_eq!(engine.replace_config(skipped), Err(EngineFault::VersionGap));
    assert!(engine.requires_resnapshot());
    engine.install_snapshot(snapshot("gen-b")).unwrap();
    assert!(!engine.requires_resnapshot());
    assert_eq!(engine.engine_generation(), Some("gen-b"));
}

#[test]
fn snapshot_rejects_incomplete_or_invalid_run_tracker_state_atomically() {
    let initial = snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();

    let mut missing = snapshot("gen-b");
    missing.run_trackers.clear();
    assert_eq!(
        engine.install_snapshot(missing),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(engine.engine_generation(), Some("gen-a"));

    let mut invalid = snapshot("gen-c");
    invalid.run_trackers[0].consecutive_rest_failures = 4;
    assert_eq!(
        engine.install_snapshot(invalid),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(engine.engine_generation(), Some("gen-a"));
}

#[test]
fn generation_and_position_versions_reject_stale_gap_and_rollback_updates() {
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    let mut stale_generation = snapshot("old-gen");
    stale_generation.config_version = 2;
    stale_generation.state_version = 2;
    assert_eq!(
        engine.replace_config(stale_generation),
        Err(EngineFault::StaleGeneration)
    );
    let mut skipped = snapshot("gen-a");
    skipped.config_version = 3;
    skipped.state_version = 2;
    assert_eq!(engine.replace_config(skipped), Err(EngineFault::VersionGap));
    assert!(engine.requires_resnapshot());
    engine.install_snapshot(snapshot("gen-b")).unwrap();
    let mut rollback = snapshot("gen-b");
    rollback.state_version = 2;
    assert_eq!(
        engine.replace_config(rollback),
        Err(EngineFault::VersionRollback)
    );
}

#[test]
fn dispatch_and_fill_require_known_candidate_and_exact_intent_identity() {
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    assert_eq!(
        engine.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: "unknown".to_owned(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        }),
        Err(EngineFault::UnknownCandidate)
    );
    assert_eq!(
        engine.apply_fill(FillUpdate::version_only(
            "gen-a", "unknown", "intent-1", 101, 2, 2, true
        )),
        Err(EngineFault::UnknownCandidate)
    );
}

#[test]
fn prepared_unknown_dispatch_stays_frozen_until_matching_terminal_fill() {
    use market_engine::{gate::Contract, market::BboEvent};

    let quote = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000 + sequence,
    };
    let initial = snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidate = engine
        .process_batch(vec![quote(1, "105"), quote(2, "102")])
        .unwrap()
        .pop()
        .unwrap();

    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Unknown,
        })
        .unwrap();
    assert_eq!(
        engine.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        }),
        Err(EngineFault::CandidateConflict)
    );
    assert!(
        engine
            .process_batch(vec![quote(3, "101")])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply_fill(FillUpdate::version_only(
            "gen-a",
            &candidate.candidate_id,
            "wrong-intent",
            101,
            2,
            2,
            true,
        )),
        Err(EngineFault::IntentIdentity)
    );
    engine
        .apply_fill(terminal_close_fill(
            &initial,
            &candidate.candidate_id,
            "intent-1",
        ))
        .unwrap();
    assert!(engine.pending_candidate_ids().is_empty());
}

#[test]
fn typed_protocol_snapshot_rejects_unknown_nested_fields() {
    let mut payload = serde_json::to_value(snapshot("gen-a")).unwrap();
    payload.as_object_mut().unwrap().insert(
        "api_key".to_owned(),
        serde_json::json!("must-not-cross-ipc"),
    );
    let body = serde_json::to_vec(&serde_json::json!({
        "protocol_version": 1,
        "engine_generation": "gen-a",
        "strategy_group_id": 1,
        "message_id": "00112233-4455-6677-8899-aabbccddeeff",
        "sent_at": 1,
        "type": "state_snapshot",
        "payload": payload,
    }))
    .unwrap();
    assert!(decode_frame::<ClientFrame>(&body).is_err());
}

#[test]
fn typed_protocol_snapshot_requires_payload_identity_to_match_frame_header() {
    let payload = serde_json::to_value(snapshot("gen-payload")).unwrap();
    for (generation, group_id) in [("gen-header", 1_u64), ("gen-payload", 2_u64)] {
        let body = serde_json::to_vec(&serde_json::json!({
            "protocol_version": 1,
            "engine_generation": generation,
            "strategy_group_id": group_id,
            "message_id": "00112233-4455-6677-8899-aabbccddeeff",
            "sent_at": 1,
            "type": "state_snapshot",
            "payload": payload,
        }))
        .unwrap();
        assert!(decode_frame::<ClientFrame>(&body).is_err());
    }
}

#[test]
fn delayed_or_identity_free_rejection_after_submit_keeps_the_candidate_frozen() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    let candidate = engine
        .process_batch(vec![event(1, "105"), event(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    for outcome in [DispatchOutcome::Prepared, DispatchOutcome::Submitted] {
        engine
            .apply_dispatch_result(DispatchUpdate {
                engine_generation: "gen-a".to_owned(),
                candidate_id: candidate.candidate_id.clone(),
                intent_id: Some("intent-1".to_owned()),
                outcome,
            })
            .unwrap();
    }
    assert_eq!(
        engine.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: None,
            outcome: DispatchOutcome::Rejected,
        }),
        Err(EngineFault::IntentIdentity)
    );
    assert_eq!(
        engine.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Rejected,
        }),
        Err(EngineFault::CandidateConflict)
    );
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::DefinitiveFailure,
        })
        .unwrap();
    assert!(engine.requires_resnapshot());
    assert_eq!(engine.pending_candidate_ids(), vec![candidate.candidate_id]);
}

#[test]
fn a_late_batch_error_rolls_back_data_but_commits_the_fail_closed_latch() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence, contract: &str, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse(contract).unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    assert_eq!(
        engine.process_batch(vec![
            event(1, "SOXL_USDT", "105"),
            event(2, "SOXL_USDT", "102"),
            event(3, "BTC_USDT", "100"),
        ]),
        Err(EngineFault::UnknownContract)
    );
    assert!(engine.pending_candidate_ids().is_empty());
    assert!(engine.requires_resnapshot());
    let request = engine.resnapshot_request().unwrap();
    assert_eq!(request.reason, "unknown_contract");
    assert_eq!(request.expected_config_version, 1);
    assert_eq!(request.expected_state_version, 1);
    assert_eq!(
        engine.process_batch(vec![event(1, "SOXL_USDT", "105")]),
        Err(EngineFault::ResnapshotRequired)
    );
    engine.install_snapshot(snapshot("gen-b")).unwrap();
    assert!(!engine.requires_resnapshot());
    assert_eq!(
        engine
            .process_batch(vec![
                event(1, "SOXL_USDT", "105"),
                event(2, "SOXL_USDT", "102"),
            ])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn receive_sequence_rollback_fails_closed() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed("100"),
        ask: fixed("100"),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    assert_eq!(
        engine.process_batch(vec![event(2), event(1)]),
        Err(EngineFault::ReceiveSequenceOutOfOrder)
    );
    assert!(engine.requires_resnapshot());
    assert_eq!(
        engine.resnapshot_request().unwrap().reason,
        "receive_sequence_out_of_order"
    );
    assert_eq!(
        engine.process_batch(vec![event(1)]),
        Err(EngineFault::ResnapshotRequired)
    );
}

#[test]
fn invalid_bbo_fails_closed_without_committing_the_quote() {
    use market_engine::{gate::Contract, market::BboEvent};

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    assert_eq!(
        engine.process_batch(vec![BboEvent {
            receive_sequence: 1,
            contract: Contract::parse("SOXL_USDT").unwrap(),
            bid: fixed("101"),
            ask: fixed("100"),
            exchange_time_ms: 1_001,
            received_at: 1_786_330_923_000,
        }]),
        Err(EngineFault::Domain)
    );
    assert!(engine.pending_candidate_ids().is_empty());
    assert!(engine.requires_resnapshot());
    assert_eq!(engine.resnapshot_request().unwrap().reason, "domain_fault");
}

#[test]
fn local_epoch_receive_clock_rollback_fails_closed() {
    use market_engine::{gate::Contract, market::BboEvent};

    let quote = |sequence, received_at| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed("100"),
        ask: fixed("101"),
        exchange_time_ms: 1_000 + sequence,
        received_at,
    };
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    engine
        .process_batch(vec![quote(1, 1_786_330_923_100)])
        .unwrap();
    assert_eq!(
        engine.process_batch(vec![quote(2, 1_786_330_923_099)]),
        Err(EngineFault::Domain)
    );
    assert!(engine.requires_resnapshot());
}

#[test]
fn fill_position_gap_latches_until_full_snapshot() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot("gen-a")).unwrap();
    let candidate = engine
        .process_batch(vec![event(1, "105"), event(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();
    assert_eq!(
        engine.apply_fill(FillUpdate::version_only(
            "gen-a",
            &candidate.candidate_id,
            "intent-1",
            101,
            3,
            2,
            true,
        )),
        Err(EngineFault::VersionGap)
    );
    assert!(engine.requires_resnapshot());
    assert_eq!(engine.resnapshot_request().unwrap().reason, "version_gap");
    engine.install_snapshot(snapshot("gen-b")).unwrap();
    assert!(!engine.requires_resnapshot());
}

#[test]
fn exhausted_config_and_position_version_counters_latch_resnapshot() {
    use market_engine::{gate::Contract, market::BboEvent};

    let mut exhausted_config = snapshot("gen-config");
    exhausted_config.config_version = u64::MAX;
    let replacement = exhausted_config.clone();
    let mut config_engine = StrategyEngine::new();
    config_engine.install_snapshot(exhausted_config).unwrap();
    assert_eq!(
        config_engine.replace_config(replacement),
        Err(EngineFault::VersionGap)
    );
    assert!(config_engine.requires_resnapshot());
    assert_eq!(
        config_engine.resnapshot_request().unwrap().reason,
        "version_gap"
    );

    let mut exhausted_position = snapshot("gen-position");
    exhausted_position.runs[0].position_version = u64::MAX;
    exhausted_position.positions[0].position_version = u64::MAX;
    let quote = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let mut fill_engine = StrategyEngine::new();
    fill_engine.install_snapshot(exhausted_position).unwrap();
    let candidate = fill_engine
        .process_batch(vec![quote(1, "105"), quote(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    fill_engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-position".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-overflow".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();
    assert_eq!(
        fill_engine.apply_fill(FillUpdate::version_only(
            "gen-position",
            &candidate.candidate_id,
            "intent-overflow",
            101,
            u64::MAX,
            2,
            true,
        )),
        Err(EngineFault::VersionGap)
    );
    assert!(fill_engine.requires_resnapshot());
    assert_eq!(
        fill_engine.resnapshot_request().unwrap().reason,
        "version_gap"
    );
}

#[test]
fn full_fill_state_replaces_the_closed_cycle_before_releasing_its_fence() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let initial = snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidate = engine
        .process_batch(vec![event(1, "105"), event(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();

    let mut position = initial.positions[0].clone();
    position.position_version = 2;
    position.local_long_size = fixed("0");
    position.local_long_average_price = None;
    position.gate_long_size = Some(fixed("0"));
    position.gate_long_entry_price = None;
    let mut cycle = initial.cycles[0].clone();
    cycle.status = "complete".to_owned();
    cycle.last_fill_price = None;
    cycle.peak_profit_rate = fixed("0");
    cycle.active_tier = None;
    cycle.version = 2;
    let mut tracker = initial.cycle_trackers[0].clone();
    tracker.active_tier_snapshot = None;
    tracker.take_profit_target_price = None;
    tracker.rolling_base_batch_id = None;
    tracker.rolling_base_reference_quantity = None;
    tracker.rolling_base_reference_average_price = None;
    tracker.version = 2;
    engine
        .apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id,
            intent_id: "intent-1".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: None,
            position: Some(position),
            cycles: vec![cycle],
            cycle_trackers: vec![tracker],
            virtual_batches: vec![],
            same_symbol_aggregate_groups: vec![],
            same_symbol_allocations: vec![],
            cross_symbol_aggregate_groups: vec![],
            cross_symbol_legs: vec![],
            cross_symbol_allocations: vec![],
            quantity_locks: vec![],
            aggregate_dependencies: vec![],
        })
        .unwrap();
    assert!(engine.pending_candidate_ids().is_empty());
    assert!(
        engine
            .process_batch(vec![event(3, "101")])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn direct_fill_rejects_nested_version_gaps_and_position_ledger_mismatches_atomically() {
    use market_engine::{gate::Contract, market::BboEvent};

    let event = |sequence, price: &str| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse("SOXL_USDT").unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 1_000 + sequence,
        received_at: 1_786_330_923_000,
    };
    let initial = snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidate = engine
        .process_batch(vec![event(1, "105"), event(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("intent-1".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();

    let mut gap = terminal_close_fill(&initial, &candidate.candidate_id, "intent-1");
    gap.cycle_trackers[0].version = 3;
    assert_eq!(engine.apply_fill(gap), Err(EngineFault::VersionGap));
    assert!(engine.requires_resnapshot());
    assert_eq!(engine.resnapshot_request().unwrap().reason, "version_gap");
    assert_eq!(engine.pending_candidate_ids().len(), 1);

    let mut mismatch_engine = StrategyEngine::new();
    mismatch_engine.install_snapshot(initial.clone()).unwrap();
    let mismatch_candidate = mismatch_engine
        .process_batch(vec![event(1, "105"), event(2, "102")])
        .unwrap()
        .pop()
        .unwrap();
    mismatch_engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: mismatch_candidate.candidate_id.clone(),
            intent_id: Some("intent-2".to_owned()),
            outcome: DispatchOutcome::Prepared,
        })
        .unwrap();

    let mut mismatch = terminal_close_fill(&initial, &mismatch_candidate.candidate_id, "intent-2");
    let position = mismatch.position.as_mut().unwrap();
    position.local_long_size = fixed("1");
    position.local_long_average_price = Some(fixed("100"));
    assert_eq!(
        mismatch_engine.apply_fill(mismatch),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(mismatch_engine.pending_candidate_ids().len(), 1);

    assert_eq!(
        mismatch_engine.apply_fill(terminal_close_fill(
            &initial,
            &mismatch_candidate.candidate_id,
            "intent-2",
        )),
        Err(EngineFault::ResnapshotRequired)
    );
    assert_eq!(mismatch_engine.pending_candidate_ids().len(), 1);
    mismatch_engine.install_snapshot(initial).unwrap();
    assert!(mismatch_engine.pending_candidate_ids().is_empty());
}
