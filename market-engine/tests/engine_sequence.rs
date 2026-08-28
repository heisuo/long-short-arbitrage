use std::time::{Duration, Instant};

use market_engine::{
    Fixed18,
    dependency::{AggregateId, AggregateKind},
    engine::StrategyEngine,
    gate::Contract,
    market::BboEvent,
    state::{
        AggregateDependencySnapshot, ContractMetadataSnapshot, CrossSymbolAggregateSnapshot,
        CrossSymbolLegSnapshot, CycleTrackerSnapshot, PositionSnapshot, RunTrackerSnapshot,
        SideCycleSnapshot, StateSnapshot, StrategyRuleSnapshot, StrategyRunSnapshot,
        StrategySymbolSnapshot, TakeProfitTierSnapshot, TargetSelectionSnapshot,
        VirtualBatchSnapshot,
    },
};

fn fixed(value: &str) -> Fixed18 {
    Fixed18::parse(value).unwrap()
}

fn bbo(sequence: u64, contract: &str, bid: &str, ask: &str) -> BboEvent {
    BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse(contract).unwrap(),
        bid: fixed(bid),
        ask: fixed(ask),
        exchange_time_ms: 1_000 + sequence,
        received_at: Instant::now() + Duration::from_millis(sequence),
    }
}

fn tiers() -> Vec<TakeProfitTierSnapshot> {
    [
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
    .collect()
}

fn one_symbol_snapshot(generation: &str, lifecycle: &str, with_position: bool) -> StateSnapshot {
    let quantity = if with_position {
        fixed("1")
    } else {
        fixed("0")
    };
    StateSnapshot {
        engine_generation: generation.to_owned(),
        strategy_group_id: 1,
        config_version: 1,
        state_version: 1,
        group_status: "running".to_owned(),
        cross_symbol_aggregate_enabled: false,
        desired_contracts: vec!["SOXL_USDT".to_owned()],
        replenishment_rules: vec![StrategyRuleSnapshot {
            id: 1,
            layer_no: 2,
            quantity_multiple: fixed("1"),
            price_gap_rate: fixed("5"),
            callback_rate: fixed("1"),
        }],
        take_profit_tiers: tiers(),
        symbols: vec![StrategySymbolSnapshot {
            id: 1,
            strategy_id: 11,
            contract: "SOXL_USDT".to_owned(),
            lifecycle_state: lifecycle.to_owned(),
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
            quantity_max: Some(fixed("100000")),
            quantity_step: fixed("1"),
            price_step: fixed("0.01"),
            leverage_max: fixed("5"),
            contract_revision: Some("rev-1".to_owned()),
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
            last_fill_price: with_position.then(|| fixed("100")),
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
            rolling_base_batch_id: with_position.then_some(401),
            rolling_base_reference_quantity: with_position.then(|| fixed("1")),
            rolling_base_reference_average_price: with_position.then(|| fixed("100")),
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
            local_long_size: quantity,
            local_long_average_price: with_position.then(|| fixed("100")),
            local_short_size: fixed("0"),
            local_short_average_price: None,
            gate_observation_id: Some(501),
            gate_long_size: Some(quantity),
            gate_long_entry_price: with_position.then(|| fixed("100")),
            gate_short_size: Some(fixed("0")),
            gate_short_entry_price: None,
        }],
        virtual_batches: if with_position {
            vec![VirtualBatchSnapshot {
                id: 401,
                cycle_id: 201,
                sequence_no: 1,
                layer_no: 0,
                source_order_id: 601,
                original_quantity: fixed("1"),
                remaining_quantity: fixed("1"),
                average_price: fixed("100"),
            }]
        } else {
            vec![]
        },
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

fn add_btc_short(snapshot: &mut StateSnapshot) {
    snapshot.desired_contracts.push("BTC_USDT".to_owned());
    snapshot.desired_contracts.sort();
    snapshot.symbols.push(StrategySymbolSnapshot {
        id: 2,
        strategy_id: 12,
        contract: "BTC_USDT".to_owned(),
        lifecycle_state: "running".to_owned(),
        direction: "short".to_owned(),
        cycle_mode: "cycle".to_owned(),
        leverage: fixed("10"),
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
    });
    snapshot.contracts.push(ContractMetadataSnapshot {
        id: 2,
        contract: "BTC_USDT".to_owned(),
        status: "trading".to_owned(),
        multiplier: fixed("1"),
        quantity_min: fixed("1"),
        quantity_max: Some(fixed("100000")),
        quantity_step: fixed("1"),
        price_step: fixed("0.01"),
        leverage_max: fixed("10"),
        contract_revision: Some("rev-1".to_owned()),
    });
    snapshot.runs.push(StrategyRunSnapshot {
        id: 102,
        symbol_id: 2,
        strategy_id: 12,
        contract: "BTC_USDT".to_owned(),
        status: "running".to_owned(),
        desired_state: "running".to_owned(),
        position_version: 1,
    });
    snapshot.run_trackers.push(RunTrackerSnapshot {
        id: 252,
        run_id: 102,
        command_kind: "start".to_owned(),
        command_sequence: 1,
        risk_action: "normal".to_owned(),
        consecutive_rest_failures: 0,
        cross_first_order_aggregate_status: "disabled".to_owned(),
        last_market_at_ms: None,
        version: 1,
    });
    snapshot.cycles.push(SideCycleSnapshot {
        id: 202,
        run_id: 102,
        side: "short".to_owned(),
        cycle_no: 1,
        status: "running".to_owned(),
        next_layer: 2,
        last_fill_price: Some(fixed("100")),
        armed: false,
        extremum_price: None,
        peak_profit_rate: fixed("0"),
        active_tier: None,
        version: 1,
    });
    snapshot.cycle_trackers.push(CycleTrackerSnapshot {
        id: 302,
        cycle_id: 202,
        replenishment_armed: false,
        replenishment_target_price: None,
        active_tier_snapshot: None,
        take_profit_target_price: None,
        base_exit_entitlement_carry: fixed("0"),
        rolling_base_batch_id: Some(402),
        rolling_base_reference_quantity: Some(fixed("1")),
        rolling_base_reference_average_price: Some(fixed("100")),
        rolling_base_refill_order_id: None,
        rolling_base_reference_version: 1,
        last_market_at_ms: None,
        version: 1,
    });
    snapshot.positions.push(PositionSnapshot {
        id: 102,
        run_id: 102,
        contract: "BTC_USDT".to_owned(),
        position_version: 1,
        local_long_size: fixed("0"),
        local_long_average_price: None,
        local_short_size: fixed("1"),
        local_short_average_price: Some(fixed("100")),
        gate_observation_id: Some(502),
        gate_long_size: Some(fixed("0")),
        gate_long_entry_price: None,
        gate_short_size: Some(fixed("1")),
        gate_short_entry_price: Some(fixed("100")),
    });
    snapshot.virtual_batches.push(VirtualBatchSnapshot {
        id: 402,
        cycle_id: 202,
        sequence_no: 1,
        layer_no: 0,
        source_order_id: 602,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("100"),
    });
}

#[test]
fn peak_then_retrace_fires_but_retrace_then_peak_does_not() {
    let run = |prices: [&str; 3]| {
        let mut engine = StrategyEngine::new();
        engine
            .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
            .unwrap();
        engine
            .process_batch(
                prices
                    .into_iter()
                    .enumerate()
                    .map(|(index, price)| bbo(index as u64 + 1, "SOXL_USDT", price, price))
                    .collect(),
            )
            .unwrap()
    };

    let fired = run(["100", "105", "102"]);
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].purpose, "take_profit");
    assert_eq!(fired[0].side, "sell");
    assert_eq!(
        fired[0].calculation_evidence.interval_peak,
        Some(fixed("5"))
    );
    assert_eq!(
        fired[0].calculation_evidence.callback_price,
        Some(fixed("102"))
    );
    assert!(run(["100", "102", "105"]).is_empty());
}

#[test]
fn global_sequence_drives_interleaved_contracts_and_nonconflicting_candidates() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    add_btc_short(&mut snapshot);
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "BTC_USDT", "95", "95"),
            bbo(3, "SOXL_USDT", "102", "102"),
            bbo(4, "BTC_USDT", "98", "98"),
        ])
        .unwrap();

    assert_eq!(
        candidates
            .iter()
            .map(|candidate| (candidate.contract.as_str(), candidate.quote_sequence))
            .collect::<Vec<_>>(),
        vec![("SOXL_USDT", 3), ("BTC_USDT", 4)]
    );
}

#[test]
fn candidate_freezes_identity_and_duplicate_prices_do_not_retrigger() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
        .unwrap();
    assert!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "105", "105"),
            ])
            .unwrap()
            .is_empty()
    );
    let first = engine
        .process_batch(vec![bbo(3, "SOXL_USDT", "102", "102")])
        .unwrap();
    assert_eq!(first.len(), 1);
    assert!(
        engine
            .process_batch(vec![bbo(4, "SOXL_USDT", "102", "102")])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.pending_candidate_ids(),
        vec![first[0].candidate_id.clone()]
    );
}

#[test]
fn stopped_symbol_remains_exit_only_until_flat() {
    let mut with_position = StrategyEngine::new();
    with_position
        .install_snapshot(one_symbol_snapshot("gen-a", "stopped", true))
        .unwrap();
    let exits = with_position
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert_eq!(exits.len(), 1);
    assert!(exits[0].reduce_only);

    let mut flat = StrategyEngine::new();
    flat.install_snapshot(one_symbol_snapshot("gen-a", "stopped", false))
        .unwrap();
    assert!(
        flat.process_batch(vec![bbo(1, "SOXL_USDT", "100", "101")])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn bbo_adapter_uses_operation_specific_executable_prices_for_all_four_sides() {
    let mut opening = StrategyEngine::new();
    opening
        .install_snapshot(one_symbol_snapshot("gen-a", "running", false))
        .unwrap();
    let open = opening
        .process_batch(vec![bbo(1, "SOXL_USDT", "100", "101")])
        .unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].side, "buy");
    assert_eq!(
        open[0].calculation_evidence.callback_price,
        Some(fixed("101"))
    );

    let mut closing = StrategyEngine::new();
    closing
        .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
        .unwrap();
    let close = closing
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "106"),
            bbo(2, "SOXL_USDT", "102", "103"),
        ])
        .unwrap();
    assert_eq!(close.len(), 1);
    assert_eq!(close[0].side, "sell");
    assert_eq!(
        close[0].calculation_evidence.callback_price,
        Some(fixed("102"))
    );

    let mut short_open_snapshot = one_symbol_snapshot("gen-a", "running", false);
    short_open_snapshot.symbols[0].direction = "short".to_owned();
    short_open_snapshot.cycles[0].side = "short".to_owned();
    let mut short_opening = StrategyEngine::new();
    short_opening.install_snapshot(short_open_snapshot).unwrap();
    let short_open = short_opening
        .process_batch(vec![bbo(1, "SOXL_USDT", "99", "101")])
        .unwrap();
    assert_eq!(short_open.len(), 1);
    assert_eq!(short_open[0].side, "sell");
    assert_eq!(
        short_open[0].calculation_evidence.callback_price,
        Some(fixed("99"))
    );

    let mut short_close_snapshot = one_symbol_snapshot("gen-a", "running", true);
    short_close_snapshot.symbols[0].direction = "short".to_owned();
    short_close_snapshot.cycles[0].side = "short".to_owned();
    short_close_snapshot.positions[0].local_long_size = fixed("0");
    short_close_snapshot.positions[0].local_long_average_price = None;
    short_close_snapshot.positions[0].local_short_size = fixed("1");
    short_close_snapshot.positions[0].local_short_average_price = Some(fixed("100"));
    short_close_snapshot.positions[0].gate_long_size = Some(fixed("0"));
    short_close_snapshot.positions[0].gate_long_entry_price = None;
    short_close_snapshot.positions[0].gate_short_size = Some(fixed("1"));
    short_close_snapshot.positions[0].gate_short_entry_price = Some(fixed("100"));
    let mut short_closing = StrategyEngine::new();
    short_closing
        .install_snapshot(short_close_snapshot)
        .unwrap();
    let short_close = short_closing
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "94", "95"),
            bbo(2, "SOXL_USDT", "97", "98"),
        ])
        .unwrap();
    assert_eq!(short_close.len(), 1);
    assert_eq!(short_close[0].side, "buy");
    assert_eq!(
        short_close[0].calculation_evidence.callback_price,
        Some(fixed("98"))
    );
}

#[test]
fn identical_snapshot_and_ordered_quotes_reproduce_candidate_identity_after_restart() {
    let snapshot = one_symbol_snapshot("gen-a", "running", true);
    let run = |snapshot: StateSnapshot| {
        let mut engine = StrategyEngine::new();
        engine.install_snapshot(snapshot).unwrap();
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
    };
    let first = run(snapshot.clone());
    let second = run(snapshot);
    assert_eq!(first, second);
    assert_eq!(first[0].quote_sequence, 2);
}

#[test]
fn dependency_routing_uses_composite_kind_and_only_changed_contract() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    add_btc_short(&mut snapshot);
    snapshot.aggregate_dependencies = vec![
        AggregateDependencySnapshot {
            id: 7,
            kind: "cross_symbol".to_owned(),
            contracts: vec!["BTC_USDT".to_owned(), "SOXL_USDT".to_owned()],
            version: 1,
        },
        AggregateDependencySnapshot {
            id: 7,
            kind: "same_symbol".to_owned(),
            contracts: vec!["SOXL_USDT".to_owned()],
            version: 1,
        },
    ];
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    engine
        .process_batch(vec![bbo(1, "BTC_USDT", "100", "100")])
        .unwrap();
    assert_eq!(
        engine.last_affected_aggregates(),
        &[AggregateId {
            kind: AggregateKind::CrossSymbol,
            id: 7,
        }]
    );
}

#[test]
fn cross_symbol_trigger_emits_both_legs_with_complete_fixed_evidence() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    add_btc_short(&mut snapshot);
    snapshot.symbols[1].direction = "long".to_owned();
    snapshot.contracts[1].multiplier = fixed("0.01");
    snapshot.cycles[1].side = "long".to_owned();
    snapshot.cycles[1].next_layer = 3;
    snapshot.cycle_trackers[1].rolling_base_reference_quantity = Some(fixed("50"));
    snapshot.positions[1].local_long_size = fixed("100");
    snapshot.positions[1].local_long_average_price = Some(fixed("95"));
    snapshot.positions[1].local_short_size = fixed("0");
    snapshot.positions[1].local_short_average_price = None;
    snapshot.positions[1].gate_long_size = Some(fixed("100"));
    snapshot.positions[1].gate_long_entry_price = Some(fixed("95"));
    snapshot.positions[1].gate_short_size = Some(fixed("0"));
    snapshot.positions[1].gate_short_entry_price = None;
    snapshot.virtual_batches[1].original_quantity = fixed("50");
    snapshot.virtual_batches[1].remaining_quantity = fixed("50");
    snapshot.virtual_batches.push(VirtualBatchSnapshot {
        id: 403,
        cycle_id: 202,
        sequence_no: 2,
        layer_no: 1,
        source_order_id: 603,
        original_quantity: fixed("50"),
        remaining_quantity: fixed("50"),
        average_price: fixed("90"),
    });
    snapshot.cross_symbol_aggregate_enabled = true;
    snapshot.target_selections.push(TargetSelectionSnapshot {
        id: 701,
        symbol_id: 2,
        contract: "BTC_USDT".to_owned(),
        side: "long".to_owned(),
        max_loss_layers: 1,
        target_active_layers: 2,
        candidate_digest: "860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9"
            .to_owned(),
        selection_seed: 0,
        target_reference_version: 1,
        version: 1,
    });
    snapshot
        .cross_symbol_aggregate_groups
        .push(CrossSymbolAggregateSnapshot {
            id: 7,
            owner_symbol_id: 1,
            source_symbol_id: 1,
            target_symbol_id: 2,
            source_run_id: 101,
            source_cycle_id: 201,
            source_batch_id: 401,
            target_cycle_id: 202,
            source_contract: "SOXL_USDT".to_owned(),
            source_side: "long".to_owned(),
            target_contract: "BTC_USDT".to_owned(),
            target_side: "long".to_owned(),
            target_loss_layers: 1,
            target_active_layers: 2,
            target_reference_version: 1,
            config_version: 1,
            selection_version: 1,
            selection_share: fixed("0.5"),
            source_quantity: fixed("1"),
            target_reference_quantity: fixed("50"),
            source_entry_price: fixed("100"),
            target_reference_price: fixed("100"),
            source_contract_multiplier: fixed("1"),
            target_contract_multiplier: fixed("0.01"),
            raw_target_quantity: fixed("50"),
            target_quantity: fixed("50"),
            source_notional_usdt: fixed("100"),
            source_projected_pnl_usdt: fixed("0"),
            target_projected_pnl_usdt: fixed("0"),
            combined_projected_pnl_usdt: fixed("0"),
            current_profit_rate: fixed("0"),
            status: "tracking".to_owned(),
            active_tier: None,
            peak_profit_rate: fixed("0"),
            trigger_profit_rate: None,
            version: 1,
        });
    snapshot.cross_symbol_legs.extend([
        CrossSymbolLegSnapshot {
            id: 801,
            aggregate_group_id: 7,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            cycle_id: 201,
            planned_quantity: fixed("1"),
            filled_quantity: fixed("0"),
            average_fill_price: None,
            client_tag: "cross-source".to_owned(),
            status: "pending".to_owned(),
            version: 1,
        },
        CrossSymbolLegSnapshot {
            id: 802,
            aggregate_group_id: 7,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            cycle_id: 202,
            planned_quantity: fixed("50"),
            filled_quantity: fixed("0"),
            average_fill_price: None,
            client_tag: "cross-target".to_owned(),
            status: "pending".to_owned(),
            version: 1,
        },
    ]);
    snapshot
        .aggregate_dependencies
        .push(AggregateDependencySnapshot {
            id: 7,
            kind: "cross_symbol".to_owned(),
            contracts: vec!["BTC_USDT".to_owned(), "SOXL_USDT".to_owned()],
            version: 1,
        });

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "100"),
            bbo(2, "BTC_USDT", "100", "100"),
            bbo(3, "SOXL_USDT", "120", "120"),
            bbo(4, "BTC_USDT", "85", "85"),
            bbo(5, "SOXL_USDT", "116", "116"),
        ])
        .unwrap();

    assert_eq!(candidates.len(), 2);
    assert_eq!(
        candidates[0].trigger_identity,
        candidates[1].trigger_identity
    );
    assert_ne!(candidates[0].candidate_id, candidates[1].candidate_id);
    assert_eq!(candidates[0].quantity, fixed("1"));
    assert_eq!(candidates[1].quantity, fixed("25"));
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.contract.as_str())
            .collect::<Vec<_>>(),
        vec!["SOXL_USDT", "BTC_USDT"]
    );
    for candidate in candidates {
        let evidence = candidate.calculation_evidence;
        assert_eq!(evidence.actual_layer, Some(2));
        assert_eq!(evidence.share, Some(fixed("0.25")));
        assert_eq!(evidence.source_value, Some(fixed("100")));
        assert_eq!(evidence.target_reference_price, Some(fixed("100")));
        assert_eq!(evidence.quantity_before_rounding, Some(fixed("25")));
        assert_eq!(evidence.quantity_after_rounding, Some(fixed("25")));
        assert!(!evidence.batch_ids.is_empty());
    }
}

#[test]
fn same_contract_selection_falls_back_to_normal_same_symbol_exit() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.cross_symbol_aggregate_enabled = true;
    snapshot.target_selections.push(TargetSelectionSnapshot {
        id: 701,
        symbol_id: 1,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        max_loss_layers: 1,
        target_active_layers: 1,
        candidate_digest: "1c7760efc5c2d7c327829e22d35409f91686645c0b4eb1fd147063048b341d55"
            .to_owned(),
        selection_seed: 0,
        target_reference_version: 1,
        version: 1,
    });

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].aggregate_group_version, 1);
    assert!(candidates[0].calculation_evidence.share.is_none());
}
