use std::collections::BTreeSet;

use market_engine::{
    Fixed18,
    dependency::{AggregateId, AggregateKind},
    engine::{DispatchOutcome, DispatchUpdate, EngineFault, FillUpdate, StrategyEngine},
    gate::{Contract, GateInbound, GatePublicStream},
    market::BboEvent,
    protocol::{
        AggregateAllocationFillProof, AggregateBatchFillProof, AggregateBatchPostStateProof,
        AggregateFillTransitionProof, AggregateLegFillProof, AggregateQuantityLockFillProof,
        CalculationEvidence, CandidatePrepared, EngineFrame, EngineMessage, FrameHeader,
        OrderCandidate, PreparedAggregateAllocationBinding, encode_frame,
    },
    state::{
        AggregateDependencySnapshot, AggregateOrderOwnerSnapshot, ContractMetadataSnapshot,
        CrossSymbolAggregateSnapshot, CrossSymbolAllocationSnapshot, CrossSymbolLegSnapshot,
        CycleTrackerSnapshot, PendingOrderLockSnapshot, PositionSnapshot, QuantityLockSnapshot,
        RunTrackerSnapshot, SameSymbolAggregateSnapshot, SameSymbolAllocationSnapshot,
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
        received_at: 1_786_330_923_000 + sequence,
    }
}

fn prepare_test_aggregate_candidate(
    engine: &mut StrategyEngine,
    candidate: &OrderCandidate,
    intent_id: &str,
    kind: AggregateKind,
) {
    let (role, allocation_id, batch_id) =
        match (kind, candidate.contract.as_str(), candidate.side.as_str()) {
            (AggregateKind::SameSymbol, _, "sell") => ("initiator", 901, 401),
            (AggregateKind::SameSymbol, _, "buy") => ("opposite", 902, 402),
            (AggregateKind::CrossSymbol, "SOXL_USDT", _) => ("source", 1_001, 401),
            (AggregateKind::CrossSymbol, "BTC_USDT", _) => ("target", 1_002, 402),
            other => panic!("unsupported aggregate test candidate: {other:?}"),
        };
    let kind_name = match kind {
        AggregateKind::SameSymbol => "same_symbol",
        AggregateKind::CrossSymbol => "cross_symbol",
    };
    engine
        .apply_candidate_prepared(
            "gen-a",
            CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity.clone(),
                intent_id: intent_id.to_owned(),
                aggregate_allocations: vec![PreparedAggregateAllocationBinding {
                    allocation_id,
                    kind: kind_name.to_owned(),
                    aggregate_group_id: 7,
                    candidate_id: candidate.candidate_id.clone(),
                    trigger_identity: candidate.trigger_identity.clone(),
                    role: role.to_owned(),
                    batch_id,
                    intent_id: intent_id.to_owned(),
                }],
            },
        )
        .unwrap();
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

fn same_symbol_aggregate_snapshot(generation: &str) -> StateSnapshot {
    let mut snapshot = one_symbol_snapshot(generation, "running", true);
    snapshot.symbols[0].direction = "both".to_owned();
    snapshot.positions[0].local_long_size = fixed("2");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].local_short_size = fixed("1");
    snapshot.positions[0].local_short_average_price = Some(fixed("110"));
    snapshot.positions[0].gate_long_size = Some(fixed("2"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("100"));
    snapshot.positions[0].gate_short_size = Some(fixed("1"));
    snapshot.positions[0].gate_short_entry_price = Some(fixed("110"));
    snapshot.virtual_batches[0].original_quantity = fixed("2");
    snapshot.virtual_batches[0].remaining_quantity = fixed("2");
    snapshot.cycle_trackers[0].rolling_base_reference_quantity = Some(fixed("2"));
    snapshot.cycles.push(SideCycleSnapshot {
        id: 202,
        run_id: 101,
        side: "short".to_owned(),
        cycle_no: 2,
        status: "running".to_owned(),
        next_layer: 2,
        last_fill_price: Some(fixed("110")),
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
        rolling_base_reference_average_price: Some(fixed("110")),
        rolling_base_refill_order_id: None,
        rolling_base_reference_version: 1,
        last_market_at_ms: None,
        version: 1,
    });
    snapshot.virtual_batches.push(VirtualBatchSnapshot {
        id: 402,
        cycle_id: 202,
        sequence_no: 1,
        layer_no: 0,
        source_order_id: 602,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("110"),
    });
    snapshot
        .same_symbol_aggregate_groups
        .push(SameSymbolAggregateSnapshot {
            id: 7,
            run_id: 101,
            initiator_cycle_id: 201,
            opposite_cycle_id: 202,
            initiator_side: "long".to_owned(),
            status: "active".to_owned(),
            opposite_layer_count: 1,
            total_layer_count: 2,
            replan_requested: false,
            selection_share: fixed("0.5"),
            initiator_quantity: fixed("2"),
            aggregate_quantity: fixed("1"),
            net_quantity: fixed("1"),
            initiator_reference_price: fixed("100"),
            opposite_reference_quantity: Some(fixed("1")),
            opposite_reference_price: fixed("110"),
            virtual_price: fixed("100"),
            active_tier: None,
            peak_profit_rate: fixed("0"),
            trigger_price: None,
            version: 1,
        });
    snapshot.same_symbol_allocations.extend([
        SameSymbolAllocationSnapshot {
            id: 901,
            aggregate_group_id: 7,
            leg: "initiator".to_owned(),
            batch_id: 401,
            planned_quantity: fixed("2"),
            applied_quantity: fixed("1"),
        },
        SameSymbolAllocationSnapshot {
            id: 902,
            aggregate_group_id: 7,
            leg: "opposite".to_owned(),
            batch_id: 402,
            planned_quantity: fixed("1"),
            applied_quantity: fixed("0.25"),
        },
    ]);
    snapshot
        .aggregate_dependencies
        .push(AggregateDependencySnapshot {
            id: 7,
            kind: "same_symbol".to_owned(),
            contracts: vec!["SOXL_USDT".to_owned()],
            version: 1,
        });
    snapshot
}

fn terminal_cross_symbol_snapshot() -> StateSnapshot {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    add_btc_short(&mut snapshot);
    snapshot.symbols[1].direction = "long".to_owned();
    snapshot.contracts[1].multiplier = fixed("0.01");
    snapshot.cycles[1].side = "long".to_owned();
    snapshot.cycles[1].next_layer = 3;
    snapshot.cycle_trackers[1].rolling_base_reference_quantity = Some(fixed("50"));
    snapshot.positions[1].local_long_size = fixed("75");
    snapshot.positions[1].local_long_average_price = Some(fixed("93.333333333333333333"));
    snapshot.positions[1].local_short_size = fixed("0");
    snapshot.positions[1].local_short_average_price = None;
    snapshot.positions[1].gate_long_size = Some(fixed("75"));
    snapshot.positions[1].gate_long_entry_price = Some(fixed("93.333333333333333333"));
    snapshot.positions[1].gate_short_size = Some(fixed("0"));
    snapshot.positions[1].gate_short_entry_price = None;
    snapshot.virtual_batches[1].original_quantity = fixed("50");
    snapshot.virtual_batches[1].remaining_quantity = fixed("25");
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
        max_loss_layers: 2,
        target_active_layers: 2,
        candidate_digest: "860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9"
            .to_owned(),
        selection_seed: 0,
        candidate_material: "BTC_USDT:long".to_owned(),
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
            target_loss_layers: 2,
            target_active_layers: 2,
            target_reference_version: 1,
            config_version: 1,
            selection_version: 1,
            selection_share: fixed("0.25"),
            source_quantity: fixed("1"),
            target_reference_quantity: fixed("50"),
            source_entry_price: fixed("100"),
            target_reference_price: fixed("100"),
            source_contract_multiplier: fixed("1"),
            target_contract_multiplier: fixed("0.01"),
            raw_target_quantity: fixed("25"),
            target_quantity: fixed("25"),
            source_notional_usdt: fixed("100"),
            source_projected_pnl_usdt: fixed("0"),
            target_projected_pnl_usdt: fixed("0"),
            combined_projected_pnl_usdt: fixed("0"),
            current_profit_rate: fixed("0"),
            status: "draining".to_owned(),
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
            version: 5,
        },
        CrossSymbolLegSnapshot {
            id: 802,
            aggregate_group_id: 7,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            cycle_id: 202,
            planned_quantity: fixed("25"),
            filled_quantity: fixed("25"),
            average_fill_price: Some(fixed("100")),
            client_tag: "cross-target".to_owned(),
            status: "filled".to_owned(),
            version: 4,
        },
    ]);
    snapshot
        .cross_symbol_allocations
        .push(CrossSymbolAllocationSnapshot {
            id: 1_002,
            aggregate_group_id: 7,
            leg_id: 802,
            batch_id: 402,
            planned_quantity: fixed("25"),
            applied_quantity: fixed("25"),
        });
    snapshot.quantity_locks.extend([
        QuantityLockSnapshot {
            id: 901,
            aggregate_group_id: 7,
            cycle_id: 201,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("1"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 3,
        },
        QuantityLockSnapshot {
            id: 902,
            aggregate_group_id: 7,
            cycle_id: 202,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("25"),
            consumed_quantity: fixed("25"),
            status: "active".to_owned(),
            version: 4,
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
    assert_eq!(snapshot.validate(), Ok(()));
    snapshot
}

fn active_cross_symbol_snapshot() -> StateSnapshot {
    let mut snapshot = terminal_cross_symbol_snapshot();
    snapshot.cross_symbol_aggregate_groups[0].status = "prepared".to_owned();
    snapshot.positions[1].local_long_size = fixed("100");
    snapshot.positions[1].local_long_average_price = Some(fixed("95"));
    snapshot.positions[1].gate_long_size = Some(fixed("100"));
    snapshot.positions[1].gate_long_entry_price = Some(fixed("95"));
    snapshot.virtual_batches[1].remaining_quantity = fixed("50");
    let target_leg = snapshot
        .cross_symbol_legs
        .iter_mut()
        .find(|leg| leg.role == "target")
        .unwrap();
    target_leg.filled_quantity = fixed("0");
    target_leg.average_fill_price = None;
    target_leg.status = "pending".to_owned();
    target_leg.version = 5;
    snapshot.cross_symbol_allocations.clear();
    let target_lock = snapshot
        .quantity_locks
        .iter_mut()
        .find(|lock| lock.role == "target")
        .unwrap();
    target_lock.consumed_quantity = fixed("0");
    target_lock.version = 5;
    assert_eq!(snapshot.validate(), Ok(()));
    snapshot
}

#[test]
fn prepared_cross_snapshot_emits_both_pending_legs_from_one_trigger() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(active_cross_symbol_snapshot())
        .unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    let roles = candidates
        .iter()
        .filter_map(|candidate| {
            candidate
                .aggregate_plan
                .as_ref()
                .map(|plan| plan.role.as_str())
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(roles, BTreeSet::from(["source", "target"]));
    assert_eq!(candidates.len(), 2);
}

fn terminal_cross_fill_case() -> (StrategyEngine, FillUpdate) {
    let initial = terminal_cross_symbol_snapshot();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    let candidate = candidates
        .into_iter()
        .find(|candidate| candidate.contract == "SOXL_USDT")
        .expect("source terminal candidate");
    engine
        .apply_candidate_prepared(
            "gen-a",
            CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity.clone(),
                intent_id: "terminal-source-intent".to_owned(),
                aggregate_allocations: vec![PreparedAggregateAllocationBinding {
                    allocation_id: 1_001,
                    kind: "cross_symbol".to_owned(),
                    aggregate_group_id: 7,
                    candidate_id: candidate.candidate_id.clone(),
                    trigger_identity: candidate.trigger_identity.clone(),
                    role: "source".to_owned(),
                    batch_id: 401,
                    intent_id: "terminal-source-intent".to_owned(),
                }],
            },
        )
        .unwrap();

    let mut post = initial;
    post.state_version = 2;
    post.positions[0].position_version = 2;
    post.positions[0].local_long_size = fixed("0");
    post.positions[0].local_long_average_price = None;
    post.positions[0].gate_long_size = Some(fixed("0"));
    post.positions[0].gate_long_entry_price = None;
    post.runs[0].position_version = 2;
    post.virtual_batches[0].remaining_quantity = fixed("0");
    post.cycles[0].version = 2;
    post.cycle_trackers[0].version = 2;
    post.cross_symbol_aggregate_groups.clear();
    post.cross_symbol_legs.clear();
    post.cross_symbol_allocations.clear();
    post.quantity_locks.clear();
    post.aggregate_dependencies.clear();
    assert_eq!(post.validate(), Ok(()));

    let update = FillUpdate {
        engine_generation: "gen-a".to_owned(),
        candidate_id: candidate.candidate_id,
        intent_id: "terminal-source-intent".to_owned(),
        position_id: 101,
        position_version: 2,
        state_version: 2,
        terminal: true,
        aggregate_transition: Some(AggregateFillTransitionProof {
            kind: "cross_symbol".to_owned(),
            aggregate_group_id: 7,
            expected_root_version: 1,
            outcome: "terminal".to_owned(),
            leg: "source".to_owned(),
            cycle_id: 201,
            cycle_version_before: 1,
            cycle_version: 2,
            position_id: 101,
            position_version_before: 1,
            position_version: 2,
            position_size_before: fixed("1"),
            position_size_after: fixed("0"),
            position_average_price_before: Some(fixed("100")),
            position_average_price_after: None,
            actual_fill_quantity: fixed("1"),
            leg_fill: Some(AggregateLegFillProof {
                leg_id: 801,
                version_before: 5,
                version_after: 6,
                planned_quantity: fixed("1"),
                filled_quantity_before: fixed("0"),
                filled_quantity_after: fixed("1"),
            }),
            allocation_fills: vec![AggregateAllocationFillProof {
                allocation_id: 1_001,
                leg_id: Some(801),
                batch_id: 401,
                applied_quantity_before: fixed("0"),
                applied_quantity_after: fixed("1"),
            }],
            quantity_lock_fill: Some(AggregateQuantityLockFillProof {
                lock_id: 901,
                version_before: 3,
                version_after: 4,
                quantity: fixed("1"),
                consumed_quantity_before: fixed("0"),
                consumed_quantity_after: fixed("1"),
            }),
            batch_fills: vec![AggregateBatchFillProof {
                batch_id: 401,
                cycle_id: 201,
                sequence_no: 1,
                remaining_quantity_before: fixed("1"),
                remaining_quantity_after: fixed("0"),
                average_price_before: fixed("100"),
                after: AggregateBatchPostStateProof::Active {
                    average_price_after: fixed("100"),
                },
            }],
        }),
        position: Some(post.positions[0].clone()),
        cycles: vec![post.cycles[0].clone()],
        cycle_trackers: vec![post.cycle_trackers[0].clone()],
        virtual_batches: vec![post.virtual_batches[0].clone()],
        same_symbol_aggregate_groups: vec![],
        same_symbol_allocations: vec![],
        cross_symbol_aggregate_groups: vec![],
        cross_symbol_legs: vec![],
        cross_symbol_allocations: vec![],
        quantity_locks: vec![],
        aggregate_dependencies: vec![],
    };
    (engine, update)
}

#[test]
fn real_aggregate_candidates_encode_when_each_leg_plan_is_an_evidence_subset() {
    let mut same = StrategyEngine::new();
    same.install_snapshot(same_symbol_aggregate_snapshot("gen-a"))
        .unwrap();
    let same_candidates = same
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    let same_audit = same.aggregate_audits().unwrap().remove(0);
    assert_eq!(same_audit.kind, "same_symbol");
    assert_eq!(same_audit.current_rate, Some(fixed("2")));
    assert_eq!(same_audit.peak_rate, fixed("5"));
    assert_eq!(same_audit.trigger_rate, Some(fixed("4.5")));
    assert_eq!(same_audit.callback_price, Some(fixed("104.5")));

    let mut cross = StrategyEngine::new();
    cross
        .install_snapshot(terminal_cross_symbol_snapshot())
        .unwrap();
    let mut cross_candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        cross_candidates.extend(cross.process_batch(vec![event]).unwrap());
    }
    let cross_audit = cross.aggregate_audits().unwrap().remove(0);
    assert_eq!(cross_audit.kind, "cross_symbol");
    assert_eq!(cross_audit.source_contract, "SOXL_USDT");
    assert_eq!(cross_audit.target_contract, "BTC_USDT");
    assert_eq!(cross_audit.current_rate, Some(fixed("12.25")));
    assert_eq!(cross_audit.dynamic_layer, 2);
    assert_eq!(cross_audit.selection_share, fixed("0.25"));
    assert_eq!(cross_audit.peak_rate, fixed("16.25"));
    assert_eq!(cross_audit.trigger_rate, Some(fixed("14.625")));
    assert_eq!(cross_audit.callback_price, None);

    let same_aggregate_candidates = same_candidates
        .into_iter()
        .filter(|candidate| candidate.aggregate_plan.is_some())
        .collect::<Vec<_>>();
    let cross_aggregate_candidates = cross_candidates
        .into_iter()
        .filter(|candidate| candidate.aggregate_plan.is_some())
        .collect::<Vec<_>>();
    assert_eq!(same_aggregate_candidates.len(), 2);
    assert_eq!(cross_aggregate_candidates.len(), 1);
    let aggregate_candidates = same_aggregate_candidates
        .into_iter()
        .chain(cross_aggregate_candidates);
    for (index, candidate) in aggregate_candidates.into_iter().enumerate() {
        let plan = candidate.aggregate_plan.as_ref().unwrap();
        let planned_batches = plan
            .allocations
            .iter()
            .map(|allocation| allocation.batch_id.to_string())
            .collect::<std::collections::BTreeSet<_>>();
        let evidence_batches = candidate
            .calculation_evidence
            .batch_ids
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        assert!(planned_batches.is_subset(&evidence_batches));
        assert!(planned_batches.len() < evidence_batches.len());

        let frame = EngineFrame {
            header: FrameHeader {
                protocol_version: 1,
                engine_generation: "gen-a".to_owned(),
                strategy_group_id: 1,
                message_id: format!("00000000-0000-0000-0000-{index:012x}"),
                sent_at: 1_786_330_923_100 + index as u64,
            },
            message: EngineMessage::OrderCandidate(Box::new(candidate)),
        };
        encode_frame(&frame).expect("real aggregate candidate must encode");
    }
}

fn add_sol_long_three_layers(snapshot: &mut StateSnapshot) {
    snapshot.desired_contracts.push("SOL_USDT".to_owned());
    snapshot.desired_contracts.sort();
    snapshot.symbols.push(StrategySymbolSnapshot {
        id: 3,
        strategy_id: 13,
        contract: "SOL_USDT".to_owned(),
        lifecycle_state: "running".to_owned(),
        direction: "long".to_owned(),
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
        id: 3,
        contract: "SOL_USDT".to_owned(),
        status: "trading".to_owned(),
        multiplier: fixed("0.01"),
        quantity_min: fixed("1"),
        quantity_max: Some(fixed("100000")),
        quantity_step: fixed("1"),
        price_step: fixed("0.01"),
        leverage_max: fixed("10"),
        contract_revision: Some("rev-1".to_owned()),
    });
    snapshot.runs.push(StrategyRunSnapshot {
        id: 103,
        symbol_id: 3,
        strategy_id: 13,
        contract: "SOL_USDT".to_owned(),
        status: "running".to_owned(),
        desired_state: "running".to_owned(),
        position_version: 1,
    });
    snapshot.run_trackers.push(RunTrackerSnapshot {
        id: 253,
        run_id: 103,
        command_kind: "start".to_owned(),
        command_sequence: 1,
        risk_action: "normal".to_owned(),
        consecutive_rest_failures: 0,
        cross_first_order_aggregate_status: "disabled".to_owned(),
        last_market_at_ms: None,
        version: 1,
    });
    snapshot.cycles.push(SideCycleSnapshot {
        id: 203,
        run_id: 103,
        side: "long".to_owned(),
        cycle_no: 1,
        status: "running".to_owned(),
        next_layer: 4,
        last_fill_price: Some(fixed("80")),
        armed: false,
        extremum_price: None,
        peak_profit_rate: fixed("0"),
        active_tier: None,
        version: 1,
    });
    snapshot.cycle_trackers.push(CycleTrackerSnapshot {
        id: 303,
        cycle_id: 203,
        replenishment_armed: false,
        replenishment_target_price: None,
        active_tier_snapshot: None,
        take_profit_target_price: None,
        base_exit_entitlement_carry: fixed("0"),
        rolling_base_batch_id: Some(404),
        rolling_base_reference_quantity: Some(fixed("50")),
        rolling_base_reference_average_price: Some(fixed("100")),
        rolling_base_refill_order_id: None,
        rolling_base_reference_version: 1,
        last_market_at_ms: None,
        version: 1,
    });
    snapshot.positions.push(PositionSnapshot {
        id: 103,
        run_id: 103,
        contract: "SOL_USDT".to_owned(),
        position_version: 1,
        local_long_size: fixed("150"),
        local_long_average_price: Some(fixed("90")),
        local_short_size: fixed("0"),
        local_short_average_price: None,
        gate_observation_id: Some(503),
        gate_long_size: Some(fixed("150")),
        gate_long_entry_price: Some(fixed("90")),
        gate_short_size: Some(fixed("0")),
        gate_short_entry_price: None,
    });
    snapshot.virtual_batches.extend([
        VirtualBatchSnapshot {
            id: 404,
            cycle_id: 203,
            sequence_no: 1,
            layer_no: 0,
            source_order_id: 604,
            original_quantity: fixed("50"),
            remaining_quantity: fixed("50"),
            average_price: fixed("100"),
        },
        VirtualBatchSnapshot {
            id: 405,
            cycle_id: 203,
            sequence_no: 2,
            layer_no: 1,
            source_order_id: 605,
            original_quantity: fixed("50"),
            remaining_quantity: fixed("50"),
            average_price: fixed("90"),
        },
        VirtualBatchSnapshot {
            id: 406,
            cycle_id: 203,
            sequence_no: 3,
            layer_no: 2,
            source_order_id: 606,
            original_quantity: fixed("50"),
            remaining_quantity: fixed("50"),
            average_price: fixed("80"),
        },
    ]);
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
fn strategy_audit_exposes_live_dynamic_layer_and_trigger_trackers() {
    let mut replenishment = StrategyEngine::new();
    replenishment
        .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
        .unwrap();
    assert_eq!(
        replenishment.strategy_audits().unwrap()[0].dynamic_layer,
        None
    );
    assert!(
        replenishment
            .process_batch(vec![bbo(1, "SOXL_USDT", "94", "94")])
            .unwrap()
            .is_empty()
    );
    let audit = replenishment.strategy_audits().unwrap().remove(0);
    assert_eq!(audit.contract, "SOXL_USDT");
    assert_eq!(audit.side, "long");
    assert_eq!(
        audit.dynamic_layer,
        Some(2),
        "the losing base plus the crossed, unfilled layer-two boundary"
    );
    assert!(audit.replenishment_armed);
    assert_eq!(audit.replenishment_peak, Some(fixed("94")));
    assert_eq!(audit.replenishment_callback_price, Some(fixed("94.94")));
    assert_eq!(audit.take_profit_tier, None);
    assert_eq!(audit.take_profit_callback_price, None);

    let mut take_profit = StrategyEngine::new();
    take_profit
        .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
        .unwrap();
    assert!(
        take_profit
            .process_batch(vec![bbo(1, "SOXL_USDT", "105", "105")])
            .unwrap()
            .is_empty()
    );
    let audit = take_profit.strategy_audits().unwrap().remove(0);
    assert_eq!(audit.dynamic_layer, Some(0));
    assert!(!audit.replenishment_armed);
    assert_eq!(audit.take_profit_tier, Some(4));
    assert_eq!(audit.take_profit_peak_rate, fixed("5"));
    assert_eq!(audit.take_profit_callback_price, Some(fixed("104.5")));
}

#[test]
fn fresh_engine_generation_hydrates_authoritative_trailing_extrema() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-restart");
    snapshot.cycles[0].armed = true;
    snapshot.cycles[0].extremum_price = Some(fixed("90"));
    snapshot.cycles[0].peak_profit_rate = fixed("5");
    snapshot.cycles[0].active_tier = Some(4);
    snapshot.cycle_trackers[0].replenishment_armed = true;
    snapshot.cycle_trackers[0].replenishment_target_price = Some(fixed("90.9"));
    snapshot.cycle_trackers[0].active_tier_snapshot = Some(4);
    snapshot.cycle_trackers[0].take_profit_target_price = Some(fixed("104.5"));
    snapshot.same_symbol_aggregate_groups[0].active_tier = Some(4);
    snapshot.same_symbol_aggregate_groups[0].peak_profit_rate = fixed("5");
    snapshot.same_symbol_aggregate_groups[0].trigger_price = Some(fixed("104.5"));

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    let strategy = engine
        .strategy_audits()
        .unwrap()
        .into_iter()
        .find(|audit| audit.side == "long")
        .unwrap();
    assert!(strategy.replenishment_armed);
    assert_eq!(strategy.replenishment_peak, Some(fixed("90")));
    assert_eq!(strategy.take_profit_tier, Some(4));
    assert_eq!(strategy.take_profit_peak_rate, fixed("5"));
    assert_eq!(strategy.take_profit_callback_price, Some(fixed("104.5")));

    let aggregate = engine.aggregate_audits().unwrap().remove(0);
    assert_eq!(aggregate.active_tier, Some(4));
    assert_eq!(aggregate.peak_rate, fixed("5"));
    assert_eq!(aggregate.trigger_rate, Some(fixed("4.5")));
}

#[test]
fn equivalent_same_generation_resnapshot_preserves_hot_take_profit_extremum() {
    let snapshot = one_symbol_snapshot("gen-a", "running", true);
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot.clone()).unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(9, "SOXL_USDT", "105", "105")])
            .unwrap()
            .is_empty()
    );
    let before = engine.strategy_audits().unwrap().remove(0);
    assert_eq!(before.take_profit_tier, Some(4));
    assert_eq!(before.take_profit_peak_rate, fixed("5"));

    let mut refreshed = snapshot;
    refreshed.state_version = 2;
    engine.install_snapshot(refreshed).unwrap();

    let after = engine.strategy_audits().unwrap().remove(0);
    assert_eq!(after.take_profit_tier, Some(4));
    assert_eq!(after.take_profit_peak_rate, fixed("5"));
    assert_eq!(after.take_profit_callback_price, Some(fixed("104.5")));

    engine
        .seed_quotes(vec![bbo(1, "SOXL_USDT", "106", "106")])
        .unwrap();
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "104", "104")])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
}

#[test]
fn first_quote_after_hydrated_restart_can_fire_the_existing_replenishment() {
    let mut snapshot = one_symbol_snapshot("gen-restart", "running", true);
    snapshot.cycles[0].armed = true;
    snapshot.cycles[0].extremum_price = Some(fixed("90"));
    snapshot.cycle_trackers[0].replenishment_armed = true;
    snapshot.cycle_trackers[0].replenishment_target_price = Some(fixed("90.9"));
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    let candidates = engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "91", "91")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "replenishment");
}

#[test]
fn strategy_audit_hydrates_persisted_target_peak_on_restart() {
    let mut snapshot = terminal_cross_symbol_snapshot();
    snapshot.cycles[1].peak_profit_rate = fixed("5");
    snapshot.cycles[1].active_tier = Some(4);
    snapshot.cycle_trackers[1].active_tier_snapshot = Some(4);
    snapshot.cycle_trackers[1].take_profit_target_price = Some(fixed("95"));

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let audit = engine
        .strategy_audits()
        .unwrap()
        .into_iter()
        .find(|audit| audit.contract == "BTC_USDT" && audit.side == "long")
        .unwrap();
    assert_eq!(audit.take_profit_tier, Some(4));
    assert_eq!(audit.take_profit_peak_rate, fixed("5"));
    assert!(audit.take_profit_callback_price.is_some());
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
fn failed_batch_restores_hot_runtime_without_cloning_the_authoritative_snapshot() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(one_symbol_snapshot("gen-a", "running", false))
        .unwrap();

    let error = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "101"),
            bbo(2, "BTC_USDT", "200", "201"),
        ])
        .unwrap_err();

    assert_eq!(error, EngineFault::UnknownContract);
    assert!(engine.quote_audits().is_empty());
    assert!(engine.requires_resnapshot());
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
fn remove_then_readd_contract_discards_the_old_quote_and_requires_a_new_bbo() {
    let initial = one_symbol_snapshot("gen-a", "running", false);
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let first = engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "100", "101")])
        .unwrap()
        .pop()
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: first.candidate_id,
            intent_id: None,
            outcome: DispatchOutcome::Rejected,
        })
        .unwrap();

    let mut removed = initial.clone();
    removed.config_version = 2;
    removed.state_version = 2;
    removed.desired_contracts.clear();
    removed.contracts.clear();
    engine.replace_config(removed).unwrap();
    let mut readded = initial;
    readded.config_version = 3;
    readded.state_version = 3;
    engine.replace_config(readded).unwrap();
    assert!(engine.process_batch(Vec::new()).unwrap().is_empty());
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "100", "101")])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "initial");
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
    assert_eq!(first[0].quote_received_at, 1_786_330_923_002);
    assert_ne!(first[0].quote_received_at, 1_002);
}

#[test]
fn cross_symbol_trigger_rejects_stale_peer_and_retargets_to_unique_sol_with_complete_evidence() {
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
        max_loss_layers: 2,
        target_active_layers: 2,
        candidate_digest: "860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9"
            .to_owned(),
        selection_seed: 0,
        candidate_material: "BTC_USDT:long".to_owned(),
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
            target_loss_layers: 2,
            target_active_layers: 2,
            target_reference_version: 1,
            config_version: 1,
            selection_version: 1,
            selection_share: fixed("0.25"),
            source_quantity: fixed("1"),
            target_reference_quantity: fixed("50"),
            source_entry_price: fixed("100"),
            target_reference_price: fixed("100"),
            source_contract_multiplier: fixed("1"),
            target_contract_multiplier: fixed("0.01"),
            raw_target_quantity: fixed("25"),
            target_quantity: fixed("25"),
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
            planned_quantity: fixed("25"),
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

    let mut missing_dependency = StrategyEngine::new();
    let mut missing = snapshot.clone();
    missing.aggregate_dependencies.clear();
    assert_eq!(
        missing_dependency.install_snapshot(missing),
        Err(market_engine::engine::EngineFault::InvalidSnapshot)
    );

    let stale_snapshot = snapshot.clone();
    let mut prepared_without_locks = stale_snapshot.clone();
    prepared_without_locks.cross_symbol_aggregate_groups[0].status = "prepared".to_owned();
    assert_eq!(
        StrategyEngine::new().install_snapshot(prepared_without_locks),
        Err(EngineFault::InvalidSnapshot),
        "prepared aggregate requires both source and target locks"
    );
    let mut prepared_with_one_lock = stale_snapshot.clone();
    prepared_with_one_lock.cross_symbol_aggregate_groups[0].status = "prepared".to_owned();
    prepared_with_one_lock
        .quantity_locks
        .push(QuantityLockSnapshot {
            id: 901,
            aggregate_group_id: 7,
            cycle_id: 201,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("1"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 1,
        });
    assert_eq!(
        StrategyEngine::new().install_snapshot(prepared_with_one_lock),
        Err(EngineFault::InvalidSnapshot),
        "one aggregate lock cannot stand in for the exact role pair"
    );
    let mut prepared_with_owned_order = stale_snapshot.clone();
    prepared_with_owned_order.cross_symbol_aggregate_groups[0].status = "prepared".to_owned();
    prepared_with_owned_order.quantity_locks.extend([
        QuantityLockSnapshot {
            id: 901,
            aggregate_group_id: 7,
            cycle_id: 201,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("1"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 1,
        },
        QuantityLockSnapshot {
            id: 902,
            aggregate_group_id: 7,
            cycle_id: 202,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("25"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 1,
        },
    ]);
    prepared_with_owned_order
        .pending_order_locks
        .push(PendingOrderLockSnapshot {
            id: 951,
            run_id: 101,
            cycle_id: 201,
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            purpose: "take_profit".to_owned(),
            kind: "ordinary".to_owned(),
            client_tag: "cross-source-a1".to_owned(),
            status: "submitted".to_owned(),
            requested_quantity: fixed("1"),
            filled_quantity: fixed("0"),
            reduce_only: true,
            layer_no: Some(1),
            version: 1,
            aggregate_owner: Some(AggregateOrderOwnerSnapshot {
                kind: "cross_symbol".to_owned(),
                aggregate_group_id: 7,
                leg: "source".to_owned(),
            }),
            intents: vec![],
        });
    let mut prepared = StrategyEngine::new();
    prepared
        .install_snapshot(prepared_with_owned_order)
        .unwrap();
    assert!(
        prepared
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "120", "120"),
                bbo(2, "BTC_USDT", "85", "85"),
            ])
            .unwrap()
            .is_empty(),
        "an aggregate-owned cross-symbol order must fence without double reservation"
    );
    let mut shared_backing = stale_snapshot.clone();
    let mut second_group = shared_backing.cross_symbol_aggregate_groups[0].clone();
    second_group.id = 8;
    shared_backing
        .cross_symbol_aggregate_groups
        .push(second_group);
    for (id, mut leg) in shared_backing
        .cross_symbol_legs
        .clone()
        .into_iter()
        .enumerate()
    {
        leg.id = 811 + u64::try_from(id).unwrap();
        leg.aggregate_group_id = 8;
        leg.client_tag = format!("shared-{id}");
        shared_backing.cross_symbol_legs.push(leg);
    }
    let mut dependency = shared_backing.aggregate_dependencies[0].clone();
    dependency.id = 8;
    shared_backing.aggregate_dependencies.push(dependency);
    assert_eq!(
        StrategyEngine::new().install_snapshot(shared_backing),
        Err(EngineFault::InvalidSnapshot),
        "two active groups cannot reserve the same source backing batch"
    );
    let mut retarget_snapshot = snapshot.clone();
    add_sol_long_three_layers(&mut retarget_snapshot);

    let mut raced = StrategyEngine::new();
    raced.install_snapshot(retarget_snapshot.clone()).unwrap();
    assert!(
        raced
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
            .is_empty(),
        "an installed aggregate owns the source before peer quotes are fresh"
    );
    raced
        .process_batch(vec![
            bbo(3, "BTC_USDT", "85", "85"),
            bbo(4, "SOL_USDT", "50", "50"),
        ])
        .unwrap();
    assert_eq!(
        raced
            .resnapshot_request()
            .and_then(|request| request.transition.as_ref())
            .map(|transition| transition.proposed_target.contract.as_str()),
        Some("SOL_USDT")
    );

    let select_new_tie = || {
        let mut tied = StrategyEngine::new();
        tied.install_snapshot(retarget_snapshot.clone()).unwrap();
        tied.process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "100"),
            bbo(2, "BTC_USDT", "85", "85"),
            bbo(3, "SOL_USDT", "85", "85"),
            bbo(4, "SOXL_USDT", "120", "120"),
        ])
        .unwrap();
        tied.resnapshot_request()
            .unwrap()
            .transition
            .as_ref()
            .unwrap()
            .clone()
    };
    let first_tie = select_new_tie();
    let second_tie = select_new_tie();
    assert_eq!(first_tie.selection_seed, second_tie.selection_seed);
    assert_eq!(first_tie.candidate_digest, second_tie.candidate_digest);
    assert!(first_tie.selection_seed < 2);
    assert_eq!(
        first_tie.proposed_target.contract,
        ["BTC_USDT", "SOL_USDT"][usize::try_from(first_tie.selection_seed).unwrap()]
    );

    let mut unrelated_allocation = stale_snapshot.clone();
    unrelated_allocation.cross_symbol_legs[0].filled_quantity = fixed("0.5");
    unrelated_allocation.cross_symbol_legs[0].average_fill_price = Some(fixed("100"));
    unrelated_allocation.cross_symbol_legs[0].status = "partially_filled".to_owned();
    unrelated_allocation
        .cross_symbol_allocations
        .push(CrossSymbolAllocationSnapshot {
            id: 1_001,
            aggregate_group_id: 7,
            leg_id: 801,
            batch_id: 403,
            planned_quantity: fixed("0.5"),
            applied_quantity: fixed("0.5"),
        });
    assert_eq!(
        StrategyEngine::new().install_snapshot(unrelated_allocation),
        Err(EngineFault::InvalidSnapshot),
        "a source leg allocation must belong to its authoritative source batch"
    );

    let mut duplicate_oversized_allocations = stale_snapshot.clone();
    duplicate_oversized_allocations.cross_symbol_legs[0].filled_quantity = fixed("1");
    duplicate_oversized_allocations.cross_symbol_legs[0].average_fill_price = Some(fixed("100"));
    duplicate_oversized_allocations.cross_symbol_legs[0].status = "filled".to_owned();
    duplicate_oversized_allocations
        .cross_symbol_allocations
        .extend([
            CrossSymbolAllocationSnapshot {
                id: 1_001,
                aggregate_group_id: 7,
                leg_id: 801,
                batch_id: 401,
                planned_quantity: fixed("0.6"),
                applied_quantity: fixed("0.6"),
            },
            CrossSymbolAllocationSnapshot {
                id: 1_002,
                aggregate_group_id: 7,
                leg_id: 801,
                batch_id: 401,
                planned_quantity: fixed("0.6"),
                applied_quantity: fixed("0.6"),
            },
        ]);
    assert_eq!(
        StrategyEngine::new().install_snapshot(duplicate_oversized_allocations),
        Err(EngineFault::InvalidSnapshot),
        "duplicate allocations cannot hide a sum above the leg plan"
    );

    let mut error_locked_snapshot = stale_snapshot.clone();
    error_locked_snapshot.cross_symbol_aggregate_groups[0].status = "prepared".to_owned();
    error_locked_snapshot.cross_symbol_legs[0].status = "error".to_owned();
    error_locked_snapshot.quantity_locks.extend([
        QuantityLockSnapshot {
            id: 901,
            aggregate_group_id: 7,
            cycle_id: 201,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("1"),
            consumed_quantity: fixed("0"),
            status: "error".to_owned(),
            version: 1,
        },
        QuantityLockSnapshot {
            id: 902,
            aggregate_group_id: 7,
            cycle_id: 202,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("25"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 1,
        },
    ]);
    let mut error_locked = StrategyEngine::new();
    error_locked
        .install_snapshot(error_locked_snapshot)
        .unwrap();
    let error_locked_candidates = error_locked
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "100"),
            bbo(2, "BTC_USDT", "100", "100"),
            bbo(3, "SOXL_USDT", "120", "120"),
            bbo(4, "BTC_USDT", "85", "85"),
            bbo(5, "SOXL_USDT", "116", "116"),
        ])
        .unwrap();
    assert!(
        error_locked_candidates
            .iter()
            .all(|candidate| candidate.purpose != "cross_take_profit"),
        "an error leg or quantity lock is durable unresolved inventory"
    );

    let mut partial = StrategyEngine::new();
    partial.install_snapshot(stale_snapshot.clone()).unwrap();
    let mut partial_candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        partial_candidates.extend(partial.process_batch(vec![event]).unwrap());
    }
    for (candidate, intent) in partial_candidates
        .iter()
        .zip(["source-intent", "target-intent"])
    {
        prepare_test_aggregate_candidate(
            &mut partial,
            candidate,
            intent,
            AggregateKind::CrossSymbol,
        );
    }
    let mut partial_recovery = stale_snapshot.clone();
    partial_recovery.state_version = 2;
    partial_recovery.group_status = "paused".to_owned();
    partial_recovery.cross_symbol_aggregate_groups[0].version = 2;
    partial_recovery.cross_symbol_aggregate_groups[0].status = "draining".to_owned();
    partial_recovery.aggregate_dependencies[0].version = 2;
    partial_recovery.cross_symbol_legs[0].filled_quantity = fixed("1");
    partial_recovery.cross_symbol_legs[0].average_fill_price = Some(fixed("116"));
    partial_recovery.cross_symbol_legs[0].status = "filled".to_owned();
    partial_recovery.cross_symbol_legs[0].version = 2;
    partial_recovery
        .cross_symbol_allocations
        .push(CrossSymbolAllocationSnapshot {
            id: 1_001,
            aggregate_group_id: 7,
            leg_id: 801,
            batch_id: 401,
            planned_quantity: fixed("1"),
            applied_quantity: fixed("1"),
        });
    partial_recovery.quantity_locks.extend([
        QuantityLockSnapshot {
            id: 901,
            aggregate_group_id: 7,
            cycle_id: 201,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("1"),
            consumed_quantity: fixed("1"),
            status: "active".to_owned(),
            version: 1,
        },
        QuantityLockSnapshot {
            id: 902,
            aggregate_group_id: 7,
            cycle_id: 202,
            role: "target".to_owned(),
            contract: "BTC_USDT".to_owned(),
            side: "long".to_owned(),
            quantity: fixed("25"),
            consumed_quantity: fixed("0"),
            status: "active".to_owned(),
            version: 1,
        },
    ]);
    partial_recovery.virtual_batches[0].remaining_quantity = fixed("0");
    partial_recovery.positions[0].position_version = 2;
    partial_recovery.positions[0].local_long_size = fixed("0");
    partial_recovery.positions[0].local_long_average_price = None;
    partial_recovery.positions[0].gate_long_size = Some(fixed("0"));
    partial_recovery.positions[0].gate_long_entry_price = None;
    partial_recovery.runs[0].position_version = 2;
    assert_eq!(partial_recovery.validate(), Ok(()));
    StrategyEngine::new()
        .install_snapshot(partial_recovery.clone())
        .unwrap();
    partial
        .apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: partial_candidates[0].candidate_id.clone(),
            intent_id: "source-intent".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: Some(AggregateFillTransitionProof {
                kind: "cross_symbol".to_owned(),
                aggregate_group_id: 7,
                expected_root_version: 1,
                outcome: "active".to_owned(),
                leg: "source".to_owned(),
                cycle_id: 201,
                cycle_version_before: 1,
                cycle_version: partial_recovery.cycles[0].version,
                position_id: 101,
                position_version_before: 1,
                position_version: 2,
                position_size_before: fixed("1"),
                position_size_after: fixed("0"),
                position_average_price_before: Some(fixed("100")),
                position_average_price_after: None,
                actual_fill_quantity: fixed("1"),
                leg_fill: Some(AggregateLegFillProof {
                    leg_id: 801,
                    version_before: 1,
                    version_after: 2,
                    planned_quantity: fixed("1"),
                    filled_quantity_before: fixed("0"),
                    filled_quantity_after: fixed("1"),
                }),
                allocation_fills: vec![AggregateAllocationFillProof {
                    allocation_id: 1_001,
                    leg_id: Some(801),
                    batch_id: 401,
                    applied_quantity_before: fixed("0"),
                    applied_quantity_after: fixed("1"),
                }],
                quantity_lock_fill: Some(AggregateQuantityLockFillProof {
                    lock_id: 901,
                    version_before: 0,
                    version_after: 1,
                    quantity: fixed("1"),
                    consumed_quantity_before: fixed("0"),
                    consumed_quantity_after: fixed("1"),
                }),
                batch_fills: vec![AggregateBatchFillProof {
                    batch_id: 401,
                    cycle_id: 201,
                    sequence_no: 1,
                    remaining_quantity_before: fixed("1"),
                    remaining_quantity_after: fixed("0"),
                    average_price_before: fixed("100"),
                    after: AggregateBatchPostStateProof::Active {
                        average_price_after: fixed("100"),
                    },
                }],
            }),
            position: Some(partial_recovery.positions[0].clone()),
            cycles: vec![partial_recovery.cycles[0].clone()],
            cycle_trackers: vec![partial_recovery.cycle_trackers[0].clone()],
            virtual_batches: vec![partial_recovery.virtual_batches[0].clone()],
            same_symbol_aggregate_groups: vec![],
            same_symbol_allocations: vec![],
            cross_symbol_aggregate_groups: partial_recovery.cross_symbol_aggregate_groups.clone(),
            cross_symbol_legs: partial_recovery.cross_symbol_legs.clone(),
            cross_symbol_allocations: partial_recovery.cross_symbol_allocations.clone(),
            quantity_locks: partial_recovery.quantity_locks.clone(),
            aggregate_dependencies: partial_recovery.aggregate_dependencies.clone(),
        })
        .unwrap();
    assert_eq!(
        partial.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: partial_candidates[1].candidate_id.clone(),
            intent_id: Some("target-intent".to_owned()),
            outcome: DispatchOutcome::DefinitiveFailure,
        }),
        Err(EngineFault::ResnapshotRequired)
    );
    let mut stale_root_only = stale_snapshot.clone();
    stale_root_only.state_version = 2;
    stale_root_only.cross_symbol_aggregate_groups[0].version = 2;
    stale_root_only.aggregate_dependencies[0].version = 2;
    stale_root_only.positions[0].position_version = 2;
    stale_root_only.runs[0].position_version = 2;
    assert_eq!(
        partial.install_snapshot(stale_root_only),
        Err(EngineFault::InvalidSnapshot),
        "a root-only snapshot cannot prove an observed aggregate fill"
    );
    let mut terminal_after_peer_fill = partial_recovery.clone();
    terminal_after_peer_fill.state_version = 3;
    terminal_after_peer_fill.positions[1].position_version = 2;
    terminal_after_peer_fill.positions[1].local_long_size = fixed("75");
    terminal_after_peer_fill.positions[1].local_long_average_price =
        Some(fixed("93.333333333333333333"));
    terminal_after_peer_fill.positions[1].gate_long_size = Some(fixed("75"));
    terminal_after_peer_fill.positions[1].gate_long_entry_price =
        Some(fixed("93.333333333333333333"));
    terminal_after_peer_fill.runs[1].position_version = 2;
    terminal_after_peer_fill.virtual_batches[1].remaining_quantity = fixed("25");
    terminal_after_peer_fill.cycles[1].version = 2;
    terminal_after_peer_fill.cycle_trackers[1].version = 2;
    terminal_after_peer_fill
        .cross_symbol_aggregate_groups
        .clear();
    terminal_after_peer_fill.cross_symbol_legs.clear();
    terminal_after_peer_fill.cross_symbol_allocations.clear();
    terminal_after_peer_fill.quantity_locks.clear();
    terminal_after_peer_fill.aggregate_dependencies.clear();
    assert_eq!(terminal_after_peer_fill.validate(), Ok(()));
    let mut terminal_path = partial.clone();
    terminal_path
        .install_snapshot(terminal_after_peer_fill)
        .unwrap();
    assert!(!terminal_path.requires_resnapshot());
    partial.install_snapshot(partial_recovery).unwrap();
    assert!(!partial.requires_resnapshot());
    assert!(partial.resnapshot_request().is_none());
    assert!(partial.pending_candidate_ids().is_empty());
    let mut remaining_leg_candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        remaining_leg_candidates.extend(partial.process_batch(vec![event]).unwrap());
    }
    let remaining_cross_legs = remaining_leg_candidates
        .iter()
        .filter(|candidate| candidate.purpose == "cross_take_profit")
        .collect::<Vec<_>>();
    assert_eq!(
        remaining_cross_legs.len(),
        1,
        "unexpected candidates after partial recovery: {remaining_leg_candidates:#?}"
    );
    assert_eq!(remaining_cross_legs[0].contract, "BTC_USDT");
    assert_eq!(remaining_cross_legs[0].quantity, fixed("25"));

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let mut candidates = Vec::new();
    for event in vec![
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        let sequence = event.receive_sequence;
        candidates.extend(
            engine
                .process_batch(vec![event])
                .unwrap_or_else(|error| panic!("sequence {sequence} failed: {error:?}")),
        );
    }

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
    assert_eq!(
        engine.last_affected_aggregates(),
        &[AggregateId {
            kind: AggregateKind::CrossSymbol,
            id: 7,
        }]
    );

    let mut same_target_change = StrategyEngine::new();
    same_target_change
        .install_snapshot(stale_snapshot.clone())
        .unwrap();
    let changed_plan_orders = same_target_change
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "100"),
            bbo(2, "BTC_USDT", "95", "95"),
        ])
        .unwrap();
    assert!(
        changed_plan_orders
            .iter()
            .all(|candidate| candidate.purpose != "cross_take_profit")
    );
    let changed_plan = same_target_change
        .resnapshot_request()
        .unwrap()
        .transition
        .as_ref()
        .unwrap();
    assert_eq!(changed_plan.old_target.contract, "BTC_USDT");
    assert_eq!(changed_plan.proposed_target.contract, "BTC_USDT");
    assert_eq!(changed_plan.real_loss_layers, 1);
    assert_eq!(changed_plan.selection_share, fixed("0.5"));
    assert_eq!(changed_plan.raw_target_quantity, fixed("50"));
    assert_eq!(changed_plan.target_quantity, fixed("50"));

    let timed = |sequence, contract: &str, price: &str, milliseconds: u64| BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse(contract).unwrap(),
        bid: fixed(price),
        ask: fixed(price),
        exchange_time_ms: 50_000 + sequence,
        received_at: 1_786_330_923_000 + milliseconds,
    };
    let mut stale = StrategyEngine::new();
    stale.install_snapshot(stale_snapshot).unwrap();
    let candidates = stale
        .process_batch(vec![
            timed(1, "SOXL_USDT", "100", 0),
            timed(2, "BTC_USDT", "100", 10),
            timed(3, "SOXL_USDT", "120", 20),
            timed(4, "BTC_USDT", "85", 30),
            timed(5, "SOXL_USDT", "116", 250),
        ])
        .unwrap();
    assert!(
        candidates
            .iter()
            .all(|candidate| candidate.calculation_evidence.share.is_none())
    );

    let mut retarget = StrategyEngine::new();
    retarget
        .install_snapshot(retarget_snapshot.clone())
        .unwrap();
    let candidates = retarget
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "100", "100"),
            bbo(2, "BTC_USDT", "85", "85"),
            bbo(3, "SOL_USDT", "50", "50"),
            bbo(4, "SOXL_USDT", "120", "120"),
        ])
        .unwrap();
    assert!(
        candidates
            .iter()
            .all(|candidate| candidate.purpose != "cross_take_profit"),
        "retarget itself emitted an order"
    );
    let request = retarget.resnapshot_request().unwrap();
    assert_eq!(request.reason, "cross_symbol_transition");
    let transition = request.transition.as_ref().unwrap().clone();
    assert_eq!(transition.source.contract, "SOXL_USDT");
    assert_eq!(transition.old_target.contract, "BTC_USDT");
    assert_eq!(transition.proposed_target.contract, "SOL_USDT");
    assert_eq!(transition.proposed_target.side, "long");
    assert_eq!(transition.real_loss_layers, 3);
    assert_eq!(transition.selection_seed, 0);
    assert_eq!(
        transition.candidate_digest,
        "3d07ec70b9f73c2c71e58eeb2db5268a36f9ae34a1699b47a27e8566359189fe"
    );
    assert_eq!(transition.quote_sequence, 3);
    assert_eq!(transition.quote_received_at, 1_786_330_923_003);
    assert_eq!(
        retarget.install_snapshot(retarget_snapshot.clone()),
        Err(EngineFault::InvalidSnapshot)
    );

    let mut transitioned = retarget_snapshot;
    transitioned.state_version = 2;
    let group = &mut transitioned.cross_symbol_aggregate_groups[0];
    group.target_symbol_id = 3;
    group.target_cycle_id = 203;
    group.target_contract = "SOL_USDT".to_owned();
    group.target_loss_layers = 3;
    group.target_active_layers = 3;
    group.target_reference_version = transition.proposed_target_reference_version;
    group.selection_version = 2;
    group.selection_share = fixed("0.166666666666666667");
    group.target_reference_quantity = transition.target_reference_quantity;
    group.target_contract_multiplier = fixed("0.01");
    group.raw_target_quantity = fixed("16.666666666666666667");
    group.target_quantity = fixed("17");
    group.version = 2;
    let selection = &mut transitioned.target_selections[0];
    selection.symbol_id = 3;
    selection.contract = "SOL_USDT".to_owned();
    selection.max_loss_layers = 3;
    selection.target_active_layers = 3;
    selection.candidate_digest = transition.candidate_digest.clone();
    selection.selection_seed = transition.selection_seed;
    selection.candidate_material = transition.candidate_material.clone();
    selection.target_reference_version = transition.proposed_target_reference_version;
    selection.version = 2;
    let target_leg = transitioned
        .cross_symbol_legs
        .iter_mut()
        .find(|leg| leg.role == "target")
        .unwrap();
    target_leg.contract = "SOL_USDT".to_owned();
    target_leg.cycle_id = 203;
    target_leg.planned_quantity = fixed("17");
    target_leg.version = 2;
    transitioned.aggregate_dependencies[0].contracts =
        vec!["SOL_USDT".to_owned(), "SOXL_USDT".to_owned()];
    transitioned.aggregate_dependencies[0].version = 2;
    let mut seed_one_restart = transitioned.clone();
    seed_one_restart.target_selections[0].candidate_material =
        "BTC_USDT:long|SOL_USDT:long".to_owned();
    seed_one_restart.target_selections[0].candidate_digest =
        "12c8ae98b84337f5216d783d482e74b75af12366095ca204ed8ee51e5998f542".to_owned();
    seed_one_restart.target_selections[0].selection_seed = 1;
    StrategyEngine::new()
        .install_snapshot(seed_one_restart)
        .unwrap();
    retarget.install_snapshot(transitioned).unwrap();
    assert!(retarget.resnapshot_request().is_none());
}

#[test]
fn same_symbol_fill_rejects_the_right_total_from_the_wrong_batch() {
    let mut initial = same_symbol_aggregate_snapshot("gen-a");
    initial.virtual_batches.push(VirtualBatchSnapshot {
        id: 403,
        cycle_id: 201,
        sequence_no: 2,
        layer_no: 1,
        source_order_id: 603,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("100"),
    });
    initial.positions[0].local_long_size = fixed("3");
    initial.positions[0].gate_long_size = Some(fixed("3"));
    assert_eq!(initial.validate(), Ok(()));

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidate = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.side == "sell")
        .unwrap();
    prepare_test_aggregate_candidate(
        &mut engine,
        &candidate,
        "intent-wrong-batch",
        AggregateKind::SameSymbol,
    );

    let mut wrong = initial;
    wrong.state_version = 2;
    wrong.positions[0].position_version = 2;
    wrong.positions[0].local_long_size = fixed("2");
    wrong.positions[0].gate_long_size = Some(fixed("2"));
    wrong.runs[0].position_version = 2;
    wrong.virtual_batches[2].remaining_quantity = fixed("0");
    wrong.cycles[0].version = 2;
    wrong.cycle_trackers[0].version = 2;
    wrong.same_symbol_aggregate_groups[0].version = 2;
    wrong.same_symbol_allocations[0].applied_quantity = fixed("2");
    wrong.aggregate_dependencies[0].version = 2;
    assert_eq!(wrong.validate(), Ok(()));

    assert_eq!(
        engine.apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id,
            intent_id: "intent-wrong-batch".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: Some(AggregateFillTransitionProof {
                kind: "same_symbol".to_owned(),
                aggregate_group_id: 7,
                expected_root_version: 1,
                outcome: "active".to_owned(),
                leg: "initiator".to_owned(),
                cycle_id: 201,
                cycle_version_before: 1,
                cycle_version: 2,
                position_id: 101,
                position_version_before: 1,
                position_version: 2,
                position_size_before: fixed("3"),
                position_size_after: fixed("2"),
                position_average_price_before: Some(fixed("100")),
                position_average_price_after: Some(fixed("100")),
                actual_fill_quantity: fixed("1"),
                leg_fill: None,
                allocation_fills: vec![AggregateAllocationFillProof {
                    allocation_id: 901,
                    leg_id: None,
                    batch_id: 401,
                    applied_quantity_before: fixed("1"),
                    applied_quantity_after: fixed("2"),
                }],
                quantity_lock_fill: None,
                batch_fills: vec![AggregateBatchFillProof {
                    batch_id: 403,
                    cycle_id: 201,
                    sequence_no: 2,
                    remaining_quantity_before: fixed("1"),
                    remaining_quantity_after: fixed("0"),
                    average_price_before: fixed("100"),
                    after: AggregateBatchPostStateProof::Active {
                        average_price_after: fixed("100"),
                    },
                }],
            }),
            position: Some(wrong.positions[0].clone()),
            cycles: wrong.cycles.clone(),
            cycle_trackers: wrong.cycle_trackers.clone(),
            virtual_batches: wrong.virtual_batches.clone(),
            same_symbol_aggregate_groups: wrong.same_symbol_aggregate_groups.clone(),
            same_symbol_allocations: wrong.same_symbol_allocations.clone(),
            cross_symbol_aggregate_groups: vec![],
            cross_symbol_legs: vec![],
            cross_symbol_allocations: vec![],
            quantity_locks: vec![],
            aggregate_dependencies: wrong.aggregate_dependencies.clone(),
        }),
        Err(EngineFault::CandidateConflict)
    );
    assert!(engine.requires_resnapshot());
}

#[test]
fn terminal_tombstone_rejects_an_incomplete_peer_leg() {
    let initial = same_symbol_aggregate_snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidate = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.side == "sell")
        .unwrap();
    prepare_test_aggregate_candidate(
        &mut engine,
        &candidate,
        "intent-incomplete-peer",
        AggregateKind::SameSymbol,
    );

    let mut forged_terminal = initial;
    forged_terminal.state_version = 2;
    forged_terminal.positions[0].position_version = 2;
    forged_terminal.positions[0].local_long_size = fixed("1");
    forged_terminal.positions[0].gate_long_size = Some(fixed("1"));
    forged_terminal.runs[0].position_version = 2;
    forged_terminal.virtual_batches[0].remaining_quantity = fixed("1");
    forged_terminal.cycles[0].version = 2;
    forged_terminal.cycle_trackers[0].version = 2;
    forged_terminal.same_symbol_aggregate_groups.clear();
    forged_terminal.same_symbol_allocations.clear();
    forged_terminal.aggregate_dependencies.clear();
    assert_eq!(forged_terminal.validate(), Ok(()));

    assert_eq!(
        engine.apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id,
            intent_id: "intent-incomplete-peer".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: Some(AggregateFillTransitionProof {
                kind: "same_symbol".to_owned(),
                aggregate_group_id: 7,
                expected_root_version: 1,
                outcome: "terminal".to_owned(),
                leg: "initiator".to_owned(),
                cycle_id: 201,
                cycle_version_before: 1,
                cycle_version: 2,
                position_id: 101,
                position_version_before: 1,
                position_version: 2,
                position_size_before: fixed("2"),
                position_size_after: fixed("1"),
                position_average_price_before: Some(fixed("100")),
                position_average_price_after: Some(fixed("100")),
                actual_fill_quantity: fixed("1"),
                leg_fill: None,
                allocation_fills: vec![AggregateAllocationFillProof {
                    allocation_id: 901,
                    leg_id: None,
                    batch_id: 401,
                    applied_quantity_before: fixed("1"),
                    applied_quantity_after: fixed("2"),
                }],
                quantity_lock_fill: None,
                batch_fills: vec![AggregateBatchFillProof {
                    batch_id: 401,
                    cycle_id: 201,
                    sequence_no: 1,
                    remaining_quantity_before: fixed("2"),
                    remaining_quantity_after: fixed("1"),
                    average_price_before: fixed("100"),
                    after: AggregateBatchPostStateProof::Active {
                        average_price_after: fixed("100"),
                    },
                }],
            }),
            position: Some(forged_terminal.positions[0].clone()),
            cycles: forged_terminal.cycles.clone(),
            cycle_trackers: forged_terminal.cycle_trackers.clone(),
            virtual_batches: forged_terminal.virtual_batches.clone(),
            same_symbol_aggregate_groups: vec![],
            same_symbol_allocations: vec![],
            cross_symbol_aggregate_groups: vec![],
            cross_symbol_legs: vec![],
            cross_symbol_allocations: vec![],
            quantity_locks: vec![],
            aggregate_dependencies: vec![],
        }),
        Err(EngineFault::CandidateConflict)
    );
    assert!(engine.requires_resnapshot());
}

#[test]
fn cross_terminal_transition_rejects_missing_leg_lock_or_allocation_proof() {
    let valid = AggregateFillTransitionProof {
        kind: "cross_symbol".to_owned(),
        aggregate_group_id: 7,
        expected_root_version: 1,
        outcome: "terminal".to_owned(),
        leg: "source".to_owned(),
        cycle_id: 201,
        cycle_version_before: 1,
        cycle_version: 2,
        position_id: 101,
        position_version_before: 1,
        position_version: 2,
        position_size_before: fixed("1"),
        position_size_after: fixed("0"),
        position_average_price_before: Some(fixed("100")),
        position_average_price_after: None,
        actual_fill_quantity: fixed("1"),
        leg_fill: Some(AggregateLegFillProof {
            leg_id: 801,
            version_before: 1,
            version_after: 2,
            planned_quantity: fixed("1"),
            filled_quantity_before: fixed("0"),
            filled_quantity_after: fixed("1"),
        }),
        allocation_fills: vec![AggregateAllocationFillProof {
            allocation_id: 1_001,
            leg_id: Some(801),
            batch_id: 401,
            applied_quantity_before: fixed("0"),
            applied_quantity_after: fixed("1"),
        }],
        quantity_lock_fill: Some(AggregateQuantityLockFillProof {
            lock_id: 901,
            version_before: 0,
            version_after: 1,
            quantity: fixed("1"),
            consumed_quantity_before: fixed("0"),
            consumed_quantity_after: fixed("1"),
        }),
        batch_fills: vec![AggregateBatchFillProof {
            batch_id: 401,
            cycle_id: 201,
            sequence_no: 1,
            remaining_quantity_before: fixed("1"),
            remaining_quantity_after: fixed("0"),
            average_price_before: fixed("100"),
            after: AggregateBatchPostStateProof::Active {
                average_price_after: fixed("100"),
            },
        }],
    };
    assert_eq!(valid.validate(), Ok(()));

    let mut missing_leg = valid.clone();
    missing_leg.leg_fill = None;
    assert!(missing_leg.validate().is_err());
    let mut missing_lock = valid.clone();
    missing_lock.quantity_lock_fill = None;
    assert!(missing_lock.validate().is_err());
    let mut missing_allocation = valid;
    missing_allocation.allocation_fills.clear();
    assert!(missing_allocation.validate().is_err());
}

#[test]
fn terminal_cross_fill_rejects_forged_authoritative_leg_and_lock_rows() {
    let (mut forged_leg_engine, mut forged_leg) = terminal_cross_fill_case();
    forged_leg.aggregate_transition.as_mut().unwrap().leg_fill = Some(AggregateLegFillProof {
        leg_id: 801,
        version_before: 1,
        version_after: 2,
        planned_quantity: fixed("2"),
        filled_quantity_before: fixed("1"),
        filled_quantity_after: fixed("2"),
    });
    forged_leg
        .aggregate_transition
        .as_mut()
        .unwrap()
        .quantity_lock_fill = Some(AggregateQuantityLockFillProof {
        lock_id: 901,
        version_before: 1,
        version_after: 2,
        quantity: fixed("2"),
        consumed_quantity_before: fixed("1"),
        consumed_quantity_after: fixed("2"),
    });
    assert_eq!(
        forged_leg_engine.apply_fill(forged_leg),
        Err(EngineFault::CandidateConflict),
        "an internally consistent proof cannot replace the installed version-5 planned-1 leg"
    );

    let (mut forged_lock_engine, mut forged_lock) = terminal_cross_fill_case();
    forged_lock
        .aggregate_transition
        .as_mut()
        .unwrap()
        .quantity_lock_fill = Some(AggregateQuantityLockFillProof {
        lock_id: 999,
        version_before: 1,
        version_after: 2,
        quantity: fixed("2"),
        consumed_quantity_before: fixed("1"),
        consumed_quantity_after: fixed("2"),
    });
    forged_lock.aggregate_transition.as_mut().unwrap().leg_fill = Some(AggregateLegFillProof {
        leg_id: 801,
        version_before: 5,
        version_after: 6,
        planned_quantity: fixed("2"),
        filled_quantity_before: fixed("1"),
        filled_quantity_after: fixed("2"),
    });
    assert_eq!(
        forged_lock_engine.apply_fill(forged_lock),
        Err(EngineFault::CandidateConflict),
        "a forged lock id and quantity cannot stand in for the installed lock"
    );

    let (mut forged_allocation_engine, mut forged_allocation) = terminal_cross_fill_case();
    forged_allocation
        .aggregate_transition
        .as_mut()
        .unwrap()
        .allocation_fills[0]
        .allocation_id = 999;
    assert_eq!(
        forged_allocation_engine.apply_fill(forged_allocation),
        Err(EngineFault::CandidateConflict),
        "a terminal proof must use the allocation id bound before dispatch"
    );

    let (mut exact_engine, exact) = terminal_cross_fill_case();
    exact_engine.apply_fill(exact).unwrap();
    assert!(exact_engine.requires_resnapshot());

    let (mut ambiguous_engine, mut ambiguous) = terminal_cross_fill_case();
    ambiguous.aggregate_transition.as_mut().unwrap().batch_fills[0].after =
        AggregateBatchPostStateProof::Consumed {
            average_price_after: (),
        };
    assert_eq!(
        ambiguous_engine.apply_fill(ambiguous),
        Err(EngineFault::CandidateConflict),
        "a consumed tombstone cannot stand in for a still-present post-fill batch"
    );

    let (mut consumed_engine, mut consumed) = terminal_cross_fill_case();
    consumed.virtual_batches.clear();
    consumed.cycle_trackers[0].rolling_base_batch_id = None;
    consumed.cycle_trackers[0].rolling_base_reference_quantity = None;
    consumed.cycle_trackers[0].rolling_base_reference_average_price = None;
    consumed.aggregate_transition.as_mut().unwrap().batch_fills[0].after =
        AggregateBatchPostStateProof::Consumed {
            average_price_after: (),
        };
    consumed_engine.apply_fill(consumed).unwrap();
    assert!(consumed_engine.requires_resnapshot());
}

fn terminal_cross_candidate() -> (StrategyEngine, OrderCandidate) {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(terminal_cross_symbol_snapshot())
        .unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "100", "100"),
        bbo(3, "SOXL_USDT", "120", "120"),
        bbo(4, "BTC_USDT", "85", "85"),
        bbo(5, "SOXL_USDT", "116", "116"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    let candidate = candidates
        .into_iter()
        .find(|candidate| candidate.contract == "SOXL_USDT")
        .expect("source terminal candidate");
    (engine, candidate)
}

fn eth_cross_snapshot() -> StateSnapshot {
    let mut snapshot = terminal_cross_symbol_snapshot();
    snapshot.desired_contracts[1] = "ETH_USDT".to_owned();
    snapshot.desired_contracts.sort();
    snapshot.symbols[0].contract = "ETH_USDT".to_owned();
    snapshot.contracts[0].contract = "ETH_USDT".to_owned();
    snapshot.runs[0].contract = "ETH_USDT".to_owned();
    snapshot.positions[0].contract = "ETH_USDT".to_owned();
    snapshot.cross_symbol_aggregate_groups[0].source_contract = "ETH_USDT".to_owned();
    snapshot.cross_symbol_legs[0].contract = "ETH_USDT".to_owned();
    snapshot.quantity_locks[0].contract = "ETH_USDT".to_owned();
    snapshot.aggregate_dependencies[0].contracts =
        vec!["BTC_USDT".to_owned(), "ETH_USDT".to_owned()];
    assert_eq!(snapshot.validate(), Ok(()));
    snapshot
}

fn replay_cross_order(rows: &[(&str, &str)]) -> CalculationEvidence {
    let mut gate = GatePublicStream::new();
    let desired = ["BTC_USDT", "ETH_USDT"]
        .into_iter()
        .map(|value| Contract::parse(value).unwrap())
        .collect::<BTreeSet<_>>();
    let requests = gate.replace_contracts_at(desired, 1_786_330_923).unwrap();
    assert_eq!(requests.len(), 1);
    let ack = serde_json::json!({
        "time": 1_786_330_923_u64,
        "time_ms": 1_786_330_923_000_u64,
        "channel": "futures.book_ticker",
        "event": "subscribe",
        "payload": ["BTC_USDT", "ETH_USDT"],
        "result": {"status": "success"}
    });
    gate.decode_text(&ack.to_string(), 1_786_330_923_000)
        .unwrap();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(eth_cross_snapshot()).unwrap();
    let mut candidates = Vec::new();
    for (index, (contract, price)) in rows.iter().enumerate() {
        let sequence = u64::try_from(index).unwrap() + 1;
        let received_at = 1_786_330_923_000_u64 + sequence;
        let raw = serde_json::json!({
            "time": 1_786_330_923_u64,
            "time_ms": received_at,
            "channel": "futures.book_ticker",
            "event": "update",
            "result": {
                "t": received_at,
                "u": sequence,
                "s": contract,
                "b": price,
                "B": "1",
                "a": price,
                "A": "1"
            }
        });
        let GateInbound::Bbo(event) = gate.decode_text(&raw.to_string(), received_at).unwrap()
        else {
            panic!("expected replay BBO");
        };
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    candidates
        .into_iter()
        .find(|candidate| {
            candidate.contract == "ETH_USDT" && candidate.purpose == "cross_take_profit"
        })
        .expect("source cross candidate")
        .calculation_evidence
}

#[test]
fn gate_replay_global_order_changes_cross_evidence_but_each_order_is_deterministic() {
    let eth_before_btc = [
        ("ETH_USDT", "100"),
        ("BTC_USDT", "85"),
        ("ETH_USDT", "120"),
        ("BTC_USDT", "80"),
        ("ETH_USDT", "114"),
    ];
    let btc_before_eth = [
        ("ETH_USDT", "100"),
        ("BTC_USDT", "85"),
        ("BTC_USDT", "80"),
        ("ETH_USDT", "120"),
        ("ETH_USDT", "114"),
    ];

    let first = replay_cross_order(&eth_before_btc);
    let first_repeat = replay_cross_order(&eth_before_btc);
    let reverse = replay_cross_order(&btc_before_eth);
    let reverse_repeat = replay_cross_order(&btc_before_eth);

    assert_eq!(first, first_repeat);
    assert_eq!(reverse, reverse_repeat);
    assert_ne!(first, reverse);
    assert_ne!(first.interval_peak, reverse.interval_peak);
}

fn terminal_source_prepared(
    candidate: &OrderCandidate,
    kind: &str,
    aggregate_group_id: u64,
    role: &str,
    batch_id: u64,
) -> CandidatePrepared {
    CandidatePrepared {
        candidate_id: candidate.candidate_id.clone(),
        trigger_identity: candidate.trigger_identity.clone(),
        intent_id: "prepared-intent".to_owned(),
        aggregate_allocations: vec![PreparedAggregateAllocationBinding {
            allocation_id: 1_001,
            kind: kind.to_owned(),
            aggregate_group_id,
            candidate_id: candidate.candidate_id.clone(),
            trigger_identity: candidate.trigger_identity.clone(),
            role: role.to_owned(),
            batch_id,
            intent_id: "prepared-intent".to_owned(),
        }],
    }
}

#[test]
fn aggregate_candidate_prepared_requires_exact_persisted_allocation_identity() {
    let (mut missing, candidate) = terminal_cross_candidate();
    assert_eq!(
        missing.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("prepared-intent".to_owned()),
            outcome: DispatchOutcome::Prepared,
        }),
        Err(EngineFault::CandidateConflict)
    );
    assert_eq!(
        missing.pending_candidate_ids(),
        vec![candidate.candidate_id.clone()]
    );
    assert_eq!(
        missing.apply_candidate_prepared(
            "gen-a",
            CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity.clone(),
                intent_id: "prepared-intent".to_owned(),
                aggregate_allocations: vec![],
            },
        ),
        Err(EngineFault::CandidateConflict),
        "an aggregate candidate cannot prepare without its persisted allocation identity"
    );
    assert_eq!(
        missing.pending_candidate_ids(),
        vec![candidate.candidate_id.clone()]
    );
    assert_eq!(
        missing.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: Some("prepared-intent".to_owned()),
            outcome: DispatchOutcome::Submitted,
        }),
        Err(EngineFault::IntentIdentity),
        "an aggregate candidate cannot become submitted without typed preparation"
    );

    for (label, kind, group, role, batch) in [
        ("kind", "same_symbol", 7, "source", 401),
        ("group", "cross_symbol", 8, "source", 401),
        ("role", "cross_symbol", 7, "target", 401),
        ("batch", "cross_symbol", 7, "source", 402),
    ] {
        let (mut engine, candidate) = terminal_cross_candidate();
        assert_eq!(
            engine.apply_candidate_prepared(
                "gen-a",
                terminal_source_prepared(&candidate, kind, group, role, batch),
            ),
            Err(EngineFault::CandidateConflict),
            "accepted mismatched {label}"
        );
        assert_eq!(engine.pending_candidate_ids(), vec![candidate.candidate_id]);
    }

    let (mut exact, candidate) = terminal_cross_candidate();
    exact
        .apply_candidate_prepared(
            "gen-a",
            terminal_source_prepared(&candidate, "cross_symbol", 7, "source", 401),
        )
        .unwrap();
    exact
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id,
            intent_id: Some("prepared-intent".to_owned()),
            outcome: DispatchOutcome::Submitted,
        })
        .unwrap();
}

#[test]
fn direct_candidate_prepared_requires_no_aggregate_allocation_binding() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(one_symbol_snapshot("gen-a", "running", true))
        .unwrap();
    let candidate = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    engine
        .apply_candidate_prepared(
            "gen-a",
            CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity,
                intent_id: "direct-intent".to_owned(),
                aggregate_allocations: vec![],
            },
        )
        .unwrap();
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id,
            intent_id: Some("direct-intent".to_owned()),
            outcome: DispatchOutcome::Submitted,
        })
        .unwrap();
}

#[test]
fn opening_and_add_controls_block_new_risk_but_not_reduce_only_exits() {
    for risk_action in ["stop_adds", "pause", "critical"] {
        let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
        snapshot.run_trackers[0].risk_action = risk_action.to_owned();
        let mut engine = StrategyEngine::new();
        engine.install_snapshot(snapshot).unwrap();
        assert!(
            engine
                .process_batch(vec![
                    bbo(1, "SOXL_USDT", "94", "94"),
                    bbo(2, "SOXL_USDT", "96", "96"),
                ])
                .unwrap()
                .is_empty(),
            "risk action {risk_action} allowed replenishment"
        );
    }

    let mut paused_group = one_symbol_snapshot("gen-a", "running", false);
    paused_group.group_status = "paused".to_owned();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(paused_group).unwrap();
    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "100", "101")])
            .unwrap()
            .is_empty()
    );

    let mut stopped = one_symbol_snapshot("gen-a", "running", true);
    stopped.run_trackers[0].risk_action = "critical".to_owned();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(stopped).unwrap();
    assert_eq!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn replenishment_respects_symbol_max_layers() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.symbols[0].max_layers = 1;
    snapshot.symbols[0].risk_warning_layer = 1;
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    assert!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "94", "94"),
                bbo(2, "SOXL_USDT", "96", "96"),
            ])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn rolling_base_deficit_below_anchor_emits_a_resting_base_refill_candidate() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.positions[0].local_long_size = fixed("0.5");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("0.5"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let candidates = engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "99.9", "99.9")])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "base_refill");
    assert_eq!(candidates[0].quantity, fixed("0.5"));
    assert!(!candidates[0].reduce_only);
    assert_eq!(candidates[0].layer_no, 1);
}

#[test]
fn rolling_base_deficit_exactly_at_anchor_waits_for_a_clean_trigger_side() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.positions[0].local_long_size = fixed("0.5");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("0.5"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "100", "100")])
            .unwrap()
            .is_empty(),
        "Gate requires an upward trigger to be armed strictly below its anchor"
    );
}

#[test]
fn incomplete_long_base_above_anchor_skips_refill_and_exits_actual_quantity() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.positions[0].local_long_size = fixed("0.5");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("0.5"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "105", "105")])
            .unwrap()
            .is_empty(),
        "a profitable incomplete long base must not be refilled"
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "102", "102")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].side, "sell");
    assert_eq!(candidates[0].quantity, fixed("0.5"));
}

#[test]
fn incomplete_short_base_below_anchor_skips_refill_and_exits_actual_quantity() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.symbols[0].direction = "short".to_owned();
    snapshot.cycles[0].side = "short".to_owned();
    snapshot.positions[0].local_long_size = fixed("0");
    snapshot.positions[0].local_long_average_price = None;
    snapshot.positions[0].gate_long_size = Some(fixed("0"));
    snapshot.positions[0].gate_long_entry_price = None;
    snapshot.positions[0].local_short_size = fixed("0.5");
    snapshot.positions[0].local_short_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_short_size = Some(fixed("0.5"));
    snapshot.positions[0].gate_short_entry_price = Some(fixed("100"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "95", "95")])
            .unwrap()
            .is_empty(),
        "a profitable incomplete short base must not be refilled"
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "98", "98")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].side, "buy");
    assert_eq!(candidates[0].quantity, fixed("0.5"));
}

fn selected_long_with_tail(remaining_base: &str) -> StateSnapshot {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.cross_symbol_aggregate_enabled = true;
    snapshot.cycles[0].next_layer = 2;
    snapshot.positions[0].local_long_size = fixed(if remaining_base == "2" { "3" } else { "2" });
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(snapshot.positions[0].local_long_size);
    snapshot.positions[0].gate_long_entry_price = Some(fixed("100"));
    snapshot.virtual_batches[0].original_quantity = fixed("2");
    snapshot.virtual_batches[0].remaining_quantity = fixed(remaining_base);
    snapshot.cycle_trackers[0].rolling_base_reference_quantity = Some(fixed("2"));
    snapshot.virtual_batches.push(VirtualBatchSnapshot {
        id: 402,
        cycle_id: 201,
        sequence_no: 2,
        layer_no: 1,
        source_order_id: 602,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("100"),
    });
    snapshot.target_selections.push(TargetSelectionSnapshot {
        id: 701,
        symbol_id: 1,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        max_loss_layers: 2,
        target_active_layers: 2,
        candidate_digest: "1c7760efc5c2d7c327829e22d35409f91686645c0b4eb1fd147063048b341d55"
            .to_owned(),
        selection_seed: 0,
        candidate_material: "SOXL_USDT:long".to_owned(),
        target_reference_version: 1,
        version: 1,
    });
    snapshot
}

#[test]
fn selected_incomplete_base_on_profit_side_uses_tail_only_take_profit() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(selected_long_with_tail("1"))
        .unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "105", "105")])
            .unwrap()
            .is_empty()
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "102", "102")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].quantity, fixed("1"));
    assert_eq!(candidates[0].calculation_evidence.batch_ids, vec!["402"]);
}

fn selected_long_with_short_base(remaining_base: &str, with_tail: bool) -> StateSnapshot {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.same_symbol_aggregate_groups.clear();
    snapshot.same_symbol_allocations.clear();
    snapshot.aggregate_dependencies.clear();
    snapshot.cross_symbol_aggregate_enabled = true;
    snapshot.symbols[0].replenishment_enabled = false;

    snapshot.cycles[0].last_fill_price = Some(fixed("120"));
    snapshot.cycle_trackers[0].rolling_base_reference_average_price = Some(fixed("120"));
    snapshot.virtual_batches[0].average_price = fixed("120");
    snapshot.positions[0].local_long_average_price = Some(fixed("120"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("120"));

    snapshot.cycle_trackers[1].rolling_base_reference_quantity = Some(fixed("2"));
    snapshot.virtual_batches[1].original_quantity = fixed("2");
    snapshot.virtual_batches[1].remaining_quantity = fixed(remaining_base);
    snapshot.positions[0].local_short_size = fixed("2");
    snapshot.positions[0].local_short_average_price =
        Some(fixed(if with_tail { "105" } else { "110" }));
    snapshot.positions[0].gate_short_size = Some(snapshot.positions[0].local_short_size);
    snapshot.positions[0].gate_short_entry_price = snapshot.positions[0].local_short_average_price;
    if with_tail {
        snapshot.virtual_batches.push(VirtualBatchSnapshot {
            id: 403,
            cycle_id: 202,
            sequence_no: 2,
            layer_no: 1,
            source_order_id: 603,
            original_quantity: fixed("1"),
            remaining_quantity: fixed("1"),
            average_price: fixed("100"),
        });
    }
    snapshot.target_selections.push(TargetSelectionSnapshot {
        id: 701,
        symbol_id: 1,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        max_loss_layers: 2,
        target_active_layers: 1,
        candidate_digest: "1c7760efc5c2d7c327829e22d35409f91686645c0b4eb1fd147063048b341d55"
            .to_owned(),
        selection_seed: 0,
        candidate_material: "SOXL_USDT:long".to_owned(),
        target_reference_version: 1,
        version: 1,
    });
    snapshot
}

#[test]
fn unselected_incomplete_short_base_on_profit_side_uses_tail_only_take_profit() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(selected_long_with_short_base("1", true))
        .unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")])
            .unwrap()
            .is_empty()
    );
    let short_audit = engine
        .strategy_audits()
        .unwrap()
        .into_iter()
        .find(|item| item.side == "short")
        .unwrap();
    assert_eq!(short_audit.take_profit_tier, Some(4));

    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "92", "92")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].side, "buy");
    assert_eq!(candidates[0].quantity, fixed("1"));
    assert_eq!(candidates[0].calculation_evidence.batch_ids, vec!["403"]);
}

#[test]
fn complete_non_target_short_remains_owned_by_aggregate_coordinator() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(selected_long_with_short_base("2", false))
        .unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")])
            .unwrap()
            .is_empty()
    );
    let short_audit = engine
        .strategy_audits()
        .unwrap()
        .into_iter()
        .find(|item| item.side == "short")
        .unwrap();
    assert_eq!(short_audit.take_profit_tier, None);

    assert!(
        engine
            .process_batch(vec![bbo(2, "SOXL_USDT", "92", "92")])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn selected_full_base_on_profit_side_keeps_normal_aggregate_take_profit() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(selected_long_with_tail("2"))
        .unwrap();

    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "105", "105")])
            .unwrap()
            .is_empty()
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "102", "102")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert_eq!(candidates[0].quantity, fixed("2"));
    assert_eq!(
        candidates[0].calculation_evidence.batch_ids,
        vec!["401", "402"]
    );
}

#[test]
fn take_profit_cancels_a_resting_base_refill_before_reducing_inventory() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.symbols[0].cross_first_order_aggregate_enabled = true;
    snapshot.run_trackers[0].cross_first_order_aggregate_status = "enabled".to_owned();
    snapshot.positions[0].local_long_size = fixed("0.5");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("0.5"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = Some(951);
    snapshot.pending_order_locks.push(PendingOrderLockSnapshot {
        id: 951,
        run_id: 101,
        cycle_id: 201,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        purpose: "base_refill".to_owned(),
        kind: "price_triggered".to_owned(),
        client_tag: "t-refill-open".to_owned(),
        status: "open".to_owned(),
        requested_quantity: fixed("0.5"),
        filled_quantity: fixed("0"),
        reduce_only: false,
        layer_no: Some(0),
        version: 1,
        aggregate_owner: None,
        intents: vec![],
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
    assert_eq!(candidates[0].purpose, "base_refill_cancel");
    assert_eq!(candidates[0].cancel_managed_order_id, Some(951));
    assert_eq!(candidates[0].quantity, fixed("0.5"));
    assert!(!candidates[0].reduce_only);
}

#[test]
fn resting_base_refill_does_not_block_a_new_grid_replenishment() {
    let mut snapshot = one_symbol_snapshot("gen-a", "running", true);
    snapshot.symbols[0].cross_first_order_aggregate_enabled = true;
    snapshot.run_trackers[0].cross_first_order_aggregate_status = "enabled".to_owned();
    snapshot.positions[0].local_long_size = fixed("0.5");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("0.5"));
    snapshot.virtual_batches[0].remaining_quantity = fixed("0.5");
    snapshot.contracts[0].quantity_min = fixed("0.1");
    snapshot.contracts[0].quantity_step = fixed("0.1");
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = Some(951);
    snapshot.pending_order_locks.push(PendingOrderLockSnapshot {
        id: 951,
        run_id: 101,
        cycle_id: 201,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        purpose: "base_refill".to_owned(),
        kind: "price_triggered".to_owned(),
        client_tag: "t-refill-open".to_owned(),
        status: "open".to_owned(),
        requested_quantity: fixed("0.5"),
        filled_quantity: fixed("0"),
        reduce_only: false,
        layer_no: Some(0),
        version: 1,
        aggregate_owner: None,
        intents: vec![],
    });
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "94", "94"),
            bbo(2, "SOXL_USDT", "96", "96"),
        ])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "replenishment");
    assert!(!candidates[0].reduce_only);
}

#[test]
fn simultaneous_long_profit_and_short_add_are_independent_candidates() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.same_symbol_aggregate_groups.clear();
    snapshot.same_symbol_allocations.clear();
    snapshot.aggregate_dependencies.clear();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "120", "120")])
            .unwrap()
            .is_empty()
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "118", "118")])
        .unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(
        candidates
            .iter()
            .any(|c| c.purpose == "take_profit" && c.side == "sell" && c.reduce_only)
    );
    assert!(
        candidates
            .iter()
            .any(|c| c.purpose == "replenishment" && c.side == "sell" && !c.reduce_only)
    );
    assert!(!engine.requires_resnapshot());
    assert!(
        engine
            .process_batch(vec![bbo(3, "SOXL_USDT", "117.9", "117.9")])
            .unwrap()
            .is_empty()
    );
}

fn loss_side_refill_snapshot() -> StateSnapshot {
    let mut snapshot = selected_long_with_tail("1");
    snapshot.virtual_batches[0].average_price = fixed("150");
    snapshot.cycle_trackers[0].rolling_base_reference_average_price = Some(fixed("150"));
    snapshot.positions[0].local_long_average_price = Some(fixed("125"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("125"));
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = Some(951);
    snapshot.pending_order_locks.push(PendingOrderLockSnapshot {
        id: 951,
        run_id: 101,
        cycle_id: 201,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        purpose: "base_refill".to_owned(),
        kind: "price_triggered".to_owned(),
        client_tag: "t-refill-open".to_owned(),
        status: "open".to_owned(),
        requested_quantity: fixed("1"),
        filled_quantity: fixed("0"),
        reduce_only: false,
        layer_no: Some(0),
        version: 1,
        aggregate_owner: None,
        intents: vec![],
    });
    snapshot
}

#[test]
fn triggered_profit_below_base_anchor_cancels_refill_without_waiting_for_anchor() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(loss_side_refill_snapshot())
        .unwrap();
    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "130", "130")])
            .unwrap()
            .is_empty()
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "129", "129")])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "base_refill_cancel");
    assert_eq!(candidates[0].cancel_managed_order_id, Some(951));
    // A cancel must not be duplicated on every subsequent quote while awaiting confirmation.
    assert!(
        engine
            .process_batch(vec![bbo(3, "SOXL_USDT", "128.9", "128.9")])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn confirmed_refill_cancel_preserves_profit_callback_and_does_not_reopen_refill() {
    let mut snapshot = loss_side_refill_snapshot();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot.clone()).unwrap();
    engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "130", "130")])
        .unwrap();
    engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "129", "129")])
        .unwrap();
    // Authoritative no-fill cancel: inventory unchanged, only the terminal order binding advances.
    snapshot.state_version += 1;
    snapshot.pending_order_locks.clear();
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = None;
    snapshot.cycle_trackers[0].rolling_base_reference_version += 1;
    snapshot.cycle_trackers[0].version += 1;
    engine.install_snapshot(snapshot).unwrap();
    let candidates = engine
        .process_batch(vec![bbo(3, "SOXL_USDT", "128.9", "128.9")])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert!(candidates[0].reduce_only);
    assert_eq!(candidates[0].quantity, fixed("2"));
    assert_eq!(
        candidates[0].calculation_evidence.batch_ids,
        vec!["401", "402"]
    );
}

#[test]
fn refill_cancel_does_not_suppress_an_independent_short_add() {
    let mut snapshot = loss_side_refill_snapshot();
    let both = same_symbol_aggregate_snapshot("gen-a");
    snapshot.symbols[0].direction = "both".to_owned();
    snapshot.cycles.push(both.cycles[1].clone());
    let mut tracker = both.cycle_trackers[1].clone();
    tracker.rolling_base_batch_id = Some(403);
    snapshot.cycle_trackers.push(tracker);
    let mut batch = both.virtual_batches[1].clone();
    batch.id = 403;
    snapshot.virtual_batches.push(batch);
    snapshot.positions[0].local_short_size = fixed("1");
    snapshot.positions[0].gate_short_size = Some(fixed("1"));
    snapshot.positions[0].local_short_average_price = Some(fixed("110"));
    snapshot.positions[0].gate_short_entry_price = Some(fixed("110"));
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    assert!(
        engine
            .process_batch(vec![bbo(1, "SOXL_USDT", "130", "130")])
            .unwrap()
            .is_empty()
    );
    let candidates = engine
        .process_batch(vec![bbo(2, "SOXL_USDT", "128", "128")])
        .unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(
        candidates
            .iter()
            .any(|c| c.purpose == "base_refill_cancel" && c.cancel_managed_order_id == Some(951))
    );
    assert!(
        candidates
            .iter()
            .any(|c| c.purpose == "replenishment" && c.side == "sell")
    );
    assert!(!engine.requires_resnapshot());
}

#[test]
fn refill_cancel_snapshot_with_new_generation_does_not_restore_old_peak() {
    let mut snapshot = loss_side_refill_snapshot();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot.clone()).unwrap();
    engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "130", "130")])
        .unwrap();
    snapshot.engine_generation = "gen-b".to_owned();
    snapshot.pending_order_locks.clear();
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = None;
    snapshot.cycle_trackers[0].rolling_base_reference_version += 1;
    snapshot.cycle_trackers[0].version += 1;
    engine.install_snapshot(snapshot).unwrap();
    assert_eq!(
        engine.strategy_audits().unwrap()[0].take_profit_peak_rate,
        fixed("0")
    );
}

#[test]
fn refill_cancel_snapshot_with_inventory_change_does_not_restore_old_peak() {
    let mut snapshot = loss_side_refill_snapshot();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot.clone()).unwrap();
    engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "130", "130")])
        .unwrap();
    snapshot.pending_order_locks.clear();
    snapshot.cycle_trackers[0].rolling_base_refill_order_id = None;
    snapshot.cycle_trackers[0].rolling_base_reference_version += 1;
    snapshot.cycle_trackers[0].version += 1;
    snapshot.virtual_batches[0].remaining_quantity = fixed("2");
    snapshot.positions[0].local_long_size = fixed("3");
    snapshot.positions[0].gate_long_size = Some(fixed("3"));
    snapshot.positions[0].local_long_average_price = Some(fixed("133.333333333333333333"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("133.333333333333333333"));
    snapshot.positions[0].position_version += 1;
    snapshot.runs[0].position_version += 1;
    engine.install_snapshot(snapshot).unwrap();
    assert_eq!(
        engine.strategy_audits().unwrap()[0].take_profit_peak_rate,
        fixed("0")
    );
}

#[test]
fn same_symbol_tracking_does_not_block_a_new_grid_replenishment() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(same_symbol_aggregate_snapshot("gen-a"))
        .unwrap();

    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "94", "94"),
            bbo(2, "SOXL_USDT", "95", "95"),
        ])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "replenishment");
    assert_eq!(candidates[0].side, "buy");
    assert!(!candidates[0].reduce_only);
}

#[test]
fn same_symbol_tracking_does_not_block_a_rolling_base_refill() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.symbols[0].cross_first_order_aggregate_enabled = true;
    snapshot.run_trackers[0].cross_first_order_aggregate_status = "enabled".to_owned();
    snapshot.virtual_batches[0].remaining_quantity = fixed("1");
    snapshot.positions[0].local_long_size = fixed("1");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("1"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("100"));
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();

    let candidates = engine
        .process_batch(vec![bbo(1, "SOXL_USDT", "99", "99")])
        .unwrap();

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "base_refill");
    assert_eq!(candidates[0].side, "buy");
    assert_eq!(candidates[0].quantity, fixed("1"));
    assert!(!candidates[0].reduce_only);
}

#[test]
fn same_symbol_partial_allocations_emit_only_unapplied_inventory_and_fence_direct_exit() {
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(same_symbol_aggregate_snapshot("gen-a"))
        .unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(candidates.iter().all(|candidate| {
        candidate.purpose == "cross_take_profit"
            && candidate.calculation_evidence.share == Some(fixed("0.5"))
    }));
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| (candidate.side.as_str(), candidate.quantity))
            .collect::<Vec<_>>(),
        vec![("sell", fixed("1")), ("buy", fixed("0.75"))]
    );
}

#[test]
fn aggregate_owned_same_symbol_order_does_not_double_reserve_and_still_fences() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.virtual_batches[0].remaining_quantity = fixed("1");
    snapshot.positions[0].local_long_size = fixed("1");
    snapshot.positions[0].local_long_average_price = Some(fixed("100"));
    snapshot.positions[0].gate_long_size = Some(fixed("1"));
    snapshot.positions[0].gate_long_entry_price = Some(fixed("100"));
    snapshot.pending_order_locks.push(PendingOrderLockSnapshot {
        id: 951,
        run_id: 101,
        cycle_id: 201,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        purpose: "cross_take_profit".to_owned(),
        kind: "ordinary".to_owned(),
        client_tag: "t-same-owned-initiator".to_owned(),
        status: "submitted".to_owned(),
        requested_quantity: fixed("1"),
        filled_quantity: fixed("0"),
        reduce_only: true,
        layer_no: Some(1),
        version: 1,
        aggregate_owner: Some(AggregateOrderOwnerSnapshot {
            kind: "same_symbol".to_owned(),
            aggregate_group_id: 7,
            leg: "initiator".to_owned(),
        }),
        intents: vec![],
    });

    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    assert!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
            .is_empty(),
        "an aggregate-owned pending order must fence its aggregate and direct cycle"
    );
}

#[test]
fn unresolved_add_and_reduce_locks_fence_each_other_on_the_same_cycle_only() {
    let lock = |id, reduce_only, purpose: &str| PendingOrderLockSnapshot {
        id,
        run_id: 101,
        cycle_id: 201,
        contract: "SOXL_USDT".to_owned(),
        side: "long".to_owned(),
        purpose: purpose.to_owned(),
        kind: "ordinary".to_owned(),
        client_tag: format!("lock-{id}"),
        status: "unknown".to_owned(),
        requested_quantity: fixed("1"),
        filled_quantity: fixed("0"),
        reduce_only,
        layer_no: Some(1),
        version: 1,
        aggregate_owner: None,
        intents: vec![],
    };

    let mut add_pending = one_symbol_snapshot("gen-a", "running", true);
    add_pending
        .pending_order_locks
        .push(lock(501, false, "replenishment"));
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(add_pending).unwrap();
    assert!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
            .is_empty(),
        "an unresolved add allowed an overlapping reduce"
    );

    let mut reduce_pending = one_symbol_snapshot("gen-b", "running", true);
    reduce_pending
        .pending_order_locks
        .push(lock(502, true, "take_profit"));
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(reduce_pending).unwrap();
    assert!(
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "94", "94"),
                bbo(2, "SOXL_USDT", "96", "96"),
            ])
            .unwrap()
            .is_empty(),
        "an unresolved reduce allowed an overlapping initial order"
    );
}

#[test]
fn active_aggregate_snapshot_rejects_dependency_omission_atomically() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.aggregate_dependencies.clear();
    let mut engine = StrategyEngine::new();
    assert_eq!(
        engine.install_snapshot(snapshot),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(engine.engine_generation(), None);
}

#[test]
fn aggregate_allocations_cannot_reserve_more_than_backing_active_inventory() {
    let mut snapshot = same_symbol_aggregate_snapshot("gen-a");
    snapshot.same_symbol_aggregate_groups[0].initiator_quantity = fixed("4");
    snapshot.same_symbol_aggregate_groups[0].net_quantity = fixed("3");
    snapshot.same_symbol_allocations[0].planned_quantity = fixed("4");
    let mut engine = StrategyEngine::new();
    assert_eq!(
        engine.install_snapshot(snapshot),
        Err(EngineFault::InvalidSnapshot)
    );
}

#[test]
fn aggregate_no_fill_failure_recovers_from_an_advanced_root_only() {
    let initial = same_symbol_aggregate_snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    for (candidate, intent) in candidates.iter().zip(["intent-a", "intent-b"]) {
        prepare_test_aggregate_candidate(&mut engine, candidate, intent, AggregateKind::SameSymbol);
    }
    engine
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: Some("intent-a".to_owned()),
            outcome: DispatchOutcome::DefinitiveFailure,
        })
        .unwrap();
    assert!(engine.requires_resnapshot());
    assert_eq!(
        engine.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[1].candidate_id.clone(),
            intent_id: Some("intent-b".to_owned()),
            outcome: DispatchOutcome::DefinitiveFailure,
        }),
        Err(EngineFault::ResnapshotRequired)
    );
    assert_eq!(
        engine.install_snapshot(initial.clone()),
        Err(EngineFault::InvalidSnapshot)
    );
    assert_eq!(engine.pending_candidate_ids().len(), 2);

    let mut recovered = initial;
    recovered.state_version = 2;
    recovered.same_symbol_aggregate_groups[0].version = 2;
    recovered.aggregate_dependencies[0].version = 2;
    engine.install_snapshot(recovered).unwrap();
    assert!(!engine.requires_resnapshot());
    assert!(engine.pending_candidate_ids().is_empty());
}

#[test]
fn submitted_aggregate_reconciled_no_fill_requires_intent_and_root_replan() {
    let initial = same_symbol_aggregate_snapshot("gen-a");
    let candidates_for = |engine: &mut StrategyEngine| {
        engine
            .process_batch(vec![
                bbo(1, "SOXL_USDT", "105", "105"),
                bbo(2, "SOXL_USDT", "102", "102"),
            ])
            .unwrap()
    };

    let mut missing = StrategyEngine::new();
    missing.install_snapshot(initial.clone()).unwrap();
    let candidates = candidates_for(&mut missing);
    prepare_test_aggregate_candidate(
        &mut missing,
        &candidates[0],
        "intent-a",
        AggregateKind::SameSymbol,
    );
    missing
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: Some("intent-a".to_owned()),
            outcome: DispatchOutcome::Submitted,
        })
        .unwrap();
    assert_eq!(
        missing.apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: None,
            outcome: DispatchOutcome::ReconciledNoFill,
        }),
        Err(EngineFault::IntentIdentity)
    );
    assert!(!missing.requires_resnapshot());
    assert_eq!(missing.pending_candidate_ids().len(), 2);

    let mut reconciled = StrategyEngine::new();
    reconciled.install_snapshot(initial.clone()).unwrap();
    let candidates = candidates_for(&mut reconciled);
    prepare_test_aggregate_candidate(
        &mut reconciled,
        &candidates[0],
        "intent-a",
        AggregateKind::SameSymbol,
    );
    reconciled
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: Some("intent-a".to_owned()),
            outcome: DispatchOutcome::Submitted,
        })
        .unwrap();
    reconciled
        .apply_dispatch_result(DispatchUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: Some("intent-a".to_owned()),
            outcome: DispatchOutcome::ReconciledNoFill,
        })
        .unwrap();
    assert!(reconciled.requires_resnapshot());
    assert_eq!(
        reconciled.install_snapshot(initial.clone()),
        Err(EngineFault::InvalidSnapshot)
    );
    let mut replanned = initial;
    replanned.state_version = 2;
    replanned.same_symbol_aggregate_groups[0].version = 2;
    replanned.same_symbol_aggregate_groups[0].replan_requested = true;
    replanned.aggregate_dependencies[0].version = 2;
    reconciled.install_snapshot(replanned).unwrap();
    assert!(!reconciled.requires_resnapshot());
}

#[test]
fn aggregate_terminal_fill_tombstone_requires_exact_position_and_root_removal() {
    let mut initial = same_symbol_aggregate_snapshot("gen-a");
    initial.same_symbol_allocations[1].applied_quantity = fixed("1");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    prepare_test_aggregate_candidate(
        &mut engine,
        &candidates[0],
        "intent-a",
        AggregateKind::SameSymbol,
    );

    let mut post = initial.clone();
    post.state_version = 2;
    post.positions[0].position_version = 2;
    post.positions[0].local_long_size = fixed("1");
    post.positions[0].gate_long_size = Some(fixed("1"));
    post.runs[0].position_version = 2;
    post.virtual_batches[0].remaining_quantity = fixed("1");
    post.cycles[0].version = 2;
    post.cycle_trackers[0].version = 2;
    post.same_symbol_aggregate_groups.clear();
    post.same_symbol_allocations.clear();
    post.aggregate_dependencies.clear();
    assert_eq!(post.validate(), Ok(()));
    engine
        .apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidates[0].candidate_id.clone(),
            intent_id: "intent-a".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: Some(AggregateFillTransitionProof {
                kind: "same_symbol".to_owned(),
                aggregate_group_id: 7,
                expected_root_version: 1,
                outcome: "terminal".to_owned(),
                leg: "initiator".to_owned(),
                cycle_id: 201,
                cycle_version_before: 1,
                cycle_version: 2,
                position_id: 101,
                position_version_before: 1,
                position_version: 2,
                position_size_before: fixed("2"),
                position_size_after: fixed("1"),
                position_average_price_before: Some(fixed("100")),
                position_average_price_after: Some(fixed("100")),
                actual_fill_quantity: fixed("1"),
                leg_fill: None,
                allocation_fills: vec![AggregateAllocationFillProof {
                    allocation_id: 901,
                    leg_id: None,
                    batch_id: 401,
                    applied_quantity_before: fixed("1"),
                    applied_quantity_after: fixed("2"),
                }],
                quantity_lock_fill: None,
                batch_fills: vec![AggregateBatchFillProof {
                    batch_id: 401,
                    cycle_id: 201,
                    sequence_no: 1,
                    remaining_quantity_before: fixed("2"),
                    remaining_quantity_after: fixed("1"),
                    average_price_before: fixed("100"),
                    after: AggregateBatchPostStateProof::Active {
                        average_price_after: fixed("100"),
                    },
                }],
            }),
            position: Some(post.positions[0].clone()),
            cycles: post.cycles.clone(),
            cycle_trackers: post.cycle_trackers.clone(),
            virtual_batches: post.virtual_batches.clone(),
            same_symbol_aggregate_groups: vec![],
            same_symbol_allocations: vec![],
            cross_symbol_aggregate_groups: vec![],
            cross_symbol_legs: vec![],
            cross_symbol_allocations: vec![],
            quantity_locks: vec![],
            aggregate_dependencies: vec![],
        })
        .unwrap();
    assert!(engine.requires_resnapshot());

    let mut stale_root_only = initial;
    stale_root_only.state_version = 2;
    stale_root_only.same_symbol_aggregate_groups[0].version = 2;
    stale_root_only.aggregate_dependencies[0].version = 2;
    stale_root_only.positions[0].position_version = 2;
    stale_root_only.runs[0].position_version = 2;
    assert_eq!(
        engine.install_snapshot(stale_root_only),
        Err(EngineFault::InvalidSnapshot)
    );
    engine.install_snapshot(post).unwrap();
    assert!(!engine.requires_resnapshot());
    assert!(engine.pending_candidate_ids().is_empty());
}

#[test]
fn same_symbol_fill_rejects_an_opposite_leg_delta_for_the_bound_candidate() {
    let initial = same_symbol_aggregate_snapshot("gen-a");
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    let candidate = candidates
        .iter()
        .find(|candidate| candidate.side == "sell")
        .unwrap();
    prepare_test_aggregate_candidate(
        &mut engine,
        candidate,
        "intent-a",
        AggregateKind::SameSymbol,
    );

    let mut wrong = initial;
    wrong.state_version = 2;
    wrong.positions[0].position_version = 2;
    wrong.positions[0].local_long_size = fixed("1");
    wrong.positions[0].gate_long_size = Some(fixed("1"));
    wrong.runs[0].position_version = 2;
    wrong.virtual_batches[0].remaining_quantity = fixed("1");
    wrong.cycles[0].version = 2;
    wrong.cycle_trackers[0].version = 2;
    wrong.same_symbol_aggregate_groups[0].version = 2;
    wrong.aggregate_dependencies[0].version = 2;
    wrong.same_symbol_allocations[1].applied_quantity = fixed("1");
    assert_eq!(wrong.validate(), Ok(()));
    assert_eq!(
        engine.apply_fill(FillUpdate {
            engine_generation: "gen-a".to_owned(),
            candidate_id: candidate.candidate_id.clone(),
            intent_id: "intent-a".to_owned(),
            position_id: 101,
            position_version: 2,
            state_version: 2,
            terminal: true,
            aggregate_transition: Some(AggregateFillTransitionProof {
                kind: "same_symbol".to_owned(),
                aggregate_group_id: 7,
                expected_root_version: 1,
                outcome: "active".to_owned(),
                leg: "initiator".to_owned(),
                cycle_id: 201,
                cycle_version_before: 1,
                cycle_version: 2,
                position_id: 101,
                position_version_before: 1,
                position_version: 2,
                position_size_before: fixed("2"),
                position_size_after: fixed("1"),
                position_average_price_before: Some(fixed("100")),
                position_average_price_after: Some(fixed("100")),
                actual_fill_quantity: fixed("1"),
                leg_fill: None,
                allocation_fills: vec![AggregateAllocationFillProof {
                    allocation_id: 901,
                    leg_id: None,
                    batch_id: 401,
                    applied_quantity_before: fixed("1"),
                    applied_quantity_after: fixed("2"),
                }],
                quantity_lock_fill: None,
                batch_fills: vec![AggregateBatchFillProof {
                    batch_id: 401,
                    cycle_id: 201,
                    sequence_no: 1,
                    remaining_quantity_before: fixed("2"),
                    remaining_quantity_after: fixed("1"),
                    average_price_before: fixed("100"),
                    after: AggregateBatchPostStateProof::Active {
                        average_price_after: fixed("100"),
                    },
                }],
            }),
            position: Some(wrong.positions[0].clone()),
            cycles: wrong.cycles.clone(),
            cycle_trackers: wrong.cycle_trackers.clone(),
            virtual_batches: wrong.virtual_batches.clone(),
            same_symbol_aggregate_groups: wrong.same_symbol_aggregate_groups.clone(),
            same_symbol_allocations: wrong.same_symbol_allocations.clone(),
            cross_symbol_aggregate_groups: vec![],
            cross_symbol_legs: vec![],
            cross_symbol_allocations: vec![],
            quantity_locks: vec![],
            aggregate_dependencies: wrong.aggregate_dependencies.clone(),
        }),
        Err(EngineFault::CandidateConflict)
    );
    assert!(engine.requires_resnapshot());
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
        candidate_material: "SOXL_USDT:long".to_owned(),
        target_reference_version: 1,
        version: 1,
    });
    snapshot
        .cross_symbol_aggregate_groups
        .push(CrossSymbolAggregateSnapshot {
            id: 9,
            owner_symbol_id: 1,
            source_symbol_id: 1,
            target_symbol_id: 1,
            source_run_id: 101,
            source_cycle_id: 201,
            source_batch_id: 401,
            target_cycle_id: 201,
            source_contract: "SOXL_USDT".to_owned(),
            source_side: "long".to_owned(),
            target_contract: "SOXL_USDT".to_owned(),
            target_side: "long".to_owned(),
            target_loss_layers: 1,
            target_active_layers: 1,
            target_reference_version: 1,
            config_version: 1,
            selection_version: 1,
            selection_share: fixed("0.5"),
            source_quantity: fixed("1"),
            target_reference_quantity: fixed("1"),
            source_entry_price: fixed("100"),
            target_reference_price: fixed("100"),
            source_contract_multiplier: fixed("1"),
            target_contract_multiplier: fixed("1"),
            raw_target_quantity: fixed("0.5"),
            target_quantity: fixed("1"),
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
            id: 811,
            aggregate_group_id: 9,
            role: "source".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            cycle_id: 201,
            planned_quantity: fixed("1"),
            filled_quantity: fixed("0"),
            average_fill_price: None,
            client_tag: "fallback-source".to_owned(),
            status: "pending".to_owned(),
            version: 1,
        },
        CrossSymbolLegSnapshot {
            id: 812,
            aggregate_group_id: 9,
            role: "target".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "long".to_owned(),
            cycle_id: 201,
            planned_quantity: fixed("1"),
            filled_quantity: fixed("0"),
            average_fill_price: None,
            client_tag: "fallback-target".to_owned(),
            status: "pending".to_owned(),
            version: 1,
        },
    ]);
    snapshot
        .aggregate_dependencies
        .push(AggregateDependencySnapshot {
            id: 9,
            kind: "cross_symbol".to_owned(),
            contracts: vec!["SOXL_USDT".to_owned()],
            version: 1,
        });

    let initial = snapshot;
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(initial.clone()).unwrap();
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert!(candidates.is_empty());
    let request = engine.resnapshot_request().unwrap();
    assert_eq!(request.reason, "cross_symbol_transition");
    assert_eq!(
        request.transition.as_ref().unwrap().fallback_mode,
        "same_symbol"
    );
    assert_eq!(
        engine.install_snapshot(initial.clone()),
        Err(EngineFault::InvalidSnapshot)
    );

    let mut fallback = initial;
    fallback.state_version = 2;
    fallback.cross_symbol_aggregate_groups.clear();
    fallback.cross_symbol_legs.clear();
    fallback.cross_symbol_allocations.clear();
    fallback.quantity_locks.clear();
    fallback.target_selections.clear();
    fallback.aggregate_dependencies.clear();
    engine.install_snapshot(fallback).unwrap();
    assert!(engine.resnapshot_request().is_none());
    let candidates = engine
        .process_batch(vec![
            bbo(1, "SOXL_USDT", "105", "105"),
            bbo(2, "SOXL_USDT", "102", "102"),
        ])
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].purpose, "take_profit");
    assert!(candidates[0].calculation_evidence.share.is_none());
}

fn current_depth_aggregate_snapshot(short: bool) -> StateSnapshot {
    let mut snapshot = selected_long_with_tail("2");
    snapshot.virtual_batches[0].original_quantity = fixed("20");
    snapshot.virtual_batches[0].remaining_quantity = fixed("20");
    snapshot.virtual_batches[1].original_quantity = fixed("20");
    snapshot.virtual_batches[1].remaining_quantity = fixed("20");
    snapshot.virtual_batches[1].average_price = fixed(if short { "120" } else { "80" });
    snapshot.cycle_trackers[0].rolling_base_reference_quantity = Some(fixed("20"));
    snapshot.cycles[0].last_fill_price = Some(snapshot.virtual_batches[1].average_price);
    let position = &mut snapshot.positions[0];
    if short {
        snapshot.symbols[0].direction = "short".to_owned();
        snapshot.cycles[0].side = "short".to_owned();
        let selection = &mut snapshot.target_selections[0];
        selection.side = "short".to_owned();
        selection.candidate_material = "SOXL_USDT:short".to_owned();
        selection.candidate_digest = market_engine::domain::cross_symbol::target_identity_digest(&[
            market_engine::domain::cross_symbol::TargetIdentity {
                contract: "SOXL_USDT".to_owned(),
                side: market_engine::domain::Side::Short,
            },
        ]);
        position.local_long_size = fixed("0");
        position.local_long_average_price = None;
        position.gate_long_size = Some(fixed("0"));
        position.gate_long_entry_price = None;
        position.local_short_size = fixed("40");
        position.local_short_average_price = Some(fixed("110"));
        position.gate_short_size = Some(fixed("40"));
        position.gate_short_entry_price = Some(fixed("110"));
    } else {
        position.local_long_size = fixed("40");
        position.local_long_average_price = Some(fixed("90"));
        position.gate_long_size = Some(fixed("40"));
        position.gate_long_entry_price = Some(fixed("90"));
    }
    snapshot.validate().unwrap();
    snapshot
}

#[test]
fn regression_same_direction_uses_current_depth_for_long_and_short_quantities() {
    for (short, peak, callback, order_side) in [
        (false, "90", "89", "sell"),
        (true, "110", "111", "buy"),
    ] {
        let mut engine = StrategyEngine::new();
        engine.install_snapshot(current_depth_aggregate_snapshot(short)).unwrap();
        assert!(engine.process_batch(vec![bbo(1, "SOXL_USDT", peak, peak)]).unwrap().is_empty());
        assert_eq!(engine.strategy_audits().unwrap()[0].dynamic_layer, Some(1));
        let candidates = engine.process_batch(vec![bbo(2, "SOXL_USDT", callback, callback)]).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].side, order_side);
        assert_eq!(candidates[0].calculation_evidence.actual_layer, Some(1));
        assert_eq!(candidates[0].calculation_evidence.share, Some(fixed("0.5")));
        assert_eq!(candidates[0].quantity, fixed("30"));
    }
}

#[test]
fn regression_same_direction_depth_change_discards_the_old_profit_peak() {
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(current_depth_aggregate_snapshot(false)).unwrap();
    assert!(engine.process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")]).unwrap().is_empty());
    assert!(engine.strategy_audits().unwrap()[0].take_profit_peak_rate > fixed("0"));
    assert!(engine.process_batch(vec![bbo(2, "SOXL_USDT", "75", "75")]).unwrap().is_empty());
    let audit = &engine.strategy_audits().unwrap()[0];
    assert_eq!(audit.dynamic_layer, Some(3));
    assert_eq!(audit.take_profit_peak_rate, fixed("0"));
    assert_eq!(audit.take_profit_tier, None);
}

fn incomplete_cross_source_snapshot(short: bool, prepared: bool) -> StateSnapshot {
    let mut snapshot = active_cross_symbol_snapshot();
    if !prepared {
        snapshot.cross_symbol_aggregate_groups[0].status = "tracking".to_owned();
        snapshot.quantity_locks.clear();
    }
    snapshot.virtual_batches[0].original_quantity = fixed("2");
    snapshot.cycle_trackers[0].rolling_base_reference_quantity = Some(fixed("2"));
    if short {
        snapshot.symbols[0].direction = "short".to_owned();
        snapshot.cycles[0].side = "short".to_owned();
        snapshot.cross_symbol_aggregate_groups[0].source_side = "short".to_owned();
        snapshot.cross_symbol_legs.iter_mut().find(|leg| leg.role == "source").unwrap().side = "short".to_owned();
        if let Some(lock) = snapshot.quantity_locks.iter_mut().find(|lock| lock.role == "source") {
            lock.side = "short".to_owned();
        }
        let position = &mut snapshot.positions[0];
        position.local_long_size = fixed("0");
        position.local_long_average_price = None;
        position.gate_long_size = Some(fixed("0"));
        position.gate_long_entry_price = None;
        position.local_short_size = fixed("1");
        position.local_short_average_price = Some(fixed("100"));
        position.gate_short_size = Some(fixed("1"));
        position.gate_short_entry_price = Some(fixed("100"));
    }
    snapshot.validate().unwrap();
    snapshot
}

#[test]
fn regression_incomplete_profitable_cross_source_exits_actual_long_and_short_inventory() {
    for (short, peak, callback, order_side) in [
        (false, "110", "108", "sell"),
        (true, "90", "92", "buy"),
    ] {
        let mut engine = StrategyEngine::new();
        engine.install_snapshot(incomplete_cross_source_snapshot(short, false)).unwrap();
        let mut candidates = Vec::new();
        for event in [
            bbo(1, "BTC_USDT", "85", "85"),
            bbo(2, "SOXL_USDT", peak, peak),
            bbo(3, "SOXL_USDT", callback, callback),
        ] {
            candidates.extend(engine.process_batch(vec![event]).unwrap());
        }
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].contract, "SOXL_USDT");
        assert_eq!(candidates[0].side, order_side);
        assert_eq!(candidates[0].purpose, "take_profit");
        assert_eq!(candidates[0].quantity, fixed("1"));
        assert!(candidates[0].aggregate_plan.is_none());
        let source_audit = engine.strategy_audits().unwrap().into_iter()
            .find(|audit| audit.contract == "SOXL_USDT").unwrap();
        assert_eq!(serde_json::to_value(source_audit).unwrap()["take_profit_basis_layer"], serde_json::Value::Null);
    }
}

#[test]
fn regression_incomplete_profitable_source_preserves_prepared_aggregate_ownership() {
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(incomplete_cross_source_snapshot(false, true)).unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "BTC_USDT", "85", "85"),
        bbo(2, "SOXL_USDT", "110", "110"),
        bbo(3, "SOXL_USDT", "108", "108"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    assert_eq!(candidates.len(), 2);
    assert!(candidates.iter().all(|candidate| candidate.purpose == "cross_take_profit"));
}

#[test]
fn regression_cross_partial_fill_preserves_tracking_without_duplicate_dispatch() {
    let mut snapshot = active_cross_symbol_snapshot();
    snapshot.cross_symbol_aggregate_groups[0].status = "draining".to_owned();
    snapshot.virtual_batches[1].remaining_quantity = fixed("1");
    snapshot.virtual_batches[2].remaining_quantity = fixed("1");
    snapshot.positions[1].local_long_size = fixed("2");
    snapshot.positions[1].gate_long_size = Some(fixed("2"));
    let target_leg = snapshot.cross_symbol_legs.iter_mut().find(|leg| leg.role == "target").unwrap();
    target_leg.filled_quantity = fixed("23");
    target_leg.average_fill_price = Some(fixed("100"));
    target_leg.status = "partially_filled".to_owned();
    snapshot.quantity_locks.iter_mut().find(|lock| lock.role == "target").unwrap().consumed_quantity = fixed("23");
    snapshot.cross_symbol_allocations.extend([
        CrossSymbolAllocationSnapshot {
            id: 1002, aggregate_group_id: 7, leg_id: 802, batch_id: 402,
            planned_quantity: fixed("24"), applied_quantity: fixed("23"),
        },
        CrossSymbolAllocationSnapshot {
            id: 1003, aggregate_group_id: 7, leg_id: 802, batch_id: 403,
            planned_quantity: fixed("1"), applied_quantity: fixed("0"),
        },
    ]);
    snapshot.validate().unwrap();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "SOXL_USDT", "100", "100"),
        bbo(2, "BTC_USDT", "85", "85"),
        bbo(3, "SOXL_USDT", "110", "110"),
        bbo(4, "SOXL_USDT", "108", "108"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    assert!(!engine.requires_resnapshot());
    // The partially filled leg has not reached a reconciled terminal state.
    // Its durable execution fence must still prevent a second order.
    assert!(candidates.is_empty());
    assert!(engine.pending_candidate_ids().is_empty());
    let audit = &engine.aggregate_audits().unwrap()[0];
    assert_eq!(audit.current_rate, Some(fixed("4.25")));
    assert_eq!(audit.peak_rate, fixed("6.25"));
}

#[test]
fn regression_partial_base_with_distinct_cross_source_tail_keeps_aggregate_ownership() {
    let mut snapshot = incomplete_cross_source_snapshot(false, false);
    snapshot.cycles[0].next_layer = 2;
    snapshot.positions[0].local_long_size = fixed("2");
    snapshot.positions[0].gate_long_size = Some(fixed("2"));
    snapshot.virtual_batches.push(VirtualBatchSnapshot {
        id: 404,
        cycle_id: 201,
        sequence_no: 2,
        layer_no: 1,
        source_order_id: 604,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("100"),
    });
    snapshot.cross_symbol_aggregate_groups[0].source_batch_id = 404;
    snapshot.validate().unwrap();
    let mut engine = StrategyEngine::new();
    engine.install_snapshot(snapshot).unwrap();
    let mut candidates = Vec::new();
    for event in [
        bbo(1, "BTC_USDT", "85", "85"),
        bbo(2, "SOXL_USDT", "110", "110"),
        bbo(3, "SOXL_USDT", "108", "108"),
    ] {
        candidates.extend(engine.process_batch(vec![event]).unwrap());
    }
    assert_eq!(candidates.len(), 2);
    assert!(candidates.iter().all(|candidate| candidate.purpose == "cross_take_profit"));
}

#[test]
fn regression_same_direction_restored_current_depth_peak_survives_reconnect() {
    let mut warm = StrategyEngine::new();
    warm.install_snapshot(current_depth_aggregate_snapshot(false)).unwrap();
    assert!(warm.process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")]).unwrap().is_empty());
    let audit = &warm.strategy_audits().unwrap()[0];
    assert_eq!(audit.dynamic_layer, Some(1));
    assert!(audit.take_profit_peak_rate > fixed("0"));

    // Python overlays the matched checkpoint's current depth together with its
    // trailing peak; the durable selection may still have the preceding depth.
    let mut snapshot = current_depth_aggregate_snapshot(false);
    snapshot.cycles[0].peak_profit_rate = audit.take_profit_peak_rate;
    snapshot.cycles[0].active_tier = audit.take_profit_tier;
    snapshot.cycle_trackers[0].active_tier_snapshot = audit.take_profit_tier;
    snapshot.cycle_trackers[0].take_profit_target_price = audit.take_profit_callback_price;
    snapshot.target_selections[0].max_loss_layers = audit.dynamic_layer.unwrap();
    snapshot.validate().unwrap();
    let mut restored = StrategyEngine::new();
    restored.install_snapshot(snapshot.clone()).unwrap();
    let candidates = restored.process_batch(vec![bbo(1, "SOXL_USDT", "89", "89")]).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].quantity, fixed("30"));
    assert_eq!(candidates[0].calculation_evidence.interval_peak, Some(audit.take_profit_peak_rate));

    let mut changed = StrategyEngine::new();
    changed.install_snapshot(snapshot).unwrap();
    assert!(changed.process_batch(vec![bbo(1, "SOXL_USDT", "89.8", "89.8")]).unwrap().is_empty());
    assert_eq!(changed.strategy_audits().unwrap()[0].take_profit_peak_rate, audit.take_profit_peak_rate);
    assert!(changed.process_batch(vec![bbo(2, "SOXL_USDT", "75", "75")]).unwrap().is_empty());
    assert_eq!(changed.strategy_audits().unwrap()[0].take_profit_peak_rate, fixed("0"));
}

#[test]
fn regression_seed_quotes_only_invalidates_an_incompatible_restored_profit_basis() {
    let mut warm = StrategyEngine::new();
    warm.install_snapshot(current_depth_aggregate_snapshot(false)).unwrap();
    assert!(warm.process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")]).unwrap().is_empty());
    let audit = &warm.strategy_audits().unwrap()[0];
    assert!(audit.take_profit_peak_rate > fixed("0"));
    let mut snapshot = current_depth_aggregate_snapshot(false);
    snapshot.cycles[0].peak_profit_rate = audit.take_profit_peak_rate;
    snapshot.cycles[0].active_tier = audit.take_profit_tier;
    snapshot.cycle_trackers[0].active_tier_snapshot = audit.take_profit_tier;
    snapshot.cycle_trackers[0].take_profit_target_price = audit.take_profit_callback_price;
    snapshot.target_selections[0].max_loss_layers = 1;
    snapshot.validate().unwrap();

    // Startup seed data must neither raise the old peak nor fire a callback.
    // It must also not publish an old N=1 peak labelled with a new N=3 basis.
    for (price, depth, preserves_peak) in [("95", 1, true), ("89", 1, true), ("75", 3, false)] {
        let mut engine = StrategyEngine::new();
        engine.install_snapshot(snapshot.clone()).unwrap();
        engine.seed_quotes(vec![bbo(1, "SOXL_USDT", price, price)]).unwrap();
        assert!(!engine.requires_resnapshot());
        assert!(engine.pending_candidate_ids().is_empty());
        let seeded = &engine.strategy_audits().unwrap()[0];
        assert_eq!(seeded.dynamic_layer, Some(depth));
        if preserves_peak {
            assert_eq!(seeded.take_profit_peak_rate, audit.take_profit_peak_rate);
            assert_eq!(seeded.take_profit_tier, audit.take_profit_tier);
            assert_eq!(seeded.take_profit_callback_price, audit.take_profit_callback_price);
        } else {
            assert_eq!(seeded.take_profit_peak_rate, fixed("0"));
            assert_eq!(seeded.take_profit_tier, None);
            assert_eq!(seeded.take_profit_callback_price, None);

            // A second reconnect consumes exactly this health checkpoint.
            let mut resumed = snapshot.clone();
            resumed.cycles[0].peak_profit_rate = seeded.take_profit_peak_rate;
            resumed.cycles[0].active_tier = seeded.take_profit_tier;
            resumed.cycle_trackers[0].active_tier_snapshot = seeded.take_profit_tier;
            resumed.cycle_trackers[0].take_profit_target_price = seeded.take_profit_callback_price;
            resumed.target_selections[0].max_loss_layers = seeded.dynamic_layer.unwrap();
            let mut reconnected = StrategyEngine::new();
            reconnected.install_snapshot(resumed).unwrap();
            assert!(reconnected.process_batch(vec![bbo(1, "SOXL_USDT", "74.9", "74.9")]).unwrap().is_empty());
            assert!(!reconnected.requires_resnapshot());
        }
    }
}

#[test]
fn regression_zero_depth_reconnect_restores_the_explicit_profit_basis_layer() {
    let mut warm = StrategyEngine::new();
    warm.install_snapshot(current_depth_aggregate_snapshot(false)).unwrap();
    assert!(warm.process_batch(vec![bbo(1, "SOXL_USDT", "90", "90")]).unwrap().is_empty());
    let audit = &warm.strategy_audits().unwrap()[0];
    let mut snapshot = current_depth_aggregate_snapshot(false);
    snapshot.cycles[0].peak_profit_rate = audit.take_profit_peak_rate;
    snapshot.cycles[0].active_tier = audit.take_profit_tier;
    snapshot.cycle_trackers[0].active_tier_snapshot = audit.take_profit_tier;
    snapshot.cycle_trackers[0].take_profit_target_price = audit.take_profit_callback_price;
    snapshot.target_selections[0].max_loss_layers = 1;
    let mut seeded = StrategyEngine::new();
    seeded.install_snapshot(snapshot).unwrap();
    seeded.seed_quotes(vec![bbo(1, "SOXL_USDT", "105", "105")]).unwrap();
    let seeded_audit = &seeded.strategy_audits().unwrap()[0];
    assert_eq!(seeded_audit.dynamic_layer, Some(0));
    assert_eq!(seeded_audit.take_profit_peak_rate, audit.take_profit_peak_rate);
    let checkpoint = serde_json::to_value(seeded_audit).unwrap();
    assert_eq!(checkpoint["take_profit_basis_layer"], serde_json::json!(1));

    // The durable selection still says N=2. Restore the peak's explicit N=1,
    // not dynamic N=0, before the second engine consumes its first callback.
    let mut resumed = current_depth_aggregate_snapshot(false);
    resumed.cycles[0].peak_profit_rate = seeded_audit.take_profit_peak_rate;
    resumed.cycles[0].active_tier = seeded_audit.take_profit_tier;
    resumed.cycle_trackers[0].active_tier_snapshot = seeded_audit.take_profit_tier;
    resumed.cycle_trackers[0].take_profit_target_price = seeded_audit.take_profit_callback_price;
    resumed.target_selections[0].max_loss_layers =
        u8::try_from(checkpoint["take_profit_basis_layer"].as_u64().unwrap()).unwrap();
    let mut reconnected = StrategyEngine::new();
    reconnected.install_snapshot(resumed).unwrap();
    let candidates = reconnected.process_batch(vec![bbo(1, "SOXL_USDT", "89", "89")]).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].quantity, fixed("30"));
    assert_eq!(candidates[0].calculation_evidence.actual_layer, Some(1));
    assert_eq!(candidates[0].calculation_evidence.interval_peak, Some(audit.take_profit_peak_rate));
}
