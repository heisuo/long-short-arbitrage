use std::fs;

use market_engine::{
    Fixed18,
    dependency::{AggregateDependency, AggregateId, AggregateKind, DependencyIndex},
    domain::{
        Side,
        cross_symbol::{
            AggregationMode, BatchQuote, CombinedPnlFormula, CrossSymbolPlanSnapshot,
            PriceDepthInput, PriceDepthRule, TargetAllocationBatch, TargetCandidate,
            TargetIdentity, TargetSelection, aggregate_share, aggregation_mode,
            allocate_target_contracts, calculation_evidence, combined_pnl,
            current_price_depth, executable_close, floating_loss_layers,
            minimum_target_contract_is_safe, select_target, source_notional_value,
            target_contracts,
        },
    },
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Fixture {
    schema_version: u32,
    decimal_scale: u32,
    cross_symbol_cases: Vec<GoldenCase>,
}

#[derive(Deserialize)]
struct GoldenCase {
    name: String,
    operation: String,
    source: String,
    input: Value,
    expected: Value,
}

fn fixed(value: &Value, key: &str) -> Fixed18 {
    Fixed18::parse(value[key].as_str().expect("golden decimal is a string"))
        .expect("golden decimal is valid")
}

fn side(value: &Value, key: &str) -> Side {
    match value[key].as_str().expect("golden side is a string") {
        "long" => Side::Long,
        "short" => Side::Short,
        other => panic!("invalid golden side {other}"),
    }
}

fn batches(value: &Value, key: &str) -> Vec<BatchQuote> {
    value[key]
        .as_array()
        .expect("golden batches are an array")
        .iter()
        .map(|item| BatchQuote {
            id: item["id"].as_u64().expect("batch id is valid"),
            remaining_quantity: fixed(item, "remaining_quantity"),
            average_price: fixed(item, "average_price"),
        })
        .collect()
}

fn candidates(value: &Value) -> Vec<TargetCandidate> {
    value["candidates"]
        .as_array()
        .expect("golden candidates are an array")
        .iter()
        .map(|item| TargetCandidate {
            contract: item["symbol"].as_str().expect("symbol is valid").into(),
            side: side(item, "side"),
            loss_layers: u8::try_from(item["loss_layers"].as_u64().expect("loss is valid"))
                .expect("loss fits"),
            active_layers: u8::try_from(item["active_layers"].as_u64().expect("active is valid"))
                .expect("active fits"),
        })
        .collect()
}

fn prior(value: &Value, seed: u64) -> Option<TargetSelection> {
    let item = value.get("prior")?;
    Some(TargetSelection {
        contract: item["symbol"]
            .as_str()
            .expect("prior symbol is valid")
            .into(),
        side: side(item, "side"),
        loss_layers: u8::try_from(item["loss_layers"].as_u64().expect("prior loss is valid"))
            .expect("loss fits"),
        candidate_digest: item["candidate_digest"]
            .as_str()
            .expect("prior digest is valid")
            .into(),
        selection_seed: item["selection_seed"].as_u64().unwrap_or(seed),
        candidate_material: item["candidate_material"].as_str().unwrap_or("").into(),
    })
}

fn selection_json(selection: &TargetSelection) -> Value {
    json!({
        "symbol": selection.contract,
        "side": match selection.side { Side::Long => "long", Side::Short => "short" },
        "loss_layers": selection.loss_layers,
        "candidate_digest": selection.candidate_digest,
        "selection_seed": selection.selection_seed,
    })
}

fn evaluate(case: &GoldenCase) -> Value {
    let input = &case.input;
    let result = match case.operation.as_str() {
        "cross_symbol_floating_layers" => floating_loss_layers(
            &batches(input, "batches"),
            side(input, "side"),
            fixed(input, "close_price"),
        )
        .map(|value| json!(value)),
        "cross_symbol_price_depth" => {
            let batch_values = batches(input, "batches");
            let rules = input["rules"]
                .as_array()
                .expect("depth rules are an array")
                .iter()
                .map(|item| PriceDepthRule {
                    layer_no: u8::try_from(
                        item["layer_no"].as_u64().expect("layer is valid"),
                    )
                    .expect("layer fits"),
                    gap_rate: fixed(item, "gap_rate"),
                })
                .collect::<Vec<_>>();
            let last_fill_price = input["last_fill_price"]
                .as_str()
                .map(|value| Fixed18::parse(value).expect("last fill is valid"));
            current_price_depth(&PriceDepthInput {
                side: side(input, "side"),
                close_price: fixed(input, "close_price"),
                batches: &batch_values,
                last_fill_price,
                next_layer: u8::try_from(
                    input["next_layer"].as_u64().expect("next layer is valid"),
                )
                .expect("next layer fits"),
                rules: &rules,
                max_layers: u8::try_from(
                    input["max_layers"].as_u64().expect("max layers is valid"),
                )
                .expect("max layers fits"),
            })
            .map(|value| json!(value))
        }
        "cross_symbol_select" => {
            let seed = input["selection_seed"].as_u64().expect("seed is valid");
            select_target(&candidates(input), prior(input, seed).as_ref(), seed)
                .map(|value| value.as_ref().map(selection_json).unwrap_or(Value::Null))
        }
        "cross_symbol_plan" => evaluate_plan(input, &case.expected["ok"]),
        "cross_symbol_allocation" => evaluate_allocation(input),
        "cross_symbol_mode" => {
            let seed = input["selection_seed"].as_u64().expect("seed is valid");
            select_target(&candidates(input), prior(input, seed).as_ref(), seed).map(|selected| {
                let selection = selected.as_ref().map(selection_json);
                let mode = selected
                    .as_ref()
                    .map_or(AggregationMode::Ordinary, |target| {
                        aggregation_mode(
                            input["source_contract"].as_str().expect("source is valid"),
                            side(input, "source_side"),
                            &target.contract,
                            target.side,
                        )
                        .expect("golden contracts are valid")
                    });
                json!({
                    "mode": match mode {
                        AggregationMode::Ordinary => "ordinary",
                        AggregationMode::SameDirection => "same_direction",
                        AggregationMode::SameContractCrossSide => "same_contract_cross_side",
                        AggregationMode::CrossContract => "cross_contract",
                    },
                    "selection": selection,
                })
            })
        }
        operation => panic!("unknown cross-symbol operation {operation}"),
    };
    match result {
        Ok(value) => json!({"ok": value}),
        Err(_) => json!({"error": "invalid_input", "python_exception": "ValueError"}),
    }
}

fn evaluate_plan(input: &Value, expected: &Value) -> market_engine::domain::DomainResult<Value> {
    let source_side = side(input, "source_side");
    let target_side = side(input, "target_side");
    let source_close = executable_close(
        source_side,
        fixed(input, "source_bid"),
        fixed(input, "source_ask"),
    )?;
    let target_close = executable_close(
        target_side,
        fixed(input, "target_bid"),
        fixed(input, "target_ask"),
    )?;
    let real_target_layer =
        floating_loss_layers(&batches(input, "target_batches"), target_side, target_close)?;
    let share = aggregate_share(real_target_layer)?;
    let source_notional = source_notional_value(
        fixed(input, "source_quantity"),
        fixed(input, "source_contract_multiplier"),
        fixed(input, "source_tail_fill_price"),
    )?;
    let plan = target_contracts(
        fixed(input, "source_quantity"),
        fixed(input, "source_contract_multiplier"),
        fixed(input, "source_tail_fill_price"),
        fixed(input, "target_contract_multiplier"),
        fixed(input, "target_reference_price"),
        real_target_layer,
        fixed(input, "target_size_step"),
    )?;
    assert_eq!(plan.selection_share, share);
    let selection_candidates = input["selection_candidates"]
        .as_array()
        .expect("selection candidates are valid")
        .iter()
        .map(|item| TargetIdentity {
            contract: item["symbol"].as_str().expect("symbol is valid").into(),
            side: side(item, "side"),
        })
        .collect();
    let formula = CombinedPnlFormula::install(CrossSymbolPlanSnapshot {
        source_side,
        source_quantity: fixed(input, "source_quantity"),
        source_contract_multiplier: fixed(input, "source_contract_multiplier"),
        source_tail_fill_price: fixed(input, "source_tail_fill_price"),
        target_contract: input["target_contract"]
            .as_str()
            .expect("target contract is valid")
            .into(),
        target_side,
        target_contract_multiplier: fixed(input, "target_contract_multiplier"),
        target_reference_price: fixed(input, "target_reference_price"),
        real_target_layer,
        size_step: fixed(input, "target_size_step"),
        source_notional_usdt: fixed(expected, "source_notional_usdt"),
        selection_share: fixed(expected, "selection_share"),
        raw_target_quantity: fixed(expected, "raw_target_quantity"),
        target_quantity: fixed(expected, "target_quantity"),
        selection_seed: input["selection_seed"].as_u64().expect("seed is valid"),
        candidate_digest: input["candidate_digest"]
            .as_str()
            .expect("digest is valid")
            .into(),
        selection_candidates,
    })?;
    let pnl = combined_pnl(&formula, source_close, target_close)?;
    let evidence = calculation_evidence(&formula, source_close, target_close)?;
    assert_eq!(evidence.source_pnl_usdt, pnl.source_pnl_usdt);
    assert_eq!(evidence.source_notional_usdt, source_notional);
    Ok(json!({
        "source_pnl_usdt": evidence.source_pnl_usdt,
        "target_pnl_usdt": evidence.target_pnl_usdt,
        "combined_pnl_usdt": evidence.combined_pnl_usdt,
        "source_notional_usdt": evidence.source_notional_usdt,
        "rate": evidence.rate,
        "real_target_layer": evidence.real_target_layer,
        "selection_share": evidence.selection_share,
        "raw_target_quantity": evidence.raw_target_quantity,
        "target_quantity": evidence.target_quantity,
        "selection_seed": evidence.selection_seed,
        "candidate_digest": evidence.candidate_digest,
    }))
}

fn evaluate_allocation(input: &Value) -> market_engine::domain::DomainResult<Value> {
    let real_target_layer =
        u8::try_from(input["real_target_layer"].as_u64().expect("layer is valid"))
            .expect("layer fits");
    let plan = target_contracts(
        fixed(input, "source_quantity"),
        fixed(input, "source_contract_multiplier"),
        fixed(input, "source_tail_fill_price"),
        fixed(input, "target_contract_multiplier"),
        fixed(input, "target_reference_price"),
        real_target_layer,
        fixed(input, "target_size_step"),
    )?;
    let allocation_batches: Vec<_> = input["target_batches"]
        .as_array()
        .expect("batches are valid")
        .iter()
        .map(|item| TargetAllocationBatch {
            id: item["id"].as_u64().expect("id is valid"),
            sequence_no: u32::try_from(item["sequence_no"].as_u64().expect("sequence is valid"))
                .expect("sequence fits"),
            remaining_quantity: fixed(item, "remaining_quantity"),
        })
        .collect();
    let allocated = allocate_target_contracts(
        &allocation_batches,
        input["rolling_base_batch_id"]
            .as_u64()
            .expect("base is valid"),
        plan.target_quantity,
    )?;
    Ok(json!({
        "virtual_base_batch_id": allocated.virtual_base_batch_id,
        "planned_target_quantity": allocated.planned_quantity,
        "actual_target_quantity": allocated.actual_quantity,
        "allocations": allocated.allocations.iter().map(|item| json!({
            "batch_id": item.batch_id,
            "quantity": item.quantity,
        })).collect::<Vec<_>>(),
    }))
}

#[test]
fn rust_cross_symbol_domain_matches_python_golden_vectors() {
    let fixture_path = format!(
        "{}/../backend/tests/fixtures/market_engine_domain_golden.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let fixture: Fixture = serde_json::from_str(
        &fs::read_to_string(fixture_path).expect("the committed golden fixture exists"),
    )
    .expect("the committed golden fixture is valid JSON");
    assert_eq!(fixture.schema_version, 1);
    assert_eq!(fixture.decimal_scale, 18);
    assert_eq!(fixture.cross_symbol_cases.len(), 18);
    for case in fixture.cross_symbol_cases {
        assert!(
            !case.source.is_empty(),
            "{} has no Python provenance",
            case.name
        );
        assert_eq!(evaluate(&case), case.expected, "{}", case.name);
    }
}

#[test]
fn only_groups_depending_on_changed_contract_are_recalculated() {
    let same_one = AggregateId {
        kind: AggregateKind::SameSymbol,
        id: 1,
    };
    let cross_one = AggregateId {
        kind: AggregateKind::CrossSymbol,
        id: 1,
    };
    let cross_two = AggregateId {
        kind: AggregateKind::CrossSymbol,
        id: 2,
    };
    let index = DependencyIndex::from_groups([
        AggregateDependency::new(same_one, ["SOXL_USDT", "BNB_USDT"]),
        AggregateDependency::new(cross_one, ["SOXL_USDT", "ETH_USDT"]),
        AggregateDependency::new(cross_two, ["BTC_USDT", "ETH_USDT"]),
    ])
    .expect("dependencies are valid");

    assert_eq!(index.affected("SOXL_USDT"), &[same_one, cross_one]);
    assert!(index.affected("UNRELATED_USDT").is_empty());
}

fn installed_snapshot() -> CrossSymbolPlanSnapshot {
    CrossSymbolPlanSnapshot {
        source_side: Side::Short,
        source_quantity: Fixed18::parse("3").expect("valid"),
        source_contract_multiplier: Fixed18::parse("0.001").expect("valid"),
        source_tail_fill_price: Fixed18::parse("10000").expect("valid"),
        target_contract: "BTC_USDT".into(),
        target_side: Side::Long,
        target_contract_multiplier: Fixed18::parse("0.01").expect("valid"),
        target_reference_price: Fixed18::parse("50").expect("valid"),
        real_target_layer: 5,
        size_step: Fixed18::parse("1").expect("valid"),
        source_notional_usdt: Fixed18::parse("30").expect("valid"),
        selection_share: Fixed18::parse("0.1").expect("valid"),
        raw_target_quantity: Fixed18::parse("6").expect("valid"),
        target_quantity: Fixed18::parse("6").expect("valid"),
        selection_seed: 0,
        candidate_digest: "860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9".into(),
        selection_candidates: vec![TargetIdentity {
            contract: "BTC_USDT".into(),
            side: Side::Long,
        }],
    }
}

#[test]
fn legacy_retained_seed_is_canonicalized_without_retargeting_and_installs() {
    let digest = "97083efd39da216a274f603f7e0b1ce20e920e4b9d7f5f4c31db0a192161e5e2";
    let candidates = [
        TargetCandidate {
            contract: "BTC_USDT".into(),
            side: Side::Long,
            loss_layers: 6,
            active_layers: 11,
        },
        TargetCandidate {
            contract: "SOL_USDT".into(),
            side: Side::Short,
            loss_layers: 6,
            active_layers: 8,
        },
    ];
    let legacy = TargetSelection {
        contract: "SOL_USDT".into(),
        side: Side::Short,
        loss_layers: 6,
        candidate_digest: digest.into(),
        selection_seed: 0,
        candidate_material: String::new(),
    };

    let repaired = select_target(&candidates, Some(&legacy), 0)
        .expect("legacy selection is valid")
        .expect("a target remains selected");

    assert_eq!(repaired.contract, "SOL_USDT");
    assert_eq!(repaired.side, Side::Short);
    assert_eq!(repaired.selection_seed, 1);
    assert!(select_target(&candidates, None, 2).is_err());
    let mut snapshot = installed_snapshot();
    snapshot.target_contract = repaired.contract;
    snapshot.target_side = repaired.side;
    snapshot.selection_seed = repaired.selection_seed;
    snapshot.candidate_digest = repaired.candidate_digest;
    snapshot.selection_candidates = vec![
        TargetIdentity {
            contract: "BTC_USDT".into(),
            side: Side::Long,
        },
        TargetIdentity {
            contract: "SOL_USDT".into(),
            side: Side::Short,
        },
    ];
    assert!(CombinedPnlFormula::install(snapshot).is_ok());
}

#[test]
fn installed_plan_rejects_forged_evidence_and_selection_fingerprint() {
    assert!(CombinedPnlFormula::install(installed_snapshot()).is_ok());

    let mut forged = installed_snapshot();
    forged.source_notional_usdt = Fixed18::parse("31").expect("valid");
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.source_quantity = Fixed18::parse("4").expect("valid");
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.raw_target_quantity = Fixed18::parse("7").expect("valid");
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.target_quantity = Fixed18::parse("7").expect("valid");
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.real_target_layer = 6;
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.selection_seed = 2_147_483_648;
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.candidate_digest = "b".repeat(64);
    assert!(CombinedPnlFormula::install(forged).is_err());
    let mut forged = installed_snapshot();
    forged.target_contract = "ETH_USDT".into();
    assert!(CombinedPnlFormula::install(forged).is_err());
}

#[test]
fn allocation_reaches_newest_layer_and_rejects_insufficient_inventory() {
    let batches = [
        TargetAllocationBatch {
            id: 1,
            sequence_no: 1,
            remaining_quantity: Fixed18::parse("0.4").expect("valid"),
        },
        TargetAllocationBatch {
            id: 2,
            sequence_no: 2,
            remaining_quantity: Fixed18::parse("0.6").expect("valid"),
        },
    ];
    let exact = allocate_target_contracts(&batches, 1, Fixed18::parse("1").expect("valid"))
        .expect("final layer is available");
    assert_eq!(
        exact
            .allocations
            .last()
            .expect("newest allocation")
            .batch_id,
        2
    );
    assert!(
        allocate_target_contracts(
            &batches,
            1,
            Fixed18::parse("1.000000000000000001").expect("valid"),
        )
        .is_err()
    );
}

#[test]
fn layer_thirty_one_is_valid_and_thirty_two_fails_closed_everywhere() {
    let valid_candidates = [TargetCandidate {
        contract: "BTC_USDT".into(),
        side: Side::Long,
        loss_layers: 31,
        active_layers: 31,
    }];
    assert!(select_target(&valid_candidates, None, 0).is_ok());
    assert!(
        target_contracts(
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            31,
            Fixed18::parse("1").expect("valid"),
        )
        .is_ok()
    );
    let invalid_candidates = [TargetCandidate {
        contract: "BTC_USDT".into(),
        side: Side::Long,
        loss_layers: 32,
        active_layers: 32,
    }];
    assert!(select_target(&invalid_candidates, None, 0).is_err());
    assert!(
        target_contracts(
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            Fixed18::parse("1").expect("valid"),
            32,
            Fixed18::parse("1").expect("valid"),
        )
        .is_err()
    );
    let too_many = (1_u64..=32)
        .map(|id| TargetAllocationBatch {
            id,
            sequence_no: u32::try_from(id).expect("fits"),
            remaining_quantity: Fixed18::parse("1").expect("valid"),
        })
        .collect::<Vec<_>>();
    assert!(allocate_target_contracts(&too_many, 1, Fixed18::parse("1").expect("valid"),).is_err());
}

#[test]
fn checked_cross_symbol_inputs_fail_closed_without_panicking() {
    let minimum = Fixed18::parse("-170141183460469231731.687303715884105728")
        .expect("minimum is representable");
    let one = Fixed18::parse("1").expect("one is valid");
    let attempt = std::panic::catch_unwind(|| source_notional_value(minimum, one, one));
    assert!(attempt.is_ok());
    assert!(attempt.expect("checked above").is_err());

    let overflow = Fixed18::parse("999999999999999999.999999999999999999")
        .expect("execution maximum is representable");
    assert!(source_notional_value(overflow, overflow, overflow).is_err());
}

#[test]
fn allocation_ignores_depleted_history_before_the_rolling_base() {
    let zero = Fixed18::parse("0").expect("zero is valid");
    let half = Fixed18::parse("0.5").expect("half is valid");
    let one = Fixed18::parse("1").expect("one is valid");
    let plan = allocate_target_contracts(
        &[
            TargetAllocationBatch {
                id: 1,
                sequence_no: 1,
                remaining_quantity: zero,
            },
            TargetAllocationBatch {
                id: 2,
                sequence_no: 2,
                remaining_quantity: half,
            },
            TargetAllocationBatch {
                id: 3,
                sequence_no: 3,
                remaining_quantity: one,
            },
        ],
        2,
        one,
    )
    .expect("the next active layer carries the target remainder");

    assert_eq!(plan.allocations.len(), 2);
    assert_eq!(plan.allocations[0].batch_id, 2);
    assert_eq!(plan.allocations[1].batch_id, 3);
}

#[test]
fn minimum_contract_safety_uses_executable_target_value() {
    let source = Fixed18::parse("40").expect("source is valid");
    let multiplier = Fixed18::parse("0.001").expect("multiplier is valid");
    assert!(
        minimum_target_contract_is_safe(
            source,
            multiplier,
            Fixed18::parse("39000").expect("price is valid")
        )
        .expect("calculation is valid")
    );
    assert!(
        !minimum_target_contract_is_safe(
            source,
            multiplier,
            Fixed18::parse("40000").expect("price is valid")
        )
        .expect("calculation is valid")
    );
}
