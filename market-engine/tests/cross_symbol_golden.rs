use std::fs;

use market_engine::{
    Fixed18,
    dependency::{AggregateDependency, AggregateId, DependencyIndex},
    domain::{
        Side,
        cross_symbol::{
            AggregationMode, BatchQuote, CombinedPnlFormula, PnlLegSnapshot, TargetAllocationBatch,
            TargetCandidate, TargetSelection, aggregate_share, aggregation_mode,
            allocate_target_contracts, calculation_evidence, combined_pnl, executable_close,
            floating_loss_layers, minimum_target_contract_is_safe, select_target,
            source_notional_value, target_contracts,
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
        "cross_symbol_select" => {
            let seed = input["selection_seed"].as_u64().expect("seed is valid");
            select_target(&candidates(input), prior(input, seed).as_ref(), seed)
                .map(|value| value.as_ref().map(selection_json).unwrap_or(Value::Null))
        }
        "cross_symbol_plan" => evaluate_plan(input),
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
                            &target.contract,
                        )
                        .expect("golden contracts are valid")
                    });
                json!({
                    "mode": match mode {
                        AggregationMode::Ordinary => "ordinary",
                        AggregationMode::SameSymbolFallback => "same_symbol_fallback",
                        AggregationMode::CrossSymbol => "cross_symbol",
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

fn evaluate_plan(input: &Value) -> market_engine::domain::DomainResult<Value> {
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
    let formula = CombinedPnlFormula::install(
        PnlLegSnapshot {
            side: source_side,
            quantity: fixed(input, "source_quantity"),
            contract_multiplier: fixed(input, "source_contract_multiplier"),
            entry_price: fixed(input, "source_tail_fill_price"),
        },
        PnlLegSnapshot {
            side: target_side,
            quantity: plan.target_quantity,
            contract_multiplier: fixed(input, "target_contract_multiplier"),
            entry_price: fixed(input, "target_reference_price"),
        },
    )?;
    let pnl = combined_pnl(&formula, source_close, target_close)?;
    let evidence = calculation_evidence(
        &formula,
        source_close,
        target_close,
        plan,
        input["selection_seed"].as_u64().expect("seed is valid"),
    )?;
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
    assert_eq!(fixture.cross_symbol_cases.len(), 15);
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
    let index = DependencyIndex::from_groups([
        AggregateDependency::new(AggregateId(1), ["SOXL_USDT", "BNB_USDT"]),
        AggregateDependency::new(AggregateId(2), ["SOXL_USDT", "ETH_USDT"]),
        AggregateDependency::new(AggregateId(3), ["BTC_USDT", "ETH_USDT"]),
    ])
    .expect("dependencies are valid");

    assert_eq!(
        index.affected("SOXL_USDT"),
        &[AggregateId(1), AggregateId(2)]
    );
    assert!(index.affected("UNRELATED_USDT").is_empty());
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
