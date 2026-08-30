use std::fs;

use market_engine::{
    Fixed18,
    domain::{
        DomainError, Side,
        ledger::{
            AggregateSlice, VirtualBatch, allocate_exit, effective_aggregate_tail_layer,
            select_aggregate_slice,
        },
        pricing::{
            TriggerRule, contracts_for_margin, floor_to_step, round_half_up_to_step,
            round_trigger_price,
        },
        replenishment::{
            LocalTriggerEngine, LocalTriggerState, MarketSignal, Quote, ReplenishmentTracker,
            SignalPurpose, advance_replenishment,
        },
        take_profit::{
            TakeProfitRules, TakeProfitTier, TakeProfitTracker, advance_take_profit,
            default_take_profit_tiers, should_take_profit_from_prices,
        },
    },
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    schema_version: u32,
    decimal_scale: u32,
    cases: Vec<GoldenCase>,
    cross_symbol_cases: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoldenCase {
    name: String,
    operation: String,
    source: String,
    input: Value,
    expected: Value,
}

#[derive(Deserialize)]
struct ContractsInput {
    margin: Fixed18,
    leverage: Fixed18,
    price: Fixed18,
    quanto_multiplier: Fixed18,
    size_step: Fixed18,
    size_min: Fixed18,
    size_max: Option<Fixed18>,
}

#[derive(Deserialize)]
struct StepInput {
    value: Fixed18,
    step: Fixed18,
}

#[derive(Deserialize)]
struct TriggerPriceInput {
    price: Fixed18,
    tick: Fixed18,
    rule: TriggerRule,
}

#[derive(Deserialize)]
struct ReplenishmentTrackerInput {
    armed: bool,
    extremum_price: Option<Fixed18>,
    target_price: Option<Fixed18>,
}

impl From<ReplenishmentTrackerInput> for ReplenishmentTracker {
    fn from(value: ReplenishmentTrackerInput) -> Self {
        Self {
            armed: value.armed,
            extremum_price: value.extremum_price,
            target_price: value.target_price,
        }
    }
}

#[derive(Deserialize)]
struct ReplenishmentInput {
    side: Side,
    last_fill_price: Fixed18,
    gap_rate: Fixed18,
    callback_rate: Fixed18,
    current_price: Fixed18,
    previous: Option<ReplenishmentTrackerInput>,
}

#[derive(Deserialize)]
struct SignalInput {
    purpose: SignalPurpose,
    side: Side,
    quantity: Fixed18,
    reduce_only: bool,
    layer_no: u8,
}

#[derive(Deserialize)]
struct LocalStateInput {
    trigger_price: Fixed18,
    trigger_rule: TriggerRule,
    signal: SignalInput,
    #[serde(default)]
    waiting_for_recross: bool,
    #[serde(default)]
    recross_ready: bool,
    #[serde(default)]
    triggered: bool,
}

#[derive(Deserialize)]
struct QuoteInput {
    last: Fixed18,
    bid: Fixed18,
    ask: Fixed18,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum TriggerMethod {
    Advance,
    Restore,
}

#[derive(Deserialize)]
struct TriggerActionInput {
    method: TriggerMethod,
    quote: QuoteInput,
}

#[derive(Deserialize)]
struct LocalTriggerInput {
    state: LocalStateInput,
    actions: Vec<TriggerActionInput>,
    max_reconnect_overshoot: Option<Fixed18>,
    max_execution_slippage: Option<Fixed18>,
}

#[derive(Deserialize)]
struct TakeProfitAdvanceInput {
    rates: Vec<Fixed18>,
    tiers: Option<Vec<TierInput>>,
}

#[derive(Deserialize)]
struct TierInput {
    tier_no: u8,
    activation_profit_rate: Fixed18,
    peak_drawdown_rate: Fixed18,
}

#[derive(Deserialize)]
struct TakeProfitPriceInput {
    side: Side,
    peak_rate: Fixed18,
    average_price: Fixed18,
    current_price: Fixed18,
    tiers: Option<Vec<TierInput>>,
}

#[derive(Deserialize)]
struct TakeProfitRuleMismatchInput {
    initial_rate: Fixed18,
    current_rate: Fixed18,
    tiers: Vec<TierInput>,
}

#[derive(Clone, Deserialize)]
struct BatchInput {
    id: u64,
    sequence_no: u32,
    original_quantity: Fixed18,
    remaining_quantity: Fixed18,
    average_price: Fixed18,
}

impl From<BatchInput> for VirtualBatch {
    fn from(value: BatchInput) -> Self {
        Self {
            id: value.id,
            sequence_no: value.sequence_no,
            original_quantity: value.original_quantity,
            remaining_quantity: value.remaining_quantity,
            average_price: value.average_price,
        }
    }
}

#[derive(Deserialize)]
struct LedgerInput {
    batches: Vec<BatchInput>,
    share: Option<Fixed18>,
    filled_quantity: Option<Fixed18>,
}

fn parse<T: for<'de> Deserialize<'de>>(value: &Value) -> T {
    fn canonicalize_fixture_decimals(value: &mut Value) {
        match value {
            Value::String(raw) => {
                if let Ok(decimal) = Fixed18::parse(raw) {
                    *raw = decimal.to_string();
                }
            }
            Value::Array(values) => {
                for value in values {
                    canonicalize_fixture_decimals(value);
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    canonicalize_fixture_decimals(value);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }

    let mut canonical = value.clone();
    canonicalize_fixture_decimals(&mut canonical);
    serde_json::from_value(canonical).expect("the Python exporter emitted valid input")
}

fn invalid() -> Value {
    json!({"error": "invalid_input", "python_exception": "ValueError"})
}

fn fixed(value: Fixed18) -> Value {
    serde_json::to_value(value).expect("Fixed18 serializes to a decimal string")
}

fn replenishment(value: ReplenishmentTracker) -> Value {
    json!({
        "armed": value.armed,
        "extremum_price": value.extremum_price,
        "target_price": value.target_price,
    })
}

fn take_profit(value: &TakeProfitTracker) -> Value {
    json!({
        "active_tier": value.active_tier,
        "peak_rate": value.peak_rate,
        "trigger_rate": value.trigger_rate,
        "rules_key": value.rules_key.map(|key| key.to_string()),
    })
}

fn aggregate(value: &AggregateSlice) -> Value {
    json!({
        "base_batch_id": value.base_batch_id,
        "tail_batch_id": value.tail_batch_id,
        "base_quantity": value.base_quantity,
        "tail_quantity": value.tail_quantity,
        "quantity": value.quantity,
        "average_price": value.average_price,
        "selection_share": value.selection_share,
    })
}

fn batch(value: &VirtualBatch) -> Value {
    json!({
        "id": value.id,
        "sequence_no": value.sequence_no,
        "original_quantity": value.original_quantity,
        "remaining_quantity": value.remaining_quantity,
        "average_price": value.average_price,
    })
}

fn evaluate_case(case: &GoldenCase) -> Value {
    let result = match case.operation.as_str() {
        "pricing_contracts" => {
            let input: ContractsInput = parse(&case.input);
            contracts_for_margin(
                input.margin,
                input.leverage,
                input.price,
                input.quanto_multiplier,
                input.size_step,
                input.size_min,
                input.size_max,
            )
            .map(fixed)
        }
        "pricing_floor" => {
            let input: StepInput = parse(&case.input);
            floor_to_step(input.value, input.step).map(fixed)
        }
        "pricing_half_up" => {
            let input: StepInput = parse(&case.input);
            round_half_up_to_step(input.value, input.step).map(fixed)
        }
        "pricing_trigger" => {
            let input: TriggerPriceInput = parse(&case.input);
            round_trigger_price(input.price, input.tick, input.rule).map(fixed)
        }
        "replenishment_advance" => {
            let input: ReplenishmentInput = parse(&case.input);
            advance_replenishment(
                input.side,
                input.last_fill_price,
                input.gap_rate,
                input.callback_rate,
                input.current_price,
                input.previous.map(Into::into).unwrap_or_default(),
            )
            .map(replenishment)
        }
        "local_trigger_sequence" => evaluate_local_trigger(case),
        "take_profit_advance" => evaluate_take_profit_advance(case),
        "take_profit_price_check" => evaluate_take_profit_price(case),
        "take_profit_rule_mismatch" => evaluate_take_profit_rule_mismatch(case),
        "ledger_tail_layer" => {
            let input: LedgerInput = parse(&case.input);
            let batches: Vec<_> = input.batches.into_iter().map(Into::into).collect();
            effective_aggregate_tail_layer(&batches).map(|value| json!(value))
        }
        "ledger_select" => {
            let input: LedgerInput = parse(&case.input);
            let batches: Vec<_> = input.batches.into_iter().map(Into::into).collect();
            select_aggregate_slice(&batches, input.share.expect("select cases include share"))
                .map(|value| aggregate(&value))
        }
        "ledger_select_nonrepresentable" => {
            let input: LedgerInput = parse(&case.input);
            let batches: Vec<_> = input.batches.into_iter().map(Into::into).collect();
            select_aggregate_slice(&batches, input.share.expect("select cases include share"))
                .map(|value| aggregate(&value))
        }
        "ledger_allocate" => evaluate_ledger_allocate(case),
        operation => panic!("unknown golden operation {operation}"),
    };
    match result {
        Ok(value) => json!({"ok": value}),
        Err(DomainError::NonRepresentable) => json!({"error": "non_representable"}),
        Err(_) => invalid(),
    }
}

fn evaluate_local_trigger(case: &GoldenCase) -> market_engine::domain::DomainResult<Value> {
    let input: LocalTriggerInput = parse(&case.input);
    let signal = MarketSignal::new(
        input.state.signal.purpose,
        input.state.signal.side,
        input.state.signal.quantity,
        input.state.signal.reduce_only,
        input.state.signal.layer_no,
    )?;
    let mut state = LocalTriggerState::new(
        input.state.trigger_price,
        input.state.trigger_rule,
        signal,
        input.state.waiting_for_recross,
        input.state.recross_ready,
        input.state.triggered,
    )?;
    let engine = LocalTriggerEngine::new(
        input
            .max_reconnect_overshoot
            .unwrap_or_else(|| Fixed18::parse("0.01").expect("constant is valid")),
        input
            .max_execution_slippage
            .unwrap_or_else(|| Fixed18::parse("0.01").expect("constant is valid")),
    )?;
    let mut fired_steps = Vec::new();
    for (index, action) in input.actions.into_iter().enumerate() {
        let quote = Quote::new(action.quote.last, action.quote.bid, action.quote.ask)?;
        let decision = match action.method {
            TriggerMethod::Advance => engine.advance(&state, &quote)?,
            TriggerMethod::Restore => engine.restore(&state, &quote)?,
        };
        state = decision.state;
        if decision.fired {
            fired_steps.push(index);
        }
    }
    Ok(json!({
        "waiting_for_recross": state.waiting_for_recross,
        "recross_ready": state.recross_ready,
        "triggered": state.triggered,
        "fired_steps": fired_steps,
    }))
}

fn evaluate_take_profit_advance(case: &GoldenCase) -> market_engine::domain::DomainResult<Value> {
    let input: TakeProfitAdvanceInput = parse(&case.input);
    let rules = take_profit_rules(input.tiers)?;
    let mut state: Option<TakeProfitTracker> = None;
    let mut states = Vec::new();
    for rate in input.rates {
        state = Some(advance_take_profit(state.as_ref(), rate, &rules)?);
        states.push(take_profit(state.as_ref().expect("state was installed")));
    }
    Ok(Value::Array(states))
}

fn evaluate_take_profit_price(case: &GoldenCase) -> market_engine::domain::DomainResult<Value> {
    let input: TakeProfitPriceInput = parse(&case.input);
    let rules = take_profit_rules(input.tiers)?;
    let tracker = advance_take_profit(None, input.peak_rate, &rules)?;
    let triggered = should_take_profit_from_prices(
        input.side,
        input.average_price,
        input.current_price,
        &tracker,
        &rules,
    )?;
    Ok(json!({"tracker": take_profit(&tracker), "triggered": triggered}))
}

fn take_profit_rules(
    input: Option<Vec<TierInput>>,
) -> market_engine::domain::DomainResult<TakeProfitRules> {
    let tiers = input.map_or_else(
        || default_take_profit_tiers().to_vec(),
        |tiers| {
            tiers
                .into_iter()
                .map(|tier| TakeProfitTier {
                    tier_no: tier.tier_no,
                    activation_profit_rate: tier.activation_profit_rate,
                    peak_drawdown_rate: tier.peak_drawdown_rate,
                })
                .collect()
        },
    );
    TakeProfitRules::new(&tiers)
}

fn evaluate_take_profit_rule_mismatch(
    case: &GoldenCase,
) -> market_engine::domain::DomainResult<Value> {
    let input: TakeProfitRuleMismatchInput = parse(&case.input);
    let default_rules = TakeProfitRules::default_rules();
    let previous = advance_take_profit(None, input.initial_rate, &default_rules)?;
    let custom_rules = take_profit_rules(Some(input.tiers))?;
    let result = advance_take_profit(Some(&previous), input.current_rate, &custom_rules)?;
    Ok(take_profit(&result))
}

fn evaluate_ledger_allocate(case: &GoldenCase) -> market_engine::domain::DomainResult<Value> {
    let input: LedgerInput = parse(&case.input);
    let batches: Vec<_> = input.batches.into_iter().map(Into::into).collect();
    let share = input.share.expect("allocate cases include share");
    let selected = select_aggregate_slice(&batches, share)?;
    let (updated, allocations) = allocate_exit(
        &batches,
        &selected,
        input
            .filled_quantity
            .expect("allocate cases include a filled quantity"),
    )?;
    Ok(json!({
        "aggregate": aggregate(&selected),
        "updated_batches": updated.iter().map(batch).collect::<Vec<_>>(),
        "allocations": allocations
            .iter()
            .map(|value| json!({"batch_id": value.batch_id, "quantity": value.quantity}))
            .collect::<Vec<_>>(),
    }))
}

#[test]
fn rust_domain_matches_python_golden_vectors() {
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
    assert_eq!(fixture.cases.len(), 47);
    assert_eq!(fixture.cross_symbol_cases.len(), 18);
    for case in fixture.cases {
        assert!(
            !case.source.is_empty(),
            "{} has no Python provenance",
            case.name
        );
        let actual = evaluate_case(&case);
        if case.expected.get("error") == Some(&json!("non_representable")) {
            assert_eq!(
                actual,
                json!({"error": "non_representable"}),
                "{}",
                case.name
            );
            assert!(
                case.expected
                    .get("python_source")
                    .and_then(|value| value.get("average_price"))
                    .is_some(),
                "{} has no production Python source output",
                case.name
            );
        } else {
            assert_eq!(actual, case.expected, "{}", case.name);
        }
    }
}

#[test]
fn public_local_trigger_api_rejects_fixed18_minimum_without_panicking() {
    let minimum = Fixed18::parse("-170141183460469231731.687303715884105728")
        .expect("the Fixed18 minimum is representable");
    let one = Fixed18::parse("1").expect("one is representable");
    let signal = MarketSignal::new(SignalPurpose::Replenishment, Side::Long, one, false, 1)
        .expect("the signal is valid");
    let engine = LocalTriggerEngine::new(
        Fixed18::parse("0.01").expect("constant is valid"),
        Fixed18::parse("0.01").expect("constant is valid"),
    )
    .expect("the engine is valid");

    let invalid_state = LocalTriggerState {
        trigger_price: minimum,
        trigger_rule: TriggerRule::Gte,
        signal,
        waiting_for_recross: false,
        recross_ready: false,
        triggered: false,
    };
    let valid_quote = Quote::new(one, one, one).expect("the quote is valid");
    let state_attempt = std::panic::catch_unwind(|| engine.advance(&invalid_state, &valid_quote));
    assert!(state_attempt.is_ok(), "invalid public state must not panic");
    assert!(state_attempt.expect("checked above").is_err());

    let valid_state = LocalTriggerState::new(one, TriggerRule::Lte, signal, false, false, false)
        .expect("the state is valid");
    let invalid_quote = Quote {
        last: minimum,
        bid: one,
        ask: one,
    };
    let quote_attempt = std::panic::catch_unwind(|| engine.advance(&valid_state, &invalid_quote));
    assert!(quote_attempt.is_ok(), "invalid public quote must not panic");
    assert!(quote_attempt.expect("checked above").is_err());
}
