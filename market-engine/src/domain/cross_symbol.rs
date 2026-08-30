//! Checked cross-symbol target selection, sizing, allocation, and affine PnL.

use std::collections::HashSet;

use ethnum::I256;
use sha2::{Digest, Sha256};

use crate::Fixed18;

use super::{
    DivisionRounding, DomainError, DomainResult, Side, checked_add, checked_mul, divide,
    from_units, units, validate_execution,
};

const MAX_LAYERS: u8 = 31;
const MAX_SELECTION_SEED: u64 = 2_147_483_647;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchQuote {
    pub id: u64,
    pub remaining_quantity: Fixed18,
    pub average_price: Fixed18,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PriceDepthRule {
    pub layer_no: u8,
    pub gap_rate: Fixed18,
}

#[derive(Clone, Copy, Debug)]
pub struct PriceDepthInput<'a> {
    pub side: Side,
    pub close_price: Fixed18,
    pub batches: &'a [BatchQuote],
    pub last_fill_price: Option<Fixed18>,
    pub next_layer: u8,
    pub rules: &'a [PriceDepthRule],
    pub max_layers: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetCandidate {
    pub contract: String,
    pub side: Side,
    pub loss_layers: u8,
    pub active_layers: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetIdentity {
    pub contract: String,
    pub side: Side,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetSelection {
    pub contract: String,
    pub side: Side,
    pub loss_layers: u8,
    pub candidate_digest: String,
    pub selection_seed: u64,
    pub candidate_material: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregationMode {
    Ordinary,
    SameDirection,
    SameContractCrossSide,
    CrossContract,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TargetQuantityPlan {
    pub real_target_layer: u8,
    pub selection_share: Fixed18,
    pub raw_target_quantity: Fixed18,
    pub target_quantity: Fixed18,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PnlLegSnapshot {
    pub side: Side,
    pub quantity: Fixed18,
    pub contract_multiplier: Fixed18,
    pub entry_price: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrossSymbolPlanSnapshot {
    pub source_side: Side,
    pub source_quantity: Fixed18,
    pub source_contract_multiplier: Fixed18,
    pub source_tail_fill_price: Fixed18,
    pub target_contract: String,
    pub target_side: Side,
    pub target_contract_multiplier: Fixed18,
    pub target_reference_price: Fixed18,
    pub real_target_layer: u8,
    pub size_step: Fixed18,
    pub source_notional_usdt: Fixed18,
    pub selection_share: Fixed18,
    pub raw_target_quantity: Fixed18,
    pub target_quantity: Fixed18,
    pub selection_seed: u64,
    pub candidate_digest: String,
    pub selection_candidates: Vec<TargetIdentity>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AffineLeg {
    coefficient_numerator: I256,
    constant_numerator: I256,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CombinedPnlFormula {
    source: AffineLeg,
    target: AffineLeg,
    source_notional_numerator: I256,
    installed: InstalledPlanEvidence,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct InstalledPlanEvidence {
    real_target_layer: u8,
    selection_share: Fixed18,
    raw_target_quantity: Fixed18,
    target_quantity: Fixed18,
    selection_seed: u64,
    candidate_digest: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CombinedPnl {
    pub source_pnl_usdt: Fixed18,
    pub target_pnl_usdt: Fixed18,
    pub combined_pnl_usdt: Fixed18,
    pub source_notional_usdt: Fixed18,
    pub rate: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrossSymbolCalculationEvidence {
    pub source_pnl_usdt: Fixed18,
    pub target_pnl_usdt: Fixed18,
    pub combined_pnl_usdt: Fixed18,
    pub source_notional_usdt: Fixed18,
    pub rate: Fixed18,
    pub real_target_layer: u8,
    pub selection_share: Fixed18,
    pub raw_target_quantity: Fixed18,
    pub target_quantity: Fixed18,
    pub selection_seed: u64,
    pub candidate_digest: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TargetAllocationBatch {
    pub id: u64,
    pub sequence_no: u32,
    pub remaining_quantity: Fixed18,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TargetAllocation {
    pub batch_id: u64,
    pub quantity: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetAllocationPlan {
    pub virtual_base_batch_id: u64,
    pub planned_quantity: Fixed18,
    pub actual_quantity: Fixed18,
    pub allocations: Vec<TargetAllocation>,
}

impl CombinedPnlFormula {
    pub fn install(snapshot: CrossSymbolPlanSnapshot) -> DomainResult<Self> {
        let identities = sorted_target_identities(&snapshot.selection_candidates)?;
        let digest = target_identity_digest(&identities);
        if snapshot.candidate_digest != digest || snapshot.selection_seed > MAX_SELECTION_SEED {
            return Err(DomainError::InvalidInput(
                "target selection fingerprint is invalid",
            ));
        }
        let selected_index = if identities.len() == 1 {
            if snapshot.selection_seed != 0 {
                return Err(DomainError::InvalidInput(
                    "unique target selection seed must be zero",
                ));
            }
            0
        } else {
            usize::try_from(snapshot.selection_seed).map_err(|_| DomainError::Overflow)?
        };
        let selected = identities
            .get(selected_index)
            .ok_or(DomainError::InvalidInput(
                "target selection seed is outside the candidate set",
            ))?;
        if selected.contract != snapshot.target_contract || selected.side != snapshot.target_side {
            return Err(DomainError::InvalidInput(
                "selected target does not match its persisted seed",
            ));
        }
        let source_notional = source_notional_value(
            snapshot.source_quantity,
            snapshot.source_contract_multiplier,
            snapshot.source_tail_fill_price,
        )?;
        let sizing = target_contracts(
            snapshot.source_quantity,
            snapshot.source_contract_multiplier,
            snapshot.source_tail_fill_price,
            snapshot.target_contract_multiplier,
            snapshot.target_reference_price,
            snapshot.real_target_layer,
            snapshot.size_step,
        )?;
        if snapshot.source_notional_usdt != source_notional
            || snapshot.selection_share != sizing.selection_share
            || snapshot.raw_target_quantity != sizing.raw_target_quantity
            || snapshot.target_quantity != sizing.target_quantity
        {
            return Err(DomainError::InvalidInput(
                "cross-symbol sizing evidence does not match installed inputs",
            ));
        }
        let source = PnlLegSnapshot {
            side: snapshot.source_side,
            quantity: snapshot.source_quantity,
            contract_multiplier: snapshot.source_contract_multiplier,
            entry_price: snapshot.source_tail_fill_price,
        };
        let target = PnlLegSnapshot {
            side: snapshot.target_side,
            quantity: sizing.target_quantity,
            contract_multiplier: snapshot.target_contract_multiplier,
            entry_price: snapshot.target_reference_price,
        };
        let (source_leg, source_notional_numerator) = install_leg(source)?;
        let (target_leg, _) = install_leg(target)?;
        let decimal_denominator =
            checked_mul(I256::from(Fixed18::SCALE), I256::from(Fixed18::SCALE))?;
        let source_notional = from_units(divide_half_even(
            source_notional_numerator,
            decimal_denominator,
        )?)?;
        validate_execution(source_notional, false)?;
        Ok(Self {
            source: source_leg,
            target: target_leg,
            source_notional_numerator,
            installed: InstalledPlanEvidence {
                real_target_layer: sizing.real_target_layer,
                selection_share: sizing.selection_share,
                raw_target_quantity: sizing.raw_target_quantity,
                target_quantity: sizing.target_quantity,
                selection_seed: snapshot.selection_seed,
                candidate_digest: digest,
            },
        })
    }
}

pub fn executable_close(side: Side, bid: Fixed18, ask: Fixed18) -> DomainResult<Fixed18> {
    validate_execution(bid, false)?;
    validate_execution(ask, false)?;
    if bid > ask {
        return Err(DomainError::InvalidInput("best bid exceeds best ask"));
    }
    Ok(match side {
        Side::Long => bid,
        Side::Short => ask,
    })
}

pub fn floating_loss_layers(
    batches: &[BatchQuote],
    side: Side,
    close_price: Fixed18,
) -> DomainResult<u8> {
    validate_execution(close_price, false)?;
    let mut ids = HashSet::new();
    let mut active = 0_u8;
    let mut losses = 0_u8;
    for batch in batches {
        if batch.id == 0 || !ids.insert(batch.id) {
            return Err(DomainError::InvalidInput(
                "target batch identity is invalid",
            ));
        }
        let remaining = validate_execution(batch.remaining_quantity, true)?;
        validate_execution(batch.average_price, false)?;
        if remaining > 0 {
            active = active.checked_add(1).ok_or(DomainError::Overflow)?;
            if active > MAX_LAYERS {
                return Err(DomainError::InvalidInput(
                    "target exceeds thirty-one active batches",
                ));
            }
        }
        if remaining > 0
            && match side {
                Side::Long => close_price < batch.average_price,
                Side::Short => close_price > batch.average_price,
            }
        {
            losses = losses.checked_add(1).ok_or(DomainError::Overflow)?;
        }
    }
    Ok(losses)
}

pub fn current_price_depth(input: &PriceDepthInput<'_>) -> DomainResult<u8> {
    validate_execution(input.close_price, false)?;
    if !(1..=31).contains(&input.next_layer) || !(1..=30).contains(&input.max_layers) {
        return Err(DomainError::InvalidInput(
            "price depth layer bounds are invalid",
        ));
    }
    if let Some(last_fill_price) = input.last_fill_price {
        validate_execution(last_fill_price, false)?;
    }
    let zero = Fixed18::parse("0").map_err(DomainError::from)?;
    let hundred = Fixed18::parse("100").map_err(DomainError::from)?;
    let one = Fixed18::parse("1").map_err(DomainError::from)?;
    let mut previous_layer = 0_u8;
    for rule in input.rules {
        if !(1..=30).contains(&rule.layer_no)
            || rule.layer_no <= previous_layer
            || rule.gap_rate <= zero
            || rule.gap_rate >= hundred
        {
            return Err(DomainError::InvalidInput(
                "price depth rules are invalid",
            ));
        }
        validate_execution(rule.gap_rate, false)?;
        previous_layer = rule.layer_no;
    }

    let real_losses = floating_loss_layers(input.batches, input.side, input.close_price)?;
    if real_losses == 0 {
        return Ok(0);
    }
    let capacity = input.max_layers.saturating_add(1).min(MAX_LAYERS);
    let mut depth = real_losses.min(capacity);
    let Some(mut anchor) = input.last_fill_price else {
        return Ok(depth);
    };
    let mut layer = input.next_layer;
    while layer <= input.max_layers && depth < capacity {
        let Some(rule) = input.rules.iter().find(|rule| rule.layer_no == layer) else {
            break;
        };
        let ratio = rule.gap_rate.checked_div(hundred)?;
        let factor = match input.side {
            Side::Long => one.checked_sub(ratio)?,
            Side::Short => one.checked_add(ratio)?,
        };
        let boundary = anchor.checked_mul(factor)?;
        validate_execution(boundary, false)?;
        let crossed = match input.side {
            Side::Long => input.close_price <= boundary,
            Side::Short => input.close_price >= boundary,
        };
        if !crossed {
            break;
        }
        depth = depth.checked_add(1).ok_or(DomainError::Overflow)?;
        anchor = boundary;
        layer = layer.checked_add(1).ok_or(DomainError::Overflow)?;
    }
    Ok(depth)
}

pub fn select_target(
    candidates: &[TargetCandidate],
    prior: Option<&TargetSelection>,
    selection_seed: u64,
) -> DomainResult<Option<TargetSelection>> {
    let mut keys = HashSet::new();
    for candidate in candidates {
        if !valid_contract(&candidate.contract)
            || candidate.active_layers == 0
            || candidate.active_layers > MAX_LAYERS
            || candidate.loss_layers > MAX_LAYERS
            || !keys.insert(format!(
                "{}:{}",
                candidate.contract,
                match candidate.side {
                    Side::Long => "long",
                    Side::Short => "short",
                }
            ))
        {
            return Err(DomainError::InvalidInput("target candidate is invalid"));
        }
    }
    if let Some(previous) = prior
        && (!valid_contract(&previous.contract)
            || previous.loss_layers == 0
            || previous.loss_layers > MAX_LAYERS
            || previous.selection_seed > MAX_SELECTION_SEED
            || !valid_candidate_digest(&previous.candidate_digest)
            || (!previous.candidate_material.is_empty()
                && validate_selection_material(previous).is_err()))
    {
        return Err(DomainError::InvalidInput(
            "persisted target selection is invalid",
        ));
    }
    let Some(maximum) = candidates
        .iter()
        .map(|candidate| candidate.loss_layers)
        .filter(|layers| *layers > 0)
        .max()
    else {
        return Ok(None);
    };
    let mut tied: Vec<_> = candidates
        .iter()
        .filter(|candidate| candidate.loss_layers == maximum)
        .collect();
    tied.sort_by(|left, right| {
        (left.contract.as_str(), side_rank(left.side))
            .cmp(&(right.contract.as_str(), side_rank(right.side)))
    });
    let identities = tied
        .iter()
        .map(|candidate| TargetIdentity {
            contract: candidate.contract.clone(),
            side: candidate.side,
        })
        .collect::<Vec<_>>();
    let candidate_material = target_identity_material(&identities);
    let candidate_digest = target_identity_digest(&identities);

    let retained = prior.filter(|value| {
        value.candidate_digest == candidate_digest
            && tied.iter().any(|candidate| {
                candidate.contract == value.contract && candidate.side == value.side
            })
    });
    let (selected, persisted_seed) = if let Some(previous) = retained {
        let (index, selected) = tied
            .iter()
            .copied()
            .enumerate()
            .find(|(_, candidate)| {
                candidate.contract == previous.contract && candidate.side == previous.side
            })
            .ok_or(DomainError::InvalidInput("persisted target is invalid"))?;
        (
            selected,
            u64::try_from(index).map_err(|_| DomainError::Overflow)?,
        )
    } else if tied.len() == 1 {
        (tied[0], 0)
    } else {
        if selection_seed > MAX_SELECTION_SEED {
            return Err(DomainError::InvalidInput(
                "target selection seed exceeds the protocol bound",
            ));
        }
        let index = usize::try_from(selection_seed).map_err(|_| DomainError::Overflow)?;
        let selected = tied.get(index).copied().ok_or(DomainError::InvalidInput(
            "target selection seed is outside the tie set",
        ))?;
        (selected, selection_seed)
    };
    Ok(Some(TargetSelection {
        contract: selected.contract.clone(),
        side: selected.side,
        loss_layers: selected.loss_layers,
        candidate_digest,
        selection_seed: persisted_seed,
        candidate_material,
    }))
}

pub fn target_identity_material(identities: &[TargetIdentity]) -> String {
    identities
        .iter()
        .map(|identity| {
            format!(
                "{}:{}",
                identity.contract,
                match identity.side {
                    Side::Long => "long",
                    Side::Short => "short",
                }
            )
        })
        .collect::<Vec<_>>()
        .join("|")
}

pub fn parse_target_identity_material(material: &str) -> DomainResult<Vec<TargetIdentity>> {
    if material.is_empty() {
        return Err(DomainError::InvalidInput(
            "target candidate material is empty",
        ));
    }
    let mut identities = Vec::new();
    for item in material.split('|') {
        let (contract, side) = item.split_once(':').ok_or(DomainError::InvalidInput(
            "target candidate material is invalid",
        ))?;
        if contract.contains(':') || !valid_contract(contract) {
            return Err(DomainError::InvalidInput(
                "target candidate material is invalid",
            ));
        }
        identities.push(TargetIdentity {
            contract: contract.to_owned(),
            side: match side {
                "long" => Side::Long,
                "short" => Side::Short,
                _ => {
                    return Err(DomainError::InvalidInput(
                        "target candidate material is invalid",
                    ));
                }
            },
        });
    }
    let sorted = sorted_target_identities(&identities)?;
    if sorted != identities || target_identity_material(&identities) != material {
        return Err(DomainError::InvalidInput(
            "target candidate material is not canonical",
        ));
    }
    Ok(identities)
}

pub fn validate_selection_material(selection: &TargetSelection) -> DomainResult<()> {
    let identities = parse_target_identity_material(&selection.candidate_material)?;
    if target_identity_digest(&identities) != selection.candidate_digest
        || usize::try_from(selection.selection_seed)
            .ok()
            .and_then(|index| identities.get(index))
            .is_none_or(|selected| {
                selected.contract != selection.contract || selected.side != selection.side
            })
    {
        return Err(DomainError::InvalidInput(
            "target selection material is inconsistent",
        ));
    }
    Ok(())
}

pub fn aggregation_mode(
    source_contract: &str,
    source_side: Side,
    target_contract: &str,
    target_side: Side,
) -> DomainResult<AggregationMode> {
    if !valid_contract(source_contract) || !valid_contract(target_contract) {
        return Err(DomainError::InvalidInput("aggregate contract is invalid"));
    }
    if source_contract == target_contract {
        Ok(if source_side == target_side {
            AggregationMode::SameDirection
        } else {
            AggregationMode::SameContractCrossSide
        })
    } else {
        Ok(AggregationMode::CrossContract)
    }
}

pub fn aggregate_share(real_target_layer: u8) -> DomainResult<Fixed18> {
    if !(1..=MAX_LAYERS).contains(&real_target_layer) {
        return Err(DomainError::InvalidInput(
            "real target layer must be from one to thirty-one",
        ));
    }
    fixed_ratio(I256::from(1), I256::from(u16::from(real_target_layer) * 2))
}

pub fn source_notional_value(
    source_quantity: Fixed18,
    source_contract_multiplier: Fixed18,
    source_tail_fill_price: Fixed18,
) -> DomainResult<Fixed18> {
    let numerator = source_notional_numerator(
        source_quantity,
        source_contract_multiplier,
        source_tail_fill_price,
    )?;
    let denominator = checked_mul(I256::from(Fixed18::SCALE), I256::from(Fixed18::SCALE))?;
    let result = from_units(divide_half_even(numerator, denominator)?)?;
    validate_execution(result, false)?;
    Ok(result)
}

pub fn target_contracts(
    source_quantity: Fixed18,
    source_contract_multiplier: Fixed18,
    source_tail_fill_price: Fixed18,
    target_contract_multiplier: Fixed18,
    target_reference_price: Fixed18,
    real_target_layer: u8,
    size_step: Fixed18,
) -> DomainResult<TargetQuantityPlan> {
    let source_value_numerator = source_notional_numerator(
        source_quantity,
        source_contract_multiplier,
        source_tail_fill_price,
    )?;
    let multiplier = I256::from(validate_execution(target_contract_multiplier, false)?);
    let price = I256::from(validate_execution(target_reference_price, false)?);
    let step = I256::from(validate_execution(size_step, false)?);
    let selection_share = aggregate_share(real_target_layer)?;
    let contract_value = checked_mul(multiplier, price)?;
    let layer_denominator = I256::from(u16::from(real_target_layer) * 2);
    let raw_denominator = checked_mul(contract_value, layer_denominator)?;
    let raw_target_quantity =
        from_units(divide_half_even(source_value_numerator, raw_denominator)?)?;
    validate_execution(raw_target_quantity, true)?;

    let step_denominator = checked_mul(raw_denominator, step)?;
    let rounded_steps = divide(
        source_value_numerator,
        step_denominator,
        DivisionRounding::HalfUp,
    )?;
    let minimum_steps = divide(I256::from(Fixed18::SCALE), step, DivisionRounding::Ceil)?;
    let target_quantity = from_units(checked_mul(step, rounded_steps.max(minimum_steps))?)?;
    validate_execution(target_quantity, false)?;
    Ok(TargetQuantityPlan {
        real_target_layer,
        selection_share,
        raw_target_quantity,
        target_quantity,
    })
}

pub fn minimum_target_contract_is_safe(
    source_notional: Fixed18,
    target_contract_multiplier: Fixed18,
    target_close_price: Fixed18,
) -> DomainResult<bool> {
    let source = I256::from(validate_execution(source_notional, false)?);
    let multiplier = I256::from(validate_execution(target_contract_multiplier, false)?);
    let close = I256::from(validate_execution(target_close_price, false)?);
    Ok(checked_mul(multiplier, close)? < checked_mul(source, I256::from(Fixed18::SCALE))?)
}

pub fn combined_pnl(
    formula: &CombinedPnlFormula,
    source_close_price: Fixed18,
    target_close_price: Fixed18,
) -> DomainResult<CombinedPnl> {
    let source_close = I256::from(validate_execution(source_close_price, false)?);
    let target_close = I256::from(validate_execution(target_close_price, false)?);
    let source_numerator = checked_add(
        checked_mul(formula.source.coefficient_numerator, source_close)?,
        formula.source.constant_numerator,
    )?;
    let target_numerator = checked_add(
        checked_mul(formula.target.coefficient_numerator, target_close)?,
        formula.target.constant_numerator,
    )?;
    let combined_numerator = checked_add(source_numerator, target_numerator)?;
    let decimal_denominator = checked_mul(I256::from(Fixed18::SCALE), I256::from(Fixed18::SCALE))?;
    let source_pnl_usdt = from_units(divide_half_even(source_numerator, decimal_denominator)?)?;
    let target_pnl_usdt = from_units(divide_half_even(target_numerator, decimal_denominator)?)?;
    let combined_pnl_usdt = from_units(divide_half_even(combined_numerator, decimal_denominator)?)?;
    let source_notional_usdt = from_units(divide_half_even(
        formula.source_notional_numerator,
        decimal_denominator,
    )?)?;
    validate_execution(source_notional_usdt, false)?;
    let percentage_numerator = checked_mul(
        checked_mul(combined_numerator, I256::from(100))?,
        I256::from(Fixed18::SCALE),
    )?;
    let rate = from_units(divide_half_even(
        percentage_numerator,
        formula.source_notional_numerator,
    )?)?;
    Ok(CombinedPnl {
        source_pnl_usdt,
        target_pnl_usdt,
        combined_pnl_usdt,
        source_notional_usdt,
        rate,
    })
}

pub fn calculation_evidence(
    formula: &CombinedPnlFormula,
    source_close_price: Fixed18,
    target_close_price: Fixed18,
) -> DomainResult<CrossSymbolCalculationEvidence> {
    let pnl = combined_pnl(formula, source_close_price, target_close_price)?;
    Ok(CrossSymbolCalculationEvidence {
        source_pnl_usdt: pnl.source_pnl_usdt,
        target_pnl_usdt: pnl.target_pnl_usdt,
        combined_pnl_usdt: pnl.combined_pnl_usdt,
        source_notional_usdt: pnl.source_notional_usdt,
        rate: pnl.rate,
        real_target_layer: formula.installed.real_target_layer,
        selection_share: formula.installed.selection_share,
        raw_target_quantity: formula.installed.raw_target_quantity,
        target_quantity: formula.installed.target_quantity,
        selection_seed: formula.installed.selection_seed,
        candidate_digest: formula.installed.candidate_digest.clone(),
    })
}

pub fn allocate_target_contracts(
    batches: &[TargetAllocationBatch],
    virtual_base_batch_id: u64,
    planned_quantity: Fixed18,
) -> DomainResult<TargetAllocationPlan> {
    if virtual_base_batch_id == 0 {
        return Err(DomainError::InvalidInput(
            "virtual base identity is invalid",
        ));
    }
    let planned = validate_execution(planned_quantity, false)?;
    if batches.is_empty() {
        return Err(DomainError::InvalidInput(
            "target allocation ledger is invalid",
        ));
    }
    let mut ids = HashSet::new();
    let mut sequences = HashSet::new();
    let mut ordered = batches.to_vec();
    for batch in &ordered {
        if batch.id == 0
            || batch.sequence_no == 0
            || !ids.insert(batch.id)
            || !sequences.insert(batch.sequence_no)
        {
            return Err(DomainError::InvalidInput(
                "target allocation identity is invalid",
            ));
        }
        validate_execution(batch.remaining_quantity, true)?;
    }
    ordered.sort_by_key(|batch| batch.sequence_no);
    ordered.retain(|batch| units(batch.remaining_quantity) > 0);
    if ordered.len() > usize::from(MAX_LAYERS) {
        return Err(DomainError::InvalidInput(
            "target exceeds thirty-one active batches",
        ));
    }
    if ordered.first().map(|batch| batch.id) != Some(virtual_base_batch_id) {
        return Err(DomainError::InvalidInput(
            "virtual base is not the oldest target batch",
        ));
    }

    let mut remaining = planned;
    let mut allocations = Vec::new();
    for batch in ordered {
        if remaining == 0 {
            break;
        }
        let available = units(batch.remaining_quantity);
        let applied = available.min(remaining);
        if applied > 0 {
            allocations.push(TargetAllocation {
                batch_id: batch.id,
                quantity: from_units(I256::from(applied))?,
            });
            remaining = remaining
                .checked_sub(applied)
                .ok_or(DomainError::Overflow)?;
        }
    }
    if remaining != 0 {
        return Err(DomainError::InvalidInput("target quantity is unavailable"));
    }
    Ok(TargetAllocationPlan {
        virtual_base_batch_id,
        planned_quantity,
        actual_quantity: planned_quantity,
        allocations,
    })
}

fn install_leg(snapshot: PnlLegSnapshot) -> DomainResult<(AffineLeg, I256)> {
    let quantity = I256::from(validate_execution(snapshot.quantity, false)?);
    let multiplier = I256::from(validate_execution(snapshot.contract_multiplier, false)?);
    let entry = I256::from(validate_execution(snapshot.entry_price, false)?);
    let unsigned_coefficient = checked_mul(quantity, multiplier)?;
    let coefficient_numerator = match snapshot.side {
        Side::Long => unsigned_coefficient,
        Side::Short => unsigned_coefficient
            .checked_neg()
            .ok_or(DomainError::Overflow)?,
    };
    let constant_numerator = checked_mul(coefficient_numerator, entry)?
        .checked_neg()
        .ok_or(DomainError::Overflow)?;
    let notional_numerator = checked_mul(unsigned_coefficient, entry)?;
    Ok((
        AffineLeg {
            coefficient_numerator,
            constant_numerator,
        },
        notional_numerator,
    ))
}

fn source_notional_numerator(
    source_quantity: Fixed18,
    source_contract_multiplier: Fixed18,
    source_tail_fill_price: Fixed18,
) -> DomainResult<I256> {
    let quantity = I256::from(validate_execution(source_quantity, false)?);
    let multiplier = I256::from(validate_execution(source_contract_multiplier, false)?);
    let price = I256::from(validate_execution(source_tail_fill_price, false)?);
    checked_mul(checked_mul(quantity, multiplier)?, price)
}

fn fixed_ratio(numerator: I256, denominator: I256) -> DomainResult<Fixed18> {
    let scaled = checked_mul(numerator, I256::from(Fixed18::SCALE))?;
    from_units(divide_half_even(scaled, denominator)?)
}

fn divide_half_even(numerator: I256, denominator: I256) -> DomainResult<I256> {
    if denominator <= I256::ZERO {
        return Err(DomainError::InvalidInput(
            "division denominator must be positive",
        ));
    }
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    if remainder == I256::ZERO {
        return Ok(quotient);
    }
    let doubled = checked_mul(remainder.abs(), I256::from(2))?;
    if doubled < denominator || (doubled == denominator && quotient % I256::from(2) == I256::ZERO) {
        Ok(quotient)
    } else if remainder > I256::ZERO {
        quotient.checked_add(I256::ONE).ok_or(DomainError::Overflow)
    } else {
        quotient.checked_sub(I256::ONE).ok_or(DomainError::Overflow)
    }
}

fn side_rank(side: Side) -> u8 {
    match side {
        Side::Long => 0,
        Side::Short => 1,
    }
}

fn sorted_target_identities(values: &[TargetIdentity]) -> DomainResult<Vec<TargetIdentity>> {
    if values.is_empty() {
        return Err(DomainError::InvalidInput(
            "target selection candidate set is empty",
        ));
    }
    let mut keys = HashSet::new();
    let mut ordered = values.to_vec();
    for value in &ordered {
        if !valid_contract(&value.contract)
            || !keys.insert(format!("{}:{}", value.contract, side_rank(value.side)))
        {
            return Err(DomainError::InvalidInput(
                "target selection candidate identity is invalid",
            ));
        }
    }
    ordered.sort_by(|left, right| {
        (left.contract.as_str(), side_rank(left.side))
            .cmp(&(right.contract.as_str(), side_rank(right.side)))
    });
    Ok(ordered)
}

pub fn target_identity_digest(values: &[TargetIdentity]) -> String {
    let material = values
        .iter()
        .map(|value| {
            format!(
                "{}:{}",
                value.contract,
                match value.side {
                    Side::Long => "long",
                    Side::Short => "short",
                }
            )
        })
        .collect::<Vec<_>>()
        .join("|");
    format!("{:x}", Sha256::digest(material.as_bytes()))
}

fn valid_candidate_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_contract(value: &str) -> bool {
    let mut parts = value.split('_');
    let valid_part = |part: &str| {
        (2..=20).contains(&part.len())
            && part
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    };
    parts.next().is_some_and(valid_part)
        && parts.next().is_some_and(valid_part)
        && parts.next().is_none()
}
