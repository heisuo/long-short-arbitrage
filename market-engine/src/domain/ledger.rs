//! Rolling-base virtual ledger selection and tail-first fill allocation.

use std::collections::{HashMap, HashSet};

use ethnum::I256;

use crate::Fixed18;

use super::{
    DivisionRounding, DomainError, DomainResult, checked_add, checked_mul, divide, from_units,
    units, validate_execution, zero,
};

const MAX_ACTIVE_BATCHES: usize = 31;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VirtualBatch {
    pub id: u64,
    pub sequence_no: u32,
    pub original_quantity: Fixed18,
    pub remaining_quantity: Fixed18,
    pub average_price: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateSlice {
    pub base_batch_id: u64,
    pub tail_batch_id: u64,
    pub base_quantity: Fixed18,
    pub tail_quantity: Fixed18,
    pub quantity: Fixed18,
    pub average_price: Fixed18,
    pub selection_share: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Allocation {
    pub batch_id: u64,
    pub quantity: Fixed18,
}

fn validate_batches(batches: &[VirtualBatch]) -> DomainResult<Vec<VirtualBatch>> {
    let mut ids = HashSet::new();
    let mut sequences = HashSet::new();
    let mut active = Vec::new();
    for batch in batches {
        if batch.id == 0 || batch.sequence_no == 0 {
            return Err(DomainError::InvalidInput(
                "batch identity and sequence must be positive",
            ));
        }
        if !ids.insert(batch.id) || !sequences.insert(batch.sequence_no) {
            return Err(DomainError::InvalidInput(
                "batch identities and sequences must be unique",
            ));
        }
        let original = validate_execution(batch.original_quantity, false)?;
        let remaining = validate_execution(batch.remaining_quantity, true)?;
        validate_execution(batch.average_price, false)?;
        if remaining > original {
            return Err(DomainError::InvalidInput(
                "batch remainder exceeds original quantity",
            ));
        }
        if remaining > 0 {
            active.push(batch.clone());
            if active.len() > MAX_ACTIVE_BATCHES {
                return Err(DomainError::InvalidInput(
                    "ledger exceeds thirty-one active batches",
                ));
            }
        }
    }
    active.sort_by_key(|batch| batch.sequence_no);
    if active.is_empty() {
        return Err(DomainError::InvalidInput("ledger has no remaining batches"));
    }
    Ok(active)
}

fn validate_share(share: Fixed18) -> DomainResult<i128> {
    let share = validate_execution(share, false)?;
    if share > Fixed18::SCALE {
        return Err(DomainError::InvalidInput(
            "aggregate share cannot exceed one",
        ));
    }
    Ok(share)
}

fn weighted_average(
    base_quantity: Fixed18,
    base_price: Fixed18,
    tail_quantity: Fixed18,
    tail_price: Fixed18,
) -> DomainResult<Fixed18> {
    let base_quantity = I256::from(units(base_quantity));
    let tail_quantity = I256::from(units(tail_quantity));
    let denominator = checked_add(base_quantity, tail_quantity)?;
    if denominator <= I256::from(0) {
        return Err(DomainError::InvalidInput(
            "aggregate weighted quantity must be positive",
        ));
    }
    let numerator = checked_add(
        checked_mul(base_quantity, I256::from(units(base_price)))?,
        checked_mul(tail_quantity, I256::from(units(tail_price)))?,
    )?;
    // Python first calculates this rational at its 28..36 significant-digit
    // source boundary. Crossing into Fixed18 is deliberately stricter: an
    // average with any remainder beyond 18 places is not silently rounded.
    let average = from_units(divide(numerator, denominator, DivisionRounding::Exact)?)?;
    validate_execution(average, false)?;
    if average < base_price.min(tail_price) || average > base_price.max(tail_price) {
        return Err(DomainError::InvalidInput(
            "aggregate average escaped its input price range",
        ));
    }
    Ok(average)
}

pub fn effective_aggregate_tail_layer(batches: &[VirtualBatch]) -> DomainResult<u8> {
    let active = validate_batches(batches)?;
    if active.len() < 2 {
        return Err(DomainError::InvalidInput(
            "aggregate exit requires at least two active batches",
        ));
    }
    u8::try_from(active.len() - 1).map_err(|_| DomainError::Overflow)
}

pub fn select_aggregate_slice(
    batches: &[VirtualBatch],
    share: Fixed18,
) -> DomainResult<AggregateSlice> {
    let active = validate_batches(batches)?;
    let share_units = validate_share(share)?;
    let base = active.first().expect("validated ledger is nonempty");
    let tail = active.last().expect("validated ledger is nonempty");
    if active.len() == 1 {
        return Ok(AggregateSlice {
            base_batch_id: base.id,
            tail_batch_id: base.id,
            base_quantity: zero(),
            tail_quantity: base.remaining_quantity,
            quantity: base.remaining_quantity,
            average_price: base.average_price,
            selection_share: share,
        });
    }

    let requested_numerator = checked_mul(
        I256::from(units(base.original_quantity)),
        I256::from(share_units),
    )?;
    let remaining_scaled = checked_mul(
        I256::from(units(base.remaining_quantity)),
        I256::from(Fixed18::SCALE),
    )?;
    let base_units = if remaining_scaled <= requested_numerator {
        I256::from(units(base.remaining_quantity))
    } else {
        divide(
            requested_numerator,
            I256::from(Fixed18::SCALE),
            DivisionRounding::Exact,
        )?
    };
    let base_quantity = from_units(base_units)?;
    let quantity = from_units(checked_add(
        base_units,
        I256::from(units(tail.remaining_quantity)),
    )?)?;
    Ok(AggregateSlice {
        base_batch_id: base.id,
        tail_batch_id: tail.id,
        base_quantity,
        tail_quantity: tail.remaining_quantity,
        quantity,
        average_price: weighted_average(
            base_quantity,
            base.average_price,
            tail.remaining_quantity,
            tail.average_price,
        )?,
        selection_share: share,
    })
}

pub fn allocate_exit(
    batches: &[VirtualBatch],
    aggregate: &AggregateSlice,
    filled_quantity: Fixed18,
) -> DomainResult<(Vec<VirtualBatch>, Vec<Allocation>)> {
    validate_batches(batches)?;
    let compatibility_share = Fixed18::parse("0.10").expect("compatibility share is valid");
    let expected = select_aggregate_slice(batches, compatibility_share)?;
    if aggregate != &expected {
        return Err(DomainError::InvalidInput(
            "aggregate slice is inconsistent with current batches",
        ));
    }
    let filled = validate_execution(filled_quantity, false)?;
    if filled > units(aggregate.quantity) {
        return Err(DomainError::InvalidInput(
            "filled quantity exceeds aggregate slice",
        ));
    }

    let tail_fill = filled.min(units(aggregate.tail_quantity));
    let base_fill = filled - tail_fill;
    if base_fill > units(aggregate.base_quantity) {
        return Err(DomainError::InvalidInput(
            "filled quantity exceeds aggregate slice",
        ));
    }
    let mut deductions: HashMap<u64, i128> = HashMap::new();
    let mut allocations = Vec::new();
    if tail_fill > 0 {
        deductions.insert(aggregate.tail_batch_id, tail_fill);
        allocations.push(Allocation {
            batch_id: aggregate.tail_batch_id,
            quantity: from_units(I256::from(tail_fill))?,
        });
    }
    if base_fill > 0 {
        let current = deductions
            .get(&aggregate.base_batch_id)
            .copied()
            .unwrap_or(0);
        deductions.insert(
            aggregate.base_batch_id,
            current
                .checked_add(base_fill)
                .ok_or(DomainError::Overflow)?,
        );
        allocations.push(Allocation {
            batch_id: aggregate.base_batch_id,
            quantity: from_units(I256::from(base_fill))?,
        });
    }

    let mut updated = Vec::with_capacity(batches.len());
    for batch in batches {
        let deduction = deductions.get(&batch.id).copied().unwrap_or(0);
        let remaining = units(batch.remaining_quantity)
            .checked_sub(deduction)
            .ok_or(DomainError::Overflow)?;
        if remaining < 0 {
            return Err(DomainError::InvalidInput(
                "aggregate allocation exceeds batch remainder",
            ));
        }
        let mut next = batch.clone();
        next.remaining_quantity = from_units(I256::from(remaining))?;
        updated.push(next);
    }
    Ok((updated, allocations))
}
