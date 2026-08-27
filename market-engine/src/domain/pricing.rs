//! Exact exchange-grid pricing and contract sizing.

use ethnum::I256;
use serde::{Deserialize, Serialize};

use crate::Fixed18;

use super::{
    DivisionRounding, DomainError, DomainResult, checked_mul, divide, from_units,
    validate_execution,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TriggerRule {
    Gte,
    Lte,
}

pub fn floor_to_step(value: Fixed18, step: Fixed18) -> DomainResult<Fixed18> {
    let value = validate_execution(value, false)?;
    let step = validate_execution(step, false)?;
    from_units(I256::from(value / step) * I256::from(step))
}

pub fn round_half_up_to_step(value: Fixed18, step: Fixed18) -> DomainResult<Fixed18> {
    let value = validate_execution(value, false)?;
    let step = validate_execution(step, false)?;
    let steps = divide(
        I256::from(value),
        I256::from(step),
        DivisionRounding::HalfUp,
    )?;
    let result = from_units(checked_mul(steps, I256::from(step))?)?;
    validate_execution(result, false)?;
    Ok(result)
}

pub fn round_trigger_price(
    price: Fixed18,
    tick: Fixed18,
    rule: TriggerRule,
) -> DomainResult<Fixed18> {
    let price = validate_execution(price, false)?;
    let tick = validate_execution(tick, false)?;
    let rounding = match rule {
        TriggerRule::Gte => DivisionRounding::Ceil,
        TriggerRule::Lte => DivisionRounding::Floor,
    };
    let steps = divide(I256::from(price), I256::from(tick), rounding)?;
    if steps <= I256::from(0) {
        return Err(DomainError::InvalidInput(
            "trigger price would be below one exchange tick",
        ));
    }
    let rounded = checked_mul(steps, I256::from(tick))?;
    let result = from_units(rounded)?;
    validate_execution(result, false)?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub fn contracts_for_margin(
    margin: Fixed18,
    leverage: Fixed18,
    price: Fixed18,
    quanto_multiplier: Fixed18,
    size_step: Fixed18,
    size_min: Fixed18,
    size_max: Option<Fixed18>,
) -> DomainResult<Fixed18> {
    let margin = I256::from(validate_execution(margin, false)?);
    let leverage = I256::from(validate_execution(leverage, false)?);
    let price = I256::from(validate_execution(price, false)?);
    let multiplier = I256::from(validate_execution(quanto_multiplier, false)?);
    let step = I256::from(validate_execution(size_step, false)?);
    let minimum = I256::from(validate_execution(size_min, false)?);

    let minimum_steps = divide(minimum, step, DivisionRounding::Ceil)?;
    let numerator = checked_mul(checked_mul(margin, leverage)?, I256::from(Fixed18::SCALE))?;
    let denominator = checked_mul(checked_mul(price, multiplier)?, step)?;
    let mut executable_steps = divide(numerator, denominator, DivisionRounding::HalfUp)?;

    if let Some(maximum) = size_max {
        let maximum = I256::from(validate_execution(maximum, false)?);
        let maximum_steps = divide(maximum, step, DivisionRounding::Floor)?;
        if maximum_steps < minimum_steps {
            return Err(DomainError::InvalidInput(
                "contract maximum cannot satisfy contract minimum",
            ));
        }
        executable_steps = executable_steps.min(maximum_steps);
    }

    if executable_steps < minimum_steps {
        return Err(DomainError::InvalidInput(
            "quantity is below contract minimum",
        ));
    }
    let result = from_units(checked_mul(step, executable_steps)?)?;
    validate_execution(result, false)?;
    Ok(result)
}
