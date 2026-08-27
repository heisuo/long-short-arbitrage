//! Pure, checked strategy-domain primitives shared by the live state engine.

use std::fmt::{self, Display, Formatter};

use ethnum::I256;
use serde::{Deserialize, Serialize};

use crate::{Fixed18, FixedError};

pub mod ledger;
pub mod pricing;
pub mod replenishment;
pub mod take_profit;

pub type DomainResult<T> = Result<T, DomainError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainError {
    InvalidInput(&'static str),
    Overflow,
}

impl Display for DomainError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(message) => formatter.write_str(message),
            Self::Overflow => formatter.write_str("checked strategy arithmetic overflow"),
        }
    }
}

impl std::error::Error for DomainError {}

impl From<FixedError> for DomainError {
    fn from(error: FixedError) -> Self {
        match error {
            FixedError::Overflow => Self::Overflow,
            _ => Self::InvalidInput("invalid fixed-point operation"),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Long,
    Short,
}

pub(crate) const MAX_EXECUTION_UNITS: i128 = 999_999_999_999_999_999_999_999_999_999_999_999;

#[derive(Clone, Copy)]
pub(crate) enum DivisionRounding {
    Floor,
    Ceil,
    HalfUp,
    HalfEven,
    Exact,
}

pub(crate) fn units(value: Fixed18) -> i128 {
    value.scaled()
}

pub(crate) fn from_units(value: I256) -> DomainResult<Fixed18> {
    let raw = i128::try_from(value).map_err(|_| DomainError::Overflow)?;
    Ok(Fixed18::from_scaled(raw))
}

pub(crate) fn zero() -> Fixed18 {
    Fixed18::parse("0").expect("zero is representable")
}

pub(crate) fn validate_execution(value: Fixed18, allow_zero: bool) -> DomainResult<i128> {
    let raw = units(value);
    if raw < 0 || (!allow_zero && raw == 0) || raw > MAX_EXECUTION_UNITS {
        return Err(DomainError::InvalidInput(
            "value is outside the execution decimal domain",
        ));
    }
    Ok(raw)
}

pub(crate) fn checked_mul(left: I256, right: I256) -> DomainResult<I256> {
    left.checked_mul(right).ok_or(DomainError::Overflow)
}

pub(crate) fn checked_add(left: I256, right: I256) -> DomainResult<I256> {
    left.checked_add(right).ok_or(DomainError::Overflow)
}

pub(crate) fn divide(
    numerator: I256,
    denominator: I256,
    rounding: DivisionRounding,
) -> DomainResult<I256> {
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
    match rounding {
        DivisionRounding::Exact => Err(DomainError::InvalidInput(
            "result is not representable at fixed-18 scale",
        )),
        DivisionRounding::Floor => {
            if remainder < I256::ZERO {
                quotient.checked_sub(I256::ONE).ok_or(DomainError::Overflow)
            } else {
                Ok(quotient)
            }
        }
        DivisionRounding::Ceil => {
            if remainder > I256::ZERO {
                quotient.checked_add(I256::ONE).ok_or(DomainError::Overflow)
            } else {
                Ok(quotient)
            }
        }
        DivisionRounding::HalfUp | DivisionRounding::HalfEven => {
            let magnitude = remainder.abs();
            let doubled = magnitude
                .checked_mul(I256::from(2))
                .ok_or(DomainError::Overflow)?;
            let away = if remainder > I256::ZERO {
                quotient.checked_add(I256::ONE)
            } else {
                quotient.checked_sub(I256::ONE)
            };
            if doubled > denominator
                || (doubled == denominator
                    && (matches!(rounding, DivisionRounding::HalfUp)
                        || quotient % I256::from(2) != I256::ZERO))
            {
                away.ok_or(DomainError::Overflow)
            } else {
                Ok(quotient)
            }
        }
    }
}
