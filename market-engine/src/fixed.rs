use std::fmt::{self, Display, Formatter};

use ethnum::I256;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Fixed18(i128);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rounding {
    Floor,
    Ceil,
    HalfEven,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FixedError {
    InvalidSyntax,
    Overflow,
    DivisionByZero,
    InvalidStep,
}

impl Fixed18 {
    pub const SCALE: i128 = 1_000_000_000_000_000_000;

    pub(crate) const fn scaled(self) -> i128 {
        self.0
    }

    pub(crate) const fn from_scaled(scaled: i128) -> Self {
        Self(scaled)
    }

    pub fn parse(raw: &str) -> Result<Self, FixedError> {
        let (negative, unsigned) = match raw.strip_prefix('-') {
            Some(value) => (true, value),
            None => (false, raw),
        };
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if whole.is_empty()
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
            || fraction.len() > 18
        {
            return Err(FixedError::InvalidSyntax);
        }

        let whole: i128 = whole.parse().map_err(|_| FixedError::Overflow)?;
        let padded = format!("{fraction:0<18}");
        let fraction: i128 = padded.parse().map_err(|_| FixedError::Overflow)?;
        let signed_whole = if negative {
            whole.checked_neg().ok_or(FixedError::Overflow)?
        } else {
            whole
        };
        let signed_fraction = if negative {
            fraction.checked_neg().ok_or(FixedError::Overflow)?
        } else {
            fraction
        };

        signed_whole
            .checked_mul(Self::SCALE)
            .and_then(|value| value.checked_add(signed_fraction))
            .map(Self)
            .ok_or(FixedError::Overflow)
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, FixedError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(FixedError::Overflow)
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, FixedError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(FixedError::Overflow)
    }

    pub fn checked_mul(self, rhs: Self) -> Result<Self, FixedError> {
        let wide = I256::from(self.0) * I256::from(rhs.0);
        Self::from_wide(wide / I256::from(Self::SCALE))
    }

    pub fn checked_div(self, rhs: Self) -> Result<Self, FixedError> {
        if rhs.0 == 0 {
            return Err(FixedError::DivisionByZero);
        }

        let wide = I256::from(self.0) * I256::from(Self::SCALE);
        Self::from_wide(wide / I256::from(rhs.0))
    }

    pub fn quantize(self, step: Self, rounding: Rounding) -> Result<Self, FixedError> {
        if step.0 <= 0 {
            return Err(FixedError::InvalidStep);
        }

        let quotient = self.0 / step.0;
        let remainder = self.0 % step.0;
        let rounded = match rounding {
            Rounding::Floor if remainder < 0 => quotient.checked_sub(1),
            Rounding::Ceil if remainder > 0 => quotient.checked_add(1),
            Rounding::HalfEven if remainder != 0 => {
                let remainder_magnitude = remainder.unsigned_abs();
                let step_magnitude = step.0.unsigned_abs();
                match remainder_magnitude.cmp(&(step_magnitude - remainder_magnitude)) {
                    std::cmp::Ordering::Less => Some(quotient),
                    std::cmp::Ordering::Greater => Self::adjust_away_from_zero(quotient, remainder),
                    std::cmp::Ordering::Equal if quotient % 2 == 0 => Some(quotient),
                    std::cmp::Ordering::Equal => Self::adjust_away_from_zero(quotient, remainder),
                }
            }
            _ => Some(quotient),
        }
        .ok_or(FixedError::Overflow)?;

        rounded
            .checked_mul(step.0)
            .map(Self)
            .ok_or(FixedError::Overflow)
    }

    fn adjust_away_from_zero(quotient: i128, remainder: i128) -> Option<i128> {
        if remainder.is_negative() {
            quotient.checked_sub(1)
        } else {
            quotient.checked_add(1)
        }
    }

    fn from_wide(value: I256) -> Result<Self, FixedError> {
        i128::try_from(value)
            .map(Self)
            .map_err(|_| FixedError::Overflow)
    }
}

impl Display for Fixed18 {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let magnitude = self.0.unsigned_abs();
        let scale = Self::SCALE as u128;
        let whole = magnitude / scale;
        let fraction = magnitude % scale;
        let sign = if self.0.is_negative() { "-" } else { "" };

        write!(formatter, "{sign}{whole}.{fraction:018}")
    }
}

impl Display for FixedError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidSyntax => "invalid fixed-point decimal syntax",
            Self::Overflow => "fixed-point arithmetic overflow",
            Self::DivisionByZero => "fixed-point division by zero",
            Self::InvalidStep => "fixed-point quantization step must be positive",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for FixedError {}

impl Serialize for Fixed18 {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Fixed18 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        let value = Self::parse(&raw).map_err(serde::de::Error::custom)?;
        if raw != value.to_string() {
            return Err(serde::de::Error::custom(
                "fixed-point decimal must use canonical scale-18 syntax",
            ));
        }
        Ok(value)
    }
}
