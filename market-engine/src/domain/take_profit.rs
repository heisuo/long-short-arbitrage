//! Four-tier persisted trailing-profit state.

use std::fmt::{self, Display, Formatter};

use ethnum::I256;
use sha2::{Digest, Sha256};

use crate::Fixed18;

use super::{
    DivisionRounding, DomainError, DomainResult, Side, checked_mul, divide, from_units, units,
    validate_execution, zero,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeProfitTracker {
    pub active_tier: Option<u8>,
    pub peak_rate: Fixed18,
    pub trigger_rate: Option<Fixed18>,
    pub rules_key: Option<TakeProfitRuleKey>,
}

impl Default for TakeProfitTracker {
    fn default() -> Self {
        Self {
            active_tier: None,
            peak_rate: zero(),
            trigger_rate: None,
            rules_key: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeProfitTier {
    pub tier_no: u8,
    pub activation_profit_rate: Fixed18,
    pub peak_drawdown_rate: Fixed18,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeProfitRuleKey([u8; 32]);

impl Display for TakeProfitRuleKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("tp1:")?;
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeProfitRules {
    tiers: [TakeProfitTier; 4],
    rules_key: TakeProfitRuleKey,
}

impl TakeProfitRules {
    pub fn new(tiers: &[TakeProfitTier]) -> DomainResult<Self> {
        validate_tiers(tiers)?;
        let tiers: [TakeProfitTier; 4] = tiers
            .try_into()
            .map_err(|_| DomainError::InvalidInput("take-profit rules must contain four tiers"))?;
        Ok(Self {
            rules_key: rules_key(&tiers),
            tiers,
        })
    }

    pub fn default_rules() -> Self {
        Self::new(&default_take_profit_tiers()).expect("default take-profit rules are valid")
    }

    pub fn tiers(&self) -> &[TakeProfitTier; 4] {
        &self.tiers
    }

    pub fn rules_key(&self) -> TakeProfitRuleKey {
        self.rules_key
    }
}

fn fixed(raw: &str) -> Fixed18 {
    Fixed18::parse(raw).expect("take-profit constants are valid")
}

pub fn default_take_profit_tiers() -> [TakeProfitTier; 4] {
    [
        TakeProfitTier {
            tier_no: 1,
            activation_profit_rate: fixed("1.5"),
            peak_drawdown_rate: fixed("15"),
        },
        TakeProfitTier {
            tier_no: 2,
            activation_profit_rate: fixed("2.2"),
            peak_drawdown_rate: fixed("10"),
        },
        TakeProfitTier {
            tier_no: 3,
            activation_profit_rate: fixed("3.5"),
            peak_drawdown_rate: fixed("10"),
        },
        TakeProfitTier {
            tier_no: 4,
            activation_profit_rate: fixed("4"),
            peak_drawdown_rate: fixed("10"),
        },
    ]
}

fn validate_tiers(tiers: &[TakeProfitTier]) -> DomainResult<()> {
    if tiers.len() != 4 {
        return Err(DomainError::InvalidInput(
            "take-profit rules must contain exactly four tiers",
        ));
    }
    let mut previous_activation = None;
    for (index, tier) in tiers.iter().enumerate() {
        if usize::from(tier.tier_no) != index + 1 {
            return Err(DomainError::InvalidInput(
                "take-profit tier numbers must be continuous",
            ));
        }
        if persisted_peak(tier.activation_profit_rate)? != tier.activation_profit_rate
            || persisted_peak(tier.peak_drawdown_rate)? != tier.peak_drawdown_rate
        {
            return Err(DomainError::InvalidInput(
                "take-profit rules exceed persisted eight-place scale",
            ));
        }
        if tier.activation_profit_rate <= zero()
            || tier.peak_drawdown_rate <= zero()
            || units(tier.peak_drawdown_rate) >= 100 * Fixed18::SCALE
        {
            return Err(DomainError::InvalidInput(
                "take-profit tier rates are outside their valid range",
            ));
        }
        if previous_activation.is_some_and(|previous| tier.activation_profit_rate <= previous) {
            return Err(DomainError::InvalidInput(
                "take-profit activations must be strictly increasing",
            ));
        }
        previous_activation = Some(tier.activation_profit_rate);
    }
    Ok(())
}

fn tier_for_peak(peak: Fixed18, tiers: &[TakeProfitTier]) -> Option<TakeProfitTier> {
    tiers
        .iter()
        .copied()
        .rev()
        .find(|tier| peak >= tier.activation_profit_rate)
}

fn rules_key(tiers: &[TakeProfitTier]) -> TakeProfitRuleKey {
    let rate = |value: Fixed18| {
        let coefficient = units(value) / 10_000_000_000_i128;
        let whole = coefficient / 100_000_000;
        let fraction = coefficient % 100_000_000;
        format!("{whole}.{fraction:08}")
    };
    let canonical = tiers
        .iter()
        .map(|tier| {
            format!(
                "{}:{}:{}",
                tier.tier_no,
                rate(tier.activation_profit_rate),
                rate(tier.peak_drawdown_rate)
            )
        })
        .collect::<Vec<_>>()
        .join("|");
    let digest = Sha256::digest(canonical.as_bytes());
    TakeProfitRuleKey(digest.into())
}

fn trigger_for(peak: Fixed18, drawdown: Fixed18) -> DomainResult<Fixed18> {
    let hundred = I256::from(100 * Fixed18::SCALE);
    let factor = hundred
        .checked_sub(I256::from(units(drawdown)))
        .ok_or(DomainError::Overflow)?;
    from_units(divide(
        checked_mul(I256::from(units(peak)), factor)?,
        hundred,
        DivisionRounding::Exact,
    )?)
}

fn persisted_peak(value: Fixed18) -> DomainResult<Fixed18> {
    let raw = units(value);
    if raw < 0 {
        return Err(DomainError::InvalidInput(
            "take-profit peak must be nonnegative",
        ));
    }
    let persistence_step = 10_000_000_000_i128;
    let maximum = (1_000_000_000_000_000_000_i128 - 1)
        .checked_mul(persistence_step)
        .ok_or(DomainError::Overflow)?;
    if raw > maximum {
        return Err(DomainError::InvalidInput(
            "take-profit peak exceeds persisted DECIMAL(18,8)",
        ));
    }
    from_units(I256::from(raw / persistence_step * persistence_step))
}

fn validate_tracker(value: &TakeProfitTracker, rules: &TakeProfitRules) -> DomainResult<bool> {
    if persisted_peak(value.peak_rate)? != value.peak_rate {
        return Err(DomainError::InvalidInput(
            "take-profit peak exceeds persisted eight-place scale",
        ));
    }
    let tier = tier_for_peak(value.peak_rate, rules.tiers());
    let is_empty_unbound = value.rules_key.is_none()
        && value.active_tier.is_none()
        && value.peak_rate == zero()
        && value.trigger_rate.is_none();
    match &value.rules_key {
        None if !is_empty_unbound => {
            return Err(DomainError::InvalidInput(
                "take-profit rules key is missing from existing state",
            ));
        }
        Some(actual) if *actual != rules.rules_key() => {
            return Err(DomainError::InvalidInput(
                "take-profit rules key conflicts with configured tiers",
            ));
        }
        _ => {}
    }
    if value.active_tier != tier.map(|item| item.tier_no) {
        return Err(DomainError::InvalidInput(
            "take-profit tier is inconsistent with peak",
        ));
    }
    match (tier, value.trigger_rate) {
        (None, None) => Ok(is_empty_unbound),
        (Some(tier), Some(trigger))
            if trigger == trigger_for(value.peak_rate, tier.peak_drawdown_rate)? =>
        {
            Ok(false)
        }
        _ => Err(DomainError::InvalidInput(
            "take-profit trigger is inconsistent with peak",
        )),
    }
}

pub fn advance_take_profit(
    previous: Option<&TakeProfitTracker>,
    current_rate: Fixed18,
    rules: &TakeProfitRules,
) -> DomainResult<TakeProfitTracker> {
    let mut previous_is_unbound = false;
    if let Some(previous) = previous {
        previous_is_unbound = validate_tracker(previous, rules)?;
        if current_rate <= previous.peak_rate && !previous_is_unbound {
            return Ok(*previous);
        }
    }
    let prior = previous.map_or(zero(), |item| item.peak_rate);
    let peak = persisted_peak(prior.max(current_rate))?;
    if let Some(previous) = previous
        && peak == previous.peak_rate
        && !previous_is_unbound
    {
        return Ok(*previous);
    }
    let tier = tier_for_peak(peak, rules.tiers());
    Ok(TakeProfitTracker {
        active_tier: tier.map(|item| item.tier_no),
        peak_rate: peak,
        trigger_rate: match tier {
            Some(item) => Some(trigger_for(peak, item.peak_drawdown_rate)?),
            None => None,
        },
        rules_key: Some(rules.rules_key()),
    })
}

pub fn should_take_profit_from_prices(
    side: Side,
    average_price: Fixed18,
    current_price: Fixed18,
    tracker: &TakeProfitTracker,
    rules: &TakeProfitRules,
) -> DomainResult<bool> {
    validate_tracker(tracker, rules)?;
    let average = validate_execution(average_price, false)?;
    let current = validate_execution(current_price, false)?;
    let Some(trigger) = tracker.trigger_rate else {
        return Ok(false);
    };
    if side == Side::Short
        && (units(tracker.peak_rate) >= 100 * Fixed18::SCALE
            || units(trigger) >= 100 * Fixed18::SCALE)
    {
        return Err(DomainError::InvalidInput(
            "short take-profit rate must remain below one hundred",
        ));
    }
    let move_units = match side {
        Side::Long => I256::from(current) - I256::from(average),
        Side::Short => I256::from(average) - I256::from(current),
    };
    let left = checked_mul(
        checked_mul(move_units, I256::from(100))?,
        I256::from(Fixed18::SCALE),
    )?;
    let right = checked_mul(I256::from(units(trigger)), I256::from(average))?;
    Ok(left <= right)
}
