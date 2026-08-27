//! Replenishment extremum tracking and local executable-price triggers.

use ethnum::I256;
use serde::{Deserialize, Serialize};

use crate::Fixed18;

use super::pricing::TriggerRule;
use super::{
    DivisionRounding, DomainError, DomainResult, Side, checked_mul, divide, from_units, units,
    validate_execution,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReplenishmentTracker {
    pub armed: bool,
    pub extremum_price: Option<Fixed18>,
    pub target_price: Option<Fixed18>,
}

fn validated_rate(value: Fixed18) -> DomainResult<i128> {
    let raw = validate_execution(value, false)?;
    if raw >= 100 * Fixed18::SCALE {
        return Err(DomainError::InvalidInput(
            "strategy percentage must be between zero and one hundred",
        ));
    }
    Ok(raw)
}

fn target_for_extremum(
    side: Side,
    extremum: Fixed18,
    callback_rate: Fixed18,
) -> DomainResult<Fixed18> {
    let extremum = I256::from(validate_execution(extremum, false)?);
    let callback = I256::from(validated_rate(callback_rate)?);
    let hundred = I256::from(100 * Fixed18::SCALE);
    let factor = match side {
        Side::Long => hundred.checked_add(callback),
        Side::Short => hundred.checked_sub(callback),
    }
    .ok_or(DomainError::Overflow)?;
    let target = divide(
        checked_mul(extremum, factor)?,
        hundred,
        DivisionRounding::Exact,
    )?;
    let result = from_units(target)?;
    validate_execution(result, false)?;
    Ok(result)
}

fn validate_previous(
    previous: ReplenishmentTracker,
    side: Side,
    callback_rate: Fixed18,
) -> DomainResult<()> {
    if !previous.armed {
        if previous.extremum_price.is_some() || previous.target_price.is_some() {
            return Err(DomainError::InvalidInput(
                "unarmed replenishment tracker contains prices",
            ));
        }
        return Ok(());
    }
    let extremum = previous.extremum_price.ok_or(DomainError::InvalidInput(
        "armed replenishment tracker is missing extremum",
    ))?;
    let target = previous.target_price.ok_or(DomainError::InvalidInput(
        "armed replenishment tracker is missing target",
    ))?;
    validate_execution(extremum, false)?;
    validate_execution(target, false)?;
    if target_for_extremum(side, extremum, callback_rate)? != target {
        return Err(DomainError::InvalidInput(
            "replenishment tracker target is inconsistent",
        ));
    }
    Ok(())
}

pub fn advance_replenishment(
    side: Side,
    last_fill_price: Fixed18,
    gap_rate: Fixed18,
    callback_rate: Fixed18,
    current_price: Fixed18,
    previous: ReplenishmentTracker,
) -> DomainResult<ReplenishmentTracker> {
    let last = I256::from(validate_execution(last_fill_price, false)?);
    let gap = I256::from(validated_rate(gap_rate)?);
    validated_rate(callback_rate)?;
    let current = I256::from(validate_execution(current_price, false)?);
    validate_previous(previous, side, callback_rate)?;

    let hundred = I256::from(100 * Fixed18::SCALE);
    let factor = match side {
        Side::Long => hundred.checked_sub(gap),
        Side::Short => hundred.checked_add(gap),
    }
    .ok_or(DomainError::Overflow)?;
    let current_scaled = checked_mul(current, hundred)?;
    let activation_scaled = checked_mul(last, factor)?;

    let extremum = if !previous.armed {
        let reached = match side {
            Side::Long => current_scaled <= activation_scaled,
            Side::Short => current_scaled >= activation_scaled,
        };
        if !reached {
            return Ok(previous);
        }
        current_price
    } else {
        let previous_extremum = previous
            .extremum_price
            .expect("validated armed tracker has an extremum");
        let improves = match side {
            Side::Long => current_price < previous_extremum,
            Side::Short => current_price > previous_extremum,
        };
        if !improves {
            return Ok(previous);
        }
        current_price
    };

    Ok(ReplenishmentTracker {
        armed: true,
        extremum_price: Some(extremum),
        target_price: Some(target_for_extremum(side, extremum, callback_rate)?),
    })
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalPurpose {
    Initial,
    Replenishment,
    BaseRefill,
    TakeProfit,
    CrossTakeProfit,
    EmergencyClose,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MarketSignal {
    pub purpose: SignalPurpose,
    pub side: Side,
    pub quantity: Fixed18,
    pub reduce_only: bool,
    pub layer_no: u8,
}

impl MarketSignal {
    pub fn new(
        purpose: SignalPurpose,
        side: Side,
        quantity: Fixed18,
        reduce_only: bool,
        layer_no: u8,
    ) -> DomainResult<Self> {
        let result = Self {
            purpose,
            side,
            quantity,
            reduce_only,
            layer_no,
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(&self) -> DomainResult<()> {
        validate_execution(self.quantity, false)?;
        let close = matches!(
            self.purpose,
            SignalPurpose::TakeProfit
                | SignalPurpose::CrossTakeProfit
                | SignalPurpose::EmergencyClose
        );
        if close != self.reduce_only {
            return Err(DomainError::InvalidInput(
                "signal reduce-only flag conflicts with its purpose",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Quote {
    pub last: Fixed18,
    pub bid: Fixed18,
    pub ask: Fixed18,
}

impl Quote {
    pub fn new(last: Fixed18, bid: Fixed18, ask: Fixed18) -> DomainResult<Self> {
        let result = Self { last, bid, ask };
        result.validate()?;
        Ok(result)
    }

    fn validate(&self) -> DomainResult<()> {
        validate_execution(self.last, false)?;
        validate_execution(self.bid, false)?;
        validate_execution(self.ask, false)?;
        if self.bid > self.ask {
            return Err(DomainError::InvalidInput("quote bid exceeds ask"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalTriggerState {
    pub trigger_price: Fixed18,
    pub trigger_rule: TriggerRule,
    pub signal: MarketSignal,
    pub waiting_for_recross: bool,
    pub recross_ready: bool,
    pub triggered: bool,
}

impl LocalTriggerState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        trigger_price: Fixed18,
        trigger_rule: TriggerRule,
        signal: MarketSignal,
        waiting_for_recross: bool,
        recross_ready: bool,
        triggered: bool,
    ) -> DomainResult<Self> {
        let result = Self {
            trigger_price,
            trigger_rule,
            signal,
            waiting_for_recross,
            recross_ready,
            triggered,
        };
        result.validate()?;
        Ok(result)
    }

    fn validate(&self) -> DomainResult<()> {
        validate_execution(self.trigger_price, false)?;
        self.signal.validate()?;
        if self.recross_ready && !self.waiting_for_recross {
            return Err(DomainError::InvalidInput(
                "recross-ready trigger must be waiting",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalTriggerDecision {
    pub state: LocalTriggerState,
    pub fired: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct LocalTriggerEngine {
    max_reconnect_overshoot: Fixed18,
    max_execution_slippage: Fixed18,
}

impl LocalTriggerEngine {
    pub fn new(
        max_reconnect_overshoot: Fixed18,
        max_execution_slippage: Fixed18,
    ) -> DomainResult<Self> {
        let reconnect = validate_execution(max_reconnect_overshoot, true)?;
        let slippage = validate_execution(max_execution_slippage, true)?;
        if reconnect > Fixed18::SCALE / 4 {
            return Err(DomainError::InvalidInput(
                "reconnect overshoot exceeds twenty-five percent",
            ));
        }
        if slippage > Fixed18::SCALE / 20 {
            return Err(DomainError::InvalidInput(
                "execution slippage exceeds five percent",
            ));
        }
        Ok(Self {
            max_reconnect_overshoot,
            max_execution_slippage,
        })
    }

    fn tracked_price(state: &LocalTriggerState, quote: &Quote) -> Fixed18 {
        if !state.signal.reduce_only {
            quote.last
        } else {
            match state.signal.side {
                Side::Long => quote.bid,
                Side::Short => quote.ask,
            }
        }
    }

    fn executable_price(state: &LocalTriggerState, quote: &Quote) -> Fixed18 {
        match (state.signal.side, state.signal.reduce_only) {
            (Side::Long, false) => quote.ask,
            (Side::Long, true) => quote.bid,
            (Side::Short, false) => quote.bid,
            (Side::Short, true) => quote.ask,
        }
    }

    fn qualified(state: &LocalTriggerState, price: Fixed18) -> bool {
        match state.trigger_rule {
            TriggerRule::Gte => price >= state.trigger_price,
            TriggerRule::Lte => price <= state.trigger_price,
        }
    }

    fn within_ratio(distance: I256, reference: Fixed18, maximum: Fixed18) -> DomainResult<bool> {
        let left = checked_mul(distance, I256::from(Fixed18::SCALE))?;
        let right = checked_mul(I256::from(units(reference)), I256::from(units(maximum)))?;
        Ok(left <= right)
    }

    fn overshoot_safe(&self, state: &LocalTriggerState, price: Fixed18) -> DomainResult<bool> {
        let distance = match state.trigger_rule {
            TriggerRule::Gte => {
                I256::from(units(price)).checked_sub(I256::from(units(state.trigger_price)))
            }
            TriggerRule::Lte => {
                I256::from(units(state.trigger_price)).checked_sub(I256::from(units(price)))
            }
        }
        .ok_or(DomainError::Overflow)?
        .max(I256::from(0));
        Self::within_ratio(distance, state.trigger_price, self.max_reconnect_overshoot)
    }

    fn slippage_safe(&self, state: &LocalTriggerState, quote: &Quote) -> DomainResult<bool> {
        let executable = Self::executable_price(state, quote);
        let difference = I256::from(units(executable))
            .checked_sub(I256::from(units(quote.last)))
            .ok_or(DomainError::Overflow)?;
        let distance = if difference < I256::from(0) {
            difference.checked_neg().ok_or(DomainError::Overflow)?
        } else {
            difference
        };
        Self::within_ratio(distance, quote.last, self.max_execution_slippage)
    }

    fn chase_safe(&self, state: &LocalTriggerState, quote: &Quote) -> DomainResult<bool> {
        if state.signal.reduce_only {
            return Ok(true);
        }
        let executable = Self::executable_price(state, quote);
        Ok(Self::qualified(state, executable) && self.overshoot_safe(state, executable)?)
    }

    fn fire(state: &LocalTriggerState) -> LocalTriggerDecision {
        LocalTriggerDecision {
            state: LocalTriggerState {
                waiting_for_recross: false,
                recross_ready: false,
                triggered: true,
                ..*state
            },
            fired: true,
        }
    }

    pub fn advance(
        &self,
        state: &LocalTriggerState,
        quote: &Quote,
    ) -> DomainResult<LocalTriggerDecision> {
        state.validate()?;
        quote.validate()?;
        if state.triggered {
            return Ok(LocalTriggerDecision {
                state: *state,
                fired: false,
            });
        }
        let price = Self::tracked_price(state, quote);
        let qualified = Self::qualified(state, price);
        if state.waiting_for_recross {
            if !state.recross_ready {
                if qualified {
                    return Ok(LocalTriggerDecision {
                        state: *state,
                        fired: false,
                    });
                }
                return Ok(LocalTriggerDecision {
                    state: LocalTriggerState {
                        recross_ready: true,
                        ..*state
                    },
                    fired: false,
                });
            }
            if qualified && self.slippage_safe(state, quote)? && self.chase_safe(state, quote)? {
                return Ok(Self::fire(state));
            }
            return Ok(LocalTriggerDecision {
                state: *state,
                fired: false,
            });
        }
        if qualified && self.slippage_safe(state, quote)? && self.chase_safe(state, quote)? {
            return Ok(Self::fire(state));
        }
        Ok(LocalTriggerDecision {
            state: *state,
            fired: false,
        })
    }

    pub fn restore(
        &self,
        state: &LocalTriggerState,
        quote: &Quote,
    ) -> DomainResult<LocalTriggerDecision> {
        state.validate()?;
        quote.validate()?;
        if state.triggered {
            return Ok(LocalTriggerDecision {
                state: *state,
                fired: false,
            });
        }
        let price = Self::tracked_price(state, quote);
        if !Self::qualified(state, price) {
            return Ok(LocalTriggerDecision {
                state: LocalTriggerState {
                    waiting_for_recross: false,
                    recross_ready: false,
                    ..*state
                },
                fired: false,
            });
        }
        if state.signal.purpose == SignalPurpose::Replenishment
            && !self.overshoot_safe(state, price)?
        {
            return Ok(LocalTriggerDecision {
                state: LocalTriggerState {
                    waiting_for_recross: true,
                    recross_ready: false,
                    ..*state
                },
                fired: false,
            });
        }
        if !self.slippage_safe(state, quote)? || !self.chase_safe(state, quote)? {
            return Ok(LocalTriggerDecision {
                state: *state,
                fired: false,
            });
        }
        Ok(Self::fire(state))
    }
}
