"""Pure, deterministic budget and account-MMR risk decisions.

Budget decisions expose their exact derived values. They are not database money
columns: multiplying DECIMAL(36,18) amounts by DECIMAL(18,8) percentages needs a
wider bounded domain to keep the public values mathematically consistent with
``allowed``.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from fractions import Fraction


ZERO = Decimal("0")
HUNDRED = Decimal("100")
AMOUNT_SCALE = 18
AMOUNT_INTEGER_DIGITS = 18
RATE_SCALE = 8
RATE_INTEGER_DIGITS = 10
MAX_INPUT_COEFFICIENT_DIGITS = 128
RESULT_MAX_INTEGER_DIGITS = 29
RESULT_MAX_FRACTIONAL_DIGITS = 28
RESULT_MAX_COEFFICIENT_DIGITS = 57


class MmrAction(str, Enum):
    NORMAL = "normal"
    WARN = "warn"
    STOP_ADDS = "stop_adds"
    PAUSE = "pause"
    CRITICAL = "critical"


@dataclass(frozen=True)
class BudgetDecision:
    allowed: bool
    budget: Decimal
    required: Decimal

    def __post_init__(self) -> None:
        if type(self.allowed) is not bool:
            raise TypeError("allowed must be a bool")
        for name, value in (("budget", self.budget), ("required", self.required)):
            if not isinstance(value, Decimal):
                raise TypeError(f"{name} must be a Decimal")
            if not value.is_finite():
                raise ValueError(f"{name} must be finite")
            if value < ZERO:
                raise ValueError(f"{name} must be nonnegative")
        if self.allowed != (self.required <= self.budget):
            raise ValueError("allowed must match required <= budget")


def _bounded_decimal(
    name: str,
    value: Decimal,
    *,
    integer_digits: int,
    fractional_digits: int,
) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")

    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be finite")
    if len(digits) > MAX_INPUT_COEFFICIENT_DIGITS:
        raise ValueError(f"{name} exceeds decimal domain")
    if value.is_zero():
        return ZERO

    significant_end = len(digits)
    while significant_end > 1 and digits[significant_end - 1] == 0:
        significant_end -= 1
        exponent += 1

    if (
        max(significant_end + exponent, 0) > integer_digits
        or max(-exponent, 0) > fractional_digits
    ):
        raise ValueError(f"{name} exceeds decimal domain")
    return Decimal((sign, digits[:significant_end], exponent))


def _amount(name: str, value: Decimal, *, positive: bool) -> Decimal:
    result = _bounded_decimal(
        name,
        value,
        integer_digits=AMOUNT_INTEGER_DIGITS,
        fractional_digits=AMOUNT_SCALE,
    )
    if positive:
        if result <= ZERO:
            raise ValueError(f"{name} must be positive")
    elif result < ZERO:
        raise ValueError(f"{name} must be nonnegative")
    return result


def _rate(name: str, value: Decimal) -> Decimal:
    return _bounded_decimal(
        name,
        value,
        integer_digits=RATE_INTEGER_DIGITS,
        fractional_digits=RATE_SCALE,
    )


def _exact_decimal(name: str, value: Fraction) -> Decimal:
    """Convert a bounded terminating fraction without Decimal context arithmetic."""
    if value < 0:
        raise ValueError(f"{name} must be nonnegative")
    if value == 0:
        return ZERO

    numerator = value.numerator
    denominator = value.denominator
    twos = 0
    fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    if denominator != 1:
        raise ValueError(f"{name} cannot be represented exactly as a Decimal")

    scale = max(twos, fives)
    coefficient = numerator * 2 ** (scale - twos) * 5 ** (scale - fives)
    rendered = str(coefficient)
    if len(rendered) > RESULT_MAX_COEFFICIENT_DIGITS:
        raise ValueError(f"{name} exceeds derived decimal domain")

    digits = tuple(int(character) for character in rendered)
    exponent = -scale
    while len(digits) > 1 and digits[-1] == 0:
        digits = digits[:-1]
        exponent += 1
    if (
        max(len(digits) + exponent, 0) > RESULT_MAX_INTEGER_DIGITS
        or max(-exponent, 0) > RESULT_MAX_FRACTIONAL_DIGITS
    ):
        raise ValueError(f"{name} exceeds derived decimal domain")
    return Decimal((0, digits, exponent))


def evaluate_mmr(mmr: Decimal) -> MmrAction:
    """Classify persisted account MMR percentage into its operational action."""
    value = _rate("mmr", mmr)
    if value <= ZERO:
        raise ValueError("mmr must be positive")
    if value <= Decimal("120"):
        return MmrAction.CRITICAL
    if value <= Decimal("150"):
        return MmrAction.PAUSE
    if value <= Decimal("200"):
        return MmrAction.STOP_ADDS
    if value <= Decimal("250"):
        return MmrAction.WARN
    return MmrAction.NORMAL


def evaluate_budget(
    equity: Decimal,
    budget_rate: Decimal,
    current_margin: Decimal,
    next_margin: Decimal,
    estimated_fee: Decimal,
    buffer_rate: Decimal,
) -> BudgetDecision:
    """Return exact admission values in their bounded derived Decimal domain."""
    equity_value = _amount("equity", equity, positive=True)
    current_value = _amount("current_margin", current_margin, positive=False)
    next_value = _amount("next_margin", next_margin, positive=False)
    fee_value = _amount("estimated_fee", estimated_fee, positive=False)
    budget_rate_value = _rate("budget_rate", budget_rate)
    buffer_rate_value = _rate("buffer_rate", buffer_rate)

    if not ZERO < budget_rate_value <= HUNDRED:
        raise ValueError("budget_rate must be greater than 0 and at most 100")
    if buffer_rate_value < ZERO:
        raise ValueError("buffer_rate must be nonnegative")

    budget_exact = (
        Fraction(equity_value) * Fraction(budget_rate_value) / Fraction(HUNDRED)
    )
    required_exact = Fraction(current_value) + (
        (Fraction(next_value) + Fraction(fee_value))
        * (Fraction(HUNDRED) + Fraction(buffer_rate_value))
        / Fraction(HUNDRED)
    )
    budget_result = _exact_decimal("budget", budget_exact)
    required_result = _exact_decimal("required", required_exact)
    return BudgetDecision(
        required_result <= budget_result,
        budget_result,
        required_result,
    )
