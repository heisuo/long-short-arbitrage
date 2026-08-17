"""Exact contract sizing and exchange-price-grid calculations."""

from __future__ import annotations

from decimal import Decimal
from fractions import Fraction
from typing import Literal


MAX_INTEGER_DIGITS = 18
MAX_FRACTIONAL_DIGITS = 18
MAX_TRIGGER_CANDIDATE_INTEGER_DIGITS = 19
MAX_TRIGGER_CANDIDATE_FRACTIONAL_DIGITS = 38
MAX_TRIGGER_CANDIDATE_COEFFICIENT_DIGITS = 57


def _canonical_domain_parts(
    name: str, digits: tuple[int, ...], exponent: int
) -> tuple[tuple[int, ...], int]:
    significant_end = len(digits)
    while significant_end > 1 and digits[significant_end - 1] == 0:
        significant_end -= 1
        exponent += 1

    integer_digits = max(significant_end + exponent, 0)
    fractional_digits = max(-exponent, 0)
    if (
        integer_digits > MAX_INTEGER_DIGITS
        or fractional_digits > MAX_FRACTIONAL_DIGITS
    ):
        raise ValueError(
            f"{name} exceeds execution decimal domain "
            f"({MAX_INTEGER_DIGITS} integer and {MAX_FRACTIONAL_DIGITS} fractional digits)"
        )
    return digits[:significant_end], exponent


def validated_execution_decimal(name: str, value: Decimal) -> Decimal:
    """Validate and canonicalize one positive DECIMAL(36, 18) domain value."""
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value <= 0:
        raise ValueError(f"{name} must be positive")

    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):  # Defensive: finite Decimals always use int.
        raise ValueError(f"{name} must be finite")

    canonical_digits, canonical_exponent = _canonical_domain_parts(
        name, digits, exponent
    )
    return Decimal((sign, canonical_digits, canonical_exponent))


def validated_trigger_candidate(name: str, value: Decimal) -> Decimal:
    """Validate an exact pre-grid trigger derived from execution decimals."""
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value <= 0:
        raise ValueError(f"{name} must be positive")

    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be finite")
    if len(digits) > MAX_TRIGGER_CANDIDATE_COEFFICIENT_DIGITS:
        raise ValueError(f"{name} exceeds trigger candidate domain")

    significant_end = len(digits)
    while significant_end > 1 and digits[significant_end - 1] == 0:
        significant_end -= 1
        exponent += 1
    integer_digits = max(significant_end + exponent, 0)
    fractional_digits = max(-exponent, 0)
    if (
        integer_digits > MAX_TRIGGER_CANDIDATE_INTEGER_DIGITS
        or fractional_digits > MAX_TRIGGER_CANDIDATE_FRACTIONAL_DIGITS
    ):
        raise ValueError(f"{name} exceeds trigger candidate domain")
    return Decimal((sign, digits[:significant_end], exponent))


def _decimal_times_integer(
    value: Decimal, multiplier: int, *, result_name: str | None = None
) -> Decimal:
    """Multiply exactly without depending on the process Decimal context."""
    sign, digits, exponent = value.as_tuple()
    coefficient = 0
    for digit in digits:
        coefficient = coefficient * 10 + digit
    product = coefficient * multiplier
    if product == 0:
        result_digits = (0,)
    else:
        reversed_digits: list[int] = []
        while product:
            product, digit = divmod(product, 10)
            reversed_digits.append(digit)
        result_digits = tuple(reversed(reversed_digits))
    if result_name is not None:
        result_digits, exponent = _canonical_domain_parts(
            result_name, result_digits, exponent
        )
    return Decimal((sign, result_digits, exponent))


def _floor_steps(value: Fraction, step: Decimal) -> int:
    ratio = value / Fraction(step)
    return ratio.numerator // ratio.denominator


def _round_half_up_steps(value: Fraction, step: Decimal) -> int:
    ratio = value / Fraction(step)
    whole, remainder = divmod(ratio.numerator, ratio.denominator)
    return whole + int(remainder * 2 >= ratio.denominator)


def _ceil_steps(value: Decimal, step: Decimal) -> int:
    ratio = Fraction(value) / Fraction(step)
    return -(-ratio.numerator // ratio.denominator)


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    """Round a positive value down to an exact multiple of ``step``."""
    value = validated_execution_decimal("value", value)
    step = validated_execution_decimal("step", step)
    return _decimal_times_integer(step, _floor_steps(Fraction(value), step))


def round_half_up_to_step(value: Decimal, step: Decimal) -> Decimal:
    """Round a positive value to the nearest step, with midpoint rounding up."""
    value = validated_execution_decimal("value", value)
    step = validated_execution_decimal("step", step)
    return _decimal_times_integer(
        step,
        _round_half_up_steps(Fraction(value), step),
        result_name="rounded_value",
    )


def contracts_for_margin(
    margin: Decimal,
    leverage: Decimal,
    price: Decimal,
    quanto_multiplier: Decimal,
    size_step: Decimal,
    size_min: Decimal,
    size_max: Decimal | None,
) -> Decimal:
    """Return the nearest executable quantity for the target margin budget."""
    margin = validated_execution_decimal("margin", margin)
    leverage = validated_execution_decimal("leverage", leverage)
    price = validated_execution_decimal("price", price)
    quanto_multiplier = validated_execution_decimal(
        "quanto_multiplier", quanto_multiplier
    )
    size_step = validated_execution_decimal("size_step", size_step)
    size_min = validated_execution_decimal("size_min", size_min)
    if size_max is not None:
        size_max = validated_execution_decimal("size_max", size_max)

    minimum_steps = _ceil_steps(size_min, size_step)
    budget = Fraction(margin) * Fraction(leverage)
    target_quantity = budget / (
        Fraction(price) * Fraction(quanto_multiplier)
    )
    executable_steps = _round_half_up_steps(target_quantity, size_step)

    if size_max is not None:
        maximum_steps = _floor_steps(Fraction(size_max), size_step)
        if maximum_steps < minimum_steps:
            raise ValueError("contract maximum cannot satisfy contract minimum")
        executable_steps = min(executable_steps, maximum_steps)

    if executable_steps < minimum_steps:
        raise ValueError("quantity is below contract minimum")
    return _decimal_times_integer(
        size_step, executable_steps, result_name="quantity"
    )


def round_trigger_price(
    price: Decimal,
    tick: Decimal,
    *,
    rule: Literal["gte", "lte"],
) -> Decimal:
    """Round a trigger to the exchange grid in the rule's safe direction."""
    if rule not in ("gte", "lte"):
        raise ValueError("rule must be 'gte' or 'lte'")
    price = validated_trigger_candidate("price", price)
    tick = validated_execution_decimal("tick", tick)

    ratio = Fraction(price) / Fraction(tick)
    if rule == "gte":
        steps = -(-ratio.numerator // ratio.denominator)
    else:
        steps = ratio.numerator // ratio.denominator
        if steps == 0:
            raise ValueError("lte trigger price is below one tick and would produce zero trigger")
    return _decimal_times_integer(tick, steps, result_name="trigger_price")
