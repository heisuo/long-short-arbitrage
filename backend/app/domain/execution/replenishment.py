"""Pure callback-extremum tracking for one replenishment layer.

The callback rate used to restore or advance a tracker comes from the immutable
run configuration snapshot. Configuration edits apply to new runs; switching a
live tracker to another callback rate is intentionally unsupported here.
"""

from __future__ import annotations

from decimal import Decimal
from fractions import Fraction

from .pricing import validated_execution_decimal, validated_trigger_candidate
from .types import ReplenishmentTracker, Side


HUNDRED = Decimal("100")


def _bounded_decimal_from_fraction(name: str, value: Fraction) -> Decimal:
    """Convert an exactly terminating fraction without using Decimal context."""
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
    if denominator != 1:  # Decimal inputs and percentage division always terminate.
        raise ValueError(f"{name} cannot be represented exactly as a Decimal")

    scale = max(twos, fives)
    coefficient = abs(numerator)
    coefficient *= 2 ** (scale - twos)
    coefficient *= 5 ** (scale - fives)
    digits = tuple(int(character) for character in str(coefficient))
    decimal = Decimal((int(numerator < 0), digits, -scale))
    return validated_trigger_candidate(name, decimal)


def _percent_price(
    name: str,
    price: Decimal,
    rate: Decimal,
    *,
    add: bool,
) -> Decimal:
    factor = (
        Fraction(HUNDRED) + Fraction(rate)
        if add
        else Fraction(HUNDRED) - Fraction(rate)
    )
    return _bounded_decimal_from_fraction(
        name,
        Fraction(price) * factor / Fraction(HUNDRED),
    )


def _validated_rate(name: str, value: Decimal) -> Decimal:
    try:
        rate = validated_execution_decimal(name, value)
    except ValueError as exc:
        if isinstance(value, Decimal) and value.is_finite() and value <= 0:
            raise ValueError(f"{name} must be between 0 and 100") from exc
        raise
    if rate >= HUNDRED:
        raise ValueError(f"{name} must be between 0 and 100")
    return rate


def _validate_previous(
    previous: ReplenishmentTracker,
    side: Side,
    callback_rate: Decimal,
) -> None:
    if type(previous.armed) is not bool:
        raise TypeError("previous armed flag must be a bool")
    if not previous.armed:
        if previous.extremum_price is not None or previous.target_price is not None:
            raise ValueError("previous unarmed tracker cannot contain prices")
        return
    if previous.extremum_price is None or previous.target_price is None:
        raise ValueError(
            "previous armed tracker must contain extremum and target prices"
        )

    extremum = validated_execution_decimal(
        "previous extremum_price", previous.extremum_price
    )
    target = validated_trigger_candidate(
        "previous target_price", previous.target_price
    )
    expected_target = target_for_extremum(
        side,
        extremum,
        callback_rate,
    )
    if target != expected_target:
        raise ValueError(
            "previous target_price is inconsistent with side and callback_rate"
        )


def target_for_extremum(
    side: Side,
    extremum_price: Decimal,
    callback_rate: Decimal,
) -> Decimal:
    """Derive the exact callback target before Gate tick-grid rounding."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    extremum = validated_execution_decimal("extremum_price", extremum_price)
    callback = _validated_rate("callback_rate", callback_rate)
    return _percent_price(
        "target_price",
        extremum,
        callback,
        add=side is Side.LONG,
    )


def restore_replenishment_tracker(
    side: Side,
    callback_rate: Decimal,
    armed: bool,
    extremum_price: Decimal | None,
) -> ReplenishmentTracker:
    """Rebuild runtime state from persisted state and its run config snapshot."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    callback = _validated_rate("callback_rate", callback_rate)
    if type(armed) is not bool:
        raise TypeError("armed must be a bool")
    if not armed:
        if extremum_price is not None:
            raise ValueError("unarmed tracker cannot contain an extremum_price")
        return ReplenishmentTracker()
    if extremum_price is None:
        raise ValueError("armed tracker must contain an extremum_price")

    extremum = validated_execution_decimal("extremum_price", extremum_price)
    target = target_for_extremum(side, extremum, callback)
    return ReplenishmentTracker(True, extremum, target)


def advance_replenishment(
    side: Side,
    last_fill_price: Decimal,
    gap_rate: Decimal,
    callback_rate: Decimal,
    current_price: Decimal,
    previous: ReplenishmentTracker,
) -> ReplenishmentTracker:
    """Advance activation/extremum state without evaluating order execution."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    if not isinstance(previous, ReplenishmentTracker):
        raise TypeError("previous must be a ReplenishmentTracker")

    last_fill_price = validated_execution_decimal(
        "last_fill_price", last_fill_price
    )
    gap_rate = _validated_rate("gap_rate", gap_rate)
    callback_rate = _validated_rate("callback_rate", callback_rate)
    current_price = validated_execution_decimal("current_price", current_price)

    _validate_previous(previous, side, callback_rate)

    activation = _percent_price(
        "activation_price",
        last_fill_price,
        gap_rate,
        add=side is Side.SHORT,
    )
    if not previous.armed:
        reached = (
            current_price <= activation
            if side is Side.LONG
            else current_price >= activation
        )
        if not reached:
            return previous
        extremum = current_price
    else:
        assert previous.extremum_price is not None
        if side is Side.LONG:
            if current_price >= previous.extremum_price:
                return previous
        elif current_price <= previous.extremum_price:
            return previous
        extremum = current_price

    target = target_for_extremum(
        side,
        extremum,
        callback_rate,
    )
    return ReplenishmentTracker(True, extremum, target)
