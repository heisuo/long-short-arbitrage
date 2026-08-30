"""Pure signed-price planning for cross-direction first-order aggregates."""

from __future__ import annotations

from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction

from .pricing import validated_execution_decimal, validated_trigger_candidate
from .types import CrossAggregatePlan, Side


ONE = Decimal("1")


def dynamic_total_layer_count(long_layers: int, short_layers: int) -> int:
    """Return the live sum of both sides' effective replenishment depths."""
    for name, value in (("long_layers", long_layers), ("short_layers", short_layers)):
        if type(value) is not int:
            raise TypeError(f"{name} must be an integer")
        if not 0 <= value <= 30:
            raise ValueError(f"{name} must be from 0 to 30")
    return long_layers + short_layers


def _terminating_decimal(value: Fraction) -> Decimal:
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
        raise ValueError("fraction is non-terminating")
    scale = max(twos, fives)
    coefficient = abs(numerator)
    coefficient *= 2 ** (scale - twos)
    coefficient *= 5 ** (scale - fives)
    digits = tuple(int(character) for character in str(coefficient))
    return Decimal((int(numerator < 0), digits, -scale))


def _fraction_candidate(name: str, value: Fraction) -> Decimal:
    try:
        result = _terminating_decimal(value)
    except ValueError:
        with localcontext(Context(prec=36, rounding=ROUND_HALF_EVEN)):
            result = Decimal(value.numerator) / Decimal(value.denominator)
    return validated_trigger_candidate(name, result)


def _execution_fraction(name: str, value: Fraction) -> Decimal:
    with localcontext(Context(prec=80, rounding=ROUND_HALF_EVEN)):
        result = (Decimal(value.numerator) / Decimal(value.denominator)).quantize(
            Decimal("0.000000000000000001")
        )
    return validated_execution_decimal(name, result)


def _half_up_steps(value: Fraction, step: Decimal) -> int:
    ratio = value / Fraction(step)
    whole, remainder = divmod(ratio.numerator, ratio.denominator)
    return whole + int(remainder * 2 >= ratio.denominator)


def _ceil_steps(value: Decimal, step: Decimal) -> int:
    ratio = Fraction(value) / Fraction(step)
    return -(-ratio.numerator // ratio.denominator)


def _step_quantity(name: str, step: Decimal, steps: int) -> Decimal:
    result = _terminating_decimal(Fraction(step) * steps)
    return validated_execution_decimal(name, result)


def plan_cross_aggregate(
    *,
    initiator_side: Side,
    initiator_reference_quantity: Decimal,
    initiator_reference_price: Decimal,
    opposite_reference_quantity: Decimal,
    opposite_reference_price: Decimal,
    target_layer_count: int,
    size_step: Decimal,
) -> CrossAggregatePlan:
    """Plan one cross aggregate from the target side's max-depth base."""
    if not isinstance(initiator_side, Side):
        raise TypeError("initiator_side must be a Side")
    if type(target_layer_count) is not int:
        raise TypeError("target_layer_count must be an integer")
    if not 1 <= target_layer_count <= 31:
        raise ValueError("target_layer_count must be from 1 to 31")

    reference = validated_execution_decimal(
        "initiator_reference_quantity", initiator_reference_quantity
    )
    initiator_price = validated_execution_decimal(
        "initiator_reference_price", initiator_reference_price
    )
    opposite_quantity = validated_execution_decimal(
        "opposite_reference_quantity", opposite_reference_quantity
    )
    opposite_price = validated_execution_decimal(
        "opposite_reference_price", opposite_reference_price
    )
    step = validated_execution_decimal("size_step", size_step)
    if (Fraction(reference) / Fraction(step)).denominator != 1:
        raise ValueError("initiator_reference_quantity must be aligned to size_step")
    if (Fraction(opposite_quantity) / Fraction(step)).denominator != 1:
        raise ValueError("opposite_reference_quantity must be aligned to size_step")

    share_fraction = Fraction(1, 2 * target_layer_count)
    raw_fraction = Fraction(opposite_quantity) * share_fraction
    rounded_steps = _half_up_steps(raw_fraction, step)
    minimum_steps = _ceil_steps(ONE, step)
    aggregate = _step_quantity(
        "aggregate_quantity", step, max(rounded_steps, minimum_steps)
    )
    if aggregate >= reference:
        raise ValueError("aggregate quantity must leave positive net quantity")
    net = validated_execution_decimal("net_quantity", reference - aggregate)

    signed_open_value = (
        Fraction(reference) * Fraction(initiator_price)
        - Fraction(aggregate) * Fraction(opposite_price)
    )
    if signed_open_value <= 0:
        raise ValueError("cross virtual price must be positive")
    virtual_price = _fraction_candidate(
        "cross virtual price", signed_open_value / Fraction(net)
    )

    return CrossAggregatePlan(
        initiator_side=initiator_side,
        target_layer_count=target_layer_count,
        selection_share=_execution_fraction("selection_share", share_fraction),
        initiator_quantity=reference,
        raw_aggregate_quantity=_fraction_candidate(
            "raw_aggregate_quantity", raw_fraction
        ),
        aggregate_quantity=aggregate,
        net_quantity=net,
        initiator_reference_price=initiator_price,
        opposite_reference_quantity=opposite_quantity,
        opposite_reference_price=opposite_price,
        virtual_price=_execution_fraction(
            "cross virtual price", signed_open_value / Fraction(net)
        ),
    )
