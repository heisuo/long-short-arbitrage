"""Pure planning and reference-price rebuilding for rolling-base refills."""

from __future__ import annotations

from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction

from .pricing import validated_execution_decimal
from .types import BaseRefillPlan, RebuiltBaseReference, Side


ZERO = Decimal("0")


def _nonnegative_execution_decimal(name: str, value: Decimal) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value < ZERO:
        raise ValueError(f"{name} must be nonnegative")
    if value == ZERO:
        return ZERO
    return validated_execution_decimal(name, value)


def _is_step_aligned(value: Decimal, step: Decimal) -> bool:
    return (Fraction(value) / Fraction(step)).denominator == 1


def plan_base_refill(
    side: Side,
    reference_quantity: Decimal,
    remaining_quantity: Decimal,
    reference_average_price: Decimal,
    market_price: Decimal,
    size_step: Decimal,
) -> BaseRefillPlan | None:
    """Plan the fixed deficit order at the rolling base reference price."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    reference = validated_execution_decimal(
        "reference_quantity", reference_quantity
    )
    remaining = _nonnegative_execution_decimal(
        "remaining_quantity", remaining_quantity
    )
    anchor = validated_execution_decimal(
        "reference_average_price", reference_average_price
    )
    market = validated_execution_decimal("market_price", market_price)
    step = validated_execution_decimal("size_step", size_step)
    if not _is_step_aligned(reference, step):
        raise ValueError("reference_quantity must be aligned to size_step")
    if not _is_step_aligned(remaining, step):
        raise ValueError("remaining_quantity must be aligned to size_step")
    if remaining > reference:
        raise ValueError("remaining_quantity cannot exceed reference_quantity")
    deficit = reference - remaining
    if deficit == ZERO:
        return None
    if not _is_step_aligned(deficit, step):
        raise ValueError("refill deficit must be aligned to size_step")

    # A rolling base is only replenished from the loss side of its frozen
    # reference.  Crossing the reference without a fill is an abnormal resume
    # case: do not chase the market, and let the remaining real inventory exit
    # on its own take-profit path.  Equality remains refill-eligible so a
    # resting GTC can restore the exact deficit at the anchor.
    if (side is Side.LONG and market > anchor) or (
        side is Side.SHORT and market < anchor
    ):
        return None

    if side is Side.LONG:
        direction = "rise_to_or_above"
        crossed = market >= anchor
    else:
        direction = "fall_to_or_below"
        crossed = market <= anchor
    return BaseRefillPlan(
        side=side,
        reference_quantity=reference,
        remaining_quantity=remaining,
        quantity=validated_execution_decimal("refill quantity", deficit),
        trigger_price=anchor,
        trigger_direction=direction,
        market_already_crossed=crossed,
    )


def rebuild_reference(
    old_quantity: Decimal,
    old_average_price: Decimal,
    fill_quantity: Decimal,
    fill_average_price: Decimal,
) -> RebuiltBaseReference:
    """Rebuild a rolling reference from confirmed quantity and actual fill VWAP."""
    old_qty = validated_execution_decimal("old_quantity", old_quantity)
    old_price = validated_execution_decimal(
        "old_average_price", old_average_price
    )
    fill_qty = validated_execution_decimal("fill_quantity", fill_quantity)
    fill_price = validated_execution_decimal(
        "fill_average_price", fill_average_price
    )
    combined_fraction = Fraction(old_qty) + Fraction(fill_qty)
    weighted_fraction = (
        Fraction(old_qty) * Fraction(old_price)
        + Fraction(fill_qty) * Fraction(fill_price)
    )
    average_fraction = weighted_fraction / combined_fraction
    with localcontext(Context(prec=60, rounding=ROUND_HALF_EVEN)):
        average = (
            Decimal(average_fraction.numerator) / Decimal(
                average_fraction.denominator
            )
        ).quantize(Decimal("0.000000000000000001"))
    return RebuiltBaseReference(
        quantity=validated_execution_decimal(
            "rebuilt reference quantity", old_qty + fill_qty
        ),
        average_price=validated_execution_decimal(
            "rebuilt reference average price", average
        ),
    )
