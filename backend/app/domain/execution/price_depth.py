"""Pure current-price grid-depth calculation."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Context, Decimal, ROUND_DOWN, localcontext

from .types import BatchQuote, Side


HUNDRED = Decimal("100")
MAX_PROTOCOL_DEPTH = 31
EXECUTION_QUANTUM = Decimal("0.000000000000000001")


@dataclass(frozen=True)
class PriceDepthRule:
    layer_no: int
    gap_rate: Decimal

    def __post_init__(self) -> None:
        if type(self.layer_no) is not int or not 1 <= self.layer_no <= 30:
            raise ValueError("layer_no must be from 1 to 30")
        if (
            not isinstance(self.gap_rate, Decimal)
            or not self.gap_rate.is_finite()
            or not Decimal("0") < self.gap_rate < HUNDRED
        ):
            raise ValueError("gap_rate must be finite and between 0 and 100")


def current_price_depth(
    *,
    side: Side,
    close_price: Decimal,
    batches: Sequence[BatchQuote],
    last_fill_price: Decimal | None,
    next_layer: int,
    rules: Sequence[PriceDepthRule],
    max_layers: int,
) -> int:
    """Count losing real batches plus crossed, not-yet-filled adverse levels."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    if (
        not isinstance(close_price, Decimal)
        or not close_price.is_finite()
        or close_price <= 0
    ):
        raise ValueError("close_price must be positive and finite")
    if type(next_layer) is not int or not 1 <= next_layer <= 31:
        raise ValueError("next_layer must be from 1 to 31")
    if type(max_layers) is not int or not 1 <= max_layers <= 30:
        raise ValueError("max_layers must be from 1 to 30")
    ordered_rules = tuple(rules)
    if any(not isinstance(rule, PriceDepthRule) for rule in ordered_rules):
        raise TypeError("rules must contain PriceDepthRule values")
    if tuple(rule.layer_no for rule in ordered_rules) != tuple(
        sorted({rule.layer_no for rule in ordered_rules})
    ):
        raise ValueError("rules must be sorted with unique layers")
    batch_values = tuple(batches)
    if any(not isinstance(batch, BatchQuote) for batch in batch_values):
        raise TypeError("batches must contain BatchQuote values")
    if last_fill_price is not None and (
        not isinstance(last_fill_price, Decimal)
        or not last_fill_price.is_finite()
        or last_fill_price <= 0
    ):
        raise ValueError("last_fill_price must be positive and finite")

    real_losses = sum(
        1
        for batch in batch_values
        if batch.remaining_quantity > 0
        and (
            (side is Side.LONG and close_price < batch.average_price)
            or (side is Side.SHORT and close_price > batch.average_price)
        )
    )
    if real_losses == 0:
        return 0

    capacity = min(max_layers + 1, MAX_PROTOCOL_DEPTH)
    depth = min(real_losses, capacity)
    if last_fill_price is None or depth == capacity:
        return depth

    rule_by_layer = {rule.layer_no: rule for rule in ordered_rules}
    anchor = last_fill_price
    layer = next_layer
    with localcontext(Context(prec=80)):
        while layer <= max_layers and depth < capacity:
            rule = rule_by_layer.get(layer)
            if rule is None:
                break
            ratio = rule.gap_rate / HUNDRED
            boundary = (
                anchor
                * (
                    Decimal("1") - ratio
                    if side is Side.LONG
                    else Decimal("1") + ratio
                )
            ).quantize(EXECUTION_QUANTUM, rounding=ROUND_DOWN)
            crossed = (
                close_price <= boundary
                if side is Side.LONG
                else close_price >= boundary
            )
            if not crossed:
                break
            depth += 1
            anchor = boundary
            layer += 1
    return depth
