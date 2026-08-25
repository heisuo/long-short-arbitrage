"""Pure target selection and PnL planning for strategy groups."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction

from .pricing import validated_execution_decimal
from .types import (
    BatchQuote,
    CombinedProfitRate,
    CrossSymbolQuantityPlan,
    PnlLeg,
    Side,
    TargetCandidate,
    TargetSelection,
)


ONE = Decimal("1")
EXECUTION_QUANTUM = Decimal("0.000000000000000001")


def floating_loss_layer_count(
    batches: Sequence[BatchQuote],
    *,
    side: Side,
    close_price: Decimal,
) -> int:
    """Count active batches that would lose at the executable close price."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    if not isinstance(close_price, Decimal):
        raise TypeError("close_price must be a Decimal")
    if not close_price.is_finite() or close_price <= 0:
        raise ValueError("close_price must be positive and finite")

    return sum(
        1
        for batch in batches
        if batch.remaining_quantity > 0
        and (
            (side is Side.LONG and close_price < batch.average_price)
            or (side is Side.SHORT and close_price > batch.average_price)
        )
    )


def _candidate_key(candidate: TargetCandidate) -> tuple[str, str]:
    return candidate.symbol, candidate.side.value


def select_group_target(
    candidates: Sequence[TargetCandidate],
    *,
    prior: TargetSelection | None,
    choose: Callable[[tuple[TargetCandidate, ...]], TargetCandidate],
) -> TargetSelection | None:
    """Select the maximum-loss-layer target and keep unchanged ties stable."""
    eligible = tuple(candidate for candidate in candidates if candidate.loss_layers > 0)
    if not eligible:
        return None

    maximum = max(candidate.loss_layers for candidate in eligible)
    tied = tuple(
        sorted(
            (candidate for candidate in eligible if candidate.loss_layers == maximum),
            key=_candidate_key,
        )
    )
    digest = "|".join(
        f"{candidate.symbol}:{candidate.side.value}" for candidate in tied
    )

    picked: TargetCandidate
    if prior is not None and prior.candidate_digest == digest:
        picked = next(
            candidate
            for candidate in tied
            if (candidate.symbol, candidate.side) == (prior.symbol, prior.side)
        )
    elif len(tied) == 1:
        picked = tied[0]
    else:
        picked = choose(tied)
        if picked not in tied:
            raise ValueError("choose must return one of the tied candidates")

    return TargetSelection(
        symbol=picked.symbol,
        side=picked.side,
        loss_layers=maximum,
        candidate_digest=digest,
    )


def _fraction_decimal(value: Fraction) -> Decimal:
    with localcontext(Context(prec=80, rounding=ROUND_HALF_EVEN)):
        return (Decimal(value.numerator) / Decimal(value.denominator)).quantize(
            EXECUTION_QUANTUM
        )


def _half_up_steps(value: Fraction, step: Decimal) -> int:
    ratio = value / Fraction(step)
    whole, remainder = divmod(ratio.numerator, ratio.denominator)
    return whole + int(remainder * 2 >= ratio.denominator)


def _ceil_steps(value: Decimal, step: Decimal) -> int:
    ratio = Fraction(value) / Fraction(step)
    return -(-ratio.numerator // ratio.denominator)


def plan_cross_symbol_quantity(
    *,
    source_quantity: Decimal,
    source_contract_multiplier: Decimal,
    source_entry_price: Decimal,
    target_contract_multiplier: Decimal,
    target_reference_price: Decimal,
    target_active_layers: int,
    size_step: Decimal,
) -> CrossSymbolQuantityPlan:
    """Convert a source-tail value share into target contracts at its base price."""
    if type(target_active_layers) is not int:
        raise TypeError("target_active_layers must be an integer")
    if not 1 <= target_active_layers <= 31:
        raise ValueError("target_active_layers must be from 1 to 31")
    source_contracts = validated_execution_decimal(
        "source_quantity", source_quantity
    )
    source_multiplier = validated_execution_decimal(
        "source_contract_multiplier", source_contract_multiplier
    )
    source_price = validated_execution_decimal(
        "source_entry_price", source_entry_price
    )
    target_multiplier = validated_execution_decimal(
        "target_contract_multiplier", target_contract_multiplier
    )
    target_price = validated_execution_decimal(
        "target_reference_price", target_reference_price
    )
    step = validated_execution_decimal("size_step", size_step)

    share = Fraction(1, 2 * target_active_layers)
    source_notional = (
        Fraction(source_contracts)
        * Fraction(source_multiplier)
        * Fraction(source_price)
    )
    target_contract_value = Fraction(target_multiplier) * Fraction(target_price)
    raw = source_notional * share / target_contract_value
    rounded_steps = _half_up_steps(raw, step)
    minimum_steps = _ceil_steps(ONE, step)
    target = Fraction(step) * max(rounded_steps, minimum_steps)

    return CrossSymbolQuantityPlan(
        target_active_layers=target_active_layers,
        selection_share=_fraction_decimal(share),
        raw_target_quantity=_fraction_decimal(raw),
        target_quantity=validated_execution_decimal(
            "target_quantity", _fraction_decimal(target)
        ),
    )


def _validated_leg(name: str, leg: PnlLeg) -> tuple[Fraction, ...]:
    if not isinstance(leg, PnlLeg):
        raise TypeError(f"{name} must be a PnlLeg")
    if not isinstance(leg.side, Side):
        raise TypeError(f"{name}.side must be a Side")
    values = tuple(
        validated_execution_decimal(f"{name}.{field}", getattr(leg, field))
        for field in (
            "quantity",
            "contract_multiplier",
            "entry_price",
            "close_price",
        )
    )
    return tuple(Fraction(value) for value in values)


def combined_profit_rate(*, source: PnlLeg, target: PnlLeg) -> CombinedProfitRate:
    """Calculate projected two-leg USDT PnL over source entry notional."""
    source_quantity, source_multiplier, source_entry, source_close = _validated_leg(
        "source", source
    )
    target_quantity, target_multiplier, target_entry, target_close = _validated_leg(
        "target", target
    )
    source_direction = 1 if source.side is Side.LONG else -1
    target_direction = 1 if target.side is Side.LONG else -1
    source_pnl = (
        source_direction
        * source_quantity
        * source_multiplier
        * (source_close - source_entry)
    )
    target_pnl = (
        target_direction
        * target_quantity
        * target_multiplier
        * (target_close - target_entry)
    )
    combined = source_pnl + target_pnl
    source_notional = source_quantity * source_multiplier * source_entry
    rate = combined / source_notional * 100
    return CombinedProfitRate(
        source_pnl_usdt=_fraction_decimal(source_pnl),
        target_pnl_usdt=_fraction_decimal(target_pnl),
        combined_pnl_usdt=_fraction_decimal(combined),
        source_notional_usdt=_fraction_decimal(source_notional),
        rate=_fraction_decimal(rate),
    )


def minimum_target_contract_is_safe(
    *,
    source_notional_usdt: Decimal,
    target_contract_multiplier: Decimal,
    target_close_price: Decimal,
) -> bool:
    """Return whether one target contract is smaller than source notional."""
    source_notional = validated_execution_decimal(
        "source_notional_usdt", source_notional_usdt
    )
    multiplier = validated_execution_decimal(
        "target_contract_multiplier", target_contract_multiplier
    )
    close_price = validated_execution_decimal(
        "target_close_price", target_close_price
    )
    return Fraction(multiplier) * Fraction(close_price) < Fraction(source_notional)
