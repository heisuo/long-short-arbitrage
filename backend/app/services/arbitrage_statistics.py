"""Realized managed-exit attribution kept separate from live position PnL."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction


@dataclass(frozen=True)
class RealizedExit:
    gross_pnl: Decimal
    fees: Decimal
    net_pnl: Decimal


@dataclass(frozen=True)
class CrossSymbolRealizedExit:
    source: RealizedExit
    target: RealizedExit

    @property
    def combined(self) -> RealizedExit:
        gross = self.source.gross_pnl + self.target.gross_pnl
        fees = self.source.fees + self.target.fees
        return RealizedExit(gross, fees, gross + fees)


def _cross_leg(
    *,
    side: str,
    multiplier: Fraction,
    fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    lots: tuple[tuple[Decimal, Decimal], ...],
) -> tuple[Fraction, Fraction]:
    if not fills or not lots:
        raise ValueError("cross aggregate leg is empty")
    authorized = sum((Fraction(quantity) for quantity, _price in lots), Fraction(0))
    filled = sum((Fraction(quantity) for quantity, _price, _fee in fills), Fraction(0))
    if authorized <= 0 or any(
        quantity <= 0 or price <= 0 for quantity, price in lots
    ):
        raise ValueError("cross aggregate lots are invalid")
    if filled != authorized:
        raise ValueError("fills do not complete cross aggregate leg")
    if any(quantity <= 0 or price <= 0 for quantity, price, _fee in fills):
        raise ValueError("cross aggregate fills are invalid")
    entry_value = sum(
        (Fraction(quantity) * Fraction(price) for quantity, price in lots),
        Fraction(0),
    )
    exit_value = sum(
        (Fraction(quantity) * Fraction(price) for quantity, price, _fee in fills),
        Fraction(0),
    )
    direction = 1 if side == "long" else -1
    gross = direction * (exit_value - entry_value) * multiplier
    fees = -sum((abs(Fraction(fee)) for _quantity, _price, fee in fills), Fraction(0))
    return gross, fees


def _exact(value: Fraction) -> Decimal:
    numerator, denominator = value.numerator, value.denominator
    twos = fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    if denominator != 1:
        # Gate quantities/prices/multipliers are finite decimals, so products
        # terminate. This branch is a corruption guard.
        raise ValueError("realized PnL is not exactly representable")
    scale = max(twos, fives)
    coefficient = abs(numerator) * 2 ** (scale - twos) * 5 ** (scale - fives)
    return Decimal((int(numerator < 0), tuple(map(int, str(coefficient))), -scale))


def calculate_cross_aggregate_exit(
    *,
    initiator_side: str,
    multiplier: Decimal,
    initiator_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    opposite_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    initiator_lots: tuple[tuple[Decimal, Decimal], ...],
    opposite_lots: tuple[tuple[Decimal, Decimal], ...],
) -> RealizedExit:
    """Calculate one cross group once both reduce-only legs are complete."""
    if initiator_side not in {"long", "short"}:
        raise ValueError("side is invalid")
    factor = Fraction(multiplier)
    if factor <= 0:
        raise ValueError("multiplier is invalid")
    initiator_gross, initiator_fees = _cross_leg(
        side=initiator_side,
        multiplier=factor,
        fills=initiator_fills,
        lots=initiator_lots,
    )
    opposite_gross, opposite_fees = _cross_leg(
        side="short" if initiator_side == "long" else "long",
        multiplier=factor,
        fills=opposite_fills,
        lots=opposite_lots,
    )
    gross = initiator_gross + opposite_gross
    fees = initiator_fees + opposite_fees
    return RealizedExit(_exact(gross), _exact(fees), _exact(gross + fees))


def calculate_cross_symbol_aggregate_exit(
    *,
    source_side: str,
    target_side: str,
    source_multiplier: Decimal,
    target_multiplier: Decimal,
    source_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    target_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    source_lots: tuple[tuple[Decimal, Decimal], ...],
    target_lots: tuple[tuple[Decimal, Decimal], ...],
) -> RealizedExit:
    """Realize unlike contracts using each contract's own multiplier."""

    return calculate_cross_symbol_aggregate_legs(
        source_side=source_side,
        target_side=target_side,
        source_multiplier=source_multiplier,
        target_multiplier=target_multiplier,
        source_fills=source_fills,
        target_fills=target_fills,
        source_lots=source_lots,
        target_lots=target_lots,
    ).combined


def calculate_cross_symbol_aggregate_legs(
    *,
    source_side: str,
    target_side: str,
    source_multiplier: Decimal,
    target_multiplier: Decimal,
    source_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    target_fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    source_lots: tuple[tuple[Decimal, Decimal], ...],
    target_lots: tuple[tuple[Decimal, Decimal], ...],
) -> CrossSymbolRealizedExit:
    """Realize and retain each unlike-contract leg's attribution."""

    if source_side not in {"long", "short"} or target_side not in {"long", "short"}:
        raise ValueError("side is invalid")
    source_factor = Fraction(source_multiplier)
    target_factor = Fraction(target_multiplier)
    if source_factor <= 0 or target_factor <= 0:
        raise ValueError("multiplier is invalid")
    source_gross, source_fees = _cross_leg(
        side=source_side,
        multiplier=source_factor,
        fills=source_fills,
        lots=source_lots,
    )
    target_gross, target_fees = _cross_leg(
        side=target_side,
        multiplier=target_factor,
        fills=target_fills,
        lots=target_lots,
    )
    source_gross_decimal = _exact(source_gross)
    source_fees_decimal = _exact(source_fees)
    target_gross_decimal = _exact(target_gross)
    target_fees_decimal = _exact(target_fees)
    return CrossSymbolRealizedExit(
        source=RealizedExit(
            source_gross_decimal,
            source_fees_decimal,
            source_gross_decimal + source_fees_decimal,
        ),
        target=RealizedExit(
            target_gross_decimal,
            target_fees_decimal,
            target_gross_decimal + target_fees_decimal,
        ),
    )


def calculate_realized_exit(
    *,
    side: str,
    multiplier: Decimal,
    fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    tail_quantity: Decimal,
    tail_average_price: Decimal,
    base_quantity: Decimal,
    base_average_price: Decimal,
) -> RealizedExit:
    return calculate_realized_exit_lots(
        side=side,
        multiplier=multiplier,
        fills=fills,
        tail_quantity=tail_quantity,
        tail_average_price=tail_average_price,
        base_lots=((base_quantity, base_average_price),),
    )


def calculate_realized_exit_lots(
    *,
    side: str,
    multiplier: Decimal,
    fills: tuple[tuple[Decimal, Decimal, Decimal], ...],
    tail_quantity: Decimal,
    tail_average_price: Decimal,
    base_lots: tuple[tuple[Decimal, Decimal], ...],
) -> RealizedExit:
    if side not in {"long", "short"}:
        raise ValueError("side is invalid")
    remaining_tail = Fraction(tail_quantity)
    remaining_base = sum((Fraction(quantity) for quantity, _price in base_lots), Fraction(0))
    base_entry_value = sum(
        (Fraction(quantity) * Fraction(price) for quantity, price in base_lots),
        Fraction(0),
    )
    gross = Fraction(0)
    fees = Fraction(0)
    factor = Fraction(multiplier)
    direction = 1 if side == "long" else -1
    for quantity, price, fee in fills:
        quantity_fraction = Fraction(quantity)
        tail = min(quantity_fraction, remaining_tail)
        base = quantity_fraction - tail
        if base > remaining_base:
            raise ValueError("fills exceed aggregate authorization")
        gross += direction * (Fraction(price) - Fraction(tail_average_price)) * tail * factor
        gross += direction * Fraction(price) * base * factor
        fees -= abs(Fraction(fee))
        remaining_tail -= tail
        remaining_base -= base
    if remaining_tail != 0 or remaining_base != 0:
        raise ValueError("fills do not complete aggregate authorization")
    gross -= direction * base_entry_value * factor
    gross_decimal = _exact(gross)
    fee_decimal = _exact(fees)
    return RealizedExit(gross_decimal, fee_decimal, _exact(gross + fees))
