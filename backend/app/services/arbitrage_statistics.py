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
