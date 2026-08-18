"""Pure rolling-base virtual ledger selection and exit allocation."""

from __future__ import annotations

from dataclasses import replace
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction

from .pricing import (
    floor_to_step,
    validated_execution_decimal,
    validated_trigger_candidate,
)
from .types import AggregateExitPlan, AggregateSlice, VirtualBatchView


ZERO = Decimal("0")
ONE = Decimal("1")
# Kept only for the pre-live generic allocation compatibility path.
BASE_SHARE = Decimal("0.10")
AGGREGATE_SHARE_NUMERATOR = Decimal("0.50")


def aggregate_base_share(layer_no: int) -> Decimal:
    """Return the rolling-base share used by a tail aggregate exit."""
    layer = _positive_int("layer_no", layer_no)
    if layer > 30:
        raise ValueError("layer_no must be no greater than 30")
    return AGGREGATE_SHARE_NUMERATOR / Decimal(layer)


MIN_AVERAGE_PRECISION = 28
MAX_AVERAGE_PRECISION = 36
MAX_ACTIVE_BATCHES = 31
MAX_AVERAGE_INTEGER_DIGITS = 18
MAX_AVERAGE_FRACTIONAL_DIGITS = 45
MAX_AVERAGE_COEFFICIENT_DIGITS = 63


def _positive_int(name: str, value: int) -> int:
    if type(value) is not int:
        raise TypeError(f"{name} must be an integer")
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def _nonnegative_execution_decimal(name: str, value: Decimal) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value.is_zero():
        return ZERO
    if value < ZERO:
        raise ValueError(f"{name} must be nonnegative")
    return validated_execution_decimal(name, value)


def _nonnegative_candidate(name: str, value: Decimal) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value.is_zero():
        return ZERO
    if value < ZERO:
        raise ValueError(f"{name} must be nonnegative")
    return validated_trigger_candidate(name, value)


def _validated_batches(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
) -> tuple[VirtualBatchView, ...]:
    if not isinstance(batches, (tuple, list)):
        raise TypeError("batches must be a tuple or list")

    supplied = tuple(batches)
    normalized: list[VirtualBatchView] = []
    ids: set[int] = set()
    sequences: set[int] = set()
    for item in supplied:
        if not isinstance(item, VirtualBatchView):
            raise TypeError("batches must contain VirtualBatchView values")

        batch_id = _positive_int("batch id", item.id)
        sequence = _positive_int("batch sequence", item.sequence_no)
        if batch_id in ids or sequence in sequences:
            raise ValueError("batch ids and sequences must be unique")
        ids.add(batch_id)
        sequences.add(sequence)

        original = validated_execution_decimal(
            "batch original_quantity", item.original_quantity
        )
        remaining = _nonnegative_execution_decimal(
            "batch remaining_quantity", item.remaining_quantity
        )
        if remaining > original:
            raise ValueError("batch remaining_quantity cannot exceed original_quantity")
        average_price = validated_execution_decimal(
            "batch average_price", item.average_price
        )
        normalized.append(
            VirtualBatchView(
                id=batch_id,
                sequence_no=sequence,
                original_quantity=original,
                remaining_quantity=remaining,
                average_price=average_price,
            )
        )
    return tuple(normalized)


def _terminating_decimal(value: Fraction) -> Decimal:
    """Convert a terminating fraction exactly, independent of Decimal context."""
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
        raise ValueError("ledger quantity cannot be represented exactly as a Decimal")

    scale = max(twos, fives)
    coefficient = abs(numerator)
    coefficient *= 2 ** (scale - twos)
    coefficient *= 5 ** (scale - fives)
    digits = tuple(int(character) for character in str(coefficient))
    return Decimal((int(numerator < 0), digits, -scale))


def _fraction_candidate(name: str, value: Fraction) -> Decimal:
    """Render an exact fraction for evidence without changing sizing math."""
    try:
        return _exact_candidate(name, value)
    except ValueError as error:
        if "represented exactly" not in str(error):
            raise
    with localcontext(Context(prec=38, rounding=ROUND_HALF_EVEN)):
        rounded = Decimal(value.numerator) / Decimal(value.denominator)
    return validated_trigger_candidate(name, rounded)


def _exact_candidate(name: str, value: Fraction) -> Decimal:
    result = _terminating_decimal(value)
    if result == ZERO:
        return ZERO
    return validated_trigger_candidate(name, result)


def _exact_remaining(name: str, value: Fraction) -> Decimal:
    result = _terminating_decimal(value)
    if result == ZERO:
        return ZERO
    return validated_execution_decimal(name, result)


def _weighted_average(
    base_quantity: Decimal,
    base_price: Decimal,
    tail_quantity: Decimal,
    tail_price: Decimal,
) -> Decimal:
    quantity = Fraction(base_quantity) + Fraction(tail_quantity)
    weighted_value = (
        Fraction(base_quantity) * Fraction(base_price)
        + Fraction(tail_quantity) * Fraction(tail_price)
    )
    exact_average = weighted_value / quantity
    max_input_integer_digits = max(
        _decimal_integer_digits(base_price),
        _decimal_integer_digits(tail_price),
    )
    precision = max(MIN_AVERAGE_PRECISION, max_input_integer_digits + 18)
    if precision > MAX_AVERAGE_PRECISION:
        raise ValueError("aggregate average_price exceeds weighted-average precision")
    with localcontext(
        Context(prec=precision, rounding=ROUND_HALF_EVEN)
    ):
        rounded = Decimal(exact_average.numerator) / Decimal(exact_average.denominator)
    return _validated_weighted_average(
        "aggregate average_price",
        rounded,
        lower=min(base_price, tail_price),
        upper=max(base_price, tail_price),
    )


def _decimal_integer_digits(value: Decimal) -> int:
    _, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError("weighted-average price must be finite")
    return max(len(digits) + exponent, 0)


def _validated_weighted_average(
    name: str,
    value: Decimal,
    *,
    lower: Decimal,
    upper: Decimal,
) -> Decimal:
    """Validate the bounded result domain of a deterministic weighted average."""
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value <= ZERO:
        raise ValueError(f"{name} must be positive")

    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be finite")
    if len(digits) > MAX_AVERAGE_COEFFICIENT_DIGITS:
        raise ValueError(f"{name} exceeds weighted-average domain")

    significant_end = len(digits)
    while significant_end > 1 and digits[significant_end - 1] == 0:
        significant_end -= 1
        exponent += 1
    integer_digits = max(significant_end + exponent, 0)
    fractional_digits = max(-exponent, 0)
    if (
        integer_digits > MAX_AVERAGE_INTEGER_DIGITS
        or fractional_digits > MAX_AVERAGE_FRACTIONAL_DIGITS
    ):
        raise ValueError(f"{name} exceeds weighted-average domain")

    result = Decimal((sign, digits[:significant_end], exponent))
    if result < lower or result > upper:
        raise ValueError(f"{name} must remain within its input price range")
    return result


def _active_by_sequence(
    batches: tuple[VirtualBatchView, ...],
) -> tuple[VirtualBatchView, ...]:
    active_items: list[VirtualBatchView] = []
    for item in batches:
        if item.remaining_quantity == ZERO:
            continue
        active_items.append(item)
        if len(active_items) > MAX_ACTIVE_BATCHES:
            raise ValueError(
                f"ledger cannot exceed {MAX_ACTIVE_BATCHES} active batches"
            )
    active = tuple(sorted(active_items, key=lambda item: item.sequence_no))
    if not active:
        raise ValueError("ledger has no remaining batches")
    return active


def effective_aggregate_tail_layer(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
) -> int:
    """Return the tail layer after rebasing the current oldest batch to layer zero."""
    active = _active_by_sequence(_validated_batches(batches))
    if len(active) < 2:
        raise ValueError("aggregate exit requires at least two active batches")
    return len(active) - 1


def _validated_share(share: Decimal) -> Decimal:
    try:
        result = validated_execution_decimal("share", share)
    except (TypeError, ValueError) as exc:
        if isinstance(exc, TypeError):
            raise
        raise ValueError("share must be finite and greater than zero") from exc
    if result > ONE:
        raise ValueError("share must be no greater than one")
    return result


def select_aggregate_slice(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
    share: Decimal,
) -> AggregateSlice:
    """Select the oldest rolling base share and newest remaining tail."""
    current = _validated_batches(batches)
    aggregate_share = _validated_share(share)
    active = _active_by_sequence(current)

    base = active[0]
    tail = active[-1]
    if len(active) == 1:
        return AggregateSlice(
            base_batch_id=base.id,
            tail_batch_id=base.id,
            base_quantity=ZERO,
            tail_quantity=base.remaining_quantity,
            quantity=base.remaining_quantity,
            average_price=base.average_price,
            selection_share=aggregate_share,
        )

    requested_base = Fraction(base.original_quantity) * Fraction(aggregate_share)
    base_fraction = min(Fraction(base.remaining_quantity), requested_base)
    base_quantity = _exact_candidate("aggregate base_quantity", base_fraction)
    tail_quantity = tail.remaining_quantity
    quantity = _exact_candidate(
        "aggregate quantity", base_fraction + Fraction(tail_quantity)
    )
    average_price = _weighted_average(
        base_quantity,
        base.average_price,
        tail_quantity,
        tail.average_price,
    )
    return AggregateSlice(
        base_batch_id=base.id,
        tail_batch_id=tail.id,
        base_quantity=base_quantity,
        tail_quantity=tail_quantity,
        quantity=quantity,
        average_price=average_price,
        selection_share=aggregate_share,
    )


def select_executable_aggregate_slice(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
    share: Decimal,
    *,
    entitlement_carry: Decimal,
    size_step: Decimal,
) -> tuple[AggregateSlice, Decimal]:
    """Select a grid-executable tail/base exit and its next entitlement carry.

    The strategy earns ``share`` of the rolling base's original quantity for
    each completed tail exit. Exchanges such as Gate require integer SOXL
    contracts, so fractional entitlement is retained until it reaches a whole
    size step. The returned carry is committed only after that aggregate exit
    has completed; merely preparing or cancelling an order must not consume it.
    """
    current = _validated_batches(batches)
    aggregate_share = _validated_share(share)
    active = _active_by_sequence(current)
    if len(active) < 2:
        raise ValueError("executable aggregate requires distinct base and tail batches")

    carry = _nonnegative_candidate("entitlement_carry", entitlement_carry)
    step = validated_execution_decimal("size_step", size_step)
    base = active[0]
    tail = active[-1]
    earned = _exact_candidate(
        "base entitlement earned",
        Fraction(base.original_quantity) * Fraction(aggregate_share),
    )
    entitlement = _exact_candidate(
        "base entitlement",
        Fraction(carry) + Fraction(earned),
    )
    executable = floor_to_step(entitlement, step)
    remaining_executable = floor_to_step(base.remaining_quantity, step)
    base_quantity = min(executable, remaining_executable)
    next_carry = _terminating_decimal(
        Fraction(entitlement) - Fraction(base_quantity)
    )
    if next_carry < ZERO:
        raise ValueError("base entitlement carry cannot become negative")

    tail_quantity = tail.remaining_quantity
    quantity = _exact_candidate(
        "aggregate quantity",
        Fraction(base_quantity) + Fraction(tail_quantity),
    )
    average_price = _weighted_average(
        base_quantity,
        base.average_price,
        tail_quantity,
        tail.average_price,
    )
    return (
        AggregateSlice(
            base_batch_id=base.id,
            tail_batch_id=tail.id,
            base_quantity=base_quantity,
            tail_quantity=tail_quantity,
            quantity=quantity,
            average_price=average_price,
            selection_share=aggregate_share,
        ),
        next_carry,
    )


def plan_rounded_aggregate_exit(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
    *,
    tail_layer: int,
    rolling_base_batch_id: int,
    base_reference_quantity: Decimal,
    size_step: Decimal,
) -> AggregateExitPlan:
    """Plan one rounded virtual aggregate and its exact real deductions."""
    current = _validated_batches(batches)
    active = _active_by_sequence(current)
    if len(active) < 2:
        raise ValueError("rounded aggregate requires distinct base and tail batches")

    layer = _positive_int("tail_layer", tail_layer)
    if layer > 30:
        raise ValueError("tail_layer must be no greater than 30")
    base_id = _positive_int("rolling_base_batch_id", rolling_base_batch_id)
    reference = validated_execution_decimal(
        "base_reference_quantity", base_reference_quantity
    )
    step = validated_execution_decimal("size_step", size_step)
    base = active[0]
    tail = active[-1]
    if base.id != base_id:
        raise ValueError("rolling base must identify the oldest active batch")

    raw_fraction = Fraction(reference) / (2 * layer)
    raw = _fraction_candidate("raw_base_quantity", raw_fraction)
    step_fraction = Fraction(step)
    ratio = raw_fraction / step_fraction
    rounded_steps, remainder = divmod(ratio.numerator, ratio.denominator)
    if remainder * 2 >= ratio.denominator:
        rounded_steps += 1
    minimum_ratio = Fraction(ONE) / step_fraction
    minimum_steps = -(
        -minimum_ratio.numerator // minimum_ratio.denominator
    )
    planned = validated_execution_decimal(
        "planned_base_quantity",
        _terminating_decimal(step_fraction * max(rounded_steps, minimum_steps)),
    )

    tail_quantity = tail.remaining_quantity
    virtual_quantity = _exact_candidate(
        "virtual_quantity", Fraction(tail_quantity) + Fraction(planned)
    )
    virtual_average = _weighted_average(
        planned,
        base.average_price,
        tail_quantity,
        tail.average_price,
    )

    needed = Fraction(planned)
    allocations: list[tuple[int, Decimal]] = []
    actual_base_fraction = Fraction(0)
    for older in active[:-1]:
        if needed <= 0:
            break
        allocated_fraction = min(needed, Fraction(older.remaining_quantity))
        if allocated_fraction <= 0:
            continue
        allocated = _exact_remaining("base allocation quantity", allocated_fraction)
        allocations.append((older.id, allocated))
        actual_base_fraction += allocated_fraction
        needed -= allocated_fraction
    actual_base = _exact_remaining(
        "actual_base_quantity", actual_base_fraction
    )
    actual_quantity = _exact_candidate(
        "actual_quantity", Fraction(tail_quantity) + actual_base_fraction
    )
    return AggregateExitPlan(
        rolling_base_batch_id=base.id,
        tail_batch_id=tail.id,
        tail_layer=layer,
        base_reference_quantity=reference,
        raw_base_quantity=raw,
        planned_base_quantity=planned,
        virtual_quantity=virtual_quantity,
        virtual_average_price=virtual_average,
        actual_base_quantity=actual_base,
        base_allocations=tuple(allocations),
        tail_quantity=tail_quantity,
        actual_quantity=actual_quantity,
    )


def _validate_aggregate_against_batches(
    aggregate: AggregateSlice,
    active: tuple[VirtualBatchView, ...],
) -> None:
    if not isinstance(aggregate, AggregateSlice):
        raise TypeError("aggregate must be an AggregateSlice")
    _positive_int("aggregate base_batch_id", aggregate.base_batch_id)
    _positive_int("aggregate tail_batch_id", aggregate.tail_batch_id)
    base_quantity = _nonnegative_candidate(
        "aggregate base_quantity", aggregate.base_quantity
    )
    tail_quantity = validated_trigger_candidate(
        "aggregate tail_quantity", aggregate.tail_quantity
    )
    quantity = validated_trigger_candidate("aggregate quantity", aggregate.quantity)
    average_price = _validated_weighted_average(
        "aggregate average_price",
        aggregate.average_price,
        lower=min(active[0].average_price, active[-1].average_price),
        upper=max(active[0].average_price, active[-1].average_price),
    )
    if aggregate.selection_share is None:
        raise ValueError("aggregate slice is missing its selection share")
    share = _validated_share(aggregate.selection_share)

    expected = select_aggregate_slice(active, BASE_SHARE)
    normalized = AggregateSlice(
        base_batch_id=aggregate.base_batch_id,
        tail_batch_id=aggregate.tail_batch_id,
        base_quantity=base_quantity,
        tail_quantity=tail_quantity,
        quantity=quantity,
        average_price=average_price,
        selection_share=share,
    )
    if normalized != expected:
        raise ValueError("aggregate slice is inconsistent with current batches")


def allocate_exit(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
    aggregate: AggregateSlice,
    filled_quantity: Decimal,
) -> tuple[tuple[VirtualBatchView, ...], tuple[tuple[int, Decimal], ...]]:
    """Allocate an actual reduce-only fill to the selected tail, then base."""
    current = _validated_batches(batches)
    active = _active_by_sequence(current)
    _validate_aggregate_against_batches(aggregate, active)
    filled = validated_execution_decimal("filled_quantity", filled_quantity)
    if filled > aggregate.quantity:
        raise ValueError("filled_quantity exceeds aggregate slice quantity")

    tail_fill_fraction = min(Fraction(filled), Fraction(aggregate.tail_quantity))
    tail_fill = _exact_candidate("tail allocation", tail_fill_fraction)
    unallocated_fraction = Fraction(filled) - tail_fill_fraction

    allocations: list[tuple[int, Decimal]] = []
    deductions: dict[int, Fraction] = {}
    if tail_fill > ZERO:
        allocations.append((aggregate.tail_batch_id, tail_fill))
        deductions[aggregate.tail_batch_id] = tail_fill_fraction
    if unallocated_fraction > 0:
        if unallocated_fraction > Fraction(aggregate.base_quantity):
            raise ValueError("filled_quantity exceeds aggregate slice quantity")
        base_fill = _exact_candidate("base allocation", unallocated_fraction)
        allocations.append((aggregate.base_batch_id, base_fill))
        deductions[aggregate.base_batch_id] = (
            deductions.get(aggregate.base_batch_id, Fraction(0))
            + unallocated_fraction
        )

    updated: list[VirtualBatchView] = []
    for item in current:
        deduction = deductions.get(item.id)
        if deduction is None:
            updated.append(item)
            continue
        remaining = Fraction(item.remaining_quantity) - deduction
        if remaining < 0:
            raise ValueError("aggregate allocation exceeds current batch remainder")
        updated.append(
            replace(
                item,
                remaining_quantity=_exact_remaining(
                    "batch remaining_quantity", remaining
                ),
            )
        )

    return tuple(updated), tuple(allocations)
