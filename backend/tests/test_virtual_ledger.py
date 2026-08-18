from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D
from decimal import Inexact, ROUND_DOWN, localcontext
from fractions import Fraction as ExactFraction

import pytest

import app.domain.execution.ledger as ledger_module
from app.domain.execution.ledger import (
    aggregate_base_share,
    allocate_exit,
    plan_rounded_aggregate_exit,
    select_aggregate_slice,
    select_executable_aggregate_slice,
)
from app.domain.execution.types import AggregateExitPlan, AggregateSlice, VirtualBatchView


@pytest.mark.parametrize(
    ("layer", "expected"),
    [
        (1, D("0.5")),
        (2, D("0.25")),
        (3, D("0.1666666666666666666666666667")),
        (5, D("0.1")),
        (10, D("0.05")),
        (15, D("0.03333333333333333333333333333")),
        (20, D("0.025")),
        (25, D("0.02")),
        (30, D("0.01666666666666666666666666667")),
    ],
)
def test_aggregate_base_share_is_half_divided_by_tail_layer(layer, expected):
    assert aggregate_base_share(layer) == expected


def batch(
    batch_id: int,
    sequence: int,
    original: str,
    remaining: str,
    price: str,
) -> VirtualBatchView:
    return VirtualBatchView(
        batch_id,
        sequence,
        D(original),
        D(remaining),
        D(price),
    )


@pytest.mark.parametrize(
    ("batches", "expected"),
    [
        (
            (batch(10, 10, "7", "7", "100"), batch(20, 20, "8", "8", "90")),
            1,
        ),
        (
            (
                batch(10, 10, "7", "7", "100"),
                batch(20, 20, "8", "8", "90"),
                batch(30, 30, "21", "21", "80"),
            ),
            2,
        ),
        (
            (
                batch(10, 10, "7", "0", "100"),
                batch(20, 20, "8", "8", "90"),
                batch(30, 30, "21", "21", "80"),
            ),
            1,
        ),
    ],
)
def test_effective_aggregate_tail_layer_uses_current_active_order(
    batches: tuple[VirtualBatchView, ...], expected: int
) -> None:
    assert ledger_module.effective_aggregate_tail_layer(batches) == expected


def test_effective_aggregate_tail_layer_requires_at_least_two_active_batches() -> None:
    with pytest.raises(ValueError, match="at least two active batches"):
        ledger_module.effective_aggregate_tail_layer(
            (batch(10, 10, "7", "7", "100"),)
        )


def test_effective_aggregate_tail_layer_allows_thirty_one_active_batches() -> None:
    batches = tuple(
        batch(index, index * 10, "1", "1", str(100 - index))
        for index in range(1, 32)
    )

    assert ledger_module.effective_aggregate_tail_layer(batches) == 30


def test_rounded_aggregate_plan_uses_half_up_and_minimum_one_contract() -> None:
    rounded = plan_rounded_aggregate_exit(
        (batch(1, 1, "8", "8", "100"), batch(2, 2, "21", "21", "90")),
        tail_layer=5,
        rolling_base_batch_id=1,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )
    midpoint = plan_rounded_aggregate_exit(
        (batch(1, 1, "5", "5", "100"), batch(2, 2, "2", "2", "90")),
        tail_layer=5,
        rolling_base_batch_id=1,
        base_reference_quantity=D("5"),
        size_step=D("1"),
    )
    minimum = plan_rounded_aggregate_exit(
        (batch(1, 1, "8", "8", "100"), batch(2, 2, "2", "2", "90")),
        tail_layer=30,
        rolling_base_batch_id=1,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )

    assert rounded.raw_base_quantity == D("0.8")
    assert rounded.planned_base_quantity == D("1")
    assert midpoint.raw_base_quantity == D("0.5")
    assert midpoint.planned_base_quantity == D("1")
    assert minimum.planned_base_quantity == D("1")


def test_rounded_aggregate_plan_rounds_below_midpoint_down_when_above_minimum() -> None:
    result = plan_rounded_aggregate_exit(
        (batch(1, 1, "24.9", "24.9", "100"), batch(2, 2, "21", "21", "90")),
        tail_layer=5,
        rolling_base_batch_id=1,
        base_reference_quantity=D("24.9"),
        size_step=D("1"),
    )

    assert result.raw_base_quantity == D("2.49")
    assert result.planned_base_quantity == D("2")


def test_rounded_aggregate_plan_case_one_uses_full_tail_and_available_base() -> None:
    result = plan_rounded_aggregate_exit(
        (batch(10, 1, "8", "8", "120"), batch(20, 2, "21", "21", "100")),
        tail_layer=1,
        rolling_base_batch_id=10,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )

    assert result == AggregateExitPlan(
        rolling_base_batch_id=10,
        tail_batch_id=20,
        tail_layer=1,
        base_reference_quantity=D("8"),
        raw_base_quantity=D("4"),
        planned_base_quantity=D("4"),
        virtual_quantity=D("25"),
        virtual_average_price=D("103.2"),
        actual_base_quantity=D("4"),
        base_allocations=((10, D("4")),),
        tail_quantity=D("21"),
        actual_quantity=D("25"),
    )


def test_rounded_aggregate_plan_case_two_keeps_virtual_plan_but_exits_available_base() -> None:
    result = plan_rounded_aggregate_exit(
        (batch(10, 1, "8", "2", "120"), batch(20, 2, "21", "21", "100")),
        tail_layer=1,
        rolling_base_batch_id=10,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )

    assert result.planned_base_quantity == D("4")
    assert result.virtual_quantity == D("25")
    assert result.virtual_average_price == D("103.2")
    assert result.actual_base_quantity == D("2")
    assert result.base_allocations == ((10, D("2")),)
    assert result.actual_quantity == D("23")


def test_rounded_aggregate_plan_case_three_fills_shortfall_oldest_first() -> None:
    result = plan_rounded_aggregate_exit(
        (
            batch(10, 1, "8", "1", "120"),
            batch(11, 2, "8", "8", "110"),
            batch(20, 3, "21", "21", "100"),
        ),
        tail_layer=2,
        rolling_base_batch_id=10,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )

    assert result.planned_base_quantity == D("2")
    assert result.virtual_average_price == D("101.7391304347826086956521739")
    assert result.actual_base_quantity == D("2")
    assert result.base_allocations == ((10, D("1")), (11, D("1")))
    assert result.tail_quantity == D("21")
    assert result.actual_quantity == D("23")


def test_rounded_aggregate_plan_never_reuses_tail_to_fill_base_shortfall() -> None:
    result = plan_rounded_aggregate_exit(
        (batch(10, 1, "8", "1", "120"), batch(20, 2, "21", "21", "100")),
        tail_layer=1,
        rolling_base_batch_id=10,
        base_reference_quantity=D("8"),
        size_step=D("1"),
    )

    assert result.planned_base_quantity == D("4")
    assert result.base_allocations == ((10, D("1")),)
    assert result.actual_quantity == D("22")


def test_rounded_aggregate_plan_requires_persisted_oldest_base_binding() -> None:
    batches = (
        batch(10, 1, "8", "8", "120"),
        batch(11, 2, "8", "8", "110"),
        batch(20, 3, "21", "21", "100"),
    )

    with pytest.raises(ValueError, match="rolling base"):
        plan_rounded_aggregate_exit(
            batches,
            tail_layer=2,
            rolling_base_batch_id=11,
            base_reference_quantity=D("8"),
            size_step=D("1"),
        )


def test_selects_newest_tail_plus_share_of_oldest_original() -> None:
    result = select_aggregate_slice(
        (
            batch(1, 1, "2", "2", "100"),
            batch(2, 2, "1", "1", "90"),
        ),
        D("0.10"),
    )

    assert result == AggregateSlice(
        base_batch_id=1,
        tail_batch_id=2,
        base_quantity=D("0.2"),
        tail_quantity=D("1"),
        quantity=D("1.2"),
        average_price=D("91.66666666666666666666666667"),
        selection_share=D("0.10"),
    )


def test_filters_empty_batches_and_sorts_active_batches_by_sequence() -> None:
    result = select_aggregate_slice(
        [
            batch(3, 30, "7", "4", "80"),
            batch(2, 20, "9", "0", "90"),
            batch(1, 10, "2", "2", "100"),
        ],
        D("0.10"),
    )

    assert result.base_batch_id == 1
    assert result.tail_batch_id == 3
    assert result.base_quantity == D("0.2")
    assert result.tail_quantity == D("4")


def test_only_remaining_batch_uses_whole_quantity_once() -> None:
    result = select_aggregate_slice(
        (batch(7, 7, "3", "1.4", "95"),),
        D("0.10"),
    )

    assert result == AggregateSlice(
        7,
        7,
        D("0"),
        D("1.4"),
        D("1.4"),
        D("95"),
        D("0.10"),
    )


def test_base_share_is_capped_by_actual_remaining_quantity() -> None:
    result = select_aggregate_slice(
        (
            batch(1, 1, "2", "0.1", "100"),
            batch(2, 2, "1", "1", "90"),
        ),
        D("0.10"),
    )

    assert result.base_quantity == D("0.1")
    assert result.quantity == D("1.1")


def test_average_rounds_once_to_28_significant_digits_with_half_even() -> None:
    # The exact weighted average is ...6785 at the 29th significant digit.
    result = select_aggregate_slice(
        (
            batch(
                1,
                1,
                "7654321098.765432109876543215",
                "7654321098.765432109876543215",
                "1",
            ),
            batch(
                2,
                2,
                "2345678901.234567890123456785",
                "2345678901.234567890123456785",
                "2",
            ),
        ),
        D("1"),
    )

    assert result.average_price == D("1.234567890123456789012345678")


@pytest.mark.parametrize(
    ("base_price", "tail_price", "expected"),
    [
        (
            "999999999999999999.999999999999999998",
            "999999999999999999.999999999999999999",
            D("999999999999999999.999999999999999998"),
        ),
        (
            "999999999999999999.999999999999999999",
            "999999999999999999.999999999999999998",
            D("999999999999999999.999999999999999999"),
        ),
    ],
)
def test_weighted_average_near_execution_max_uses_36_significant_digits(
    base_price: str,
    tail_price: str,
    expected: D,
) -> None:
    batches = (
        batch(1, 1, "2", "2", base_price),
        batch(2, 2, "1", "1", tail_price),
    )

    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        result = select_aggregate_slice(batches, D("1"))

    assert result.average_price == expected


def test_weighted_average_uses_wider_input_across_integer_digit_boundary() -> None:
    result = select_aggregate_slice(
        (
            batch(1, 1, "2", "2", "99999999999.999999999999999999"),
            batch(2, 2, "1", "1", "100000000000.000000000000000001"),
        ),
        D("1"),
    )

    assert result.average_price == D("99999999999.9999999999999999997")


def test_selection_is_independent_of_process_decimal_context() -> None:
    batches = (
        batch(1, 1, "2", "2", "100"),
        batch(2, 2, "1", "1", "90"),
    )

    with localcontext() as context:
        context.prec = 3
        context.rounding = ROUND_DOWN
        context.Emax = 9
        context.traps[Inexact] = True
        result = select_aggregate_slice(batches, D("0.10"))

    assert result.average_price == D("91.66666666666666666666666667")


@pytest.mark.parametrize(
    ("base_price", "tail_price", "expected"),
    [
        (
            "0.000000000001",
            "0.000000000002",
            D("1.333333333333333333333333333E-12"),
        ),
        (
            "0.000000000000000001",
            "0.000000000000000002",
            D("1.333333333333333333333333333E-18"),
        ),
    ],
)
def test_weighted_average_supports_small_execution_prices_at_28_digits(
    base_price: str,
    tail_price: str,
    expected: D,
) -> None:
    batches = (
        batch(1, 1, "2", "2", base_price),
        batch(2, 2, "1", "1", tail_price),
    )

    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        result = select_aggregate_slice(batches, D("1"))

    assert result.average_price == expected


@pytest.mark.parametrize("share", [D("0"), D("-0.1"), D("1.01"), D("NaN"), D("Infinity")])
def test_rejects_invalid_share(share: D) -> None:
    with pytest.raises((TypeError, ValueError), match="share"):
        select_aggregate_slice((batch(1, 1, "1", "1", "100"),), share)


def test_rejects_non_decimal_and_unbounded_share() -> None:
    batches = (batch(1, 1, "1", "1", "100"),)

    with pytest.raises(TypeError, match="share"):
        select_aggregate_slice(batches, 1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="share"):
        select_aggregate_slice(batches, D("1e-999999"))


@pytest.mark.parametrize(
    "invalid",
    [
        VirtualBatchView(0, 1, D("1"), D("1"), D("100")),
        VirtualBatchView(1, 0, D("1"), D("1"), D("100")),
        VirtualBatchView(1, 1, D("0"), D("0"), D("100")),
        VirtualBatchView(1, 1, D("1"), D("-0.1"), D("100")),
        VirtualBatchView(1, 1, D("1"), D("1.1"), D("100")),
        VirtualBatchView(1, 1, D("1"), D("1"), D("0")),
        VirtualBatchView(1, 1, D("NaN"), D("0"), D("100")),
        VirtualBatchView(1, 1, D("1e999999"), D("0"), D("100")),
    ],
)
def test_rejects_invalid_batch_values(invalid: VirtualBatchView) -> None:
    with pytest.raises((TypeError, ValueError)):
        select_aggregate_slice((invalid,), D("0.1"))


@pytest.mark.parametrize(
    "batches",
    [
        (batch(1, 1, "1", "1", "100"), batch(1, 2, "1", "1", "90")),
        (batch(1, 1, "1", "1", "100"), batch(2, 1, "1", "1", "90")),
    ],
)
def test_rejects_duplicate_batch_ids_or_sequences(
    batches: tuple[VirtualBatchView, ...],
) -> None:
    with pytest.raises(ValueError, match="unique"):
        select_aggregate_slice(batches, D("0.1"))


def test_rejects_empty_or_fully_consumed_ledger() -> None:
    with pytest.raises(ValueError, match="remaining"):
        select_aggregate_slice((), D("0.1"))
    with pytest.raises(ValueError, match="remaining"):
        select_aggregate_slice(
            (batch(1, 1, "1", "0", "100"), batch(2, 2, "1", "0", "90")),
            D("0.1"),
        )


def test_rejects_more_than_31_active_batches_before_sorting() -> None:
    batches = tuple(
        batch(index, index, "1", "1", str(100 + index))
        for index in range(1, 33)
    )

    with pytest.raises(ValueError, match="31 active batches"):
        select_aggregate_slice(batches, D("0.10"))


def test_accepts_31_active_batches_and_ignores_consumed_batches_for_limit() -> None:
    batches = tuple(
        batch(index, index, "1", "1", str(100 + index))
        for index in range(1, 32)
    ) + (batch(32, 32, "1", "0", "132"),)

    result = select_aggregate_slice(batches, D("0.10"))

    assert result.base_batch_id == 1
    assert result.tail_batch_id == 31


def ledger_for_allocation() -> tuple[VirtualBatchView, ...]:
    return (
        batch(1, 1, "2", "0.2", "100"),
        batch(2, 2, "1", "1", "95"),
        batch(3, 3, "1", "1", "90"),
    )


@pytest.mark.parametrize(
    ("filled", "expected_allocations", "tail_remaining", "base_remaining"),
    [
        ("0.4", ((3, D("0.4")),), D("0.6"), D("0.2")),
        ("1", ((3, D("1")),), D("0"), D("0.2")),
        ("1.1", ((3, D("1")), (1, D("0.1"))), D("0"), D("0.1")),
    ],
)
def test_exit_allocates_partial_fills_tail_before_base(
    filled: str,
    expected_allocations: tuple[tuple[int, D], ...],
    tail_remaining: D,
    base_remaining: D,
) -> None:
    batches = ledger_for_allocation()
    aggregate = select_aggregate_slice(batches, D("0.10"))

    updated, allocations = allocate_exit(batches, aggregate, D(filled))

    by_id = {item.id: item for item in updated}
    assert allocations == expected_allocations
    assert by_id[3].remaining_quantity == tail_remaining
    assert by_id[1].remaining_quantity == base_remaining
    assert by_id[2] == batches[1]


def test_full_exit_promotes_the_next_oldest_remaining_batch() -> None:
    batches = ledger_for_allocation()
    aggregate = select_aggregate_slice(batches, D("0.10"))

    updated, allocations = allocate_exit(batches, aggregate, D("1.2"))

    assert allocations == ((3, D("1")), (1, D("0.2")))
    next_aggregate = select_aggregate_slice(updated, D("0.10"))
    assert next_aggregate.base_batch_id == next_aggregate.tail_batch_id == 2
    assert next_aggregate.quantity == D("1")


def test_single_batch_exit_deducts_the_batch_only_once() -> None:
    batches = [batch(7, 1, "3", "1.4", "95")]
    aggregate = select_aggregate_slice(batches, D("0.10"))

    updated, allocations = allocate_exit(batches, aggregate, D("0.4"))

    assert allocations == ((7, D("0.4")),)
    assert updated[0].remaining_quantity == D("1.0")


def test_allocate_returns_tuple_in_original_input_order_without_mutating_input() -> None:
    batches = [
        batch(3, 3, "1", "1", "90"),
        batch(1, 1, "2", "0.2", "100"),
        batch(2, 2, "1", "1", "95"),
    ]
    before = tuple(batches)
    aggregate = select_aggregate_slice(batches, D("0.10"))

    updated, _ = allocate_exit(batches, aggregate, D("1.1"))

    assert isinstance(updated, tuple)
    assert tuple(batches) == before
    assert tuple(item.id for item in updated) == (3, 1, 2)


@pytest.mark.parametrize("trailing_zeros", [100_000, 300_000, 1_000_000])
def test_canonicalizes_long_equal_decimal_inputs_before_fraction_arithmetic(
    monkeypatch: pytest.MonkeyPatch,
    trailing_zeros: int,
) -> None:
    padded_quantity = D("1." + "0" * trailing_zeros)
    padded_base_price = D("100." + "0" * trailing_zeros)
    padded_tail_price = D("90." + "0" * trailing_zeros)
    batches = (
        VirtualBatchView(1, 1, padded_quantity, padded_quantity, padded_base_price),
        VirtualBatchView(2, 2, padded_quantity, padded_quantity, padded_tail_price),
    )
    input_snapshot = tuple(
        (
            item.original_quantity,
            item.remaining_quantity,
            item.average_price,
        )
        for item in batches
    )

    def guarded_fraction(numerator=0, denominator=None):
        if isinstance(numerator, D) and len(numerator.as_tuple().digits) > 63:
            raise AssertionError("non-canonical Decimal reached Fraction arithmetic")
        if denominator is None:
            return ExactFraction(numerator)
        return ExactFraction(numerator, denominator)

    monkeypatch.setattr(ledger_module, "Fraction", guarded_fraction)

    aggregate = select_aggregate_slice(batches, D("0.10"))
    updated, allocations = allocate_exit(batches, aggregate, D("1.1"))

    assert aggregate.base_quantity == D("0.1")
    assert aggregate.tail_quantity == D("1")
    assert allocations == ((2, D("1")), (1, D("0.1")))
    assert updated == (
        VirtualBatchView(1, 1, D("1"), D("0.9"), D("100")),
        VirtualBatchView(2, 2, D("1"), D("0"), D("90")),
    )
    assert all(
        current is original
        for item, snapshot in zip(batches, input_snapshot)
        for current, original in zip(
            (
                item.original_quantity,
                item.remaining_quantity,
                item.average_price,
            ),
            snapshot,
        )
    )


@pytest.mark.parametrize("filled", [D("0"), D("-1"), D("NaN"), D("Infinity")])
def test_rejects_invalid_actual_fill_quantity(filled: D) -> None:
    batches = ledger_for_allocation()
    aggregate = select_aggregate_slice(batches, D("0.10"))

    with pytest.raises((TypeError, ValueError), match="filled_quantity"):
        allocate_exit(batches, aggregate, filled)


def test_rejects_fill_larger_than_selected_slice() -> None:
    batches = ledger_for_allocation()
    aggregate = select_aggregate_slice(batches, D("0.10"))

    with pytest.raises(ValueError, match="exceeds"):
        allocate_exit(batches, aggregate, D("1.200000000000000001"))


@pytest.mark.parametrize(
    "forged",
    [
        AggregateSlice(
            2, 3, D("0.2"), D("1"), D("1.2"),
            D("90.83333333333333333333333333"), D("0.1"),
        ),
        AggregateSlice(
            1, 2, D("0.2"), D("1"), D("1.2"),
            D("95.83333333333333333333333333"), D("0.1"),
        ),
        AggregateSlice(
            1, 3, D("0.2"), D("0.9"), D("1.1"),
            D("91.81818181818181818181818182"), D("0.1"),
        ),
        AggregateSlice(
            1, 3, D("0.2"), D("1"), D("1.1"),
            D("91.66666666666666666666666667"), D("0.1"),
        ),
        AggregateSlice(1, 3, D("0.2"), D("1"), D("1.2"), D("91"), D("0.1")),
    ],
)
def test_rejects_forged_aggregate_slice(forged: AggregateSlice) -> None:
    with pytest.raises((TypeError, ValueError), match="aggregate"):
        allocate_exit(ledger_for_allocation(), forged, D("0.1"))


def test_integer_contract_aggregate_carries_fractional_base_entitlement() -> None:
    batches = (
        batch(1, 1, "7", "7", "100"),
        batch(2, 2, "2", "2", "90"),
    )

    first, first_carry = select_executable_aggregate_slice(
        batches,
        D("0.10"),
        entitlement_carry=D("0"),
        size_step=D("1"),
    )
    second, second_carry = select_executable_aggregate_slice(
        batches,
        D("0.10"),
        entitlement_carry=first_carry,
        size_step=D("1"),
    )

    assert first.base_quantity == D("0")
    assert first.tail_quantity == D("2")
    assert first.quantity == D("2")
    assert first.average_price == D("90")
    assert first_carry == D("0.7")
    assert second.base_quantity == D("1")
    assert second.quantity == D("3")
    assert second_carry == D("0.4")


def test_integer_contract_entitlement_is_exact_over_ten_completed_exits() -> None:
    batches = (
        batch(1, 1, "7", "7", "100"),
        batch(2, 2, "1", "1", "90"),
    )
    carry = D("0")
    authorized = D("0")
    for _ in range(10):
        aggregate, carry = select_executable_aggregate_slice(
            batches,
            D("0.10"),
            entitlement_carry=carry,
            size_step=D("1"),
        )
        authorized += aggregate.base_quantity

    assert authorized == D("7")
    assert carry == D("0")


@pytest.mark.parametrize("carry", [D("-0.1"), D("NaN")])
def test_executable_aggregate_rejects_invalid_entitlement_carry(carry: D) -> None:
    with pytest.raises(ValueError):
        select_executable_aggregate_slice(
            ledger_for_allocation(),
            D("0.10"),
            entitlement_carry=carry,
            size_step=D("1"),
        )


def test_rejects_slice_that_is_stale_against_current_batches() -> None:
    batches = ledger_for_allocation()
    aggregate = select_aggregate_slice(batches, D("0.10"))
    stale_current = (
        batches[0],
        batches[1],
        replace(batches[2], remaining_quantity=D("0.9")),
    )

    with pytest.raises(ValueError, match="aggregate"):
        allocate_exit(stale_current, aggregate, D("0.1"))


def test_rejects_manually_constructed_slice_without_selection_share() -> None:
    aggregate = select_aggregate_slice(ledger_for_allocation(), D("0.10"))
    unbound = replace(aggregate, selection_share=None)

    with pytest.raises(ValueError, match="aggregate"):
        allocate_exit(ledger_for_allocation(), unbound, D("0.1"))


def test_allocate_rejects_self_consistent_slice_with_unauthorized_share() -> None:
    aggregate = select_aggregate_slice(ledger_for_allocation(), D("1"))

    with pytest.raises(ValueError, match="aggregate"):
        allocate_exit(ledger_for_allocation(), aggregate, D("0.1"))


@pytest.mark.parametrize(
    "average_price",
    [
        D("1e-999999"),
        D("1." + "0" * 62 + "1"),
    ],
)
def test_allocate_rejects_unbounded_forged_average_quickly(
    average_price: D,
) -> None:
    aggregate = select_aggregate_slice(ledger_for_allocation(), D("0.10"))
    forged = replace(aggregate, average_price=average_price)

    with pytest.raises(ValueError, match="aggregate average_price"):
        allocate_exit(ledger_for_allocation(), forged, D("0.1"))


def test_rejects_stale_capped_base_slice_after_base_remainder_increases() -> None:
    previous = (
        batch(1, 1, "2", "0.1", "100"),
        batch(2, 2, "1", "1", "90"),
    )
    aggregate = select_aggregate_slice(previous, D("0.10"))
    current = (
        replace(previous[0], remaining_quantity=D("0.2")),
        previous[1],
    )

    with pytest.raises(ValueError, match="aggregate"):
        allocate_exit(current, aggregate, D("0.1"))
