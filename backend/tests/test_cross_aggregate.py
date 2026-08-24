from decimal import Decimal

import pytest

from app.domain.execution.cross_aggregate import (
    dynamic_total_layer_count,
    plan_cross_aggregate,
)
from app.domain.execution.types import Side


def D(value: str) -> Decimal:
    return Decimal(value)


def test_twenty_four_contracts_at_fifty_percent_aggregates_eight():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_price=D("100"),
        total_layer_count=1,
        size_step=D("1"),
    )

    assert result.selection_share == D("0.5")
    assert result.aggregate_quantity == D("8")
    assert result.net_quantity == D("16")
    assert result.virtual_price == D("400")


def test_two_opposite_layers_rounds_four_point_eight_to_five():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("100"),
        opposite_reference_price=D("90"),
        total_layer_count=2,
        size_step=D("1"),
    )

    assert result.selection_share == D("0.25")
    assert result.raw_aggregate_quantity == D("4.8")
    assert result.aggregate_quantity == D("5")
    assert result.net_quantity == D("19")


def test_short_virtual_price_uses_signed_open_values():
    result = plan_cross_aggregate(
        initiator_side=Side.SHORT,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_price=D("100"),
        total_layer_count=1,
        size_step=D("1"),
    )

    assert result.aggregate_quantity == D("8")
    assert result.net_quantity == D("16")
    assert result.virtual_price == D("400")


@pytest.mark.parametrize(
    ("total_layer_count", "expected_quantity"),
    [(1, "8"), (2, "5"), (5, "2"), (10, "1"), (30, "1"), (60, "1")],
)
def test_layer_decay_rounds_half_up_with_one_contract_minimum(
    total_layer_count: int,
    expected_quantity: str,
):
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_price=D("100"),
        total_layer_count=total_layer_count,
        size_step=D("1"),
    )

    assert result.aggregate_quantity == D(expected_quantity)


def test_plan_has_no_current_remaining_input_and_keeps_fixed_reference_quantity():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_price=D("100"),
        total_layer_count=1,
        size_step=D("1"),
    )

    assert result.initiator_quantity == D("24")
    assert result.aggregate_quantity == D("8")


@pytest.mark.parametrize("total_layer_count", [0, 61, True])
def test_total_layer_count_must_be_an_integer_from_one_to_sixty(
    total_layer_count,
):
    with pytest.raises((TypeError, ValueError)):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("24"),
            initiator_reference_price=D("300"),
            opposite_reference_price=D("100"),
            total_layer_count=total_layer_count,
            size_step=D("1"),
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("initiator_reference_quantity", D("0")),
        ("initiator_reference_price", D("0")),
        ("opposite_reference_price", D("0")),
        ("size_step", D("0")),
    ],
)
def test_inputs_must_be_positive_execution_decimals(field: str, value: Decimal):
    arguments = {
        "initiator_side": Side.LONG,
        "initiator_reference_quantity": D("24"),
        "initiator_reference_price": D("300"),
        "opposite_reference_price": D("100"),
        "total_layer_count": 1,
        "size_step": D("1"),
    }
    arguments[field] = value

    with pytest.raises(ValueError):
        plan_cross_aggregate(**arguments)


def test_reference_quantity_must_be_aligned_to_size_step():
    with pytest.raises(ValueError, match="aligned"):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("24.5"),
            initiator_reference_price=D("300"),
            opposite_reference_price=D("100"),
            total_layer_count=1,
            size_step=D("1"),
        )


def test_nonpositive_signed_virtual_price_is_rejected():
    with pytest.raises(ValueError, match="virtual price"):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("24"),
            initiator_reference_price=D("100"),
            opposite_reference_price=D("300"),
            total_layer_count=1,
            size_step=D("1"),
        )


@pytest.mark.parametrize(
    ("long_layers", "short_layers", "expected"),
    [(0, 0, 0), (0, 1, 1), (1, 1, 2), (2, 3, 5), (30, 30, 60)],
)
def test_dynamic_total_layer_count_sums_both_sides(
    long_layers: int, short_layers: int, expected: int
):
    assert dynamic_total_layer_count(long_layers, short_layers) == expected


@pytest.mark.parametrize("layers", [-1, 31, True])
def test_dynamic_side_layer_count_is_bounded(layers):
    with pytest.raises((TypeError, ValueError)):
        dynamic_total_layer_count(layers, 0)
