from decimal import Decimal

import pytest

from app.domain.execution.cross_aggregate import (
    dynamic_total_layer_count,
    plan_cross_aggregate,
)
from app.domain.execution.types import Side


def D(value: str) -> Decimal:
    return Decimal(value)


def test_nineteen_target_contracts_at_ten_layers_aggregates_one():
    result = plan_cross_aggregate(
        initiator_side=Side.SHORT,
        initiator_reference_quantity=D("26"),
        initiator_reference_price=D("113"),
        opposite_reference_quantity=D("19"),
        opposite_reference_price=D("156"),
        target_layer_count=10,
        size_step=D("1"),
    )

    assert result.selection_share == D("0.05")
    assert result.raw_aggregate_quantity == D("0.95")
    assert result.aggregate_quantity == D("1")
    assert result.net_quantity == D("25")


def test_half_up_rounding_applies_to_aggregate_steps():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("100"),
        opposite_reference_quantity=D("12"),
        opposite_reference_price=D("90"),
        target_layer_count=4,
        size_step=D("1"),
    )

    assert result.raw_aggregate_quantity == D("1.5")
    assert result.aggregate_quantity == D("2")


def test_minimum_one_step_applies():
    result = plan_cross_aggregate(
        initiator_side=Side.SHORT,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_quantity=D("1"),
        opposite_reference_price=D("100"),
        target_layer_count=31,
        size_step=D("1"),
    )

    assert result.aggregate_quantity == D("1")


def test_source_quantity_is_independent_of_source_layer_count():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_quantity=D("19"),
        opposite_reference_price=D("100"),
        target_layer_count=2,
        size_step=D("1"),
    )

    assert result.initiator_quantity == D("24")
    assert result.aggregate_quantity == D("5")


def test_single_losing_target_base_uses_half_of_its_full_reference():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_quantity=D("5"),
        opposite_reference_price=D("100"),
        target_layer_count=1,
        size_step=D("1"),
    )

    assert result.selection_share == D("0.5")
    assert result.raw_aggregate_quantity == D("2.5")
    assert result.aggregate_quantity == D("3")


@pytest.mark.parametrize("target_layer_count", [0, 32, True])
def test_target_layer_count_must_be_an_integer_from_one_to_thirty_one(
    target_layer_count,
):
    with pytest.raises((TypeError, ValueError)):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("24"),
            initiator_reference_price=D("300"),
            opposite_reference_quantity=D("19"),
            opposite_reference_price=D("100"),
            target_layer_count=target_layer_count,
            size_step=D("1"),
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("initiator_reference_quantity", D("0")),
        ("initiator_reference_price", D("0")),
        ("opposite_reference_quantity", D("0")),
        ("opposite_reference_price", D("0")),
        ("size_step", D("0")),
    ],
)
def test_inputs_must_be_positive_execution_decimals(field: str, value: Decimal):
    arguments = {
        "initiator_side": Side.LONG,
        "initiator_reference_quantity": D("24"),
        "initiator_reference_price": D("300"),
        "opposite_reference_quantity": D("19"),
        "opposite_reference_price": D("100"),
        "target_layer_count": 2,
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
            opposite_reference_quantity=D("19"),
            opposite_reference_price=D("100"),
            target_layer_count=2,
            size_step=D("1"),
        )


def test_nonpositive_signed_virtual_price_is_rejected():
    with pytest.raises(ValueError, match="virtual price"):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("24"),
            initiator_reference_price=D("10"),
            opposite_reference_quantity=D("19"),
            opposite_reference_price=D("300"),
            target_layer_count=2,
            size_step=D("1"),
        )


def test_aggregate_quantity_must_leave_positive_net_quantity():
    with pytest.raises(ValueError, match="positive net"):
        plan_cross_aggregate(
            initiator_side=Side.LONG,
            initiator_reference_quantity=D("1"),
            initiator_reference_price=D("100"),
            opposite_reference_quantity=D("19"),
            opposite_reference_price=D("10"),
            target_layer_count=2,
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
