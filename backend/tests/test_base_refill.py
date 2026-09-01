from decimal import Decimal

import pytest

from app.domain.execution.base_refill import plan_base_refill, rebuild_reference
from app.domain.execution.types import Side


def D(value: str) -> Decimal:
    return Decimal(value)


def test_long_two_remaining_arms_twenty_two_at_anchor():
    plan = plan_base_refill(
        Side.LONG, D("24"), D("2"), D("100"), D("90"), D("1")
    )

    assert plan is not None
    assert plan.quantity == D("22")
    assert plan.trigger_price == D("100")
    assert plan.trigger_direction == "rise_to_or_above"
    assert plan.market_already_crossed is False


def test_short_refill_is_planned_only_on_the_losing_side_of_the_anchor():
    eligible = plan_base_refill(
        Side.SHORT, D("24"), D("8"), D("100"), D("110"), D("1")
    )
    profitable = plan_base_refill(
        Side.SHORT, D("24"), D("8"), D("100"), D("99"), D("1")
    )

    assert eligible is not None and eligible.quantity == D("16")
    assert eligible.trigger_direction == "fall_to_or_below"
    assert eligible.market_already_crossed is False
    assert profitable is None


def test_long_refill_is_not_planned_after_price_crosses_to_profit():
    assert (
        plan_base_refill(
            Side.LONG, D("24"), D("8"), D("100"), D("101"), D("1")
        )
        is None
    )


@pytest.mark.parametrize(
    ("side", "market"),
    [(Side.LONG, "100"), (Side.SHORT, "100")],
)
def test_refill_is_still_allowed_exactly_at_the_anchor(side: Side, market: str):
    plan = plan_base_refill(
        side, D("24"), D("8"), D("100"), D(market), D("1")
    )

    assert plan is not None
    assert plan.quantity == D("16")


def test_full_reference_has_no_refill_plan():
    assert (
        plan_base_refill(
            Side.LONG, D("24"), D("24"), D("100"), D("90"), D("1")
        )
        is None
    )


def test_confirmed_fill_uses_actual_vwap_and_excludes_fees():
    rebuilt = rebuild_reference(D("2"), D("100"), D("22"), D("100.05"))

    assert rebuilt.quantity == D("24")
    assert rebuilt.average_price == D("100.045833333333333333")


def test_partial_fills_rebuild_the_current_reference_repeatedly():
    first = rebuild_reference(D("2"), D("100"), D("10"), D("100.1"))
    second = rebuild_reference(
        first.quantity, first.average_price, D("12"), D("99.9")
    )

    assert first.quantity == D("12")
    assert first.average_price == D("100.083333333333333333")
    assert second.quantity == D("24")
    assert second.average_price == D("99.991666666666666666")


@pytest.mark.parametrize(
    ("reference", "remaining", "step"),
    [("24.5", "2", "1"), ("24", "2.5", "1"), ("24", "2", "0.3")],
)
def test_reference_remaining_and_deficit_must_be_step_aligned(
    reference: str, remaining: str, step: str
):
    with pytest.raises(ValueError, match="aligned"):
        plan_base_refill(
            Side.LONG, D(reference), D(remaining), D("100"), D("90"), D(step)
        )


def test_remaining_cannot_exceed_fixed_reference():
    with pytest.raises(ValueError, match="remaining"):
        plan_base_refill(
            Side.LONG, D("24"), D("25"), D("100"), D("90"), D("1")
        )


@pytest.mark.parametrize("invalid", [0, D("NaN"), D("-1")])
def test_refill_inputs_reject_non_decimal_or_invalid_values(invalid):
    with pytest.raises((TypeError, ValueError)):
        plan_base_refill(
            Side.LONG, invalid, D("2"), D("100"), D("90"), D("1")
        )
