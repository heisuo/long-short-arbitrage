from __future__ import annotations

from decimal import Decimal as D
from decimal import localcontext
from fractions import Fraction

import pytest

import app.domain.execution.pricing as pricing
from app.domain.execution.pricing import (
    contracts_for_margin,
    floor_to_step,
    round_trigger_price,
    validated_execution_decimal,
    validated_trigger_candidate,
)


DOMAIN_MIN = D("0.000000000000000001")
DOMAIN_MAX = D("999999999999999999.999999999999999999")
TRIGGER_CANDIDATE_MIN = D("0.00000000000000000000000000000000000001")
TRIGGER_CANDIDATE_MAX = D(
    "9999999999999999999.99999999999999999999999999999999999999"
)
OUT_OF_DOMAIN_FINITE_VALUES = [
    pytest.param(D("1000000000000000000"), id="nineteen-integer-digits"),
    pytest.param(D("0.0000000000000000001"), id="nineteen-fractional-places"),
    pytest.param(D("1.0000000000000000001"), id="nineteen-place-fraction"),
    pytest.param(D("1e4300"), id="huge-positive-exponent"),
    pytest.param(D("1e-4300"), id="huge-negative-exponent"),
    pytest.param(D((0, (9,) * 5000, 0)), id="huge-coefficient"),
]


def test_public_execution_decimal_validator_canonicalizes_positive_value() -> None:
    assert validated_execution_decimal("amount", D("1.2300")) == D("1.23")


@pytest.mark.parametrize(
    "invalid",
    [
        1,
        D("NaN"),
        D("Infinity"),
        D("0"),
        D("-1"),
        D("1.0000000000000000001"),
    ],
)
def test_public_execution_decimal_validator_preserves_strict_contract(
    invalid: object,
) -> None:
    with pytest.raises((TypeError, ValueError)):
        validated_execution_decimal("amount", invalid)  # type: ignore[arg-type]


def test_trigger_candidate_validator_accepts_wider_derived_boundaries() -> None:
    assert (
        validated_trigger_candidate("candidate", TRIGGER_CANDIDATE_MIN)
        == TRIGGER_CANDIDATE_MIN
    )
    assert (
        validated_trigger_candidate("candidate", TRIGGER_CANDIDATE_MAX)
        == TRIGGER_CANDIDATE_MAX
    )


@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(D("10000000000000000000"), id="twenty-integer-digits"),
        pytest.param(
            D("0.000000000000000000000000000000000000001"),
            id="thirty-nine-fractional-places",
        ),
        pytest.param(D("1e4300"), id="huge-positive-exponent"),
        pytest.param(D("1e-4300"), id="huge-negative-exponent"),
        pytest.param(D((0, (9,) * 5000, 0)), id="huge-coefficient"),
        pytest.param(
            D((0, (1,) + (0,) * 57, -57)),
            id="oversized-noncanonical-coefficient",
        ),
    ],
)
def test_trigger_candidate_validator_rejects_values_outside_bounded_domain(
    invalid: D,
) -> None:
    with pytest.raises(ValueError, match="candidate.*trigger candidate domain"):
        validated_trigger_candidate("candidate", invalid)


def test_contracts_round_to_nearest_step_without_crossing_half_step() -> None:
    quantity = contracts_for_margin(
        margin=D("2.5"),
        leverage=D("20"),
        price=D("12.34"),
        quanto_multiplier=D("0.01"),
        size_step=D("1"),
        size_min=D("1"),
        size_max=D("100000"),
    )

    assert quantity == D("405")


@pytest.mark.parametrize(
    ("margin", "expected"),
    [
        (D("1.49"), D("1")),
        (D("1.50"), D("2")),
        (D("1.51"), D("2")),
        (D("2.50"), D("3")),
    ],
)
def test_contracts_use_decimal_round_half_up_at_size_step_midpoints(
    margin: D, expected: D
) -> None:
    assert contracts_for_margin(
        margin=margin,
        leverage=D("1"),
        price=D("1"),
        quanto_multiplier=D("1"),
        size_step=D("1"),
        size_min=D("1"),
        size_max=None,
    ) == expected


def test_contracts_support_fractional_size_steps() -> None:
    quantity = contracts_for_margin(
        D("1"), D("3"), D("2"), D("0.5"), D("0.25"), D("0.25"), None
    )

    assert quantity == D("3.00")


def test_contracts_floor_non_step_maximum_to_executable_quantity() -> None:
    assert contracts_for_margin(
        D("10"), D("10"), D("1"), D("1"), D("0.3"), D("1.1"), D("2.45")
    ) == D("2.4")


@pytest.mark.parametrize(
    ("size_min", "size_max"),
    [
        (D("1.1"), D("1.0")),
        (D("1.1"), D("1.15")),
    ],
)
def test_contracts_reject_maximum_that_cannot_reach_minimum(
    size_min: D, size_max: D
) -> None:
    with pytest.raises(ValueError, match="maximum.*minimum"):
        contracts_for_margin(
            D("10"), D("10"), D("1"), D("1"), D("0.3"), size_min, size_max
        )


def test_contracts_reject_order_below_minimum() -> None:
    with pytest.raises(ValueError, match="minimum"):
        contracts_for_margin(
            D("0.01"), D("1"), D("100"), D("1"), D("1"), D("1"), D("1000")
        )


@pytest.mark.parametrize(
    "field",
    ["margin", "leverage", "price", "quanto_multiplier", "size_step", "size_min"],
)
@pytest.mark.parametrize("invalid", [D("0"), D("-0.01")])
def test_contracts_reject_all_non_positive_required_inputs(field: str, invalid: D) -> None:
    values = {
        "margin": D("1"),
        "leverage": D("2"),
        "price": D("3"),
        "quanto_multiplier": D("0.1"),
        "size_step": D("0.25"),
        "size_min": D("0.25"),
    }
    values[field] = invalid

    with pytest.raises(ValueError, match="positive"):
        contracts_for_margin(**values, size_max=None)


@pytest.mark.parametrize("invalid", [D("0"), D("-1")])
def test_contracts_reject_non_positive_maximum(invalid: D) -> None:
    with pytest.raises(ValueError, match="positive"):
        contracts_for_margin(
            D("1"), D("2"), D("3"), D("0.1"), D("0.25"), D("0.25"), invalid
        )


@pytest.mark.parametrize("invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity")])
@pytest.mark.parametrize(
    "field",
    ["margin", "leverage", "price", "quanto_multiplier", "size_step", "size_min", "size_max"],
)
def test_contracts_reject_non_finite_inputs(field: str, invalid: D) -> None:
    values = {
        "margin": D("1"),
        "leverage": D("2"),
        "price": D("3"),
        "quanto_multiplier": D("0.1"),
        "size_step": D("0.25"),
        "size_min": D("0.25"),
        "size_max": D("10"),
    }
    values[field] = invalid

    with pytest.raises(ValueError, match="finite"):
        contracts_for_margin(**values)


@pytest.mark.parametrize(
    "field",
    ["margin", "leverage", "price", "quanto_multiplier", "size_step", "size_min", "size_max"],
)
@pytest.mark.parametrize("invalid", OUT_OF_DOMAIN_FINITE_VALUES)
def test_contracts_reject_out_of_execution_domain_before_arithmetic(
    field: str, invalid: D
) -> None:
    values = {
        "margin": D("1"),
        "leverage": D("2"),
        "price": D("3"),
        "quanto_multiplier": D("0.1"),
        "size_step": D("0.25"),
        "size_min": D("0.25"),
        "size_max": D("10"),
    }
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*decimal domain"):
        contracts_for_margin(**values)


def test_contracts_accept_semantically_insignificant_huge_trailing_zeros() -> None:
    one_with_many_trailing_zeros = D((0, (1,) + (0,) * 5000, -5000))

    assert contracts_for_margin(
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
        one_with_many_trailing_zeros,
    ) == D("1")


def test_contracts_reject_quantity_beyond_execution_domain_without_maximum() -> None:
    with pytest.raises(ValueError, match="quantity.*decimal domain"):
        contracts_for_margin(
            margin=DOMAIN_MAX,
            leverage=DOMAIN_MAX,
            price=DOMAIN_MIN,
            quanto_multiplier=DOMAIN_MIN,
            size_step=DOMAIN_MIN,
            size_min=DOMAIN_MIN,
            size_max=None,
        )


def test_contracts_accept_exactly_maximum_representable_grid_quantity() -> None:
    assert contracts_for_margin(
        margin=DOMAIN_MAX,
        leverage=D("1"),
        price=D("1"),
        quanto_multiplier=D("1"),
        size_step=DOMAIN_MIN,
        size_min=DOMAIN_MIN,
        size_max=None,
    ) == DOMAIN_MAX


@pytest.mark.parametrize(
    "kwargs",
    [
        {
            "margin": D("2.5"),
            "leverage": D("20"),
            "price": D("12.34"),
            "quanto_multiplier": D("0.01"),
            "size_step": D("1"),
            "size_min": D("1"),
            "size_max": D("100000"),
        },
        {
            "margin": D("1"),
            "leverage": D("3"),
            "price": D("2"),
            "quanto_multiplier": D("0.5"),
            "size_step": D("0.25"),
            "size_min": D("0.25"),
            "size_max": None,
        },
        {
            "margin": D("10"),
            "leverage": D("10"),
            "price": D("1"),
            "quanto_multiplier": D("1"),
            "size_step": D("0.3"),
            "size_min": D("1.1"),
            "size_max": D("2.45"),
        },
        {
            "margin": D("0.731"),
            "leverage": D("7"),
            "price": D("3.17"),
            "quanto_multiplier": D("0.11"),
            "size_step": D("0.07"),
            "size_min": D("0.14"),
            "size_max": D("99"),
        },
    ],
)
def test_contracts_return_the_nearest_executable_grid_point(
    kwargs: dict[str, D | None],
) -> None:
    quantity = contracts_for_margin(**kwargs)  # type: ignore[arg-type]
    quantity_fraction = Fraction(quantity)
    step = Fraction(kwargs["size_step"])
    budget = Fraction(kwargs["margin"]) * Fraction(kwargs["leverage"])
    unit_cost = Fraction(kwargs["price"]) * Fraction(kwargs["quanto_multiplier"])
    maximum = kwargs["size_max"]

    assert quantity_fraction % step == 0
    assert quantity_fraction >= Fraction(kwargs["size_min"])
    target_quantity = budget / unit_cost
    distance = abs(quantity_fraction - target_quantity)
    previous_quantity = quantity_fraction - step
    if previous_quantity >= Fraction(kwargs["size_min"]):
        assert distance <= abs(previous_quantity - target_quantity)

    next_quantity = quantity_fraction + step
    if maximum is None or next_quantity <= Fraction(maximum):
        assert distance <= abs(next_quantity - target_quantity)


def test_floor_to_step_is_exact_under_low_decimal_precision() -> None:
    with localcontext() as context:
        context.prec = 1
        result = floor_to_step(D("123456789.987654321"), D("0.000000003"))

    assert result == D("123456789.987654321")


@pytest.mark.parametrize(
    ("value", "step"),
    [
        (D("0"), D("1")),
        (D("-1"), D("1")),
        (D("1"), D("0")),
        (D("1"), D("-1")),
    ],
)
def test_floor_to_step_rejects_non_positive_inputs(value: D, step: D) -> None:
    with pytest.raises(ValueError, match="positive"):
        floor_to_step(value, step)


@pytest.mark.parametrize("invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity")])
@pytest.mark.parametrize("field", ["value", "step"])
def test_floor_to_step_rejects_non_finite_inputs(field: str, invalid: D) -> None:
    values = {"value": D("1"), "step": D("0.1")}
    values[field] = invalid

    with pytest.raises(ValueError, match="finite"):
        floor_to_step(**values)


@pytest.mark.parametrize("field", ["value", "step"])
@pytest.mark.parametrize("invalid", OUT_OF_DOMAIN_FINITE_VALUES)
def test_floor_to_step_rejects_out_of_execution_domain(field: str, invalid: D) -> None:
    values = {"value": D("1"), "step": D("0.1")}
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*decimal domain"):
        floor_to_step(**values)


def test_floor_to_step_accepts_execution_domain_boundaries() -> None:
    assert floor_to_step(DOMAIN_MIN, DOMAIN_MIN) == DOMAIN_MIN
    assert floor_to_step(DOMAIN_MAX, DOMAIN_MIN) == DOMAIN_MAX


def test_floor_to_step_accepts_insignificant_trailing_zeros() -> None:
    one_with_many_trailing_zeros = D((0, (1,) + (0,) * 5000, -5000))

    assert floor_to_step(one_with_many_trailing_zeros, D("1.0000")) == D("1")


def test_contracts_are_exact_under_low_decimal_precision() -> None:
    with localcontext() as context:
        context.prec = 1
        quantity = contracts_for_margin(
            D("123456789.123456789"),
            D("37"),
            D("0.123456789123456789"),
            D("0.000001"),
            D("0.00000001"),
            D("0.00000001"),
            DOMAIN_MAX,
        )

    expected = D("37000000000000000.00000000")
    assert quantity == expected

    with localcontext() as context:
        context.prec = 80
        assert quantity * D("0.123456789123456789") * D("0.000001") <= (
            D("123456789.123456789") * D("37")
        )


def test_trigger_rounding_is_direction_sensitive() -> None:
    assert round_trigger_price(D("1.23456"), D("0.001"), rule="gte") == D("1.235")
    assert round_trigger_price(D("1.23456"), D("0.001"), rule="lte") == D("1.234")


@pytest.mark.parametrize(
    ("candidate", "rule", "expected"),
    [
        (D("1.004999999999999998995"), "gte", D("1.005")),
        (D("0.994999999999999999005"), "lte", D("0.994")),
    ],
)
def test_trigger_rounding_accepts_exact_replenishment_candidates(
    candidate: D, rule: str, expected: D
) -> None:
    with localcontext() as context:
        context.prec = 1
        result = round_trigger_price(candidate, D("0.001"), rule=rule)

    assert result == expected


@pytest.mark.parametrize("rule", ["gte", "lte"])
def test_trigger_price_on_exact_tick_does_not_move(rule: str) -> None:
    assert round_trigger_price(D("1.235"), D("0.001"), rule=rule) == D("1.235")


def test_lte_trigger_rejects_price_below_one_tick_instead_of_returning_zero() -> None:
    with pytest.raises(ValueError, match="below one tick|zero trigger"):
        round_trigger_price(D("0.09"), D("0.1"), rule="lte")

    assert round_trigger_price(D("0.09"), D("0.1"), rule="gte") == D("0.1")


def test_lte_trigger_accepts_price_equal_to_one_tick() -> None:
    assert round_trigger_price(D("0.1"), D("0.1"), rule="lte") == D("0.1")


def test_gte_trigger_rejects_grid_rounding_beyond_execution_domain() -> None:
    with pytest.raises(ValueError, match="trigger_price.*decimal domain"):
        round_trigger_price(DOMAIN_MAX, D("1"), rule="gte")


def test_trigger_rounding_accepts_maximum_representable_grid_value() -> None:
    assert round_trigger_price(DOMAIN_MAX, DOMAIN_MIN, rule="gte") == DOMAIN_MAX
    assert round_trigger_price(DOMAIN_MAX, DOMAIN_MIN, rule="lte") == DOMAIN_MAX


def test_lte_trigger_at_domain_ceiling_stays_on_representable_grid() -> None:
    assert round_trigger_price(DOMAIN_MAX, D("1"), rule="lte") == D(
        "999999999999999999"
    )


def test_trigger_rounding_supports_non_power_of_ten_ticks() -> None:
    assert round_trigger_price(D("1.13"), D("0.05"), rule="gte") == D("1.15")
    assert round_trigger_price(D("1.13"), D("0.05"), rule="lte") == D("1.10")


@pytest.mark.parametrize("rule", ["greater", "less", "", None])
def test_trigger_rounding_rejects_unknown_rules(rule: object) -> None:
    with pytest.raises(ValueError, match="rule"):
        round_trigger_price(D("1"), D("0.1"), rule=rule)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("price", "tick"),
    [
        (D("0"), D("0.1")),
        (D("-1"), D("0.1")),
        (D("1"), D("0")),
        (D("1"), D("-0.1")),
    ],
)
def test_trigger_rounding_rejects_non_positive_inputs(price: D, tick: D) -> None:
    with pytest.raises(ValueError, match="positive"):
        round_trigger_price(price, tick, rule="gte")


@pytest.mark.parametrize("invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity")])
@pytest.mark.parametrize("field", ["price", "tick"])
def test_trigger_rounding_rejects_non_finite_inputs(field: str, invalid: D) -> None:
    values = {"price": D("1"), "tick": D("0.1")}
    values[field] = invalid

    with pytest.raises(ValueError, match="finite"):
        round_trigger_price(**values, rule="gte")


@pytest.mark.parametrize("invalid", OUT_OF_DOMAIN_FINITE_VALUES)
def test_trigger_rounding_keeps_tick_in_execution_decimal_domain(invalid: D) -> None:
    with pytest.raises(ValueError, match="tick.*decimal domain"):
        round_trigger_price(D("1"), invalid, rule="gte")


@pytest.mark.parametrize(
    "invalid",
    [
        D("10000000000000000000"),
        D("0.000000000000000000000000000000000000001"),
        D("1e4300"),
        D("1e-4300"),
        D((0, (9,) * 5000, 0)),
    ],
)
def test_trigger_rounding_rejects_price_outside_trigger_candidate_domain(
    invalid: D,
) -> None:
    with pytest.raises(ValueError, match="price.*trigger candidate domain"):
        round_trigger_price(invalid, D("0.1"), rule="gte")


def test_trigger_rounding_rejects_candidate_whose_rounded_result_cannot_persist(
) -> None:
    with pytest.raises(ValueError, match="trigger_price.*execution decimal domain"):
        round_trigger_price(TRIGGER_CANDIDATE_MAX, D("1"), rule="gte")


@pytest.mark.parametrize(
    "invalid",
    [D("1e4300"), D("1e-4300"), D((0, (9,) * 5000, 0))],
)
def test_trigger_rounding_rejects_pathological_candidate_before_fraction(
    monkeypatch: pytest.MonkeyPatch,
    invalid: D,
) -> None:
    def fail_fraction(*args: object, **kwargs: object) -> Fraction:
        raise AssertionError("Fraction must not receive an invalid candidate")

    monkeypatch.setattr(pricing, "Fraction", fail_fraction)

    with pytest.raises(ValueError, match="price.*trigger candidate domain"):
        pricing.round_trigger_price(invalid, D("0.1"), rule="gte")


def test_trigger_rounding_accepts_execution_domain_boundaries() -> None:
    assert round_trigger_price(DOMAIN_MIN, DOMAIN_MIN, rule="lte") == DOMAIN_MIN
    assert round_trigger_price(DOMAIN_MAX, DOMAIN_MIN, rule="lte") == DOMAIN_MAX


def test_trigger_rounding_is_exact_under_low_decimal_precision() -> None:
    with localcontext() as context:
        context.prec = 1
        rounded_up = round_trigger_price(
            D("123456789.1234567891"), D("0.0000000003"), rule="gte"
        )
        rounded_down = round_trigger_price(
            D("123456789.1234567891"), D("0.0000000003"), rule="lte"
        )

    assert rounded_up == D("123456789.1234567893")
    assert rounded_down == D("123456789.1234567890")
