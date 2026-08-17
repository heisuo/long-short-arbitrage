from __future__ import annotations

from dataclasses import FrozenInstanceError
from decimal import Decimal as D
from decimal import localcontext
from fractions import Fraction
from random import Random

import pytest

from app.domain.execution.risk import BudgetDecision, MmrAction, evaluate_budget, evaluate_mmr


AMOUNT_MAX = D("999999999999999999.999999999999999999")


@pytest.mark.parametrize(
    ("mmr", "action"),
    [
        ("250.00000001", MmrAction.NORMAL),
        ("250", MmrAction.WARN),
        ("200.00000001", MmrAction.WARN),
        ("200", MmrAction.STOP_ADDS),
        ("150.00000001", MmrAction.STOP_ADDS),
        ("150", MmrAction.PAUSE),
        ("120.00000001", MmrAction.PAUSE),
        ("120", MmrAction.CRITICAL),
        ("0.00000001", MmrAction.CRITICAL),
    ],
)
def test_mmr_thresholds_include_each_boundary_and_one_storage_epsilon_above(
    mmr: str, action: MmrAction
) -> None:
    assert evaluate_mmr(D(mmr)) is action


@pytest.mark.parametrize("invalid", [D("0"), D("-0"), D("-1")])
def test_mmr_rejects_nonpositive_values(invalid: D) -> None:
    with pytest.raises(ValueError, match="mmr must be positive"):
        evaluate_mmr(invalid)


@pytest.mark.parametrize("invalid", [1, "250", True, None])
def test_mmr_requires_decimal_input(invalid: object) -> None:
    with pytest.raises(TypeError, match="mmr must be a Decimal"):
        evaluate_mmr(invalid)  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity")])
def test_mmr_rejects_nonfinite_values(invalid: D) -> None:
    with pytest.raises(ValueError, match="mmr must be finite"):
        evaluate_mmr(invalid)


@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(D("10000000000"), id="eleven-integer-digits"),
        pytest.param(D("1.000000001"), id="nine-fractional-digits"),
        pytest.param(D("1e999999"), id="huge-positive-exponent"),
        pytest.param(D("1e-999999"), id="huge-negative-exponent"),
        pytest.param(D((0, (9,) * 5000, 0)), id="huge-coefficient"),
    ],
)
def test_mmr_rejects_values_outside_persisted_decimal_18_8_domain(invalid: D) -> None:
    with pytest.raises(ValueError, match="mmr exceeds decimal domain"):
        evaluate_mmr(invalid)


def test_budget_reserves_fee_and_twenty_percent_buffer() -> None:
    result = evaluate_budget(
        equity=D("300"),
        budget_rate=D("70"),
        current_margin=D("190"),
        next_margin=D("10"),
        estimated_fee=D("1"),
        buffer_rate=D("20"),
    )

    assert result == BudgetDecision(True, D("210"), D("203.2"))


def test_budget_allows_exact_equality() -> None:
    result = evaluate_budget(
        equity=D("100"),
        budget_rate=D("70"),
        current_margin=D("58"),
        next_margin=D("10"),
        estimated_fee=D("0"),
        buffer_rate=D("20"),
    )

    assert result == BudgetDecision(True, D("70"), D("70"))


def test_budget_accepts_closed_upper_rate_boundaries() -> None:
    result = evaluate_budget(
        equity=D("10"),
        budget_rate=D("100"),
        current_margin=D("0"),
        next_margin=D("5"),
        estimated_fee=D("0"),
        buffer_rate=D("100"),
    )

    assert result == BudgetDecision(True, D("10"), D("10"))


def test_budget_outputs_fit_the_full_decimal_36_18_boundary() -> None:
    result = evaluate_budget(
        equity=AMOUNT_MAX,
        budget_rate=D("100"),
        current_margin=AMOUNT_MAX,
        next_margin=D("0"),
        estimated_fee=D("0"),
        buffer_rate=D("0"),
    )

    assert result == BudgetDecision(True, AMOUNT_MAX, AMOUNT_MAX)


def test_budget_denies_one_storage_epsilon_over_limit() -> None:
    result = evaluate_budget(
        equity=D("100"),
        budget_rate=D("70"),
        current_margin=D("70"),
        next_margin=D("0.000000000000000001"),
        estimated_fee=D("0"),
        buffer_rate=D("0"),
    )

    assert result == BudgetDecision(
        False, D("70"), D("70.000000000000000001")
    )


def test_budget_returns_exact_values_used_for_the_decision() -> None:
    result = evaluate_budget(
        equity=D("1.000000000000000001"),
        budget_rate=D("33.33333333"),
        current_margin=D("0.333333333300000001"),
        next_margin=D("0"),
        estimated_fee=D("0"),
        buffer_rate=D("0"),
    )

    assert result.allowed is False
    assert result.budget == D("0.3333333333000000003333333333")
    assert result.required == D("0.333333333300000001")
    assert result.allowed == (result.required <= result.budget)


def test_budget_keeps_exact_derived_fractional_digits_beyond_money_scale() -> None:
    result = evaluate_budget(
        equity=D("1.000000000000000001"),
        budget_rate=D("33.33333333"),
        current_margin=D("0"),
        next_margin=D("0.000000000000000001"),
        estimated_fee=D("0"),
        buffer_rate=D("0.00000001"),
    )

    assert result.budget == D("0.3333333333000000003333333333")
    assert result.required == D("0.0000000000000000010000000001")
    assert result.allowed is True
    assert result.allowed == (result.required <= result.budget)


def test_budget_near_equality_never_contradicts_returned_values() -> None:
    result = evaluate_budget(
        equity=D("1.000000000000000005"),
        budget_rate=D("50"),
        current_margin=D("0.5"),
        next_margin=D("0.000000000000000001"),
        estimated_fee=D("0"),
        buffer_rate=D("140"),
    )

    assert result.budget == D("0.5000000000000000025")
    assert result.required == D("0.5000000000000000024")
    assert result.allowed is True
    assert result.allowed == (result.required <= result.budget)


def test_budget_calculation_does_not_depend_on_decimal_context() -> None:
    kwargs = dict(
        equity=D("123456789012345678.123456789012345678"),
        budget_rate=D("70.12345678"),
        current_margin=D("1.000000000000000001"),
        next_margin=D("2.000000000000000002"),
        estimated_fee=D("0.000000000000000003"),
        buffer_rate=D("20.12345678"),
    )
    expected = evaluate_budget(**kwargs)

    with localcontext() as context:
        context.prec = 3
        context.Emax = 9
        context.Emin = -9
        actual = evaluate_budget(**kwargs)

    assert actual == expected


def test_budget_matches_fraction_oracle_for_bounded_random_inputs() -> None:
    random = Random(20260807)

    for _ in range(2_000):
        equity = D(random.randrange(1, 10**24)).scaleb(-6)
        budget_rate = D(random.randrange(1, 10_000_000_001)).scaleb(-8)
        current = D(random.randrange(0, 10**24)).scaleb(-6)
        next_margin = D(random.randrange(0, 10**24)).scaleb(-6)
        fee = D(random.randrange(0, 10**18)).scaleb(-6)
        buffer_rate = D(random.randrange(0, 1_000_000_000_000)).scaleb(-8)

        result = evaluate_budget(
            equity,
            budget_rate,
            current,
            next_margin,
            fee,
            buffer_rate,
        )
        expected_budget = Fraction(equity) * Fraction(budget_rate) / 100
        expected_required = Fraction(current) + (
            (Fraction(next_margin) + Fraction(fee))
            * (100 + Fraction(buffer_rate))
            / 100
        )

        assert Fraction(result.budget) == expected_budget
        assert Fraction(result.required) == expected_required
        assert result.allowed == (result.required <= result.budget)


@pytest.mark.parametrize(
    ("field", "invalid", "message"),
    [
        ("equity", D("0"), "equity must be positive"),
        ("equity", D("-1"), "equity must be positive"),
        ("current_margin", D("-0.1"), "current_margin must be nonnegative"),
        ("next_margin", D("-0.1"), "next_margin must be nonnegative"),
        ("estimated_fee", D("-0.1"), "estimated_fee must be nonnegative"),
    ],
)
def test_budget_validates_amount_signs(field: str, invalid: D, message: str) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(ValueError, match=message):
        evaluate_budget(**values)


@pytest.mark.parametrize("field", ["equity", "current_margin", "next_margin", "estimated_fee"])
@pytest.mark.parametrize("invalid", [1, "1", True, None])
def test_budget_amounts_require_decimal_inputs(field: str, invalid: object) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(TypeError, match=rf"{field} must be a Decimal"):
        evaluate_budget(**values)


@pytest.mark.parametrize("field", ["equity", "current_margin", "next_margin", "estimated_fee"])
@pytest.mark.parametrize("invalid", [D("NaN"), D("Infinity"), D("-Infinity")])
def test_budget_amounts_reject_nonfinite_values(field: str, invalid: D) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field} must be finite"):
        evaluate_budget(**values)


@pytest.mark.parametrize("field", ["equity", "current_margin", "next_margin", "estimated_fee"])
@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(D("1000000000000000000"), id="nineteen-integer-digits"),
        pytest.param(D("0.0000000000000000001"), id="nineteen-fractional-digits"),
        pytest.param(D("1e999999"), id="huge-positive-exponent"),
        pytest.param(D("1e-999999"), id="huge-negative-exponent"),
        pytest.param(D((0, (9,) * 5000, 0)), id="huge-coefficient"),
    ],
)
def test_budget_amounts_reject_values_outside_decimal_36_18(
    field: str, invalid: D
) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field} exceeds decimal domain"):
        evaluate_budget(**values)


@pytest.mark.parametrize("field", ["budget_rate", "buffer_rate"])
@pytest.mark.parametrize("invalid", [1, "1", True, None])
def test_budget_rates_require_decimal_inputs(field: str, invalid: object) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(TypeError, match=rf"{field} must be a Decimal"):
        evaluate_budget(**values)


@pytest.mark.parametrize("invalid", [D("NaN"), D("Infinity"), D("-Infinity")])
@pytest.mark.parametrize("field", ["budget_rate", "buffer_rate"])
def test_budget_rates_reject_nonfinite_values(field: str, invalid: D) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field} must be finite"):
        evaluate_budget(**values)


@pytest.mark.parametrize("invalid", [D("0"), D("-0"), D("-1"), D("100.00000001")])
def test_budget_rate_is_strictly_positive_and_at_most_one_hundred(invalid: D) -> None:
    values = _valid_budget_arguments()
    values["budget_rate"] = invalid

    with pytest.raises(ValueError, match="budget_rate must be greater than 0 and at most 100"):
        evaluate_budget(**values)


def test_buffer_rate_accepts_values_above_one_hundred() -> None:
    values = _valid_budget_arguments()
    values["buffer_rate"] = D("150")

    result = evaluate_budget(**values)

    assert result.required == D("217.5")
    assert result.allowed is False


def test_buffer_rate_rejects_negative_value() -> None:
    values = _valid_budget_arguments()
    values["buffer_rate"] = D("-0.00000001")

    with pytest.raises(ValueError, match="buffer_rate must be nonnegative"):
        evaluate_budget(**values)


@pytest.mark.parametrize("field", ["budget_rate", "buffer_rate"])
@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(D("1.000000001"), id="nine-fractional-digits"),
        pytest.param(D("1e999999"), id="huge-positive-exponent"),
        pytest.param(D("1e-999999"), id="huge-negative-exponent"),
        pytest.param(D((0, (9,) * 5000, 0)), id="huge-coefficient"),
    ],
)
def test_budget_rates_reject_values_outside_decimal_18_8(
    field: str, invalid: D
) -> None:
    values = _valid_budget_arguments()
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field} exceeds decimal domain"):
        evaluate_budget(**values)


def test_budget_returns_large_exact_requirement_as_a_rejection() -> None:
    buffer_rate = D("9999999999.99999999")
    result = evaluate_budget(
        equity=AMOUNT_MAX,
        budget_rate=D("100"),
        current_margin=AMOUNT_MAX,
        next_margin=AMOUNT_MAX,
        estimated_fee=AMOUNT_MAX,
        buffer_rate=buffer_rate,
    )
    expected_required = Fraction(AMOUNT_MAX) + (
        (Fraction(AMOUNT_MAX) + Fraction(AMOUNT_MAX))
        * (100 + Fraction(buffer_rate))
        / 100
    )

    assert result.allowed is False
    assert Fraction(result.required) == expected_required
    assert result.allowed == (result.required <= result.budget)
    _, digits, exponent = result.required.as_tuple()
    assert len(digits) <= 57
    assert exponent >= -28


def test_budget_decision_is_immutable() -> None:
    result = evaluate_budget(**_valid_budget_arguments())

    with pytest.raises(FrozenInstanceError):
        result.allowed = False  # type: ignore[misc]


def test_budget_decision_rejects_publicly_inconsistent_values() -> None:
    with pytest.raises(ValueError, match="allowed must match required <= budget"):
        BudgetDecision(True, D("1"), D("2"))


def _valid_budget_arguments() -> dict[str, D]:
    return {
        "equity": D("300"),
        "budget_rate": D("70"),
        "current_margin": D("190"),
        "next_margin": D("10"),
        "estimated_fee": D("1"),
        "buffer_rate": D("20"),
    }
