from __future__ import annotations

from decimal import Decimal as D
from decimal import localcontext
from fractions import Fraction
from random import Random

import pytest

from app.domain.execution.replenishment import (
    advance_replenishment,
    restore_replenishment_tracker,
    target_for_extremum,
)
from app.domain.execution.pricing import round_trigger_price
from app.domain.execution.types import ReplenishmentTracker, Side


def advance(
    side: Side = Side.LONG,
    last_fill_price: D = D("100"),
    gap_rate: D = D("2"),
    callback_rate: D = D("0.5"),
    current_price: D = D("100"),
    previous: ReplenishmentTracker = ReplenishmentTracker(),
) -> ReplenishmentTracker:
    return advance_replenishment(
        side,
        last_fill_price,
        gap_rate,
        callback_rate,
        current_price,
        previous,
    )


def test_long_waits_above_gap_and_returns_original_tracker() -> None:
    previous = ReplenishmentTracker()

    result = advance(current_price=D("98.1"), previous=previous)

    assert result is previous
    assert result == ReplenishmentTracker()


def test_long_arms_at_gap_and_tracks_new_low() -> None:
    armed = advance(current_price=D("98"))
    lower = advance(current_price=D("96"), previous=armed)

    assert armed == ReplenishmentTracker(True, D("98"), D("98.490"))
    assert lower == ReplenishmentTracker(True, D("96"), D("96.480"))


def test_short_waits_below_gap_and_returns_original_tracker() -> None:
    previous = ReplenishmentTracker()

    result = advance(
        side=Side.SHORT,
        current_price=D("101.9"),
        previous=previous,
    )

    assert result is previous
    assert result == ReplenishmentTracker()


def test_short_arms_at_gap_and_tracks_new_high() -> None:
    armed = advance(side=Side.SHORT, current_price=D("102"))
    higher = advance(side=Side.SHORT, current_price=D("104"), previous=armed)

    assert armed == ReplenishmentTracker(True, D("102"), D("101.490"))
    assert higher == ReplenishmentTracker(True, D("104"), D("103.480"))


@pytest.mark.parametrize(
    ("side", "activation_price", "jump_price", "expected_target"),
    [
        (Side.LONG, D("98"), D("95"), D("95.475")),
        (Side.SHORT, D("102"), D("105"), D("104.475")),
    ],
)
def test_activation_jump_uses_current_price_as_first_extremum(
    side: Side,
    activation_price: D,
    jump_price: D,
    expected_target: D,
) -> None:
    at_boundary = advance(side=side, current_price=activation_price)
    jumped = advance(side=side, current_price=jump_price)

    assert at_boundary.armed is True
    assert jumped == ReplenishmentTracker(True, jump_price, expected_target)


@pytest.mark.parametrize(
    ("side", "armed_price", "opposite_price"),
    [
        (Side.LONG, D("97"), D("99")),
        (Side.SHORT, D("103"), D("101")),
    ],
)
def test_opposite_move_does_not_retreat_extremum_or_target(
    side: Side, armed_price: D, opposite_price: D
) -> None:
    armed = advance(side=side, current_price=armed_price)

    result = advance(side=side, current_price=opposite_price, previous=armed)

    assert result is armed


@pytest.mark.parametrize(
    ("side", "armed_price"),
    [(Side.LONG, D("97")), (Side.SHORT, D("103"))],
)
def test_repeated_extremum_price_is_idempotent(
    side: Side, armed_price: D
) -> None:
    armed = advance(side=side, current_price=armed_price)

    result = advance(side=side, current_price=armed_price, previous=armed)

    assert result is armed


@pytest.mark.parametrize("invalid_side", ["long", "short", None, 1])
def test_rejects_non_side_values(invalid_side: object) -> None:
    with pytest.raises(TypeError, match="side.*Side"):
        advance(side=invalid_side)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "field",
    ["last_fill_price", "gap_rate", "callback_rate", "current_price"],
)
def test_requires_decimal_inputs(field: str) -> None:
    values: dict[str, object] = {
        "last_fill_price": D("100"),
        "gap_rate": D("2"),
        "callback_rate": D("0.5"),
        "current_price": D("98"),
    }
    values[field] = 1

    with pytest.raises(TypeError, match=rf"{field}.*Decimal"):
        advance(**values)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid", [D("NaN"), D("sNaN"), D("Infinity"), D("-Infinity")]
)
@pytest.mark.parametrize(
    "field",
    ["last_fill_price", "gap_rate", "callback_rate", "current_price"],
)
def test_rejects_non_finite_decimal_inputs(field: str, invalid: D) -> None:
    values = {
        "last_fill_price": D("100"),
        "gap_rate": D("2"),
        "callback_rate": D("0.5"),
        "current_price": D("98"),
    }
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*finite"):
        advance(**values)


@pytest.mark.parametrize("field", ["last_fill_price", "current_price"])
@pytest.mark.parametrize("invalid", [D("0"), D("-0.1")])
def test_rejects_non_positive_prices(field: str, invalid: D) -> None:
    values = {"last_fill_price": D("100"), "current_price": D("98")}
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*positive"):
        advance(**values)


@pytest.mark.parametrize("field", ["gap_rate", "callback_rate"])
@pytest.mark.parametrize("invalid", [D("0"), D("-0.1"), D("100"), D("101")])
def test_rejects_rates_outside_open_zero_to_hundred_range(
    field: str, invalid: D
) -> None:
    values = {"gap_rate": D("2"), "callback_rate": D("0.5")}
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*between 0 and 100"):
        advance(**values)


@pytest.mark.parametrize("field", ["last_fill_price", "current_price"])
@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(D("1000000000000000000"), id="nineteen-integer-digits"),
        pytest.param(D("0.0000000000000000001"), id="nineteen-fractional-places"),
    ],
)
def test_rejects_prices_outside_execution_decimal_domain(
    field: str, invalid: D
) -> None:
    values = {"last_fill_price": D("100"), "current_price": D("98")}
    values[field] = invalid

    with pytest.raises(ValueError, match=rf"{field}.*decimal domain"):
        advance(**values)


@pytest.mark.parametrize("field", ["gap_rate", "callback_rate"])
def test_rejects_rates_outside_execution_decimal_domain(field: str) -> None:
    values = {"gap_rate": D("2"), "callback_rate": D("0.5")}
    values[field] = D("1.0000000000000000001")

    with pytest.raises(ValueError, match=rf"{field}.*decimal domain"):
        advance(**values)


def test_arithmetic_is_exact_under_low_decimal_precision() -> None:
    with localcontext() as context:
        context.prec = 1
        result = advance(
            last_fill_price=D("999999999999999999"),
            gap_rate=D("50"),
            callback_rate=D("50"),
            current_price=D("499999999999999999.5"),
        )

    assert result == ReplenishmentTracker(
        True,
        D("499999999999999999.5"),
        D("749999999999999999.25"),
    )


def test_derived_activation_keeps_precision_beyond_persisted_decimal_scale() -> None:
    below_exact_activation = advance(
        last_fill_price=D("1.123456789012345678"),
        gap_rate=D("2"),
        callback_rate=D("0.5"),
        current_price=D("1.100987653232098764"),
    )
    above_exact_activation = advance(
        last_fill_price=D("1.123456789012345678"),
        gap_rate=D("2"),
        callback_rate=D("0.5"),
        current_price=D("1.100987653232098765"),
    )

    assert below_exact_activation.armed is True
    assert above_exact_activation.armed is False


def test_derived_target_keeps_precision_until_exchange_tick_rounding() -> None:
    result = advance(
        last_fill_price=D("1.1"),
        gap_rate=D("1"),
        callback_rate=D("0.5"),
        current_price=D("0.999999999999999999"),
    )

    assert result.target_price == D("1.004999999999999998995")


def test_long_and_short_targets_are_exact_for_seeded_high_precision_inputs() -> None:
    random = Random(20260807)
    scale = 10**18

    for side in (Side.LONG, Side.SHORT):
        for _ in range(40):
            price_coefficient = random.randrange(2 * scale, 1000 * scale)
            callback_coefficient = random.randrange(1, 100 * scale)
            extremum = D((0, tuple(map(int, str(price_coefficient))), -18))
            callback = D((0, tuple(map(int, str(callback_coefficient))), -18))
            if side is Side.LONG:
                last_fill = D(
                    (0, tuple(map(int, str(price_coefficient * 2))), -18)
                )
            else:
                price_coefficient -= price_coefficient % 2
                extremum = D((0, tuple(map(int, str(price_coefficient))), -18))
                last_fill = D(
                    (0, tuple(map(int, str(price_coefficient * 2 // 3))), -18)
                )

            with localcontext() as context:
                context.prec = 1
                result = advance(
                    side=side,
                    last_fill_price=last_fill,
                    gap_rate=D("50"),
                    callback_rate=callback,
                    current_price=extremum,
                )

            signed_callback = (
                Fraction(callback) if side is Side.LONG else -Fraction(callback)
            )
            expected = Fraction(extremum) * (
                Fraction(100) + signed_callback
            ) / Fraction(100)
            assert result.armed is True
            assert Fraction(result.target_price) == expected


def test_short_target_remains_positive_at_maximum_valid_callback() -> None:
    result = advance(
        side=Side.SHORT,
        last_fill_price=D("1"),
        gap_rate=D("1"),
        callback_rate=D("99.999999999999999999"),
        current_price=D("100"),
    )

    assert result.target_price == D("0.000000000000000001")
    assert result.target_price > 0


@pytest.mark.parametrize(
    "previous",
    [
        ReplenishmentTracker(False, D("98"), None),
        ReplenishmentTracker(False, None, D("98.49")),
        ReplenishmentTracker(False, D("98"), D("98.49")),
        ReplenishmentTracker(True, None, None),
        ReplenishmentTracker(True, D("98"), None),
        ReplenishmentTracker(True, None, D("98.49")),
    ],
)
def test_rejects_structurally_inconsistent_previous_state(
    previous: ReplenishmentTracker,
) -> None:
    with pytest.raises(ValueError, match="previous"):
        advance(current_price=D("97"), previous=previous)


@pytest.mark.parametrize(
    ("side", "previous"),
    [
        (Side.LONG, ReplenishmentTracker(True, D("98"), D("97.51"))),
        (Side.SHORT, ReplenishmentTracker(True, D("102"), D("102.51"))),
    ],
)
def test_rejects_previous_target_inconsistent_with_side_and_callback(
    side: Side, previous: ReplenishmentTracker
) -> None:
    with pytest.raises(ValueError, match="previous target_price.*callback"):
        advance(side=side, current_price=D("100"), previous=previous)


def test_rejects_non_tracker_previous_state() -> None:
    with pytest.raises(TypeError, match="previous.*ReplenishmentTracker"):
        advance(current_price=D("98"), previous=None)  # type: ignore[arg-type]


def test_rejects_non_bool_previous_armed_flag_as_type_error() -> None:
    previous = ReplenishmentTracker(  # type: ignore[arg-type]
        armed="yes",
        extremum_price=D("98"),
        target_price=D("98.49"),
    )

    with pytest.raises(TypeError, match="previous armed.*bool"):
        advance(current_price=D("97"), previous=previous)


@pytest.mark.parametrize("side", [Side.LONG, Side.SHORT])
def test_restore_unarmed_tracker_without_extremum(side: Side) -> None:
    restored = restore_replenishment_tracker(side, D("0.5"), False, None)

    assert restored == ReplenishmentTracker()


def test_restore_rejects_unarmed_tracker_with_extremum() -> None:
    with pytest.raises(ValueError, match="unarmed.*extremum"):
        restore_replenishment_tracker(Side.LONG, D("0.5"), False, D("98"))


def test_restore_rejects_armed_tracker_without_extremum() -> None:
    with pytest.raises(ValueError, match="armed.*extremum"):
        restore_replenishment_tracker(Side.LONG, D("0.5"), True, None)


def test_restore_rejects_non_bool_armed_flag_as_type_error() -> None:
    with pytest.raises(TypeError, match="armed.*bool"):
        restore_replenishment_tracker(  # type: ignore[arg-type]
            Side.LONG,
            D("0.5"),
            1,
            D("98"),
        )


@pytest.mark.parametrize(
    ("side", "expected"),
    [
        (Side.LONG, D("1.004999999999999998995")),
        (Side.SHORT, D("0.994999999999999999005")),
    ],
)
def test_target_for_extremum_derives_exact_target_from_run_snapshot(
    side: Side, expected: D
) -> None:
    assert target_for_extremum(
        side,
        D("0.999999999999999999"),
        D("0.5"),
    ) == expected


@pytest.mark.parametrize(
    ("side", "rule", "expected"),
    [
        (Side.LONG, "gte", D("1.005")),
        (Side.SHORT, "lte", D("0.994")),
    ],
)
def test_exact_replenishment_target_flows_into_directional_tick_rounding(
    side: Side, rule: str, expected: D
) -> None:
    target = target_for_extremum(
        side,
        D("0.999999999999999999"),
        D("0.5"),
    )

    assert round_trigger_price(target, D("0.001"), rule=rule) == expected


def test_hydrated_tracker_can_continue_tracking_after_process_restart() -> None:
    restored = restore_replenishment_tracker(
        Side.LONG,
        D("0.5"),
        True,
        D("98"),
    )

    result = advance(
        side=Side.LONG,
        callback_rate=D("0.5"),
        current_price=D("96"),
        previous=restored,
    )

    assert restored == ReplenishmentTracker(True, D("98"), D("98.49"))
    assert result == ReplenishmentTracker(True, D("96"), D("96.48"))


def test_previous_tracker_is_not_modified_when_new_extremum_is_recorded() -> None:
    previous = ReplenishmentTracker(True, D("98"), D("98.49"))

    result = advance(current_price=D("96"), previous=previous)

    assert previous == ReplenishmentTracker(True, D("98"), D("98.49"))
    assert result == ReplenishmentTracker(True, D("96"), D("96.48"))
    assert result is not previous
