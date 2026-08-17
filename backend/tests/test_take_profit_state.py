from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D
from decimal import Inexact, ROUND_DOWN, localcontext
from fractions import Fraction

import pytest

from app.domain.execution.pricing import round_trigger_price
from app.domain.execution.take_profit import (
    DEFAULT_TIERS,
    advance_take_profit,
    profit_rate,
    restore_take_profit_tracker,
    should_take_profit,
    should_take_profit_from_prices,
    tiers_from_snapshot,
    trigger_price,
    validate_tiers,
)
from app.domain.execution.types import Side, TakeProfitTracker


FIXED_SNAPSHOT = {
    "take_profit_tiers": [
        {
            "tier_no": 1,
            "activation_profit_rate": "1.5",
            "peak_drawdown_rate": "15",
        },
        {
            "tier_no": 2,
            "activation_profit_rate": "2.2",
            "peak_drawdown_rate": "10",
        },
        {
            "tier_no": 3,
            "activation_profit_rate": "3.5",
            "peak_drawdown_rate": "10",
        },
        {
            "tier_no": 4,
            "activation_profit_rate": "4.0",
            "peak_drawdown_rate": "10",
        },
    ]
}

CUSTOM_TIERS = (
    (1, D("1.0"), D("20")),
    (2, D("2.0"), D("15")),
    (3, D("3.0"), D("10")),
    (4, D("5.0"), D("5")),
)
CUSTOM_SNAPSHOT = {
    "take_profit_tiers": [
        {
            "tier_no": tier,
            "activation_profit_rate": str(activation),
            "peak_drawdown_rate": str(drawdown),
        }
        for tier, activation, drawdown in CUSTOM_TIERS
    ]
}


def assert_tracker_values(
    actual: TakeProfitTracker,
    expected: TakeProfitTracker,
) -> None:
    assert actual.rules_key is not None
    assert replace(actual, rules_key=None) == expected


DEFAULT_RULES_KEY = advance_take_profit(None, D("0")).rules_key
assert DEFAULT_RULES_KEY is not None


def test_profit_rate_is_price_return_not_margin_roe() -> None:
    assert profit_rate(Side.LONG, D("100"), D("102.2")) == D("2.2")
    assert profit_rate(Side.SHORT, D("100"), D("97.8")) == D("2.2")


@pytest.mark.parametrize(
    ("side", "average", "current"),
    [
        (
            Side.LONG,
            D("100.00000000000000000000000000000000000000000001"),
            D("101.5"),
        ),
        (
            Side.SHORT,
            D("99.99999999999999999999999999999999999999999999"),
            D("98.5"),
        ),
    ],
)
def test_profit_rate_never_rounds_a_subthreshold_exact_return_up_to_activation(
    side: Side, average: D, current: D
) -> None:
    rate = profit_rate(side, average, current)

    assert rate < D("1.5")
    assert advance_take_profit(None, rate).active_tier is None


@pytest.mark.parametrize(
    ("side", "average", "current"),
    [
        (
            Side.LONG,
            D("99.99999999999999999999999999999999999999999999"),
            D("101.5"),
        ),
        (
            Side.SHORT,
            D("100.00000000000000000000000000000000000000000001"),
            D("98.5"),
        ),
    ],
)
def test_profit_rate_is_a_lower_bound_around_activation_for_both_sides(
    side: Side, average: D, current: D
) -> None:
    exact_move = (
        (Fraction(current) - Fraction(average)) * 100 / Fraction(average)
    )
    if side is Side.SHORT:
        exact_move = -exact_move

    rate = profit_rate(side, average, current)

    assert Fraction(rate) <= exact_move
    assert exact_move > Fraction(D("1.5"))


def test_peak_upgrades_tier_and_never_downgrades_before_fill() -> None:
    first = advance_take_profit(None, D("1.5"))
    assert_tracker_values(
        first,
        TakeProfitTracker(1, D("1.50000000"), D("1.2750000000")),
    )

    fourth = advance_take_profit(first, D("4"))
    assert_tracker_values(
        fourth,
        TakeProfitTracker(4, D("4.00000000"), D("3.600000000")),
    )

    pullback = advance_take_profit(fourth, D("3.7"))
    assert pullback == fourth


def test_trigger_prices_are_symmetric_and_flow_into_exchange_rounding() -> None:
    long_target = trigger_price(Side.LONG, D("100"), D("1.275"))
    short_target = trigger_price(Side.SHORT, D("100"), D("1.275"))

    assert long_target == D("101.275")
    assert short_target == D("98.725")
    assert round_trigger_price(long_target, D("0.01"), rule="lte") == D("101.27")
    assert round_trigger_price(short_target, D("0.01"), rule="gte") == D("98.73")


def test_waits_below_first_activation_and_keeps_nonnegative_peak() -> None:
    below = advance_take_profit(None, D("1.499999999"))
    loss = advance_take_profit(below, D("-99.9"))

    assert_tracker_values(
        below,
        TakeProfitTracker(None, D("1.49999999"), None),
    )
    assert loss is below
    assert should_take_profit(D("-99.9"), loss) is False


def test_semantic_zero_rate_is_canonical_despite_extreme_decimal_exponent() -> None:
    state = advance_take_profit(None, D("0E+1000"))

    assert_tracker_values(state, TakeProfitTracker(None, D("0"), None))


def test_new_aggregate_resets_state_when_previous_is_none() -> None:
    old = advance_take_profit(None, D("4"))

    reset = advance_take_profit(None, D("1.4"))

    assert old.active_tier == 4
    assert_tracker_values(
        reset,
        TakeProfitTracker(None, D("1.40000000"), None),
    )


def test_should_take_profit_requires_a_pullback_and_triggers_at_equality() -> None:
    activated = advance_take_profit(None, D("1.5"))

    assert should_take_profit(D("1.5"), activated) is False
    assert should_take_profit(D("1.2750000001"), activated) is False
    assert should_take_profit(D("1.275"), activated) is True
    assert should_take_profit(D("1.2"), activated) is True


@pytest.mark.parametrize(
    ("side", "average", "above", "equal", "below"),
    [
        (
            Side.LONG,
            D("99.99999999999999999999999999999999999999999999"),
            D("101.275"),
            D("101.275"),
            D("101.274999999999999999"),
        ),
        (
            Side.SHORT,
            D("100.00000000000000000000000000000000000000000001"),
            D("98.725"),
            D("98.725"),
            D("98.725000000000000001"),
        ),
    ],
)
def test_price_based_exit_uses_exact_return_and_never_triggers_early(
    side: Side, average: D, above: D, equal: D, below: D
) -> None:
    tracker = advance_take_profit(None, D("1.5"))

    assert should_take_profit_from_prices(side, average, above, tracker) is False
    assert should_take_profit_from_prices(side, D("100"), equal, tracker) is True
    assert should_take_profit_from_prices(side, average, below, tracker) is True


@pytest.mark.parametrize(
    ("peak", "tier", "trigger"),
    [
        ("1.5", 1, "1.2750000000"),
        ("2.199999999", 1, "1.8699999915"),
        ("2.2", 2, "1.980000000"),
        ("3.5", 3, "3.150000000"),
        ("4", 4, "3.600000000"),
        ("8.123456789", 4, "7.311111102"),
    ],
)
def test_fixed_tier_boundaries_and_persisted_peak_quantization(
    peak: str, tier: int, trigger: str
) -> None:
    state = advance_take_profit(None, D(peak))

    assert state.active_tier == tier
    assert state.peak_rate == D(peak).quantize(D("0.00000001"), rounding=ROUND_DOWN)
    assert state.trigger_rate == D(trigger)


@pytest.mark.parametrize("side", [Side.LONG, Side.SHORT])
def test_restore_rebuilds_exact_trigger_from_persisted_cycle_and_snapshot(
    side: Side,
) -> None:
    state = restore_take_profit_tracker(
        side,
        active_tier=2,
        peak_rate=D("2.34567891"),
        run_snapshot=FIXED_SNAPSHOT,
    )

    assert_tracker_values(
        state,
        TakeProfitTracker(2, D("2.34567891"), D("2.111111019")),
    )
    assert advance_take_profit(state, D("2.2")) is state


def test_restore_accepts_the_persisted_run_snapshot_json() -> None:
    snapshot = (
        '{"take_profit_tiers":['
        '{"tier_no":1,"activation_profit_rate":"1.5","peak_drawdown_rate":"15"},'
        '{"tier_no":2,"activation_profit_rate":"2.2","peak_drawdown_rate":"10"},'
        '{"tier_no":3,"activation_profit_rate":"3.5","peak_drawdown_rate":"10"},'
        '{"tier_no":4,"activation_profit_rate":"4.0","peak_drawdown_rate":"10"}]}'
    )

    assert_tracker_values(
        restore_take_profit_tracker(
            Side.LONG, 1, D("1.50000000"), snapshot
        ),
        TakeProfitTracker(1, D("1.50000000"), D("1.2750000000")),
    )


def test_restore_unactivated_persisted_state() -> None:
    assert_tracker_values(
        restore_take_profit_tracker(
            Side.SHORT, None, D("1.49999999"), FIXED_SNAPSHOT
        ),
        TakeProfitTracker(None, D("1.49999999"), None),
    )


def test_custom_trusted_snapshot_controls_advance_and_restore() -> None:
    parsed = tiers_from_snapshot(CUSTOM_SNAPSHOT)
    first = advance_take_profit(None, D("1"), tiers=parsed)
    restored = restore_take_profit_tracker(
        Side.LONG, 2, D("2.50000000"), CUSTOM_SNAPSHOT
    )

    assert parsed == CUSTOM_TIERS
    assert_tracker_values(
        first,
        TakeProfitTracker(1, D("1.00000000"), D("0.800000000")),
    )
    assert_tracker_values(
        restored,
        TakeProfitTracker(2, D("2.50000000"), D("2.125000000")),
    )


def test_snapshot_rejects_slice_style_tier_aliases() -> None:
    alias_snapshot = {
        "take_profit_tiers": [
            {"tier": tier, "activation_rate": str(activation), "drawdown_rate": str(drawdown)}
            for tier, activation, drawdown in DEFAULT_TIERS
        ]
    }

    with pytest.raises((TypeError, ValueError), match="snapshot"):
        tiers_from_snapshot(alias_snapshot)


def test_previous_tracker_must_match_the_same_trusted_tiers() -> None:
    default_state = advance_take_profit(None, D("1.5"))

    with pytest.raises(ValueError, match="previous.*rules_key"):
        advance_take_profit(default_state, D("1.6"), tiers=CUSTOM_TIERS)


@pytest.mark.parametrize(
    "run_snapshot",
    [
        {},
        {"take_profit_tiers": []},
        "{}",
        "not-json",
        1,
    ],
)
def test_restore_rejects_missing_custom_or_malformed_snapshot(
    run_snapshot: object,
) -> None:
    with pytest.raises((TypeError, ValueError), match="snapshot"):
        restore_take_profit_tracker(
            Side.LONG,
            1,
            D("1.5"),
            run_snapshot,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    "tiers",
    [
        DEFAULT_TIERS[:3],
        ((1, D("1"), D("10")), (2, D("2"), D("10")), (4, D("3"), D("10")), (5, D("4"), D("10"))),
        ((1, D("1"), D("10")), (2, D("1"), D("10")), (3, D("3"), D("10")), (4, D("4"), D("10"))),
        ((1, D("0"), D("10")), (2, D("2"), D("10")), (3, D("3"), D("10")), (4, D("4"), D("10"))),
        ((1, D("1"), D("0")), (2, D("2"), D("10")), (3, D("3"), D("10")), (4, D("4"), D("10"))),
        ((1, D("1"), D("100")), (2, D("2"), D("10")), (3, D("3"), D("10")), (4, D("4"), D("10"))),
        (
            (1, D("1.0000000000000000001"), D("10")),
            (2, D("2"), D("10")),
            (3, D("3"), D("10")),
            (4, D("4"), D("10")),
        ),
        (
            (True, D("1"), D("10")),
            (2, D("2"), D("10")),
            (3, D("3"), D("10")),
            (4, D("4"), D("10")),
        ),
    ],
)
def test_validate_tiers_rejects_forged_or_invalid_rules(tiers: object) -> None:
    with pytest.raises((TypeError, ValueError), match="tier|activation|drawdown"):
        validate_tiers(tiers)  # type: ignore[arg-type]


def test_tier_rules_accept_exact_decimal_18_8_boundaries() -> None:
    boundary_tiers = (
        (1, D("0.00000001"), D("0.00000001")),
        (2, D("1.00000000"), D("10.00000000")),
        (3, D("2.00000000"), D("50.00000000")),
        (4, D("9999999999.99999999"), D("99.99999999")),
    )

    assert validate_tiers(boundary_tiers) == boundary_tiers


@pytest.mark.parametrize(
    "tiers",
    [
        (
            (1, D("1.000000001"), D("10")),
            (2, D("2"), D("10")),
            (3, D("3"), D("10")),
            (4, D("4"), D("10")),
        ),
        (
            (1, D("1"), D("10.000000001")),
            (2, D("2"), D("10")),
            (3, D("3"), D("10")),
            (4, D("4"), D("10")),
        ),
        (
            (1, D("1"), D("10")),
            (2, D("2"), D("10")),
            (3, D("3"), D("10")),
            (4, D("10000000000"), D("10")),
        ),
    ],
)
def test_tier_rules_reject_values_outside_exact_decimal_18_8(
    tiers: object,
) -> None:
    with pytest.raises(ValueError, match="tier.*persisted|tier.*18, 8"):
        validate_tiers(tiers)  # type: ignore[arg-type]


def test_snapshot_uses_the_same_exact_decimal_18_8_rule_boundary() -> None:
    invalid_snapshot = {
        "take_profit_tiers": [
            *FIXED_SNAPSHOT["take_profit_tiers"][:3],
            {
                "tier_no": 4,
                "activation_profit_rate": "4.000000001",
                "peak_drawdown_rate": "10",
            },
        ]
    }

    with pytest.raises(ValueError, match="snapshot.*invalid"):
        tiers_from_snapshot(invalid_snapshot)


def test_tracker_is_bound_to_the_trusted_tier_table_identity() -> None:
    custom = advance_take_profit(None, D("2.5"), tiers=CUSTOM_TIERS)
    restored = restore_take_profit_tracker(
        Side.LONG, 2, D("2.50000000"), CUSTOM_SNAPSHOT
    )

    assert custom.rules_key is not None
    assert restored.rules_key == custom.rules_key
    with pytest.raises(ValueError, match="rules_key|trusted tier"):
        advance_take_profit(custom, D("2.6"))

    continued = advance_take_profit(custom, D("2.6"), tiers=CUSTOM_TIERS)
    assert continued.rules_key == custom.rules_key


def test_forged_rules_key_is_rejected_by_all_tracker_consumers() -> None:
    custom = advance_take_profit(None, D("2.5"), tiers=CUSTOM_TIERS)
    default = advance_take_profit(None, D("2.5"))
    forged = replace(custom, rules_key=default.rules_key)

    with pytest.raises(ValueError, match="rules_key"):
        advance_take_profit(forged, D("2.6"), tiers=CUSTOM_TIERS)
    with pytest.raises(ValueError, match="rules_key"):
        should_take_profit(D("2.1"), forged, tiers=CUSTOM_TIERS)
    with pytest.raises(ValueError, match="rules_key"):
        should_take_profit_from_prices(
            Side.LONG,
            D("100"),
            D("102.1"),
            forged,
            tiers=CUSTOM_TIERS,
        )


def test_only_a_completely_empty_unbound_tracker_can_bind_on_first_advance() -> None:
    empty = TakeProfitTracker()

    bound = advance_take_profit(empty, D("1.5"))

    assert bound.active_tier == 1
    assert bound.rules_key is not None


def test_existing_state_without_rules_key_fails_closed() -> None:
    legacy_state = TakeProfitTracker(1, D("1.5"), D("1.275"))

    with pytest.raises(ValueError, match="rules_key"):
        advance_take_profit(legacy_state, D("1.6"))
    with pytest.raises(ValueError, match="rules_key"):
        should_take_profit(D("1.275"), legacy_state)


@pytest.mark.parametrize("side", ["long", "short", None, 1])
def test_public_price_and_restore_functions_require_side_enum(side: object) -> None:
    with pytest.raises(TypeError, match="side.*Side"):
        profit_rate(side, D("100"), D("101"))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="side.*Side"):
        trigger_price(side, D("100"), D("1"))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="side.*Side"):
        restore_take_profit_tracker(  # type: ignore[arg-type]
            side, 1, D("1.5"), FIXED_SNAPSHOT
        )


@pytest.mark.parametrize("field", ["average_price", "current_price"])
@pytest.mark.parametrize(
    "invalid",
    [
        1,
        D("NaN"),
        D("sNaN"),
        D("Infinity"),
        D("-Infinity"),
        D("0"),
        D("-1"),
        D("1000000000000000000"),
        D("0.0000000000000000001"),
    ],
)
def test_profit_rate_rejects_invalid_execution_prices(
    field: str, invalid: object
) -> None:
    values: dict[str, object] = {
        "average_price": D("100"),
        "current_price": D("101"),
    }
    values[field] = invalid

    with pytest.raises((TypeError, ValueError), match=field):
        profit_rate(Side.LONG, **values)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid",
    [1, D("NaN"), D("Infinity"), D("1e4300"), D("-1e4300")],
)
def test_state_functions_reject_invalid_or_unbounded_rates(invalid: object) -> None:
    with pytest.raises((TypeError, ValueError), match="current_rate"):
        advance_take_profit(None, invalid)  # type: ignore[arg-type]
    with pytest.raises((TypeError, ValueError), match="current_rate"):
        should_take_profit(  # type: ignore[arg-type]
            invalid, TakeProfitTracker(1, D("1.5"), D("1.275"))
        )


@pytest.mark.parametrize(
    "invalid",
    [
        TakeProfitTracker(0, D("1.5"), D("1.275"), DEFAULT_RULES_KEY),
        TakeProfitTracker(5, D("4"), D("3.6"), DEFAULT_RULES_KEY),
        TakeProfitTracker(None, D("1.5"), None, DEFAULT_RULES_KEY),
        TakeProfitTracker(None, D("1.4"), D("1"), DEFAULT_RULES_KEY),
        TakeProfitTracker(1, D("1.4"), D("1.19"), DEFAULT_RULES_KEY),
        TakeProfitTracker(1, D("2.2"), D("1.87"), DEFAULT_RULES_KEY),
        TakeProfitTracker(2, D("3.5"), D("3.15"), DEFAULT_RULES_KEY),
        TakeProfitTracker(3, D("4"), D("3.6"), DEFAULT_RULES_KEY),
        TakeProfitTracker(4, D("4"), D("3.5"), DEFAULT_RULES_KEY),
        TakeProfitTracker(4, D("NaN"), D("3.6"), DEFAULT_RULES_KEY),
        TakeProfitTracker(
            4,
            D("4.000000001"),
            D("3.6000000009"),
            DEFAULT_RULES_KEY,
        ),
    ],
)
def test_advance_rejects_inconsistent_previous_tracker(
    invalid: TakeProfitTracker,
) -> None:
    with pytest.raises((TypeError, ValueError), match="previous"):
        advance_take_profit(invalid, D("4"))


def test_advance_rejects_non_tracker_previous() -> None:
    with pytest.raises(TypeError, match="previous.*TakeProfitTracker"):
        advance_take_profit("invalid", D("2"))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("active_tier", "peak_rate"),
    [
        (True, D("1.5")),
        (1.0, D("1.5")),
        (1, D("1.49999999")),
        (None, D("1.5")),
        (2, D("2.345678911")),
        (4, D("10000000000")),
        (1, D("NaN")),
    ],
)
def test_restore_rejects_invalid_persisted_state(
    active_tier: object, peak_rate: D
) -> None:
    with pytest.raises((TypeError, ValueError), match="persisted|active_tier|peak_rate"):
        restore_take_profit_tracker(  # type: ignore[arg-type]
            Side.LONG, active_tier, peak_rate, FIXED_SNAPSHOT
        )


def test_short_restore_rejects_impossible_hundred_percent_peak() -> None:
    with pytest.raises(ValueError, match="short.*100"):
        restore_take_profit_tracker(
            Side.SHORT, 4, D("120.00000000"), FIXED_SNAPSHOT
        )

    assert_tracker_values(
        restore_take_profit_tracker(
            Side.LONG, 4, D("120.00000000"), FIXED_SNAPSHOT
        ),
        TakeProfitTracker(4, D("120.00000000"), D("108.000000000")),
    )


def test_low_decimal_context_does_not_change_profit_or_trigger_results() -> None:
    average = D("99999999999.9999999999999999997")
    current = D("999999999999999999.999999999999999999")

    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        rate = profit_rate(Side.LONG, average, current)
        state = advance_take_profit(None, rate)
        target = trigger_price(Side.LONG, average, state.trigger_rate)

    assert rate > D("999999800")
    assert state.active_tier == 4
    assert state.peak_rate.as_tuple().exponent == -8
    assert round_trigger_price(target, D("0.000000000000000001"), rule="lte") > 0


def test_high_scale_ledger_average_is_not_rejected_as_execution_price() -> None:
    average = D("1.333333333333333333333333333E-18")
    current = D("0.000000000000000002")

    rate = profit_rate(Side.LONG, average, current)
    target = trigger_price(Side.LONG, average, D("42.500000000"))

    assert rate == D("50.0000000000000000000000000375")
    assert target > average
    assert round_trigger_price(target, D("0.000000000000000001"), rule="lte") == D(
        "0.000000000000000001"
    )


def test_trigger_price_rejects_short_rate_that_would_make_price_nonpositive() -> None:
    with pytest.raises(ValueError, match="short.*below 100"):
        trigger_price(Side.SHORT, D("100"), D("100"))


def test_short_side_aware_exit_rejects_impossible_tracker_peak() -> None:
    tracker = advance_take_profit(None, D("120"))

    with pytest.raises(ValueError, match="short.*100"):
        should_take_profit_from_prices(
            Side.SHORT, D("100"), D("1"), tracker
        )


@pytest.mark.parametrize("rate", [D("0"), D("-0.1")])
def test_trigger_price_rejects_nonpositive_take_profit_rate(rate: D) -> None:
    with pytest.raises(ValueError, match="rate.*positive"):
        trigger_price(Side.LONG, D("100"), rate)


def test_tracker_inputs_are_immutable() -> None:
    previous = advance_take_profit(None, D("2.4"))

    result = advance_take_profit(previous, D("3.5"))

    assert_tracker_values(
        previous,
        TakeProfitTracker(2, D("2.4"), D("2.16")),
    )
    assert_tracker_values(
        result,
        TakeProfitTracker(3, D("3.50000000"), D("3.150000000")),
    )
