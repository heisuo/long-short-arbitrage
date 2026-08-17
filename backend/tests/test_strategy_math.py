from decimal import Decimal

from app.domain.strategy import (
    aggregate_position,
    build_position_preview,
    combination_pnl,
    default_replenishment_rules,
    update_trailing_state,
)


def test_default_layers_are_fixed_one_base_unit_and_total_30_base_units():
    rules = default_replenishment_rules()

    assert len(rules) == 30
    assert sum(rule.multiple for rule in rules) == Decimal("30")
    assert all(rule.multiple == Decimal("1") for rule in rules)
    assert [rule.gap_rate for rule in rules[:3]] == [Decimal("2")] * 3
    assert [rule.gap_rate for rule in rules[3:11]] == [Decimal("3")] * 8
    assert all(rule.callback_rate == Decimal("0.5") for rule in rules)


def test_position_preview_has_31_and_32_base_units():
    preview = build_position_preview(base_margin=Decimal("2.5"), leverage=Decimal("20"))

    assert [row.layer for row in preview] == [5, 10, 15, 20, 25, 30]
    assert preview[-1].replenishment_units == Decimal("30")
    assert preview[-1].normal_units == Decimal("31")
    assert preview[-1].opening_double_units == Decimal("32")
    assert preview[-1].opening_double_margin == Decimal("80.0")
    assert preview[-1].opening_double_notional == Decimal("1600.0")


def test_combination_rounds_layer_decaying_share_to_at_least_one_contract():
    combo = aggregate_position(
        tail_qty=Decimal("2"),
        tail_price=Decimal("90"),
        first_qty=Decimal("1"),
        first_price=Decimal("100"),
        tail_layer=2,
    )

    assert combo.quantity == Decimal("3")
    assert combo.first_order_quantity == Decimal("1")
    assert combo.average_price == Decimal("93.33333333333333333333333333")


def test_long_and_short_combination_pnl_are_symmetric():
    assert combination_pnl(
        "long", Decimal("100"), Decimal("2"), Decimal("101"), Decimal("1")
    ) == Decimal("2")
    assert combination_pnl(
        "short", Decimal("100"), Decimal("2"), Decimal("99"), Decimal("1")
    ) == Decimal("2")


def test_trailing_state_promotes_tier_and_triggers_on_peak_drawdown():
    state = update_trailing_state(None, Decimal("2.4"))

    assert state.active_tier == 2
    assert state.peak_rate == Decimal("2.4")
    assert state.trigger_rate == Decimal("2.16")
    assert state.triggered is False

    triggered = update_trailing_state(state, Decimal("2.16"))
    assert triggered.triggered is True


def test_trailing_state_waits_below_first_activation():
    state = update_trailing_state(None, Decimal("1.49"))

    assert state.active_tier is None
    assert state.trigger_rate is None
    assert state.triggered is False


def test_aggregate_position_rejects_invalid_quantities():
    try:
        aggregate_position(
            Decimal("0"), Decimal("90"), Decimal("1"), Decimal("100"), tail_layer=1
        )
    except ValueError as error:
        assert "tail_qty" in str(error)
    else:
        raise AssertionError("zero tail quantity must be rejected")
