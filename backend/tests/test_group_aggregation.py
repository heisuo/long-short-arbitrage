import hashlib
from decimal import Decimal

import pytest

from app.domain.execution.group_aggregation import (
    AggregationMode,
    aggregation_mode,
    combined_profit_rate,
    floating_loss_layer_count,
    minimum_target_contract_is_safe,
    plan_cross_symbol_quantity,
    plan_reference_target_quantity,
    select_group_target,
    target_candidate_identities,
)
from app.domain.execution.price_depth import PriceDepthRule, current_price_depth
from app.domain.execution.types import (
    BatchQuote,
    PnlLeg,
    Side,
    TargetCandidate,
    TargetSelection,
)


def D(value: str) -> Decimal:
    return Decimal(value)


def candidate(
    symbol: str,
    side: Side,
    *,
    loss_layers: int,
    active_layers: int,
) -> TargetCandidate:
    return TargetCandidate(
        symbol=symbol,
        side=side,
        loss_layers=loss_layers,
        active_layers=active_layers,
    )


def test_floating_loss_count_uses_executable_close_price_for_each_side():
    batches = (
        BatchQuote(1, D("1"), D("100")),
        BatchQuote(2, D("1"), D("90")),
        BatchQuote(3, D("0"), D("120")),
    )

    assert floating_loss_layer_count(batches, side=Side.LONG, close_price=D("95")) == 1
    assert floating_loss_layer_count(batches, side=Side.SHORT, close_price=D("95")) == 1


def depth_rules(*gaps: str) -> tuple[PriceDepthRule, ...]:
    return tuple(
        PriceDepthRule(layer_no=index, gap_rate=D(gap))
        for index, gap in enumerate(gaps, start=1)
    )


def test_price_depth_counts_short_base_and_crossed_unfilled_boundaries():
    assert current_price_depth(
        side=Side.SHORT,
        close_price=D("106.2"),
        batches=(BatchQuote(1, D("1"), D("100")),),
        last_fill_price=D("100"),
        next_layer=1,
        rules=depth_rules("2", "2", "2"),
        max_layers=3,
    ) == 4


def test_price_depth_mirrors_unfilled_boundaries_for_long_side():
    assert current_price_depth(
        side=Side.LONG,
        close_price=D("93.8"),
        batches=(BatchQuote(1, D("1"), D("100")),),
        last_fill_price=D("100"),
        next_layer=1,
        rules=depth_rules("2", "2", "2"),
        max_layers=3,
    ) == 4


def test_price_depth_rebound_counts_only_currently_losing_real_batches():
    assert current_price_depth(
        side=Side.LONG,
        close_price=D("99"),
        batches=(
            BatchQuote(1, D("1"), D("100")),
            BatchQuote(2, D("1"), D("98")),
            BatchQuote(3, D("1"), D("96")),
        ),
        last_fill_price=D("96"),
        next_layer=3,
        rules=depth_rules("2", "2", "2", "2"),
        max_layers=4,
    ) == 1


def test_price_depth_adds_virtual_boundaries_after_real_losing_batches():
    assert current_price_depth(
        side=Side.SHORT,
        close_price=D("106.2"),
        batches=(
            BatchQuote(1, D("1"), D("100")),
            BatchQuote(2, D("1"), D("102")),
        ),
        last_fill_price=D("102"),
        next_layer=2,
        rules=depth_rules("2", "2", "2"),
        max_layers=3,
    ) == 4


def test_price_depth_stops_at_a_missing_future_rule():
    assert current_price_depth(
        side=Side.SHORT,
        close_price=D("110"),
        batches=(BatchQuote(1, D("1"), D("100")),),
        last_fill_price=D("100"),
        next_layer=1,
        rules=depth_rules("2"),
        max_layers=3,
    ) == 2


def test_price_depth_caps_the_base_plus_replenishments_at_thirty_one():
    assert current_price_depth(
        side=Side.SHORT,
        close_price=D("200"),
        batches=(BatchQuote(1, D("1"), D("100")),),
        last_fill_price=D("100"),
        next_layer=1,
        rules=depth_rules(*("1" for _ in range(30))),
        max_layers=30,
    ) == 31


def test_target_selection_uses_floating_loss_layers_not_total_layers():
    selected = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=4, active_layers=10),
            candidate("SOL_USDT", Side.SHORT, loss_layers=7, active_layers=7),
        ),
        prior=None,
        choose_index=lambda length: 0,
    )

    assert selected == TargetSelection(
        symbol="SOL_USDT",
        side=Side.SHORT,
        loss_layers=7,
        candidate_digest=hashlib.sha256(b"SOL_USDT:short").hexdigest(),
        selection_seed=0,
        candidate_material="SOL_USDT:short",
    )


def test_unchanged_tie_keeps_persisted_target_without_randomizing_again():
    prior = TargetSelection(
        symbol="BTC_USDT",
        side=Side.LONG,
        loss_layers=6,
        candidate_digest=hashlib.sha256(
            b"BTC_USDT:long|SOL_USDT:short"
        ).hexdigest(),
        selection_seed=0,
        candidate_material="BTC_USDT:long|SOL_USDT:short",
    )
    choose_calls = 0

    def choose_index(length: int) -> int:
        nonlocal choose_calls
        choose_calls += 1
        assert length == 2
        return 1

    selected = select_group_target(
        (
            candidate("SOL_USDT", Side.SHORT, loss_layers=6, active_layers=8),
            candidate("BTC_USDT", Side.LONG, loss_layers=6, active_layers=11),
        ),
        prior=prior,
        choose_index=choose_index,
    )

    assert selected == prior
    assert choose_calls == 0


def test_new_unique_maximum_switches_target_immediately():
    prior = TargetSelection(
        symbol="BTC_USDT",
        side=Side.LONG,
        loss_layers=4,
        candidate_digest=hashlib.sha256(b"BTC_USDT:long").hexdigest(),
        selection_seed=0,
    )

    selected = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=4, active_layers=10),
            candidate("SOL_USDT", Side.SHORT, loss_layers=5, active_layers=7),
        ),
        prior=prior,
        choose_index=lambda length: 0,
    )

    assert (selected.symbol, selected.side, selected.loss_layers) == (
        "SOL_USDT",
        Side.SHORT,
        5,
    )
    assert selected.selection_seed == 0
    assert selected.candidate_digest == hashlib.sha256(
        b"SOL_USDT:short"
    ).hexdigest()


def test_new_tie_persists_injected_sorted_index_across_restart_and_deeper_layers():
    material = b"BTC_USDT:long|SOL_USDT:short"
    initial = select_group_target(
        (
            candidate("SOL_USDT", Side.SHORT, loss_layers=5, active_layers=8),
            candidate("BTC_USDT", Side.LONG, loss_layers=5, active_layers=10),
        ),
        prior=None,
        choose_index=lambda length: 1,
    )

    restarted = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=7, active_layers=10),
            candidate("SOL_USDT", Side.SHORT, loss_layers=7, active_layers=8),
        ),
        prior=initial,
        choose_index=lambda _length: (_ for _ in ()).throw(
            AssertionError("unchanged tie must not randomize again")
        ),
    )

    assert initial == TargetSelection(
        symbol="SOL_USDT",
        side=Side.SHORT,
        loss_layers=5,
        candidate_digest=hashlib.sha256(material).hexdigest(),
        selection_seed=1,
        candidate_material=material.decode("ascii"),
    )
    assert restarted.symbol == initial.symbol
    assert restarted.side == initial.side
    assert restarted.loss_layers == 7
    assert restarted.candidate_digest == initial.candidate_digest
    assert restarted.selection_seed == 1
    assert restarted.candidate_material == "BTC_USDT:long|SOL_USDT:short"
    assert target_candidate_identities(restarted.candidate_material) == (
        ("BTC_USDT", Side.LONG),
        ("SOL_USDT", Side.SHORT),
    )


def test_target_selection_rejects_noncanonical_or_mismatched_candidate_material():
    digest = hashlib.sha256(b"BTC_USDT:long|SOL_USDT:short").hexdigest()
    for material, seed, symbol, side in (
        ("SOL_USDT:short|BTC_USDT:long", 1, "SOL_USDT", Side.SHORT),
        ("BTC_USDT:long|BTC_USDT:long", 0, "BTC_USDT", Side.LONG),
        ("BTC_USDT:long|SOL_USDT:short", 0, "SOL_USDT", Side.SHORT),
    ):
        with pytest.raises(ValueError, match="candidate material"):
            TargetSelection(
                symbol=symbol,
                side=side,
                loss_layers=5,
                candidate_digest=digest,
                selection_seed=seed,
                candidate_material=material,
            )


@pytest.mark.parametrize("legacy_seed", (0, 2, 2_147_483_647))
def test_retained_tie_repairs_legacy_seed_to_selected_sorted_index(legacy_seed):
    prior = TargetSelection(
        symbol="SOL_USDT",
        side=Side.SHORT,
        loss_layers=6,
        candidate_digest=hashlib.sha256(
            b"BTC_USDT:long|SOL_USDT:short"
        ).hexdigest(),
        selection_seed=legacy_seed,
    )

    selected = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=6, active_layers=11),
            candidate("SOL_USDT", Side.SHORT, loss_layers=6, active_layers=8),
        ),
        prior=prior,
        choose_index=lambda _length: (_ for _ in ()).throw(
            AssertionError("legacy seed repair must not randomize the retained target")
        ),
    )

    assert selected.symbol == "SOL_USDT"
    assert selected.side is Side.SHORT
    assert selected.selection_seed == 1


def test_selection_index_factory_must_return_a_bounded_integer():
    tied = (
        candidate("BTC_USDT", Side.LONG, loss_layers=2, active_layers=2),
        candidate("SOL_USDT", Side.SHORT, loss_layers=2, active_layers=2),
    )

    for invalid in (-1, 2, True):
        with pytest.raises((TypeError, ValueError), match="index"):
            select_group_target(
                tied,
                prior=None,
                choose_index=lambda _length, invalid=invalid: invalid,
            )


def test_one_target_is_classified_into_exactly_three_execution_modes():
    assert (
        aggregation_mode(
            "SOXL_USDT", Side.LONG, "SOXL_USDT", Side.LONG
        )
        is AggregationMode.SAME_DIRECTION
    )
    assert (
        aggregation_mode(
            "SOXL_USDT", Side.LONG, "SOXL_USDT", Side.SHORT
        )
        is AggregationMode.SAME_CONTRACT_CROSS_SIDE
    )
    assert (
        aggregation_mode("ETH_USDT", Side.SHORT, "BTC_USDT", Side.LONG)
        is AggregationMode.CROSS_CONTRACT
    )


def test_same_contract_modes_size_from_frozen_full_target_reference():
    plan = plan_reference_target_quantity(
        target_reference_quantity=D("8"),
        target_loss_layers=4,
        size_step=D("1"),
    )
    midpoint = plan_reference_target_quantity(
        target_reference_quantity=D("5"),
        target_loss_layers=1,
        size_step=D("1"),
    )

    assert plan.selection_share == D("0.125")
    assert plan.raw_target_quantity == D("1")
    assert plan.target_quantity == D("1")
    assert midpoint.raw_target_quantity == D("2.5")
    assert midpoint.target_quantity == D("3")


def test_target_quantity_uses_source_tail_entry_notional_and_target_contract_value():
    plan = plan_cross_symbol_quantity(
        source_quantity=D("3"),
        source_contract_multiplier=D("0.001"),
        source_entry_price=D("10000"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("50"),
        target_loss_layers=10,
        size_step=D("1"),
    )

    assert plan.selection_share == D("0.05")
    assert plan.raw_target_quantity == D("3")
    assert plan.target_quantity == D("3")


def test_target_quantity_half_up_rounds_after_cross_contract_value_conversion():
    plan = plan_cross_symbol_quantity(
        source_quantity=D("3"),
        source_contract_multiplier=D("0.001"),
        source_entry_price=D("10000"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("100"),
        target_loss_layers=10,
        size_step=D("1"),
    )

    assert plan.selection_share == D("0.05")
    assert plan.raw_target_quantity == D("1.5")
    assert plan.target_quantity == D("2")


def test_target_quantity_enforces_one_contract_with_decimal_size_step():
    plan = plan_cross_symbol_quantity(
        source_quantity=D("1"),
        source_contract_multiplier=D("0.01"),
        source_entry_price=D("40"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("100"),
        target_loss_layers=5,
        size_step=D("0.1"),
    )

    assert plan.raw_target_quantity == D("0.04")
    assert plan.target_quantity == D("1")


def test_target_quantity_half_up_rounds_on_decimal_size_step():
    plan = plan_cross_symbol_quantity(
        source_quantity=D("21"),
        source_contract_multiplier=D("0.01"),
        source_entry_price=D("50"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("100"),
        target_loss_layers=5,
        size_step=D("0.1"),
    )

    assert plan.raw_target_quantity == D("1.05")
    assert plan.target_quantity == D("1.1")


def test_short_source_profit_minus_long_target_loss_uses_source_notional():
    result = combined_profit_rate(
        source=PnlLeg(
            side=Side.SHORT,
            quantity=D("2"),
            contract_multiplier=D("0.01"),
            entry_price=D("2000"),
            close_price=D("1900"),
        ),
        target=PnlLeg(
            side=Side.LONG,
            quantity=D("1"),
            contract_multiplier=D("0.001"),
            entry_price=D("70000"),
            close_price=D("68000"),
        ),
    )

    assert result.source_pnl_usdt == D("2")
    assert result.target_pnl_usdt == D("-2")
    assert result.combined_pnl_usdt == D("0")
    assert result.source_notional_usdt == D("40")
    assert result.rate == D("0")


def test_minimum_target_contract_notional_must_be_below_source_notional():
    assert minimum_target_contract_is_safe(
        source_notional_usdt=D("40"),
        target_contract_multiplier=D("0.001"),
        target_close_price=D("39000"),
    )
    assert not minimum_target_contract_is_safe(
        source_notional_usdt=D("40"),
        target_contract_multiplier=D("0.001"),
        target_close_price=D("40000"),
    )


@pytest.mark.parametrize("target_loss_layers", [0, 32, True])
def test_target_loss_layers_are_bounded_integers(target_loss_layers):
    with pytest.raises((TypeError, ValueError)):
        plan_cross_symbol_quantity(
            source_quantity=D("3"),
            source_contract_multiplier=D("0.001"),
            source_entry_price=D("10000"),
            target_contract_multiplier=D("0.01"),
            target_reference_price=D("100"),
            target_loss_layers=target_loss_layers,
            size_step=D("1"),
        )


def test_target_candidate_accepts_theoretical_depth_above_active_layers():
    value = TargetCandidate(
        symbol="BTC_USDT",
        side=Side.LONG,
        loss_layers=11,
        active_layers=10,
    )

    assert value.loss_layers == 11


def test_layer_thirty_one_is_valid_for_selection_and_sizing():
    selected = select_group_target(
        (candidate("BTC_USDT", Side.LONG, loss_layers=31, active_layers=31),),
        prior=None,
        choose_index=lambda _length: 0,
    )
    plan = plan_cross_symbol_quantity(
        source_quantity=D("31"),
        source_contract_multiplier=D("1"),
        source_entry_price=D("2"),
        target_contract_multiplier=D("1"),
        target_reference_price=D("1"),
        target_loss_layers=31,
        size_step=D("1"),
    )

    assert selected.loss_layers == 31
    assert plan.real_target_layer == 31
    assert plan.selection_share == D("0.016129032258064516")


def test_batch_quote_rejects_negative_remaining_quantity():
    with pytest.raises(ValueError, match="remaining_quantity"):
        BatchQuote(1, D("-1"), D("100"))
