from decimal import Decimal

import pytest

from app.domain.execution.group_aggregation import (
    combined_profit_rate,
    floating_loss_layer_count,
    minimum_target_contract_is_safe,
    plan_cross_symbol_quantity,
    select_group_target,
)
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


def test_target_selection_uses_floating_loss_layers_not_total_layers():
    selected = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=4, active_layers=10),
            candidate("SOL_USDT", Side.SHORT, loss_layers=7, active_layers=7),
        ),
        prior=None,
        choose=lambda rows: rows[0],
    )

    assert selected == TargetSelection(
        symbol="SOL_USDT",
        side=Side.SHORT,
        loss_layers=7,
        candidate_digest="SOL_USDT:short",
    )


def test_unchanged_tie_keeps_persisted_target_without_randomizing_again():
    prior = TargetSelection(
        symbol="BTC_USDT",
        side=Side.LONG,
        loss_layers=6,
        candidate_digest="BTC_USDT:long|SOL_USDT:short",
    )
    choose_calls = 0

    def choose(rows: tuple[TargetCandidate, ...]) -> TargetCandidate:
        nonlocal choose_calls
        choose_calls += 1
        return rows[-1]

    selected = select_group_target(
        (
            candidate("SOL_USDT", Side.SHORT, loss_layers=6, active_layers=8),
            candidate("BTC_USDT", Side.LONG, loss_layers=6, active_layers=11),
        ),
        prior=prior,
        choose=choose,
    )

    assert selected == prior
    assert choose_calls == 0


def test_new_unique_maximum_switches_target_immediately():
    prior = TargetSelection(
        symbol="BTC_USDT",
        side=Side.LONG,
        loss_layers=4,
        candidate_digest="BTC_USDT:long",
    )

    selected = select_group_target(
        (
            candidate("BTC_USDT", Side.LONG, loss_layers=4, active_layers=10),
            candidate("SOL_USDT", Side.SHORT, loss_layers=5, active_layers=7),
        ),
        prior=prior,
        choose=lambda rows: rows[0],
    )

    assert (selected.symbol, selected.side, selected.loss_layers) == (
        "SOL_USDT",
        Side.SHORT,
        5,
    )


def test_target_ten_layers_nineteen_reference_contracts_aggregates_one():
    plan = plan_cross_symbol_quantity(
        target_reference_quantity=D("19"),
        target_active_layers=10,
        size_step=D("1"),
    )

    assert plan.selection_share == D("0.05")
    assert plan.raw_target_quantity == D("0.95")
    assert plan.target_quantity == D("1")


def test_target_eleven_layers_preserves_execution_precision():
    plan = plan_cross_symbol_quantity(
        target_reference_quantity=D("19"),
        target_active_layers=11,
        size_step=D("1"),
    )

    assert plan.selection_share == D("0.045454545454545455")
    assert plan.target_quantity == D("1")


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


@pytest.mark.parametrize("target_active_layers", [0, 32, True])
def test_target_active_layers_are_bounded_integers(target_active_layers):
    with pytest.raises((TypeError, ValueError)):
        plan_cross_symbol_quantity(D("19"), target_active_layers, D("1"))


def test_target_candidate_rejects_loss_layers_above_active_layers():
    with pytest.raises(ValueError, match="loss_layers"):
        TargetCandidate(
            symbol="BTC_USDT",
            side=Side.LONG,
            loss_layers=11,
            active_layers=10,
        )


def test_batch_quote_rejects_negative_remaining_quantity():
    with pytest.raises(ValueError, match="remaining_quantity"):
        BatchQuote(1, D("-1"), D("100"))
