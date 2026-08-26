from __future__ import annotations

from types import SimpleNamespace
from decimal import Decimal

import pytest

from app.services.cross_symbol_price_index import (
    CrossSymbolPriceIndex,
    LinearAggregateFormula,
)


def _group(group_id: int, source: str, target: str):
    return SimpleNamespace(
        id=group_id,
        source_contract=source,
        target_contract=target,
    )


def test_dependency_index_returns_only_groups_touched_by_contract() -> None:
    index = CrossSymbolPriceIndex()
    first = _group(1, "BNB_USDT", "SOXL_USDT")
    second = _group(2, "RKLB_USDT", "SOXL_USDT")

    index.replace((first, second))

    assert [item.id for item in index.affected("BNB_USDT")] == [1]
    assert [item.id for item in index.affected("RKLB_USDT")] == [2]
    assert [item.id for item in index.affected("SOXL_USDT")] == [1, 2]
    assert index.affected("ETH_USDT") == ()


def test_dependency_index_rejects_duplicate_group_identity() -> None:
    index = CrossSymbolPriceIndex()

    with pytest.raises(ValueError, match="duplicated"):
        index.replace(
            (
                _group(7, "BNB_USDT", "SOXL_USDT"),
                _group(7, "RKLB_USDT", "SOXL_USDT"),
            )
        )


def test_linear_formula_matches_hand_calculated_two_leg_pnl() -> None:
    formula = LinearAggregateFormula(
        source_coefficient=Decimal("-0.2"),
        target_coefficient=Decimal("0.1"),
        constant_term=Decimal("10"),
        source_notional=Decimal("20"),
    )

    metric = formula.evaluate(Decimal("90"), Decimal("80"))

    assert metric.combined_pnl_usdt == Decimal("0")
    assert metric.rate == Decimal("0")


def test_formula_from_group_preserves_existing_percent_rate_and_leg_pnl() -> None:
    group = SimpleNamespace(
        id=7,
        version=3,
        source_side="short",
        source_quantity=Decimal("2"),
        source_contract_multiplier=Decimal("0.01"),
        source_entry_price=Decimal("101"),
        target_side="long",
        target_quantity=Decimal("2"),
        target_contract_multiplier=Decimal("0.001"),
        target_reference_price=Decimal("101"),
        source_notional_usdt=Decimal("2.02"),
    )

    metric = LinearAggregateFormula.from_group(group).evaluate(
        Decimal("80"), Decimal("99")
    )

    assert metric.group_id == 7
    assert metric.group_version == 3
    assert metric.source_pnl_usdt == Decimal("0.420000000000000000")
    assert metric.target_pnl_usdt == Decimal("-0.004000000000000000")
    assert metric.combined_pnl_usdt == Decimal("0.416000000000000000")
    assert metric.rate == Decimal("20.594059405940594059")
