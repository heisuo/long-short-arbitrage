from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.services.cross_symbol_price_index import CrossSymbolPriceIndex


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
