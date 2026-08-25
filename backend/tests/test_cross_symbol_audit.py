from decimal import Decimal

from app.api.position_audit import _cross_symbol_aggregate_audit
from app.models import StrategyGroupSymbol, StrategyRun
from app.services.group_aggregation_repository import GroupAggregationRepository
from tests.cross_symbol_fixtures import cross_symbol_context
from tests.test_group_aggregation_repository import plan


def test_cross_symbol_audit_uses_target_layers_and_has_no_virtual_price(tmp_path):
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group, _ = repo.advance_tracking_metrics(
        group.id,
        expected_version=group.version,
        source_pnl_usdt=Decimal("2"),
        target_pnl_usdt=Decimal("-0.75"),
        combined_pnl_usdt=Decimal("1.25"),
        current_profit_rate=Decimal("1.25"),
    )

    with database.session() as session:
        payloads = _cross_symbol_aggregate_audit(
            session,
            run=session.get(StrategyRun, ids["ETH_USDT:run"]),
            group_symbol=session.get(
                StrategyGroupSymbol, ids["ETH_USDT:symbol"]
            ),
        )
        payload = payloads[0].model_dump()

    assert payload["owner_contract"] == "ETH_USDT"
    assert payload["target_contract"] == "BTC_USDT"
    assert payload["target_layer_count"] == 10
    assert payload["selection_share"] == "0.05"
    assert payload["target_quantity"] == "2"
    assert payload["projected_combined_pnl_usdt"] == "1.25"
    assert payload["current_profit_rate"] == "1.25"
    assert "virtual_price" not in payload


def test_cross_symbol_audit_is_visible_on_target_run(tmp_path):
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    repo.upsert_tracking_group(plan(ids))

    with database.session() as session:
        payloads = _cross_symbol_aggregate_audit(
            session,
            run=session.get(StrategyRun, ids["BTC_USDT:run"]),
            group_symbol=session.get(
                StrategyGroupSymbol, ids["BTC_USDT:symbol"]
            ),
        )

    assert len(payloads) == 1
    assert payloads[0].source_contract == "ETH_USDT"
    assert payloads[0].target_contract == "BTC_USDT"
