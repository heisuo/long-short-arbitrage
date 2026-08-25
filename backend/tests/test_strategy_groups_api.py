import json
from decimal import Decimal

from sqlalchemy import func, select

from app.models import (
    ApiConnection,
    ContractCache,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
)
from tests.test_strategies_api import setup_strategy_context


def setup_group_context(test_context):
    client, database, _settings = test_context
    headers, connection = setup_strategy_context(client)
    with database.session() as session:
        account = session.get(ApiConnection, connection["id"])
        account.allowed_contracts_json = json.dumps(["BTC_USDT", "ETH_USDT"])
        session.add(
            ContractCache(
                environment=account.environment,
                settle="usdt",
                symbol="ETH_USDT",
                status="trading",
                mark_price=Decimal("3200"),
                funding_rate=Decimal("0.0001"),
                quanto_multiplier=Decimal("0.001"),
                order_size_min=Decimal("1"),
                order_size_max=Decimal("1000000"),
                order_size_step=Decimal("1"),
                price_precision=2,
                leverage_max=Decimal("100"),
            )
        )
        session.commit()
    return client, database, headers, connection


def create_group(client, headers, connection_id: int, name: str = "主套利组"):
    return client.post(
        "/api/strategy-groups",
        headers=headers,
        json={
            "name": name,
            "api_connection_id": connection_id,
            "cross_symbol_aggregate_enabled": True,
            "symbols": [
                {
                    "contract": "BTC_USDT",
                    "leverage": "10",
                    "base_margin_usdt": "5",
                },
                {
                    "contract": "ETH_USDT",
                    "leverage": "20",
                    "base_margin_usdt": "3",
                },
            ],
        },
    )


def test_create_group_uses_shared_rules_and_per_symbol_risk(test_context):
    client, database, headers, connection = setup_group_context(test_context)

    response = create_group(client, headers, connection["id"])

    assert response.status_code == 201
    payload = response.json()
    assert payload["name"] == "主套利组"
    assert payload["cross_symbol_aggregate_enabled"] is True
    assert [item["contract"] for item in payload["symbols"]] == [
        "BTC_USDT",
        "ETH_USDT",
    ]
    assert payload["symbols"][0]["leverage"] == "10.00000000"
    assert payload["symbols"][1]["base_margin_usdt"] == "3.00000000"
    assert len(payload["replenishment_rules"]) == 30
    assert len(payload["take_profit_tiers"]) == 4
    with database.session() as session:
        assert session.scalar(select(func.count()).select_from(StrategyConfig)) == 2
        assert session.scalar(select(func.count()).select_from(StrategyGroupSymbol)) == 2
        assert all(
            strategy.opening_double_enabled is False
            for strategy in session.scalars(select(StrategyConfig))
        )


def test_create_group_persists_each_symbol_cross_roles(test_context):
    client, _database, headers, connection = setup_group_context(test_context)

    response = client.post(
        "/api/strategy-groups",
        headers=headers,
        json={
            "name": "role-controls",
            "api_connection_id": connection["id"],
            "cross_symbol_aggregate_enabled": True,
            "symbols": [
                {
                    "contract": "BTC_USDT",
                    "leverage": "10",
                    "base_margin_usdt": "5",
                    "replenishment_enabled": False,
                    "source_enabled": True,
                    "target_enabled": False,
                }
            ],
        },
    )

    assert response.status_code == 201
    symbol = response.json()["symbols"][0]
    assert symbol["replenishment_enabled"] is False
    assert symbol["source_enabled"] is True
    assert symbol["target_enabled"] is False


def test_symbol_exit_only_and_close_all_are_distinct_commands(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()
    with database.session() as session:
        stored = session.get(StrategyGroup, group["id"])
        stored.status = "running"
        for symbol in stored.symbols:
            symbol.lifecycle_state = "running"
        session.commit()

    first, second = group["symbols"]
    exit_only = client.post(
        f"/api/strategy-groups/{group['id']}/symbols/{first['id']}/exit-only",
        headers=headers,
    )
    close_all = client.post(
        f"/api/strategy-groups/{group['id']}/symbols/{second['id']}/close",
        headers=headers,
    )

    assert exit_only.status_code == close_all.status_code == 200
    assert exit_only.json()["lifecycle_state"] == "exit_only_requested"
    assert close_all.json()["lifecycle_state"] == "close_requested"


def test_second_group_on_same_account_cannot_be_started(test_context):
    client, _database, headers, connection = setup_group_context(test_context)
    first = create_group(client, headers, connection["id"], "first").json()
    second = create_group(client, headers, connection["id"], "second").json()

    accepted = client.post(
        f"/api/strategy-groups/{first['id']}/symbols/{first['symbols'][0]['id']}/start",
        headers=headers,
    )
    blocked = client.post(
        f"/api/strategy-groups/{second['id']}/symbols/{second['symbols'][0]['id']}/start",
        headers=headers,
    )

    assert accepted.status_code == 200
    assert accepted.json()["lifecycle_state"] == "start_requested"
    assert blocked.status_code == 409
    assert "活动策略组" in blocked.json()["detail"]


def test_running_group_accepts_new_symbol_without_starting_it(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = client.post(
        "/api/strategy-groups",
        headers=headers,
        json={
            "name": "runtime-add",
            "api_connection_id": connection["id"],
            "symbols": [
                {
                    "contract": "BTC_USDT",
                    "leverage": "10",
                    "base_margin_usdt": "5",
                }
            ],
        },
    ).json()
    with database.session() as session:
        session.get(StrategyGroup, group["id"]).status = "running"
        existing = session.get(StrategyConfig, group["symbols"][0]["strategy_id"])
        existing.opening_double_enabled = True
        session.commit()

    response = client.post(
        f"/api/strategy-groups/{group['id']}/symbols",
        headers=headers,
        json={
            "contract": "ETH_USDT",
            "leverage": "20",
            "base_margin_usdt": "3",
        },
    )

    assert response.status_code == 201
    assert response.json()["contract"] == "ETH_USDT"
    assert response.json()["lifecycle_state"] == "stopped"
    with database.session() as session:
        assert session.scalar(
            select(func.count())
            .select_from(StrategyGroupSymbol)
            .where(StrategyGroupSymbol.group_id == group["id"])
        ) == 2
        opening_double_by_contract = {
            strategy.symbol: strategy.opening_double_enabled
            for strategy in session.scalars(
                select(StrategyConfig).where(
                    StrategyConfig.id.in_(
                        [group["symbols"][0]["strategy_id"], response.json()["strategy_id"]]
                    )
                )
            )
        }
        assert opening_double_by_contract == {
            "BTC_USDT": True,
            "ETH_USDT": False,
        }


def test_symbol_risk_and_cross_roles_can_be_updated_independently(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()
    symbol = group["symbols"][0]

    response = client.patch(
        f"/api/strategy-groups/{group['id']}/symbols/{symbol['id']}",
        headers=headers,
        json={
            "leverage": "12",
            "base_margin_usdt": "6.5",
            "replenishment_enabled": False,
            "source_enabled": True,
            "target_enabled": False,
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["leverage"] == "12.00000000"
    assert payload["base_margin_usdt"] == "6.50000000"
    assert payload["replenishment_enabled"] is False
    assert payload["target_enabled"] is False
    with database.session() as session:
        legacy = session.get(StrategyConfig, payload["strategy_id"])
        assert legacy.leverage == Decimal("12.00000000")
        assert legacy.base_margin_usdt == Decimal("6.50000000")


def test_group_updates_reject_explicit_nulls(test_context):
    client, _database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()

    group_response = client.patch(
        f"/api/strategy-groups/{group['id']}",
        headers=headers,
        json={"name": None},
    )
    symbol_response = client.patch(
        f"/api/strategy-groups/{group['id']}/symbols/{group['symbols'][0]['id']}",
        headers=headers,
        json={"source_enabled": None},
    )

    assert group_response.status_code == 422
    assert symbol_response.status_code == 422


def test_group_owned_compatibility_strategy_rejects_legacy_patch(test_context):
    client, _database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()
    strategy_id = group["symbols"][0]["strategy_id"]

    response = client.patch(
        f"/api/strategies/{strategy_id}",
        headers=headers,
        json={"symbol": "ETH_USDT"},
    )

    assert response.status_code == 409
    assert "策略组" in response.json()["detail"]


def test_shared_rule_update_versions_group_and_syncs_legacy_strategies(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()

    response = client.patch(
        f"/api/strategy-groups/{group['id']}",
        headers=headers,
        json={
            "replenishment_rules": [
                {
                    "layer_no": 1,
                    "quantity_multiple": "1",
                    "price_gap_rate": "2",
                    "callback_rate": "0.5",
                },
                {
                    "layer_no": 2,
                    "quantity_multiple": "1",
                    "price_gap_rate": "3",
                    "callback_rate": "0.6",
                },
            ],
            "take_profit_tiers": [
                {
                    "tier_no": 1,
                    "activation_profit_rate": "1.1",
                    "peak_drawdown_rate": "0.2",
                },
                {
                    "tier_no": 2,
                    "activation_profit_rate": "2.2",
                    "peak_drawdown_rate": "0.4",
                },
                {
                    "tier_no": 3,
                    "activation_profit_rate": "3.3",
                    "peak_drawdown_rate": "0.6",
                },
                {
                    "tier_no": 4,
                    "activation_profit_rate": "4.4",
                    "peak_drawdown_rate": "0.8",
                },
            ],
        },
    )

    assert response.status_code == 200
    assert response.json()["config_version"] == 2
    assert len(response.json()["replenishment_rules"]) == 2
    with database.session() as session:
        strategies = list(session.scalars(select(StrategyConfig)).all())
        assert {item.max_layers for item in strategies} == {2}
        assert {
            tuple(rule.layer_no for rule in item.replenishment_rules)
            for item in strategies
        } == {(1, 2)}
        assert {
            tuple(tier.activation_profit_rate for tier in item.take_profit_tiers)
            for item in strategies
        } == {
            (
                Decimal("1.10000000"),
                Decimal("2.20000000"),
                Decimal("3.30000000"),
                Decimal("4.40000000"),
            )
        }


def test_running_group_rejects_snapshot_backed_rule_and_margin_changes(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection["id"]).json()
    with database.session() as session:
        stored = session.get(StrategyGroup, group["id"])
        stored.status = "running"
        stored.symbols[0].lifecycle_state = "running"
        session.commit()

    margin = client.patch(
        f"/api/strategy-groups/{group['id']}/symbols/{group['symbols'][0]['id']}",
        headers=headers,
        json={"base_margin_usdt": "9"},
    )
    rules = client.patch(
        f"/api/strategy-groups/{group['id']}",
        headers=headers,
        json={"replenishment_rules": group["replenishment_rules"][:2]},
    )

    assert margin.status_code == 409
    assert rules.status_code == 409
    assert "运行" in margin.json()["detail"]
    assert "运行" in rules.json()["detail"]
