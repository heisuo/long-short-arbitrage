import json
from decimal import Decimal

from sqlalchemy import func, select

from app.models import (
    ApiConnection,
    AuditLog,
    ContractCache,
    CrossAggregateGroup,
    ExecutionIntent,
    ExecutionRunRuntime,
    ManagedOrder,
    ReplenishmentRuleModel,
    SideCycle,
    StrategyConfig,
    StrategyRun,
)
from tests.test_gate_api import FullGateClient, PASSWORD
from app.services.execution_repository import ExecutionRepository


def setup_strategy_context(client):
    auth = client.post("/api/auth/initialize", json={"password": PASSWORD}).json()
    headers = {"X-CSRF-Token": auth["csrf_token"]}
    client.app.state.gate_client_factory = FullGateClient
    connection = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate TestNet",
            "environment": "testnet",
            "api_key": "PUBLICKEY123456789",
            "api_secret": "super-private-secret",
        },
    ).json()
    client.post(
        "/api/gate/contracts/refresh",
        params={"connection_id": connection["id"]},
        headers=headers,
    )
    return headers, connection


def test_new_strategy_uses_only_the_approved_default_template(client):
    headers, connection = setup_strategy_context(client)

    response = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "BTC 多空双开",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
        },
    )

    assert response.status_code == 201
    strategy = response.json()
    assert strategy["direction"] == "both"
    assert strategy["cycle_mode"] == "single"
    assert strategy["leverage"] == "20.00000000"
    assert strategy["base_margin_usdt"] == "2.50000000"
    assert strategy["opening_double_enabled"] is True
    assert strategy["cross_first_order_aggregate_enabled"] is False
    assert strategy["first_order_share"] == "0.100000"
    assert strategy["max_layers"] == 30
    assert len(strategy["replenishment_rules"]) == 30
    assert strategy["replenishment_rules"][0] == {
        "layer_no": 1,
        "quantity_multiple": "1.00000000",
        "price_gap_rate": "2.00000000",
        "callback_rate": "0.50000000",
    }
    assert len(strategy["take_profit_tiers"]) == 4
    assert strategy["take_profit_tiers"][0]["activation_profit_rate"] == "1.50000000"
    assert strategy["take_profit_tiers"][0]["peak_drawdown_rate"] == "15.00000000"


def test_cross_first_order_option_round_trips_update_and_clone(client):
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "Cross aggregate",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
            "cross_first_order_aggregate_enabled": True,
        },
    )

    assert strategy.status_code == 201
    assert strategy.json()["cross_first_order_aggregate_enabled"] is True

    updated = client.patch(
        f"/api/strategies/{strategy.json()['id']}",
        headers=headers,
        json={"cross_first_order_aggregate_enabled": False},
    )
    assert updated.status_code == 200
    assert updated.json()["cross_first_order_aggregate_enabled"] is False

    client.patch(
        f"/api/strategies/{strategy.json()['id']}",
        headers=headers,
        json={"cross_first_order_aggregate_enabled": True},
    )
    cloned = client.post(
        f"/api/strategies/{strategy.json()['id']}/clone", headers=headers
    )
    assert cloned.status_code == 201
    assert cloned.json()["cross_first_order_aggregate_enabled"] is True


def test_strategy_preview_reports_30_31_32_units(client):
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "BTC 多空双开",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
        },
    ).json()

    response = client.post(
        f"/api/strategies/{strategy['id']}/preview", headers=headers
    )

    assert response.status_code == 200
    preview = response.json()
    assert [row["layer"] for row in preview["checkpoints"]] == [5, 10, 15, 20, 25, 30]
    assert preview["checkpoints"][-1]["replenishment_units"] == "30"
    assert preview["checkpoints"][-1]["normal_units"] == "31"
    assert preview["checkpoints"][-1]["opening_double_units"] == "32"
    assert preview["combination_mode"] == "tail_plus_layer_decaying_base_share"
    assert preview["first_order_share"] == "50% ÷ N，四舍五入，最低 1 张"


def test_strategy_validation_checks_contract_leverage_and_minimum_size(client):
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "BTC 多空双开",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
        },
    ).json()

    valid = client.post(f"/api/strategies/{strategy['id']}/validate", headers=headers)
    assert valid.status_code == 200
    assert valid.json()["status"] == "validated"

    client.patch(
        f"/api/strategies/{strategy['id']}",
        headers=headers,
        json={"leverage": "101"},
    )
    invalid = client.post(f"/api/strategies/{strategy['id']}/validate", headers=headers)
    assert invalid.status_code == 422
    assert "最大杠杆" in invalid.json()["detail"]


def test_strategy_validation_rejects_non_fixed_replenishment_size(test_context):
    client, database, _settings = test_context
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={"name": "BTC", "api_connection_id": connection["id"], "symbol": "BTC_USDT"},
    ).json()
    with database.session() as session:
        first_rule = session.scalar(
            select(ReplenishmentRuleModel).where(
                ReplenishmentRuleModel.strategy_id == strategy["id"],
                ReplenishmentRuleModel.layer_no == 1,
            )
        )
        first_rule.quantity_multiple = Decimal("2")
        session.commit()

    response = client.post(f"/api/strategies/{strategy['id']}/validate", headers=headers)

    assert response.status_code == 422
    assert "补仓仓位倍数必须固定为 1B" in response.json()["detail"]


def test_material_edit_returns_validated_strategy_to_draft(client):
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={"name": "BTC", "api_connection_id": connection["id"], "symbol": "BTC_USDT"},
    ).json()
    client.post(f"/api/strategies/{strategy['id']}/validate", headers=headers)

    updated = client.patch(
        f"/api/strategies/{strategy['id']}",
        headers=headers,
        json={"base_margin_usdt": "3"},
    )

    assert updated.status_code == 200
    assert updated.json()["status"] == "draft"


def test_strategy_execution_identity_is_frozen_after_first_run(test_context):
    client, database, _settings = test_context
    headers, connection = setup_strategy_context(client)
    second_connection = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate TestNet Second",
            "environment": "testnet",
            "api_key": "SECONDKEY123456789",
            "api_secret": "second-private-secret",
        },
    ).json()
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "Frozen BTC",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
        },
    ).json()
    ExecutionRepository(database).create_run(
        strategy["id"],
        connection["id"],
        "testnet",
        {},
        source_namespace="gate.testnet.frozen.usdt",
    )

    for mutation in (
        {"symbol": "ETH_USDT"},
        {"settle": "usdt"},
        {"api_connection_id": second_connection["id"]},
    ):
        response = client.patch(
            f"/api/strategies/{strategy['id']}",
            headers=headers,
            json=mutation,
        )
        assert response.status_code == 409

    active_update = client.patch(
        f"/api/strategies/{strategy['id']}",
        headers=headers,
        json={"base_margin_usdt": "3"},
    )
    assert active_update.status_code == 409
    assert "一键平仓" in active_update.json()["detail"]


def _active_live_strategy(test_context):
    client, database, settings = test_context
    headers, connection = setup_strategy_context(client)
    strategy = client.post(
        "/api/strategies",
        headers=headers,
        json={
            "name": "Live BTC",
            "api_connection_id": connection["id"],
            "symbol": "BTC_USDT",
            "cycle_mode": "cycle",
            "leverage": "20",
            "base_margin_usdt": "0.5",
            "opening_double_enabled": False,
        },
    ).json()
    with database.session() as session:
        stored_connection = session.get(ApiConnection, connection["id"])
        stored_connection.environment = "live"
        stored_connection.purpose = "trading"
        stored_connection.status = "valid"
        stored_connection.allowed_contracts_json = '["BTC_USDT"]'
        contract = session.scalar(
            select(ContractCache).where(ContractCache.symbol == "BTC_USDT")
        )
        contract.environment = "live"
        stored_strategy = session.get(StrategyConfig, strategy["id"])
        stored_strategy.status = "running"
        snapshot = {
            "symbol": "BTC_USDT",
            "settle": "usdt",
            "leverage": "20",
            "base_margin_usdt": "0.5",
            "opening_double_enabled": False,
            "cycle_mode": "cycle",
            "first_order_share": "0.10",
            "max_layers": stored_strategy.max_layers,
            "replenishment_rules": [
                {
                    "layer_no": item.layer_no,
                    "quantity_multiple": str(item.quantity_multiple),
                    "price_gap_rate": str(item.price_gap_rate),
                    "callback_rate": str(item.callback_rate),
                }
                for item in stored_strategy.replenishment_rules
            ],
            "take_profit_tiers": [
                {
                    "tier_no": item.tier_no,
                    "activation_profit_rate": str(item.activation_profit_rate),
                    "peak_drawdown_rate": str(item.peak_drawdown_rate),
                }
                for item in stored_strategy.take_profit_tiers
            ],
        }
        run = StrategyRun(
            strategy_id=stored_strategy.id,
            api_connection_id=stored_connection.id,
            environment="live",
            source_namespace="gate:live:test-account:usdt",
            settle="usdt",
            contract="BTC_USDT",
            status="running",
            desired_state="running",
            config_snapshot_json=json.dumps(snapshot, sort_keys=True, separators=(",", ":")),
        )
        session.add(run)
        session.flush()
        session.add(ExecutionRunRuntime(run_id=run.id))
        cycle = SideCycle(run_id=run.id, side="long", cycle_no=1, status="running")
        session.add(cycle)
        session.commit()
        run_id = run.id
        cycle_id = cycle.id
    settings.execution_mode = "live"
    settings.execution_worker_enabled = True
    settings.live_trading_ack = "GATE_LIVE_REAL_FUNDS"
    settings.live_allowed_contracts = "BTC_USDT"
    settings.live_max_leverage = Decimal("100")
    settings.live_max_base_margin_usdt = Decimal("10")
    settings.live_max_order_contracts = 1_000_000
    settings.live_max_strategy_margin_usdt = Decimal("10000")
    settings.live_strategy_id = strategy["id"]
    return client, database, headers, strategy["id"], run_id, cycle_id


def test_live_base_margin_update_changes_strategy_and_run_snapshot_atomically(
    test_context,
):
    client, database, headers, strategy_id, run_id, _cycle_id = _active_live_strategy(
        test_context
    )
    with database.session() as session:
        previous_version = session.get(StrategyRun, run_id).version

    response = client.patch(
        f"/api/strategies/{strategy_id}/base-margin",
        headers=headers,
        json={"base_margin_usdt": "1.5"},
    )

    assert response.status_code == 200
    assert response.json()["base_margin_usdt"] == "1.50000000"
    assert response.json()["status"] == "running"
    with database.session() as session:
        strategy = session.get(StrategyConfig, strategy_id)
        run = session.get(StrategyRun, run_id)
        audit = session.scalar(
            select(AuditLog)
            .where(AuditLog.event_type == "strategy.base_margin.update")
            .order_by(AuditLog.id.desc())
        )
        assert strategy.base_margin_usdt == Decimal("1.5")
        assert json.loads(run.config_snapshot_json)["base_margin_usdt"] == "1.5"
        assert run.version == previous_version + 1
        assert json.loads(audit.redacted_detail) == {
            "new_base_margin_usdt": "1.5",
            "old_base_margin_usdt": "0.5",
            "run_id": run_id,
        }


def test_live_base_margin_update_is_idempotent_for_same_value(test_context):
    client, database, headers, strategy_id, run_id, _cycle_id = _active_live_strategy(
        test_context
    )
    first = client.patch(
        f"/api/strategies/{strategy_id}/base-margin",
        headers=headers,
        json={"base_margin_usdt": "1.5"},
    )
    with database.session() as session:
        version = session.get(StrategyRun, run_id).version
        audits = session.scalar(
            select(func.count())
            .select_from(AuditLog)
            .where(AuditLog.event_type == "strategy.base_margin.update")
        )

    second = client.patch(
        f"/api/strategies/{strategy_id}/base-margin",
        headers=headers,
        json={"base_margin_usdt": "1.5"},
    )

    assert first.status_code == second.status_code == 200
    with database.session() as session:
        assert session.get(StrategyRun, run_id).version == version
        assert session.scalar(
            select(func.count())
            .select_from(AuditLog)
            .where(AuditLog.event_type == "strategy.base_margin.update")
        ) == audits


def test_live_base_margin_update_rejects_value_over_authority(test_context):
    client, _database, headers, strategy_id, _run_id, _cycle_id = (
        _active_live_strategy(test_context)
    )
    client.app.state.settings.live_max_base_margin_usdt = Decimal("1")

    response = client.patch(
        f"/api/strategies/{strategy_id}/base-margin",
        headers=headers,
        json={"base_margin_usdt": "1.5"},
    )

    assert response.status_code == 409


def test_live_base_margin_update_rejects_transient_create_intent(test_context):
    client, database, headers, strategy_id, run_id, cycle_id = _active_live_strategy(
        test_context
    )
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycle_id,
            side="long",
            source_namespace="gate:live:test-account:usdt",
            purpose="replenishment",
            kind="price_triggered",
            client_tag="t-hot-margin-transient",
            requested_quantity=Decimal("1"),
            trigger_price=Decimal("60000"),
            reduce_only=False,
            layer_no=1,
            status="prepared",
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="hot-margin-transient",
                payload_json="{}",
                status="prepared",
            )
        )
        session.commit()

    response = client.patch(
        f"/api/strategies/{strategy_id}/base-margin",
        headers=headers,
        json={"base_margin_usdt": "1.5"},
    )

    assert response.status_code == 409
    assert "订单" in response.json()["detail"]


def test_cross_first_order_aggregate_hot_enable_updates_snapshot_and_runtime(
    test_context,
):
    client, database, headers, strategy_id, run_id, _cycle_id = (
        _active_live_strategy(test_context)
    )

    response = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": True},
    )

    assert response.status_code == 200
    assert response.json()["enabled"] is True
    assert response.json()["runtime_status"] == "enabled_waiting_cycle"
    with database.session() as session:
        strategy = session.get(StrategyConfig, strategy_id)
        run = session.get(StrategyRun, run_id)
        runtime = session.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run_id
            )
        )
        assert strategy.cross_first_order_aggregate_enabled is True
        assert json.loads(run.config_snapshot_json)[
            "cross_first_order_aggregate_enabled"
        ] is True
        assert runtime.cross_first_order_aggregate_status == (
            "enabled_waiting_cycle"
        )


def test_cross_first_order_aggregate_hot_update_is_idempotent_and_blocks_cancel_transient(
    test_context,
):
    client, database, headers, strategy_id, run_id, cycle_id = (
        _active_live_strategy(test_context)
    )
    first = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": True},
    )
    second = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": True},
    )
    assert first.status_code == second.status_code == 200
    assert first.json()["run_version"] == second.json()["run_version"]

    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycle_id,
            side="long",
            source_namespace="gate:live:test-account:usdt",
            purpose="replenishment",
            kind="price_triggered",
            client_tag="t-cross-toggle-cancel",
            requested_quantity=Decimal("1"),
            trigger_price=Decimal("60000"),
            reduce_only=False,
            layer_no=1,
            status="cancel_pending",
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run_id,
                managed_order_id=order.id,
                side="long",
                kind="cancel_price_triggered",
                idempotency_key="cross-toggle-cancel",
                payload_json="{}",
                status="dispatching",
            )
        )
        session.commit()

    blocked = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": False},
    )
    assert blocked.status_code == 409
    assert "撤销订单" in blocked.json()["detail"]


def test_cross_first_order_hot_disable_cancels_unsent_planned_group(
    test_context,
):
    client, database, headers, strategy_id, run_id, cycle_id = (
        _active_live_strategy(test_context)
    )
    enabled = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": True},
    )
    assert enabled.status_code == 200
    with database.session() as session:
        opposite = SideCycle(
            run_id=run_id,
            side="short",
            cycle_no=1,
            status="running",
        )
        session.add(opposite)
        session.flush()
        group = CrossAggregateGroup(
            run_id=run_id,
            initiator_cycle_id=cycle_id,
            opposite_cycle_id=opposite.id,
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("24"),
            aggregate_quantity=Decimal("8"),
            net_quantity=Decimal("16"),
            initiator_reference_price=Decimal("300"),
            opposite_reference_price=Decimal("100"),
            virtual_price=Decimal("400"),
        )
        session.add(group)
        session.commit()
        group_id = group.id

    disabled = client.patch(
        f"/api/strategies/{strategy_id}/cross-first-order-aggregate",
        headers=headers,
        json={"enabled": False},
    )

    assert disabled.status_code == 200
    assert disabled.json()["runtime_status"] == "disabled"
    with database.session() as session:
        assert session.get(CrossAggregateGroup, group_id).status == "canceled"
