from datetime import datetime, timedelta, timezone
from decimal import Decimal

from app.models import (
    ApiConnection,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    ExecutionCycleRuntime,
    ExecutionRunRuntime,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)


PASSWORD = "local-admin-password-2026"
NOW = datetime(2026, 8, 11, 5, 0, tzinfo=timezone.utc)


def _seed(database):
    with database.session() as session:
        connection = ApiConnection(
            name="audit-api-live",
            environment="live",
            purpose="trading",
            account_identity="b" * 64,
            allowed_contracts_json='["SOXL_USDT","BTC_USDT"]',
            api_key_masked="MASK••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        strategy = StrategyConfig(
            name="audit-api-strategy",
            connection=connection,
            symbol="SOXL_USDT",
        )
        session.add(strategy)
        session.flush()
        active = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace="gate.live.audit-api.usdt",
            settle="usdt",
            contract="SOXL_USDT",
            config_snapshot_json="{}",
            status="running",
            desired_state="running",
            started_at=NOW,
        )
        stopped = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace="gate.live.audit-api-old.usdt",
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json="{}",
            status="stopped",
            desired_state="stopped",
            started_at=NOW - timedelta(days=1),
            stopped_at=NOW - timedelta(hours=1),
        )
        session.add_all((active, stopped))
        session.flush()

        def snapshot(run, *, index, at, status="matched"):
            available = status != "unavailable"
            return PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment="live",
                settle="usdt",
                contract=run.contract,
                observed_at=at,
                reason="startup_reconcile" if index == 1 else "order_reconciled",
                consistency_status=status,
                safe_error_code=("GATE_READ_FAILED" if not available else None),
                event_fingerprint=f"{index:064x}",
                gate_long_size=Decimal(str(index)) if available else None,
                gate_long_entry_price=Decimal("100") if available else None,
                gate_long_mark_price=Decimal("101") if available else None,
                gate_long_margin=Decimal("5") if available else None,
                gate_long_unrealized_pnl=Decimal("1") if available else None,
                gate_long_liquidation_price=Decimal("60") if available else None,
                gate_long_leverage=Decimal("20") if available else None,
                gate_short_size=Decimal(str(index)) if available else None,
                gate_short_entry_price=Decimal("102") if available else None,
                gate_short_mark_price=Decimal("101") if available else None,
                gate_short_margin=Decimal("5") if available else None,
                gate_short_unrealized_pnl=Decimal("1") if available else None,
                gate_short_liquidation_price=Decimal("160") if available else None,
                gate_short_leverage=Decimal("20") if available else None,
                local_long_size=Decimal(str(index)),
                local_long_average_price=Decimal("100"),
                local_short_size=Decimal(str(index)),
                local_short_average_price=Decimal("102"),
                open_ordinary_orders=0,
                open_condition_orders=1,
                created_at=at,
            )

        session.add_all(
            (
                snapshot(active, index=1, at=NOW - timedelta(minutes=2)),
                snapshot(active, index=2, at=NOW - timedelta(minutes=1)),
                snapshot(active, index=3, at=NOW - timedelta(minutes=1), status="unavailable"),
                snapshot(stopped, index=4, at=NOW),
            )
        )
        session.commit()
        return active.id, stopped.id


def test_position_audit_routes_require_authentication(client):
    assert client.get("/api/position-audit/latest").status_code == 401
    assert client.get("/api/position-audit/history").status_code == 401


def test_layers_return_only_current_open_batches(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    active_id, _stopped_id = _seed(database)
    with database.session() as session:
        run = session.get(StrategyRun, active_id)
        cycles = {}
        for side in ("long", "short"):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle

        rows = (
            (101, cycles["long"], 1, 0, "7", "0", "132"),
            (102, cycles["long"], 2, 1, "7", "3", "129"),
            (103, cycles["long"], 3, 2, "7", "7", "126"),
            (104, cycles["short"], 1, 1, "7", "6", "134"),
            (105, cycles["short"], 2, 2, "8", "8", "137"),
        )
        batches = {}
        for order_id, cycle, sequence, layer, original, remaining, price in rows:
            order = ManagedOrder(
                id=order_id,
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=cycle.side,
                source_namespace=run.source_namespace,
                purpose="initial" if layer == 0 else "replenishment",
                kind="ordinary",
                client_tag=f"t-audit-layer-{order_id}",
                gate_order_id=str(9000 + order_id),
                status="filled",
                requested_quantity=Decimal(original),
                filled_quantity=Decimal(original),
                terminal_fill_quantity=Decimal(original),
                average_fill_price=Decimal(price),
                reduce_only=False,
                layer_no=layer,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            batch = VirtualBatch(
                side_cycle_id=cycle.id,
                sequence_no=sequence,
                layer_no=layer,
                source_order_id=order.id,
                original_quantity=Decimal(original),
                remaining_quantity=Decimal(remaining),
                average_price=Decimal(price),
                opened_at=NOW,
            )
            session.add(batch)
            batches[(cycle.side, sequence)] = batch
        session.flush()
        session.add(
            ExecutionCycleRuntime(
                side_cycle_id=cycles["long"].id,
                rolling_base_batch_id=batches[("long", 2)].id,
                rolling_base_reference_quantity=Decimal("7"),
                rolling_base_reference_average_price=Decimal("129"),
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    response = client.get("/api/position-audit/layers")

    assert response.status_code == 200
    assert len(response.json()) == 1
    long_side = next(
        side for side in response.json()[0]["sides"] if side["side"] == "long"
    )
    short_side = next(
        side for side in response.json()[0]["sides"] if side["side"] == "short"
    )
    assert [layer["remaining_quantity"] for layer in long_side["layers"]] == [
        "3",
        "7",
    ]
    assert [layer["role"] for layer in long_side["layers"]] == ["base", "tail"]
    assert long_side["layers"][0]["virtual_aggregate_average_price"] is None
    assert long_side["layers"][0]["virtual_aggregate_base_quantity"] is None
    assert long_side["layers"][1]["virtual_aggregate_average_price"] == (
        "127.0909090909090909090909091"
    )
    assert long_side["layers"][1]["virtual_aggregate_base_quantity"] == "4"
    assert long_side["total_remaining"] == "10"
    assert [layer["remaining_quantity"] for layer in short_side["layers"]] == [
        "6",
        "8",
    ]
    assert all(
        layer["virtual_aggregate_average_price"] is None
        and layer["virtual_aggregate_base_quantity"] is None
        for layer in short_side["layers"]
    )
    assert short_side["total_remaining"] == "14"


def test_layers_expose_exact_cross_aggregate_on_base_only(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    active_id, _stopped_id = _seed(database)
    with database.session() as session:
        run = session.get(StrategyRun, active_id)
        strategy = session.get(StrategyConfig, run.strategy_id)
        strategy.cross_first_order_aggregate_enabled = True
        cycles = {}
        for side in ("long", "short"):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle

        batches = {}
        for sequence, (side, layer, price) in enumerate(
            (("long", 0, "300"), ("short", 0, "100"), ("short", 1, "90")),
            start=1,
        ):
            cycle = cycles[side]
            order = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=side,
                source_namespace=run.source_namespace,
                purpose="initial" if layer == 0 else "replenishment",
                kind="ordinary",
                client_tag=f"t-cross-audit-{sequence}",
                gate_order_id=str(9900 + sequence),
                status="filled",
                requested_quantity=Decimal("24"),
                filled_quantity=Decimal("24"),
                terminal_fill_quantity=Decimal("24"),
                average_fill_price=Decimal(price),
                reduce_only=False,
                layer_no=layer,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            batch = VirtualBatch(
                side_cycle_id=cycle.id,
                sequence_no=(layer + 1),
                layer_no=layer,
                source_order_id=order.id,
                original_quantity=Decimal("24"),
                remaining_quantity=Decimal("24"),
                average_price=Decimal(price),
                opened_at=NOW,
            )
            session.add(batch)
            session.flush()
            batches[(side, layer)] = batch

        session.add(
            ExecutionRunRuntime(
                run_id=run.id,
                cross_first_order_aggregate_status="enabled",
                created_at=NOW,
                updated_at=NOW,
            )
        )
        for side, price in (("long", "300"), ("short", "100")):
            base = batches[(side, 0)]
            session.add(
                ExecutionCycleRuntime(
                    side_cycle_id=cycles[side].id,
                    rolling_base_batch_id=base.id,
                    rolling_base_reference_quantity=Decimal("24"),
                    rolling_base_reference_average_price=Decimal(price),
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
        group = CrossAggregateGroup(
            run_id=run.id,
            initiator_cycle_id=cycles["long"].id,
            opposite_cycle_id=cycles["short"].id,
            initiator_side="long",
            status="active",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("24"),
            aggregate_quantity=Decimal("8"),
            net_quantity=Decimal("16"),
            initiator_reference_price=Decimal("300"),
            opposite_reference_price=Decimal("100"),
            virtual_price=Decimal("400"),
            version=3,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        session.add_all(
            (
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="initiator",
                    batch_id=batches[("long", 0)].id,
                    planned_quantity=Decimal("24"),
                ),
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="opposite",
                    batch_id=batches[("short", 0)].id,
                    planned_quantity=Decimal("8"),
                ),
            )
        )
        session.commit()
        group_id = group.id

    response = client.get("/api/position-audit/layers")

    assert response.status_code == 200
    sides = response.json()[0]["sides"]
    long_layers = next(item for item in sides if item["side"] == "long")["layers"]
    short_layers = next(item for item in sides if item["side"] == "short")["layers"]
    cross = long_layers[0]["cross_first_order_aggregate"]
    assert cross == {
        "display_status": "active",
        "configured_enabled": True,
        "runtime_status": "enabled",
        "opposite_side": "short",
        "opposite_layer_count": 1,
        "long_layer_count": 0,
        "short_layer_count": 1,
        "total_layer_count": 1,
        "selection_share": "0.5",
        "reference_quantity": "24",
        "aggregate_quantity": "8",
        "net_quantity": "16",
        "virtual_price": "400",
        "group_id": group_id,
        "group_version": 3,
        "group_status": "active",
    }
    assert all(
        layer["cross_first_order_aggregate"] is None
        for layer in short_layers
        if layer["role"] not in ("base", "base_tail")
    )

    with database.session() as session:
        for allocation in session.query(CrossAggregateAllocation).filter_by(
            group_id=group_id
        ):
            session.delete(allocation)
        session.commit()

    malformed = client.get("/api/position-audit/layers")

    assert malformed.status_code == 200
    malformed_long = next(
        item
        for item in malformed.json()[0]["sides"]
        if item["side"] == "long"
    )
    assert len(malformed_long["layers"]) == 1
    assert malformed_long["layers"][0]["cross_first_order_aggregate"][
        "display_status"
    ] == "unavailable"


def _seed_max_depth_cross_audit(
    database, *, long_layers: int = 10, short_layers: int = 2, active_group: bool = False
):
    """Create literal max-depth layers without using the audit projection."""
    active_id, _stopped_id = _seed(database)
    with database.session() as session:
        run = session.get(StrategyRun, active_id)
        strategy = session.get(StrategyConfig, run.strategy_id)
        strategy.cross_first_order_aggregate_enabled = True
        session.add(
            ExecutionRunRuntime(
                run_id=run.id,
                cross_first_order_aggregate_status="enabled",
                created_at=NOW,
                updated_at=NOW,
            )
        )
        cycles = {}
        batches = {}
        for side, layer_count, quantity, price in (
            ("long", long_layers, Decimal("19"), Decimal("156")),
            ("short", short_layers, Decimal("26"), Decimal("113")),
        ):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle
            for layer in range(layer_count):
                batch_quantity = (
                    Decimal("17")
                    if side == "short" and layer == 0
                    else quantity
                )
                order = ManagedOrder(
                    run_id=run.id,
                    side_cycle_id=cycle.id,
                    side=side,
                    source_namespace=run.source_namespace,
                    purpose="initial" if layer == 0 else "replenishment",
                    kind="ordinary",
                    client_tag=f"t-max-depth-audit-{side}-{layer}",
                    gate_order_id=f"98{len(batches):03d}",
                    status="filled",
                    requested_quantity=batch_quantity,
                    filled_quantity=batch_quantity,
                    terminal_fill_quantity=batch_quantity,
                    average_fill_price=price,
                    reduce_only=False,
                    layer_no=layer,
                    attempt_no=1,
                    created_at=NOW,
                    updated_at=NOW,
                )
                session.add(order)
                session.flush()
                batch = VirtualBatch(
                    side_cycle_id=cycle.id,
                    sequence_no=layer + 1,
                    layer_no=layer,
                    source_order_id=order.id,
                    original_quantity=batch_quantity,
                    remaining_quantity=batch_quantity,
                    average_price=price,
                    opened_at=NOW,
                )
                session.add(batch)
                session.flush()
                batches[(side, layer)] = batch
            base = batches[(side, 0)]
            session.add(
                ExecutionCycleRuntime(
                    side_cycle_id=cycle.id,
                    rolling_base_batch_id=base.id,
                    rolling_base_reference_quantity=base.original_quantity,
                    rolling_base_reference_average_price=price,
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
        group_id = None
        if active_group:
            group = CrossAggregateGroup(
                run_id=run.id,
                initiator_cycle_id=cycles["short"].id,
                opposite_cycle_id=cycles["long"].id,
                initiator_side="short",
                status="active",
                opposite_layer_count=9,
                total_layer_count=10,
                selection_share=Decimal("0.05"),
                initiator_quantity=Decimal("26"),
                aggregate_quantity=Decimal("1"),
                net_quantity=Decimal("25"),
                initiator_reference_price=Decimal("113"),
                opposite_reference_price=Decimal("156"),
                virtual_price=Decimal("111.28"),
                version=4,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(group)
            session.flush()
            session.add_all((
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="initiator",
                    batch_id=batches[("short", short_layers - 1)].id,
                    planned_quantity=Decimal("26"),
                ),
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="opposite",
                    batch_id=batches[("long", 0)].id,
                    planned_quantity=Decimal("1"),
                ),
            ))
            group_id = group.id
        session.commit()
    return group_id


def test_cross_preview_uses_unique_max_side_total_layers_and_target_reference(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    _seed_max_depth_cross_audit(database)

    response = client.get("/api/position-audit/layers")

    sides = response.json()[0]["sides"]
    long_layers = next(item for item in sides if item["side"] == "long")["layers"]
    short_layers = next(item for item in sides if item["side"] == "short")["layers"]
    source_preview = short_layers[-1]["cross_first_order_aggregate"]
    assert source_preview["display_status"] == "waiting"
    assert source_preview["opposite_side"] == "long"
    assert source_preview["opposite_layer_count"] == 9
    assert source_preview["long_layer_count"] == 9
    assert source_preview["short_layer_count"] == 1
    assert source_preview["total_layer_count"] == 10
    assert source_preview["selection_share"] == "0.05"
    assert source_preview["reference_quantity"] == "26"
    assert source_preview["aggregate_quantity"] == "1"
    assert source_preview["virtual_price"] == "111.28"
    assert long_layers[0]["cross_first_order_aggregate"]["display_status"] == "not_applicable"


def test_active_cross_group_is_visible_on_source_and_target_base_rows(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    group_id = _seed_max_depth_cross_audit(database, active_group=True)

    response = client.get("/api/position-audit/layers")

    sides = response.json()[0]["sides"]
    long_layers = next(item for item in sides if item["side"] == "long")["layers"]
    short_layers = next(item for item in sides if item["side"] == "short")["layers"]
    source = short_layers[-1]["cross_first_order_aggregate"]
    target = long_layers[0]["cross_first_order_aggregate"]
    assert source["display_status"] == target["display_status"] == "active"
    assert source["group_id"] == target["group_id"] == group_id
    assert source["selection_share"] == target["selection_share"] == "0.05"
    assert source["aggregate_quantity"] == target["aggregate_quantity"] == "1"
    assert source["total_layer_count"] == target["total_layer_count"] == 10
    assert short_layers[0]["cross_first_order_aggregate"] is None
    assert all(
        layer["cross_first_order_aggregate"] is None for layer in long_layers[1:]
    )


def test_equal_depth_cross_preview_is_not_applicable(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    _seed_max_depth_cross_audit(database, long_layers=2, short_layers=2)

    response = client.get("/api/position-audit/layers")

    for side in response.json()[0]["sides"]:
        cross = side["layers"][0]["cross_first_order_aggregate"]
        assert cross["display_status"] == "not_applicable"
        assert cross["selection_share"] is None
        assert cross["aggregate_quantity"] is None


def test_latest_returns_only_latest_snapshot_for_each_active_run_contract(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    active_id, _stopped_id = _seed(database)

    response = client.get("/api/position-audit/latest")

    assert response.status_code == 200
    assert len(response.json()) == 1
    item = response.json()[0]
    assert item["run_id"] == active_id
    assert item["contract"] == "SOXL_USDT"
    assert item["consistency_status"] == "unavailable"
    assert item["gate"] is None
    assert item["local"]["long"]["size"] == "3"
    assert item["safe_error_code"] == "GATE_READ_FAILED"
    rendered = response.text.lower()
    assert "event_fingerprint" not in rendered
    assert "encrypted" not in rendered
    assert "account_identity" not in rendered


def test_history_uses_stable_cursor_and_filters(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})
    active_id, stopped_id = _seed(database)

    first = client.get(
        "/api/position-audit/history",
        params={"contract": "SOXL_USDT", "run_id": active_id, "limit": 2},
    )
    assert first.status_code == 200
    first_payload = first.json()
    assert [item["id"] for item in first_payload["items"]] == [3, 2]
    assert first_payload["next_cursor"]

    second = client.get(
        "/api/position-audit/history",
        params={
            "contract": "SOXL_USDT",
            "run_id": active_id,
            "limit": 2,
            "cursor": first_payload["next_cursor"],
        },
    )
    assert second.status_code == 200
    assert [item["id"] for item in second.json()["items"]] == [1]
    assert second.json()["next_cursor"] is None

    unavailable = client.get(
        "/api/position-audit/history",
        params={"consistency_status": "unavailable"},
    )
    assert [item["id"] for item in unavailable.json()["items"]] == [3]

    stopped = client.get(
        "/api/position-audit/history", params={"run_id": stopped_id}
    )
    assert [item["id"] for item in stopped.json()["items"]] == [4]


def test_history_rejects_invalid_filters_and_cursor(test_context):
    client, _database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})

    assert client.get(
        "/api/position-audit/history", params={"contract": "bad contract"}
    ).status_code == 422
    assert client.get(
        "/api/position-audit/history", params={"consistency_status": "unknown"}
    ).status_code == 422
    assert client.get(
        "/api/position-audit/history", params={"cursor": "not-a-valid-cursor"}
    ).status_code == 422
    assert client.get(
        "/api/position-audit/history", params={"limit": 101}
    ).status_code == 422
