from datetime import datetime, timezone
from decimal import Decimal
import json

from app.models import (
    ApiConnection,
    ContractCache,
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)
from tests.test_connections_api import authenticated_client


NOW = datetime(2026, 8, 14, 0, 0, tzinfo=timezone.utc)


def test_arbitrage_statistics_reads_version_three_real_batch_allocations(
    test_context,
) -> None:
    client, database, _settings = test_context
    authenticated_client(client)
    with database.session() as session:
        connection = ApiConnection(
            name="statistics-live",
            environment="live",
            purpose="trading",
            account_identity="c" * 64,
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="MASK••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        strategy = StrategyConfig(
            name="SOXL aggregate",
            connection=connection,
            symbol="SOXL_USDT",
            status="running",
        )
        session.add_all(
            (
                strategy,
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol="SOXL_USDT",
                    status="trading",
                    quanto_multiplier=Decimal("0.01"),
                    order_size_min=Decimal("1"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("20"),
                    synced_at=NOW,
                ),
            )
        )
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace="gate.live.statistics.usdt",
            settle="usdt",
            contract="SOXL_USDT",
            config_snapshot_json="{}",
            status="running",
            desired_state="running",
            started_at=NOW,
        )
        session.add(run)
        session.flush()
        cycle = SideCycle(
            run_id=run.id,
            side="short",
            cycle_no=1,
            status="running",
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(cycle)
        session.flush()
        base_order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="short",
            source_namespace=run.source_namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-stat-v3-base",
            gate_order_id="350999296900000015",
            status="filled",
            requested_quantity=Decimal("8"),
            filled_quantity=Decimal("8"),
            terminal_fill_quantity=Decimal("8"),
            average_fill_price=Decimal("131.32"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        tail_order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="short",
            source_namespace=run.source_namespace,
            purpose="replenishment",
            kind="ordinary",
            client_tag="t-stat-v3-tail",
            gate_order_id="350999296900000034",
            status="filled",
            requested_quantity=Decimal("21"),
            filled_quantity=Decimal("21"),
            terminal_fill_quantity=Decimal("21"),
            average_fill_price=Decimal("148"),
            reduce_only=False,
            layer_no=5,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add_all((base_order, tail_order))
        session.flush()
        session.add_all(
            (
                VirtualBatch(
                    id=15,
                    side_cycle_id=cycle.id,
                    sequence_no=1,
                    layer_no=0,
                    source_order_id=base_order.id,
                    original_quantity=Decimal("8"),
                    remaining_quantity=Decimal("5"),
                    average_price=Decimal("131.32"),
                    opened_at=NOW,
                ),
                VirtualBatch(
                    id=34,
                    side_cycle_id=cycle.id,
                    sequence_no=2,
                    layer_no=5,
                    source_order_id=tail_order.id,
                    original_quantity=Decimal("21"),
                    remaining_quantity=Decimal("0"),
                    average_price=Decimal("148"),
                    opened_at=NOW,
                ),
            )
        )
        order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="short",
            source_namespace=run.source_namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag="t-stat-v3-exit",
            gate_order_id="350999296999023376",
            gate_price_order_id="2087991043004829696",
            status="filled",
            requested_quantity=Decimal("22"),
            filled_quantity=Decimal("22"),
            terminal_fill_quantity=Decimal("22"),
            average_fill_price=Decimal("145.33"),
            reduce_only=True,
            layer_no=5,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        standalone_order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="short",
            source_namespace=run.source_namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag="t-stat-v2-single",
            gate_order_id="350999296999023377",
            gate_price_order_id="2087991043004829697",
            status="filled",
            requested_quantity=Decimal("2"),
            filled_quantity=Decimal("2"),
            terminal_fill_quantity=Decimal("2"),
            average_fill_price=Decimal("145"),
            reduce_only=True,
            layer_no=0,
            attempt_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(standalone_order)
        session.flush()
        session.add_all(
            (
                ExecutionFill(
                    managed_order_id=order.id,
                    source_namespace=run.source_namespace,
                    gate_trade_id="6507455",
                    quantity=Decimal("22"),
                    price=Decimal("145.33"),
                    fee=Decimal("0.0159863"),
                    occurred_at=NOW,
                    created_at=NOW,
                ),
                ExecutionIntent(
                    run_id=run.id,
                    side="short",
                    kind="allocate_executable_batch_exit",
                    idempotency_key="repo-grid-exit:statistics:1",
                    payload_json=json.dumps(
                        {
                            "version": 3,
                            "managed_order_id": order.id,
                            "tail_batch_id": 34,
                            "tail_quantity": "21",
                            "actual_base_quantity": "1",
                            "base_allocations": [
                                {
                                    "batch_id": 15,
                                    "quantity": "1",
                                }
                            ],
                        },
                        separators=(",", ":"),
                    ),
                    status="confirmed",
                    gate_order_id=order.gate_order_id,
                    gate_order_id_format_version=1,
                    created_at=NOW,
                    updated_at=NOW,
                ),
                ExecutionFill(
                    managed_order_id=standalone_order.id,
                    source_namespace=run.source_namespace,
                    gate_trade_id="6507456",
                    quantity=Decimal("2"),
                    price=Decimal("145"),
                    fee=Decimal("0.01"),
                    occurred_at=NOW,
                    created_at=NOW,
                ),
                ExecutionIntent(
                    run_id=run.id,
                    side="short",
                    kind="allocate_executable_batch_exit",
                    idempotency_key="repo-grid-exit:statistics:2",
                    payload_json=json.dumps(
                        {
                            "version": 2,
                            "managed_order_id": standalone_order.id,
                            "mode": "single_batch",
                            "batch_id": 99,
                            "quantity": "2",
                            "average_price": "150",
                        },
                        separators=(",", ":"),
                    ),
                    status="confirmed",
                    gate_order_id=standalone_order.gate_order_id,
                    gate_order_id_format_version=1,
                    created_at=NOW,
                    updated_at=NOW,
                ),
            )
        )
        session.commit()

    response = client.get("/api/statistics/arbitrage")

    assert response.status_code == 200
    row = response.json()["rows"][0]
    assert row["gross_realized_pnl"] == "0.5206"
    assert row["fees"] == "-0.0259863"
    assert row["net_arbitrage_pnl"] == "0.4946137"
    assert row["aggregate_exit_count"] == 2
    assert row["calculation_complete"] is True
