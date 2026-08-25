from datetime import datetime, timezone
from decimal import Decimal
import json

from sqlalchemy import select

from app.api.statistics import (
    _all_realized_arbitrage_events,
    _executable_receipt_basis,
    arbitrage_statistics,
)
from app.models import (
    ApiConnection,
    ContractCache,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    CrossSymbolBatchAllocation,
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)
from app.services.arbitrage_statistics import calculate_cross_symbol_aggregate_exit
from app.services.group_aggregation_repository import GroupAggregationRepository
from tests.cross_symbol_fixtures import cross_symbol_context
from tests.test_group_aggregation_repository import plan
from tests.test_connections_api import authenticated_client


NOW = datetime(2026, 8, 14, 0, 0, tzinfo=timezone.utc)


def test_cross_symbol_realized_pnl_uses_each_contract_multiplier() -> None:
    result = calculate_cross_symbol_aggregate_exit(
        source_side="short",
        target_side="long",
        source_multiplier=Decimal("0.01"),
        target_multiplier=Decimal("0.001"),
        source_fills=((Decimal("2"), Decimal("1900"), Decimal("0.02")),),
        target_fills=((Decimal("1"), Decimal("68000"), Decimal("0.03")),),
        source_lots=((Decimal("2"), Decimal("2000")),),
        target_lots=((Decimal("1"), Decimal("70000")),),
    )

    assert result.gross_pnl == Decimal("0")
    assert result.fees == Decimal("-0.05")
    assert result.net_pnl == Decimal("-0.05")


def test_cross_symbol_group_is_counted_once_and_not_as_two_ordinary_exits(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repository = GroupAggregationRepository(database)
    group = repository.upsert_tracking_group(plan(ids))
    group = repository.freeze_and_lock(group.id, expected_version=group.version)

    with database.session() as session:
        legs = {
            leg.role: leg
            for leg in group.legs
        }
        for role, fee in (("source", Decimal("0.01")), ("target", Decimal("0.02"))):
            leg = legs[role]
            run_id = (
                ids["ETH_USDT:run"] if role == "source" else ids["BTC_USDT:run"]
            )
            order = ManagedOrder(
                run_id=run_id,
                side_cycle_id=leg.cycle_id,
                side=leg.side,
                source_namespace=(
                    session.get(StrategyRun, ids["ETH_USDT:run"]).source_namespace
                ),
                purpose="take_profit",
                kind="ordinary",
                client_tag=f"{leg.client_tag}-a{leg.version}",
                gate_order_id=f"9{leg.id}",
                status="filled",
                requested_quantity=leg.planned_quantity,
                filled_quantity=leg.planned_quantity,
                terminal_fill_quantity=leg.planned_quantity,
                average_fill_price=Decimal("99"),
                reduce_only=True,
                layer_no=0,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            session.add(
                ExecutionFill(
                    managed_order_id=order.id,
                    source_namespace=order.source_namespace,
                    gate_trade_id="8101" if role == "source" else "8102",
                    quantity=leg.planned_quantity,
                    price=Decimal("99"),
                    fee=fee,
                    occurred_at=NOW,
                    created_at=NOW,
                )
            )
        session.commit()

    for role in ("source", "target"):
        leg = repository.leg(group.id, role)
        repository.mark_leg_submission(leg.id, status="submitted")
        repository.apply_leg_fill(
            leg.id,
            fill_id="8101" if role == "source" else "8102",
            quantity=leg.planned_quantity,
            price=Decimal("99"),
        )
    repository.complete_group(group.id)

    with database.session() as session:
        runs = {
            run.id: run
            for run in session.scalars(
                select(StrategyRun).where(
                    StrategyRun.id.in_((ids["ETH_USDT:run"], ids["BTC_USDT:run"]))
                )
            )
        }
        events, complete = _all_realized_arbitrage_events(session, run_by_id=runs)

    assert complete is True
    assert len(events) == 1
    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossSymbolBatchAllocation).where(
                    CrossSymbolBatchAllocation.aggregate_group_id == group.id
                )
            )
        )
    assert sum((item.applied_quantity for item in allocations), Decimal("0")) == Decimal("4")
    assert events[0].gross_pnl == Decimal("0.055")
    assert events[0].fees == Decimal("-0.03")
    assert events[0].net_pnl == Decimal("0.025")
    with database.session() as session:
        payload = arbitrage_statistics(
            connection_id=None,
            period="all_time",
            _current=None,
            db=session,
        )
    rows = {item["symbol"]: item for item in payload["rows"]}
    assert rows["ETH_USDT"]["net_arbitrage_pnl"] == "0.05"
    assert rows["ETH_USDT"]["cross_symbol_source_exit_count"] == 1
    assert rows["BTC_USDT"]["net_arbitrage_pnl"] == "-0.025"
    assert rows["BTC_USDT"]["cross_symbol_target_exit_count"] == 1
    assert payload["cross_symbol_rows"][0]["net_arbitrage_pnl"] == "0.025"


def test_tail_only_receipt_has_complete_realized_basis() -> None:
    order = ManagedOrder(side_cycle_id=1)

    quantity, price, base_lots = _executable_receipt_basis(
        None,
        order=order,
        payload={
            "mode": "tail_only",
            "tail_quantity": "21",
            "tail_average_price": "140",
            "base_allocations": [],
            "actual_base_quantity": "0",
        },
    )

    assert quantity == Decimal("21")
    assert price == Decimal("140")
    assert base_lots == ()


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


def test_cross_aggregate_statistics_count_completed_group_once(test_context) -> None:
    client, database, _settings = test_context
    authenticated_client(client)
    with database.session() as session:
        connection = ApiConnection(
            name="cross-statistics-live",
            environment="live",
            purpose="trading",
            account_identity="d" * 64,
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="MASK••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        strategy = StrategyConfig(
            name="SOXL cross aggregate",
            connection=connection,
            symbol="SOXL_USDT",
            status="running",
        )
        session.add_all((strategy, ContractCache(
            environment="live",
            settle="usdt",
            symbol="SOXL_USDT",
            status="trading",
            quanto_multiplier=Decimal("0.01"),
            order_size_min=Decimal("1"),
            order_size_step=Decimal("1"),
            leverage_max=Decimal("20"),
            synced_at=NOW,
        )))
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace="gate.live.cross-statistics.usdt",
            settle="usdt",
            contract="SOXL_USDT",
            config_snapshot_json="{}",
            status="running",
            desired_state="running",
            started_at=NOW,
        )
        session.add(run)
        session.flush()
        cycles = {}
        batches = {}
        for side, quantity, price in (
            ("long", Decimal("24"), Decimal("300")),
            ("short", Decimal("8"), Decimal("100")),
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
            entry = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=side,
                source_namespace=run.source_namespace,
                purpose="initial",
                kind="ordinary",
                client_tag=f"t-cross-stat-entry-{side}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=price,
                reduce_only=False,
                layer_no=0,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(entry)
            session.flush()
            batch = VirtualBatch(
                side_cycle_id=cycle.id,
                sequence_no=1,
                layer_no=0,
                source_order_id=entry.id,
                original_quantity=quantity,
                remaining_quantity=Decimal("0"),
                average_price=price,
                opened_at=NOW,
            )
            session.add(batch)
            session.flush()
            batches[side] = batch
        group = CrossAggregateGroup(
            run_id=run.id,
            initiator_cycle_id=cycles["long"].id,
            opposite_cycle_id=cycles["short"].id,
            initiator_side="long",
            status="completed",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("24"),
            aggregate_quantity=Decimal("8"),
            net_quantity=Decimal("16"),
            initiator_reference_price=Decimal("300"),
            opposite_reference_price=Decimal("100"),
            virtual_price=Decimal("400"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        session.add_all((
            CrossAggregateAllocation(
                group_id=group.id, leg="initiator", batch_id=batches["long"].id,
                planned_quantity=Decimal("24"), applied_quantity=Decimal("24"),
            ),
            CrossAggregateAllocation(
                group_id=group.id, leg="opposite", batch_id=batches["short"].id,
                planned_quantity=Decimal("8"), applied_quantity=Decimal("8"),
            ),
        ))
        for index, (leg, side, quantity, fee) in enumerate((
            ("initiator", "long", Decimal("24"), Decimal("0.24")),
            ("opposite", "short", Decimal("8"), Decimal("0.08")),
        ), start=1):
            order = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycles[side].id,
                side=side,
                source_namespace=run.source_namespace,
                purpose="cross_take_profit",
                kind="ordinary",
                client_tag=f"t-cross-stat-exit-{leg}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=Decimal("410"),
                reduce_only=True,
                layer_no=0,
                attempt_no=1,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg=leg,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            session.add(ExecutionFill(
                managed_order_id=order.id,
                source_namespace=run.source_namespace,
                gate_trade_id=str(7507450 + index),
                quantity=quantity,
                price=Decimal("410"),
                fee=fee,
                occurred_at=NOW,
                created_at=NOW,
            ))
        session.commit()
        group_id = group.id

    completed = client.get("/api/statistics/arbitrage")
    row = completed.json()["rows"][0]
    assert row["gross_realized_pnl"] == "1.6"
    assert row["fees"] == "-0.32"
    assert row["net_arbitrage_pnl"] == "1.28"
    assert row["aggregate_exit_count"] == 1
    assert row["calculation_complete"] is True

    with database.session() as session:
        session.get(CrossAggregateGroup, group_id).status = "draining"
        session.commit()
    draining = client.get("/api/statistics/arbitrage").json()["rows"][0]
    assert draining["net_arbitrage_pnl"] == "0"
    assert draining["aggregate_exit_count"] == 0
