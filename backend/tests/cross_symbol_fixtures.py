from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from app.core.database import Database
from app.models import (
    ApiConnection,
    ExecutionCycleRuntime,
    ExecutionRunRuntime,
    GroupTargetSelection,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyGroupTakeProfitTier,
    StrategyRun,
    VirtualBatch,
)
from app.services.connections import execution_source_namespace


NOW = datetime(2026, 8, 25, tzinfo=timezone.utc)


def _snapshot(contract: str) -> str:
    return (
        '{"base_margin_usdt":"1","cycle_mode":"cycle",'
        '"leverage":"10","opening_double_enabled":false,'
        '"replenishment_rules":[],"settle":"usdt",'
        f'"symbol":"{contract}","take_profit_tiers":['
        '{"activation_profit_rate":"1.5","peak_drawdown_rate":"15","tier_no":1},'
        '{"activation_profit_rate":"2.2","peak_drawdown_rate":"10","tier_no":2},'
        '{"activation_profit_rate":"3.5","peak_drawdown_rate":"10","tier_no":3},'
        '{"activation_profit_rate":"4","peak_drawdown_rate":"10","tier_no":4}]}'
    )


def cross_symbol_context(
    tmp_path,
    *,
    environment: str = "testnet",
    allowed_contracts_json: str = '["BTC_USDT","ETH_USDT"]',
    source_contract: str = "ETH_USDT",
    canonical_namespace: bool = False,
):
    database = Database(f"sqlite:///{tmp_path / 'cross-symbol.db'}")
    database.migrate()
    namespace = (
        execution_source_namespace(environment, "a" * 64, "usdt")
        if canonical_namespace
        else (
            f"{environment}:"
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:usdt"
        )
    )
    with database.session() as session:
        connection = ApiConnection(
            name="cross-symbol",
            environment=environment,
            purpose="trading",
            account_identity="a" * 64,
            allowed_contracts_json=allowed_contracts_json,
            api_key_masked="FIXT••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        group = StrategyGroup(
            name="cross-symbol-group",
            connection=connection,
            cross_symbol_aggregate_enabled=True,
            status="running",
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        for tier_no, activation, drawdown in (
            (1, "1.5", "15"),
            (2, "2.2", "10"),
            (3, "3.5", "10"),
            (4, "4", "10"),
        ):
            session.add(
                StrategyGroupTakeProfitTier(
                    group_id=group.id,
                    tier_no=tier_no,
                    activation_profit_rate=Decimal(activation),
                    peak_drawdown_rate=Decimal(drawdown),
                )
            )
        ids: dict[str, int] = {"group": group.id, "connection": connection.id}
        for contract in (source_contract, "BTC_USDT"):
            strategy = StrategyConfig(
                name=contract,
                connection=connection,
                symbol=contract,
                settle="usdt",
                direction="both",
                cycle_mode="cycle",
                leverage=Decimal("10"),
                base_margin_usdt=Decimal("1"),
                opening_double_enabled=False,
                status="running",
            )
            symbol = StrategyGroupSymbol(
                group=group,
                strategy=strategy,
                contract=contract,
                leverage=Decimal("10"),
                base_margin_usdt=Decimal("1"),
                lifecycle_state="running",
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(symbol)
            session.flush()
            run = StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment=environment,
                source_namespace=namespace,
                settle="usdt",
                contract=contract,
                config_snapshot_json=_snapshot(contract),
                status="running",
                desired_state="running",
                started_at=NOW,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(run)
            session.flush()
            side = "short" if contract == source_contract else "long"
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
                next_layer=3,
                last_fill_price=Decimal("100"),
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            runtime = ExecutionCycleRuntime(
                side_cycle_id=cycle.id,
                rolling_base_reference_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(runtime)
            session.add(
                ExecutionRunRuntime(run_id=run.id, created_at=NOW, updated_at=NOW)
            )
            session.flush()
            ids[f"{contract}:symbol"] = symbol.id
            ids[f"{contract}:strategy"] = strategy.id
            ids[f"{contract}:run"] = run.id
            ids[f"{contract}:cycle"] = cycle.id

            quantities = (
                (
                    (Decimal("2"), Decimal("2")),
                    (Decimal("2"), Decimal("2")),
                )
                if contract == source_contract
                else (
                    (Decimal("1"), Decimal("1")),
                    (Decimal("2"), Decimal("2")),
                )
            )
            first_batch_id = None
            for index, (original, remaining) in enumerate(quantities, start=1):
                order = ManagedOrder(
                    run_id=run.id,
                    side_cycle_id=cycle.id,
                    side=side,
                    source_namespace=namespace,
                    purpose="initial" if index == 1 else "replenishment",
                    kind="ordinary",
                    client_tag=f"t-{contract[0].lower()}-{index}-fixture",
                    gate_order_id=str(run.id * 100 + index),
                    status="filled",
                    requested_quantity=original,
                    filled_quantity=original,
                    terminal_fill_quantity=original,
                    average_fill_price=Decimal("100") + index,
                    reduce_only=False,
                    layer_no=index - 1,
                    attempt_no=1,
                    created_at=NOW,
                    updated_at=NOW,
                )
                session.add(order)
                session.flush()
                batch = VirtualBatch(
                    side_cycle_id=cycle.id,
                    sequence_no=index,
                    layer_no=index - 1,
                    source_order_id=order.id,
                    original_quantity=original,
                    remaining_quantity=remaining,
                    average_price=Decimal("100") + index,
                    opened_at=NOW,
                )
                session.add(batch)
                session.flush()
                if first_batch_id is None:
                    first_batch_id = batch.id
                ids[f"{contract}:batch:{index}"] = batch.id
            runtime.rolling_base_batch_id = first_batch_id
            runtime.rolling_base_reference_quantity = (
                Decimal("2") if contract == source_contract else Decimal("20")
            )
            runtime.rolling_base_reference_average_price = Decimal("101")
        session.add(
            GroupTargetSelection(
                strategy_group_id=group.id,
                selected_symbol_id=ids["BTC_USDT:symbol"],
                selected_contract="BTC_USDT",
                selected_side="long",
                max_loss_layers=2,
                target_active_layers=10,
                candidate_digest="860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9",
                selection_seed=0,
                candidate_material="BTC_USDT:long",
                target_reference_version=1,
                version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
    return database, ids
