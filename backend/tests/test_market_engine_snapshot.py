from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import json
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.database import Database
from app.models import (
    ApiConnection,
    ContractCache,
    CrossSymbolAggregateGroup,
    ExecutionCycleRuntime,
    ExecutionIntent,
    ExecutionQuantityLock,
    ExecutionRunRuntime,
    GroupTargetSelection,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupReplenishmentRule,
    StrategyGroupSymbol,
    StrategyGroupTakeProfitTier,
    StrategyRun,
    VirtualBatch,
)
from app.services.market_engine_snapshot import (
    MarketEngineSnapshotBuilder,
    MarketEngineSnapshotError,
)
from app.services.market_engine_protocol import (
    FrameHeader,
    decode_client_frame,
    encode_frame,
    state_snapshot_frame,
)
from app.services.strategy_groups import (
    request_symbol_state,
    update_strategy_group_symbol,
)
from app.schemas.strategy_groups import StrategyGroupSymbolUpdate


NOW = datetime(2026, 8, 28, 1, 2, 3, tzinfo=timezone.utc)
ZERO = Decimal("0")


def _run_snapshot(contract: str) -> str:
    return json.dumps(
        {
            "symbol": contract,
            "settle": "usdt",
            "leverage": "10",
            "base_margin_usdt": "30",
        },
        separators=(",", ":"),
        sort_keys=True,
    )


@pytest.fixture
def snapshot_context(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'market-engine-snapshot.db'}")
    database.migrate()
    namespace = "live:" + "a" * 64 + ":usdt"
    secrets = {
        "masked": "LIVE-KEY-MASKED",
        "api_key": "encrypted-api-key-fixture",
        "api_secret": "encrypted-api-secret-fixture",
        "account_identity": "a" * 64,
        "payload_secret": "intent-payload-secret",
        "user_id": "2157848516",
        "session_cookie": "fixture-session-cookie",
        "master_key": "fixture-master-key",
    }

    with database.session() as session:
        connection = ApiConnection(
            name="snapshot-account",
            environment="live",
            purpose="trading",
            account_identity=secrets["account_identity"],
            allowed_contracts_json='["BTC_USDT","ETH_USDT","SOXL_USDT"]',
            api_key_masked=secrets["masked"],
            api_key_encrypted=secrets["api_key"],
            api_secret_encrypted=secrets["api_secret"],
            status="valid",
            created_at=NOW,
            updated_at=NOW,
        )
        group = StrategyGroup(
            name="snapshot-group",
            connection=connection,
            cross_symbol_aggregate_enabled=True,
            config_version=4,
            status="running",
            version=9,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        session.add_all(
            [
                StrategyGroupReplenishmentRule(
                    group_id=group.id,
                    layer_no=1,
                    quantity_multiple=Decimal("1"),
                    price_gap_rate=Decimal("2.5"),
                    callback_rate=Decimal("0.3"),
                ),
                StrategyGroupReplenishmentRule(
                    group_id=group.id,
                    layer_no=2,
                    quantity_multiple=Decimal("1"),
                    price_gap_rate=Decimal("4.5"),
                    callback_rate=Decimal("0.4"),
                ),
            ]
        )
        for tier_no, activation, drawdown in (
            (1, "1.5", "0.3"),
            (2, "2.2", "0.4"),
            (3, "3.5", "0.5"),
            (4, "4", "0.6"),
        ):
            session.add(
                StrategyGroupTakeProfitTier(
                    group_id=group.id,
                    tier_no=tier_no,
                    activation_profit_rate=Decimal(activation),
                    peak_drawdown_rate=Decimal(drawdown),
                )
            )

        # A historical row outside the group deliberately offsets run/cycle
        # primary keys from their runtime-table primary keys.  Snapshot joins
        # must use the explicit foreign keys, never coincidental integer IDs.
        decoy_strategy = StrategyConfig(
            name="DECOY_USDT",
            connection=connection,
            symbol="DECOY_USDT",
            settle="usdt",
            direction="both",
            cycle_mode="cycle",
            leverage=Decimal("10"),
            base_margin_usdt=Decimal("1"),
            status="validated",
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(decoy_strategy)
        session.flush()
        decoy_run = StrategyRun(
            strategy_id=decoy_strategy.id,
            api_connection_id=connection.id,
            environment="live",
            source_namespace=namespace,
            settle="usdt",
            contract="DECOY_USDT",
            status="stopped",
            desired_state="stopped",
            config_snapshot_json=_run_snapshot("DECOY_USDT"),
            started_at=NOW,
            stopped_at=NOW,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(decoy_run)
        session.flush()
        session.add(
            SideCycle(
                run_id=decoy_run.id,
                side="long",
                cycle_no=1,
                status="complete",
                next_layer=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.flush()

        contract_details = {
            "BTC_USDT": ("0.0001", 1),
            "ETH_USDT": ("0.001", 2),
            "SOXL_USDT": ("0.01", 4),
        }
        ids: dict[str, int] = {"group": group.id}
        for index, contract in enumerate(("BTC_USDT", "ETH_USDT", "SOXL_USDT")):
            multiplier, precision = contract_details[contract]
            session.add(
                ContractCache(
                    environment="live",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    mark_price=Decimal("100") + index,
                    funding_rate=Decimal("0.0001"),
                    quanto_multiplier=Decimal(multiplier),
                    order_size_min=Decimal("1"),
                    order_size_max=Decimal("1000000"),
                    order_size_step=Decimal("1"),
                    price_precision=precision,
                    leverage_max=Decimal("100"),
                    raw_version=f"fixture-{index + 1}",
                    synced_at=NOW,
                )
            )
            strategy = StrategyConfig(
                name=contract,
                connection=connection,
                symbol=contract,
                settle="usdt",
                direction="both",
                cycle_mode="cycle",
                leverage=Decimal("10") + index,
                base_margin_usdt=Decimal("30") + index,
                opening_double_enabled=False,
                cross_first_order_aggregate_enabled=False,
                first_order_share=Decimal("0.1"),
                max_layers=2,
                risk_warning_layer=2,
                status="running" if contract == "BTC_USDT" else "validated",
                created_at=NOW,
                updated_at=NOW,
            )
            symbol = StrategyGroupSymbol(
                group=group,
                strategy=strategy,
                contract=contract,
                leverage=strategy.leverage,
                base_margin_usdt=strategy.base_margin_usdt,
                lifecycle_state="running" if contract == "BTC_USDT" else "stopped",
                replenishment_enabled=True,
                source_enabled=True,
                target_enabled=True,
                version=index + 1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(symbol)
            session.flush()
            run = StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment="live",
                source_namespace=namespace,
                settle="usdt",
                contract=contract,
                status=("running" if contract == "BTC_USDT" else "stopped"),
                desired_state=("running" if contract == "BTC_USDT" else "stopped"),
                config_snapshot_json=_run_snapshot(contract),
                started_at=NOW,
                stopped_at=NOW if contract == "ETH_USDT" else None,
                version=10 + index,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(run)
            session.flush()
            cycle = SideCycle(
                run_id=run.id,
                side="short" if contract == "ETH_USDT" else "long",
                cycle_no=1,
                status="complete" if contract == "ETH_USDT" else "running",
                next_layer=2,
                last_fill_price=Decimal("101") if contract != "SOXL_USDT" else None,
                armed=contract == "BTC_USDT",
                extremum_price=Decimal("103") if contract == "BTC_USDT" else None,
                peak_profit_rate=Decimal("1.2") if contract == "BTC_USDT" else ZERO,
                active_tier=1 if contract == "BTC_USDT" else None,
                version=20 + index,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(cycle)
            session.flush()
            session.add(
                ExecutionRunRuntime(
                    run_id=run.id,
                    command_kind="start",
                    command_seq=1,
                    risk_action="normal",
                    version=30 + index,
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
            session.add(
                ExecutionCycleRuntime(
                    side_cycle_id=cycle.id,
                    replenishment_armed=contract == "BTC_USDT",
                    replenishment_target_price=(
                        Decimal("98") if contract == "BTC_USDT" else None
                    ),
                    active_tier_snapshot=1 if contract == "BTC_USDT" else None,
                    take_profit_target_price=(
                        Decimal("104") if contract == "BTC_USDT" else None
                    ),
                    base_exit_entitlement_carry=Decimal("0.25"),
                    rolling_base_reference_version=40 + index,
                    version=50 + index,
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
            ids[f"{contract}:symbol"] = symbol.id
            ids[f"{contract}:strategy"] = strategy.id
            ids[f"{contract}:run"] = run.id
            ids[f"{contract}:cycle"] = cycle.id

        btc_order = ManagedOrder(
            run_id=ids["BTC_USDT:run"],
            side_cycle_id=ids["BTC_USDT:cycle"],
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-btc-snapshot-filled",
            gate_order_id="10001",
            status="filled",
            requested_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            terminal_fill_quantity=Decimal("3"),
            average_fill_price=Decimal("101"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            version=2,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(btc_order)
        session.flush()
        btc_batch = VirtualBatch(
            side_cycle_id=ids["BTC_USDT:cycle"],
            sequence_no=1,
            layer_no=0,
            source_order_id=btc_order.id,
            original_quantity=Decimal("3"),
            remaining_quantity=Decimal("2.5"),
            average_price=Decimal("101"),
            opened_at=NOW,
        )
        session.add(btc_batch)
        session.flush()
        btc_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        )
        btc_runtime.rolling_base_batch_id = btc_batch.id
        btc_runtime.rolling_base_reference_quantity = Decimal("2.5")
        btc_runtime.rolling_base_reference_average_price = Decimal("101")

        eth_pending = ManagedOrder(
            run_id=ids["ETH_USDT:run"],
            side_cycle_id=ids["ETH_USDT:cycle"],
            side="short",
            source_namespace=namespace,
            purpose="take_profit",
            kind="ordinary",
            client_tag="t-eth-snapshot-unknown",
            status="unknown",
            requested_quantity=Decimal("1"),
            filled_quantity=ZERO,
            reduce_only=True,
            layer_no=1,
            attempt_no=1,
            version=3,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(eth_pending)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=ids["ETH_USDT:run"],
                managed_order_id=eth_pending.id,
                side="short",
                kind="create_ordinary",
                idempotency_key="snapshot-unknown-intent",
                payload_json=json.dumps(
                    {
                        "api_key": secrets["payload_secret"],
                        "user_id": secrets["user_id"],
                        "session_cookie": secrets["session_cookie"],
                        "master_key": secrets["master_key"],
                    }
                ),
                status="unknown",
                attempt_no=1,
                version=4,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.add(
            PositionAuditSnapshot(
                run_id=ids["ETH_USDT:run"],
                strategy_id=ids["ETH_USDT:strategy"],
                api_connection_id=connection.id,
                environment="live",
                settle="usdt",
                contract="ETH_USDT",
                observed_at=NOW,
                reason="startup_reconcile",
                consistency_status="mismatch",
                event_fingerprint="b" * 64,
                gate_long_size=ZERO,
                gate_short_size=Decimal("2"),
                gate_short_entry_price=Decimal("102"),
                local_long_size=ZERO,
                local_short_size=ZERO,
                open_ordinary_orders=1,
                open_condition_orders=0,
                created_at=NOW,
            )
        )

        aggregate = CrossSymbolAggregateGroup(
            strategy_group_id=group.id,
            owner_symbol_id=ids["BTC_USDT:symbol"],
            source_symbol_id=ids["BTC_USDT:symbol"],
            target_symbol_id=ids["SOXL_USDT:symbol"],
            source_run_id=ids["BTC_USDT:run"],
            source_cycle_id=ids["BTC_USDT:cycle"],
            source_batch_id=btc_batch.id,
            target_cycle_id=ids["SOXL_USDT:cycle"],
            source_contract="BTC_USDT",
            source_side="long",
            target_contract="SOXL_USDT",
            target_side="long",
            target_loss_layers=2,
            target_active_layers=4,
            target_reference_version=42,
            config_version=group.config_version,
            selection_version=7,
            selection_share=Decimal("0.05"),
            source_quantity=Decimal("1"),
            target_reference_quantity=Decimal("5"),
            source_entry_price=Decimal("101"),
            target_reference_price=Decimal("50"),
            source_contract_multiplier=Decimal("0.0001"),
            target_contract_multiplier=Decimal("0.01"),
            raw_target_quantity=Decimal("1.1"),
            target_quantity=Decimal("1"),
            source_notional_usdt=Decimal("10.1"),
            source_projected_pnl_usdt=Decimal("0.7"),
            target_projected_pnl_usdt=Decimal("-0.1"),
            combined_projected_pnl_usdt=Decimal("0.6"),
            current_profit_rate=Decimal("2"),
            status="tracking",
            active_tier=2,
            peak_profit_rate=Decimal("2.2"),
            trigger_profit_rate=Decimal("2"),
            version=8,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(aggregate)
        session.flush()
        session.add(
            ExecutionQuantityLock(
                strategy_group_id=group.id,
                aggregate_group_id=aggregate.id,
                cycle_id=ids["SOXL_USDT:cycle"],
                role="target",
                contract="SOXL_USDT",
                side="long",
                quantity=Decimal("1"),
                consumed_quantity=ZERO,
                status="active",
                version=2,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.add(
            GroupTargetSelection(
                strategy_group_id=group.id,
                selected_symbol_id=ids["SOXL_USDT:symbol"],
                selected_contract="SOXL_USDT",
                selected_side="long",
                max_loss_layers=2,
                target_active_layers=4,
                candidate_digest="c" * 64,
                target_reference_version=42,
                version=7,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()

    return database, ids, secrets


def test_snapshot_contains_every_symbol_required_for_execution(snapshot_context):
    database, ids, _secrets = snapshot_context

    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    assert snapshot.desired_contracts == (
        "BTC_USDT",  # running
        "ETH_USDT",  # stopped, but Gate position and unresolved order remain
        "SOXL_USDT",  # stopped, but active cross-symbol dependency remains
    )
    assert snapshot.strategy_group_id == ids["group"]
    assert snapshot.engine_generation == "gen-1"
    assert snapshot.config_version == 4
    assert snapshot.state_version == 9
    assert [item.id for item in snapshot.symbols] == sorted(
        item.id for item in snapshot.symbols
    )
    assert [item.id for item in snapshot.runs] == sorted(item.id for item in snapshot.runs)
    assert ids["SOXL_USDT:run"] in {item.id for item in snapshot.runs}
    assert [item.id for item in snapshot.cycles] == sorted(
        item.id for item in snapshot.cycles
    )
    assert ids["SOXL_USDT:cycle"] in {item.id for item in snapshot.cycles}
    assert {item.run_id for item in snapshot.run_trackers} == {
        item.id for item in snapshot.runs
    }
    assert {item.cycle_id for item in snapshot.cycle_trackers} == {
        item.id for item in snapshot.cycles
    }
    assert [item.id for item in snapshot.virtual_batches] == sorted(
        item.id for item in snapshot.virtual_batches
    )
    assert snapshot.positions[1].gate_short_size == "2.000000000000000000"
    assert snapshot.cross_symbol_aggregate_groups[0].target_contract == "SOXL_USDT"
    assert snapshot.aggregate_dependencies[0].contracts == (
        "BTC_USDT",
        "SOXL_USDT",
    )
    assert snapshot.pending_order_locks[0].status == "unknown"
    assert snapshot.pending_order_locks[0].intents[0].status == "unknown"
    assert snapshot.quantity_locks[0].contract == "SOXL_USDT"
    assert all(value == str(Decimal(value)) for value in snapshot.decimal_values())
    assert all("e" not in value.lower() for value in snapshot.decimal_values())


def test_snapshot_frame_excludes_credentials_and_opaque_payloads(snapshot_context):
    database, ids, secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=ids["group"],
        message_id=str(uuid4()),
        sent_at=1,
    )

    encoded = encode_frame(state_snapshot_frame(header, snapshot))
    decoded = decode_client_frame(encoded[4:])
    wire_text = encoded.decode("utf-8", errors="ignore").lower()

    assert decoded.message_type == "state_snapshot"
    assert decoded.payload["desired_contracts"] == [
        "BTC_USDT",
        "ETH_USDT",
        "SOXL_USDT",
    ]
    for forbidden_name in (
        "api_key",
        "api_secret",
        "encrypted",
        "user_id",
        "session_cookie",
        "master_key",
        "payload_json",
        "source_namespace",
        "account_identity",
    ):
        assert forbidden_name not in wire_text
    for secret in secrets.values():
        assert secret.lower() not in wire_text


def test_snapshot_versions_follow_config_and_state_mutations(snapshot_context):
    database, ids, _secrets = snapshot_context
    builder = MarketEngineSnapshotBuilder(database)
    before = builder.build(ids["group"], "gen-1")

    with database.session() as session:
        update_strategy_group_symbol(
            session,
            ids["group"],
            ids["SOXL_USDT:symbol"],
            StrategyGroupSymbolUpdate(target_enabled=False),
        )
        session.commit()
    after_config = builder.build(ids["group"], "gen-1")

    with database.session() as session:
        request_symbol_state(
            session,
            ids["group"],
            ids["SOXL_USDT:symbol"],
            "start_requested",
        )
        session.commit()
    after_state = builder.build(ids["group"], "gen-1")

    assert (before.config_version, before.state_version) == (4, 9)
    assert (after_config.config_version, after_config.state_version) == (5, 10)
    assert (after_state.config_version, after_state.state_version) == (5, 11)


def test_snapshot_rejects_missing_contract_execution_metadata(snapshot_context):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        metadata = session.scalar(
            select(ContractCache).where(ContractCache.symbol == "SOXL_USDT")
        )
        session.delete(metadata)
        session.commit()

    with pytest.raises(MarketEngineSnapshotError, match="execution metadata"):
        MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")


def test_snapshot_schema_rejects_noncanonical_decimal_text(snapshot_context):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    malformed_contract = replace(snapshot.contracts[0], quantity_step="1e0")

    with pytest.raises(ValueError, match="canonical"):
        replace(snapshot, contracts=(malformed_contract, *snapshot.contracts[1:]))

    overflow_contract = replace(
        snapshot.contracts[0],
        multiplier="170141183460469231732.000000000000000000",
    )
    with pytest.raises(ValueError, match="Fixed18"):
        replace(snapshot, contracts=(overflow_contract, *snapshot.contracts[1:]))
