from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select

from app.core.database import Database
from app.models import (
    ApiConnection,
    ContractCache,
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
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
    ClientFrame,
    FrameHeader,
    decode_client_frame,
    encode_frame,
    state_snapshot_frame,
)
from app.services.strategy_groups import (
    request_symbol_state,
    update_strategy_group_symbol,
)
import app.services.live_group_runtime as live_group_runtime_module
from app.schemas.strategy_groups import StrategyGroupSymbolUpdate


NOW = datetime(2026, 8, 28, 1, 2, 3, tzinfo=timezone.utc)
ZERO = Decimal("0")
ZERO_FIXED = "0.000000000000000000"
ONE_FIXED = "1.000000000000000000"
PRICE_FIXED = "100.000000000000000000"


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


def _position_audit(
    *,
    run_id: int,
    strategy_id: int,
    connection_id: int,
    contract: str,
    observed_at: datetime,
    consistency_status: str = "matched",
    gate_long_size: Decimal | None = ZERO,
    gate_short_size: Decimal | None = ZERO,
    environment: str = "live",
) -> PositionAuditSnapshot:
    unavailable = consistency_status == "unavailable"
    return PositionAuditSnapshot(
        run_id=run_id,
        strategy_id=strategy_id,
        api_connection_id=connection_id,
        environment=environment,
        settle="usdt",
        contract=contract,
        observed_at=observed_at,
        reason="startup_reconcile",
        consistency_status=consistency_status,
        safe_error_code="GATE_POSITION_UNAVAILABLE" if unavailable else None,
        event_fingerprint=format(uuid4().int, "064x"),
        gate_long_size=None if unavailable else gate_long_size,
        gate_short_size=None if unavailable else gate_short_size,
        gate_short_entry_price=(
            Decimal("102")
            if not unavailable and gate_short_size is not None and gate_short_size > 0
            else None
        ),
        local_long_size=ZERO,
        local_short_size=ZERO,
        open_ordinary_orders=0,
        open_condition_orders=0,
        created_at=observed_at,
    )


def _assert_snapshot_record_rejected_at_both_boundaries(
    snapshot,
    *,
    collection: str,
    index: int,
    changes: dict[str, object],
) -> None:
    records = list(getattr(snapshot, collection))
    records[index] = replace(records[index], **changes)
    with pytest.raises(ValueError):
        replace(snapshot, **{collection: tuple(records)})

    payload = snapshot.to_payload()
    payload[collection][index].update(changes)
    header = FrameHeader(
        protocol_version=1,
        engine_generation=snapshot.engine_generation,
        strategy_group_id=snapshot.strategy_group_id,
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=1,
    )
    with pytest.raises(ValueError):
        encode_frame(ClientFrame(header, "state_snapshot", payload))

    wire = {
        "protocol_version": header.protocol_version,
        "engine_generation": header.engine_generation,
        "strategy_group_id": header.strategy_group_id,
        "message_id": header.message_id,
        "sent_at": header.sent_at,
        "type": "state_snapshot",
        "payload": payload,
    }
    with pytest.raises(ValueError):
        decode_client_frame(json.dumps(wire, separators=(",", ":")).encode())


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
        ids: dict[str, int] = {"group": group.id, "connection": connection.id}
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
        session.add_all(
            [
                _position_audit(
                    run_id=ids["BTC_USDT:run"],
                    strategy_id=ids["BTC_USDT:strategy"],
                    connection_id=connection.id,
                    contract="BTC_USDT",
                    observed_at=NOW,
                ),
                _position_audit(
                    run_id=ids["ETH_USDT:run"],
                    strategy_id=ids["ETH_USDT:strategy"],
                    connection_id=connection.id,
                    contract="ETH_USDT",
                    observed_at=NOW,
                    consistency_status="mismatch",
                    gate_short_size=Decimal("2"),
                ),
                _position_audit(
                    run_id=ids["SOXL_USDT:run"],
                    strategy_id=ids["SOXL_USDT:strategy"],
                    connection_id=connection.id,
                    contract="SOXL_USDT",
                    observed_at=NOW,
                ),
            ]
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
                candidate_digest="a0f70b708ed0a3ef0403a3af46f6482fe410659a5dc0d4054d24836b0092378c",
                selection_seed=1,
                candidate_material="AAA_USDT:long|SOXL_USDT:long",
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
    assert snapshot.target_selections[0].selection_seed == 1
    assert snapshot.aggregate_dependencies[0].contracts == (
        "BTC_USDT",
        "SOXL_USDT",
    )
    assert snapshot.pending_order_locks[0].status == "unknown"
    assert snapshot.pending_order_locks[0].intents[0].status == "unknown"
    assert snapshot.quantity_locks[0].contract == "SOXL_USDT"
    assert all(value == str(Decimal(value)) for value in snapshot.decimal_values())
    assert all("e" not in value.lower() for value in snapshot.decimal_values())


def _reconnect_strategy_audit(contract, side, dynamic_layer=1, *, basis_layer=1):
    return {
        "contract": contract,
        "side": side,
        "dynamic_layer": dynamic_layer,
        "take_profit_basis_layer": basis_layer,
        "replenishment_armed": False,
        "replenishment_peak": None,
        "replenishment_callback_price": None,
        "take_profit_tier": None,
        "take_profit_peak_rate": "0.000000000000000000",
        "take_profit_callback_price": None,
    }


@pytest.mark.parametrize("dynamic_layer", [0, 1, 3])
def test_automatic_reconnect_restores_compatible_market_engine_trackers(
    snapshot_context, dynamic_layer,
) -> None:
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "engine-next")
    cycle = snapshot.cycles[0]
    run = next(item for item in snapshot.runs if item.id == cycle.run_id)
    aggregate = snapshot.cross_symbol_aggregate_groups[0]
    selection = snapshot.target_selections[0]
    assert selection.max_loss_layers == 2
    checkpoint = SimpleNamespace(
        config_version=snapshot.config_version,
        state_version=snapshot.state_version,
        strategy_audits=(
            {
                "contract": run.contract,
                "side": cycle.side,
                "dynamic_layer": 2,
                "replenishment_armed": True,
                "replenishment_peak": "90.000000000000000000",
                "replenishment_callback_price": "90.900000000000000000",
                "take_profit_tier": 1,
                "take_profit_peak_rate": "2.000000000000000000",
                "take_profit_callback_price": "101.500000000000000000",
            },
            _reconnect_strategy_audit(
                selection.contract, selection.side, dynamic_layer, basis_layer=1,
            ),
        ),
        aggregate_audits=(
            {
                "kind": "cross_symbol",
                "aggregate_group_id": aggregate.id,
                "source_contract": aggregate.source_contract,
                "source_side": aggregate.source_side,
                "target_contract": aggregate.target_contract,
                "target_side": aggregate.target_side,
                "current_rate": "2.000000000000000000",
                "active_tier": 1,
                "peak_rate": "2.000000000000000000",
                "callback_price": None,
                "trigger_rate": "1.500000000000000000",
            },
        ),
    )

    resumed = live_group_runtime_module._resume_market_engine_tracking(
        snapshot, checkpoint
    )

    resumed_cycle = next(item for item in resumed.cycles if item.id == cycle.id)
    resumed_tracker = next(
        item for item in resumed.cycle_trackers if item.cycle_id == cycle.id
    )
    assert resumed_cycle.armed is True
    assert resumed_cycle.extremum_price == "90.000000000000000000"
    assert resumed_cycle.active_tier == 1
    assert resumed_cycle.peak_profit_rate == "2.000000000000000000"
    assert resumed_tracker.replenishment_armed is True
    assert resumed_tracker.replenishment_target_price == "90.900000000000000000"
    assert resumed_tracker.active_tier_snapshot == 1
    assert resumed_tracker.take_profit_target_price == "101.500000000000000000"
    resumed_aggregate = resumed.cross_symbol_aggregate_groups[0]
    assert resumed_aggregate.current_profit_rate == "2.000000000000000000"
    assert resumed_aggregate.active_tier == 1
    assert resumed_aggregate.peak_profit_rate == "2.000000000000000000"
    assert resumed_aggregate.trigger_profit_rate == "1.500000000000000000"
    assert resumed.target_selections == (replace(selection, max_loss_layers=1),)
    assert MarketEngineSnapshotBuilder(database).build(
        ids["group"], "engine-db-check"
    ).target_selections == snapshot.target_selections
    header = FrameHeader(
        protocol_version=1, engine_generation=resumed.engine_generation,
        strategy_group_id=resumed.strategy_group_id, message_id=str(uuid4()), sent_at=1,
    )
    decoded = decode_client_frame(encode_frame(state_snapshot_frame(header, resumed))[4:])
    assert decoded.payload["target_selections"][0]["max_loss_layers"] == 1


@pytest.mark.parametrize("selected_side", ["long", "short"])
@pytest.mark.parametrize("audit_matches", [True, False])
def test_automatic_reconnect_selection_layers_match_contract_and_side(
    snapshot_context, selected_side, audit_matches,
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "engine-next")
    old_selection = snapshot.target_selections[0]
    material = f"{old_selection.contract}:{selected_side}"
    selection = replace(
        old_selection, side=selected_side, selection_seed=0,
        candidate_material=material,
        candidate_digest=hashlib.sha256(material.encode("ascii")).hexdigest(),
    )
    snapshot = replace(snapshot, target_selections=(selection,))
    other_side = "short" if selected_side == "long" else "long"
    audits = [
        _reconnect_strategy_audit(selection.contract, other_side, 3, basis_layer=3),
        _reconnect_strategy_audit("BTC_USDT", selected_side, 4, basis_layer=4),
    ]
    if audit_matches:
        audits.append(_reconnect_strategy_audit(selection.contract, selected_side, 1))
    checkpoint = SimpleNamespace(
        config_version=snapshot.config_version, state_version=snapshot.state_version,
        strategy_audits=tuple(audits), aggregate_audits=(),
    )

    resumed = live_group_runtime_module._resume_market_engine_tracking(snapshot, checkpoint)

    expected = replace(selection, max_loss_layers=1) if audit_matches else selection
    assert resumed.target_selections == (expected,)


@pytest.mark.parametrize("basis_layer", [None, 0, -1, 32, True, "1", 1.0, "missing"])
def test_automatic_reconnect_keeps_selection_for_missing_or_invalid_basis_layers(
    snapshot_context, basis_layer,
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "engine-next")
    selection = snapshot.target_selections[0]
    audit = _reconnect_strategy_audit(
        selection.contract, selection.side, dynamic_layer=3, basis_layer=basis_layer,
    )
    if basis_layer == "missing":
        audit.pop("take_profit_basis_layer")
    checkpoint = SimpleNamespace(
        config_version=snapshot.config_version, state_version=snapshot.state_version,
        strategy_audits=(audit,), aggregate_audits=(),
    )

    resumed = live_group_runtime_module._resume_market_engine_tracking(snapshot, checkpoint)

    assert resumed.target_selections == snapshot.target_selections


@pytest.mark.parametrize("version_field", ["config_version", "state_version"])
def test_automatic_reconnect_rejects_stale_market_engine_tracker_checkpoint(
    snapshot_context, version_field,
) -> None:
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "engine-next")
    selection = snapshot.target_selections[0]
    checkpoint = SimpleNamespace(
        config_version=snapshot.config_version,
        state_version=snapshot.state_version,
        strategy_audits=(
            _reconnect_strategy_audit(selection.contract, selection.side, 1),
        ),
        aggregate_audits=(),
    )
    setattr(checkpoint, version_field, getattr(checkpoint, version_field) - 1)

    assert (
        live_group_runtime_module._resume_market_engine_tracking(snapshot, checkpoint)
        == snapshot
    )


def test_terminal_order_with_submitted_create_intent_is_not_a_pending_lock(
    snapshot_context,
) -> None:
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        order = session.scalar(
            select(ManagedOrder).where(
                ManagedOrder.client_tag == "t-btc-snapshot-filled"
            )
        )
        session.add(
            ExecutionIntent(
                run_id=ids["BTC_USDT:run"],
                managed_order_id=order.id,
                side=order.side,
                kind="create_ordinary",
                idempotency_key="snapshot-terminal-submitted-create",
                payload_json='{"managed_order_id":1}',
                status="submitted",
                gate_order_id=order.gate_order_id,
                gate_order_id_format_version=1,
                attempt_no=1,
                version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        session.commit()
        order_id = order.id

    snapshot = MarketEngineSnapshotBuilder(database).build(
        ids["group"], "gen-terminal-submitted"
    )

    assert order_id not in {item.id for item in snapshot.pending_order_locks}


def test_matched_successor_supersedes_dependency_free_stopped_run(
    snapshot_context,
) -> None:
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        current = session.get(StrategyRun, ids["BTC_USDT:run"])
        legacy = StrategyRun(
            strategy_id=current.strategy_id,
            api_connection_id=current.api_connection_id,
            environment=current.environment,
            source_namespace=current.source_namespace,
            settle=current.settle,
            contract=current.contract,
            status="stopped",
            desired_state="stopped",
            config_snapshot_json=current.config_snapshot_json,
            started_at=NOW - timedelta(days=2),
            stopped_at=NOW - timedelta(days=1),
            version=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(legacy)
        session.flush()
        cycle = SideCycle(
            run_id=legacy.id,
            side="long",
            cycle_no=1,
            status="complete",
            next_layer=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(cycle)
        session.flush()
        order = ManagedOrder(
            run_id=legacy.id,
            side_cycle_id=cycle.id,
            side="long",
            source_namespace=legacy.source_namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-btc-legacy-filled",
            gate_order_id="90001",
            status="filled",
            requested_quantity=Decimal("1"),
            filled_quantity=Decimal("1"),
            terminal_fill_quantity=Decimal("1"),
            average_fill_price=Decimal("99"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            version=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(order)
        session.flush()
        batch = VirtualBatch(
            side_cycle_id=cycle.id,
            sequence_no=1,
            layer_no=0,
            source_order_id=order.id,
            original_quantity=Decimal("1"),
            remaining_quantity=Decimal("1"),
            average_price=Decimal("99"),
            opened_at=NOW - timedelta(days=2),
        )
        session.add(batch)
        successor_audit = _position_audit(
            run_id=current.id,
            strategy_id=current.strategy_id,
            connection_id=current.api_connection_id,
            contract=current.contract,
            observed_at=NOW + timedelta(seconds=1),
            gate_long_size=Decimal("2.5"),
        )
        successor_audit.local_long_size = Decimal("2.5")
        successor_audit.local_long_average_price = Decimal("101")
        session.add(successor_audit)
        session.commit()
        legacy_run_id = legacy.id
        legacy_batch_id = batch.id

    snapshot = MarketEngineSnapshotBuilder(database).build(
        ids["group"], "gen-superseded"
    )

    assert legacy_run_id not in {item.id for item in snapshot.runs}
    assert legacy_batch_id not in {item.id for item in snapshot.virtual_batches}


def test_transient_direct_fill_does_not_resurrect_a_superseded_stopped_run(
    snapshot_context,
) -> None:
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        current = session.get(StrategyRun, ids["BTC_USDT:run"])
        legacy = StrategyRun(
            strategy_id=current.strategy_id,
            api_connection_id=current.api_connection_id,
            environment=current.environment,
            source_namespace=current.source_namespace,
            settle=current.settle,
            contract=current.contract,
            status="stopped",
            desired_state="stopped",
            config_snapshot_json=current.config_snapshot_json,
            started_at=NOW - timedelta(days=2),
            stopped_at=NOW - timedelta(days=1),
            version=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(legacy)
        session.flush()
        legacy_cycle = SideCycle(
            run_id=legacy.id,
            side="long",
            cycle_no=1,
            status="complete",
            next_layer=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(legacy_cycle)
        session.flush()
        legacy_order = ManagedOrder(
            run_id=legacy.id,
            side_cycle_id=legacy_cycle.id,
            side="long",
            source_namespace=legacy.source_namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-btc-transient-legacy",
            gate_order_id="90002",
            status="filled",
            requested_quantity=Decimal("1"),
            filled_quantity=Decimal("1"),
            terminal_fill_quantity=Decimal("1"),
            average_fill_price=Decimal("99"),
            reduce_only=False,
            layer_no=0,
            attempt_no=1,
            version=1,
            created_at=NOW - timedelta(days=2),
            updated_at=NOW - timedelta(days=1),
        )
        session.add(legacy_order)
        session.flush()
        legacy_batch = VirtualBatch(
            side_cycle_id=legacy_cycle.id,
            sequence_no=1,
            layer_no=0,
            source_order_id=legacy_order.id,
            original_quantity=Decimal("1"),
            remaining_quantity=Decimal("1"),
            average_price=Decimal("99"),
            opened_at=NOW - timedelta(days=2),
        )
        session.add(legacy_batch)

        successor_audit = _position_audit(
            run_id=current.id,
            strategy_id=current.strategy_id,
            connection_id=current.api_connection_id,
            contract=current.contract,
            observed_at=NOW + timedelta(seconds=1),
            gate_long_size=Decimal("2.5"),
        )
        successor_audit.local_long_size = Decimal("2.5")
        successor_audit.local_long_average_price = Decimal("101")
        session.add(successor_audit)
        session.flush()

        # A direct Rust fill mutates the durable local ledger before the next
        # Gate position audit is captured.  The prior matched audit still
        # permanently proves that the historical predecessor is superseded.
        current_batch = session.scalar(
            select(VirtualBatch)
            .join(SideCycle, SideCycle.id == VirtualBatch.side_cycle_id)
            .where(
                SideCycle.run_id == current.id,
                VirtualBatch.remaining_quantity > ZERO,
            )
            .order_by(VirtualBatch.sequence_no)
        )
        current_batch.original_quantity += Decimal("1")
        current_batch.remaining_quantity += Decimal("1")
        session.commit()
        legacy_run_id = legacy.id

    snapshot = MarketEngineSnapshotBuilder(database).build(
        ids["group"], "gen-transient-direct-fill"
    )

    assert legacy_run_id not in {item.id for item in snapshot.runs}
    assert ids["BTC_USDT:run"] in {item.id for item in snapshot.runs}


def test_partial_market_engine_order_remains_a_durable_lock_until_terminal(
    snapshot_context,
) -> None:
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        order = session.scalar(
            select(ManagedOrder).where(
                ManagedOrder.client_tag == "t-eth-snapshot-unknown"
            )
        )
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order.id
            )
        )
        order.status = "partially_filled"
        order.gate_order_id = "10002"
        order.requested_quantity = Decimal("10")
        order.filled_quantity = Decimal("3")
        order.average_fill_price = Decimal("103")
        order.terminal_fill_quantity = None
        intent.status = "submitted"
        intent.gate_order_id = "10002"
        intent.gate_order_id_format_version = 1
        session.commit()
        order_id = order.id

    partial = MarketEngineSnapshotBuilder(database).build(
        ids["group"], "gen-partial"
    )
    lock = next(item for item in partial.pending_order_locks if item.id == order_id)
    assert lock.status == "partially_filled"
    assert lock.requested_quantity == "10.000000000000000000"
    assert lock.filled_quantity == "3.000000000000000000"
    assert lock.intents[0].status == "submitted"

    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order_id
            )
        )
        order.status = "canceled"
        order.filled_quantity = Decimal("5")
        order.average_fill_price = Decimal("104")
        order.terminal_fill_quantity = Decimal("5")
        intent.status = "confirmed"
        session.commit()

    terminal = MarketEngineSnapshotBuilder(database).build(
        ids["group"], "gen-terminal"
    )
    assert order_id not in {item.id for item in terminal.pending_order_locks}


def test_snapshot_resolves_cross_symbol_pending_order_owner_by_exact_leg_tag(
    snapshot_context,
):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        aggregate = session.scalar(select(CrossSymbolAggregateGroup))
        aggregate_id = aggregate.id
        source_namespace = session.get(
            StrategyRun, ids["BTC_USDT:run"]
        ).source_namespace
        source_tag = "t-snapshot-cross-source"
        session.add_all(
            (
                CrossSymbolAggregateLeg(
                    aggregate_group_id=aggregate_id,
                    role="source",
                    contract="BTC_USDT",
                    side="long",
                    cycle_id=ids["BTC_USDT:cycle"],
                    planned_quantity=Decimal("1"),
                    filled_quantity=ZERO,
                    client_tag=source_tag,
                    status="submitted",
                    version=2,
                    created_at=NOW,
                    updated_at=NOW,
                ),
                CrossSymbolAggregateLeg(
                    aggregate_group_id=aggregate_id,
                    role="target",
                    contract="SOXL_USDT",
                    side="long",
                    cycle_id=ids["SOXL_USDT:cycle"],
                    planned_quantity=Decimal("1"),
                    filled_quantity=ZERO,
                    client_tag="t-snapshot-cross-target",
                    status="prepared",
                    version=1,
                    created_at=NOW,
                    updated_at=NOW,
                ),
                ManagedOrder(
                    run_id=ids["BTC_USDT:run"],
                    side_cycle_id=ids["BTC_USDT:cycle"],
                    side="long",
                    source_namespace=source_namespace,
                    purpose="take_profit",
                    kind="ordinary",
                    client_tag=f"{source_tag}-a1",
                    status="submitted",
                    requested_quantity=Decimal("1"),
                    filled_quantity=ZERO,
                    reduce_only=True,
                    layer_no=0,
                    attempt_no=1,
                    version=2,
                    created_at=NOW,
                    updated_at=NOW,
                ),
            )
        )
        session.commit()

    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-owner")
    owned = next(
        item
        for item in snapshot.pending_order_locks
        if item.client_tag == f"{source_tag}-a1"
    )

    assert owned.aggregate_owner is not None
    assert owned.aggregate_owner.kind == "cross_symbol"
    assert owned.aggregate_owner.aggregate_group_id == aggregate_id
    assert owned.aggregate_owner.leg == "source"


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
    assert decoded.payload["target_selections"][0]["selection_seed"] == 1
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


@pytest.mark.parametrize("selection_seed", (-1, 2_147_483_648, True))
def test_snapshot_protocol_rejects_unbounded_selection_seed(
    snapshot_context, selection_seed
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="target_selections",
        index=0,
        changes={"selection_seed": selection_seed},
    )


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


def test_snapshot_uses_observation_time_before_surrogate_id(snapshot_context):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        session.add(
            _position_audit(
                run_id=ids["ETH_USDT:run"],
                strategy_id=ids["ETH_USDT:strategy"],
                connection_id=ids["connection"],
                contract="ETH_USDT",
                observed_at=NOW - timedelta(seconds=1),
            )
        )
        session.commit()

    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    eth = next(item for item in snapshot.positions if item.contract == "ETH_USDT")

    assert eth.gate_short_size == "2.000000000000000000"


def test_snapshot_fails_closed_when_latest_stopped_run_observation_is_unavailable(
    snapshot_context,
):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        session.execute(
            delete(ExecutionIntent).where(
                ExecutionIntent.run_id == ids["ETH_USDT:run"]
            )
        )
        session.execute(
            delete(ManagedOrder).where(ManagedOrder.run_id == ids["ETH_USDT:run"])
        )
        session.add(
            _position_audit(
                run_id=ids["ETH_USDT:run"],
                strategy_id=ids["ETH_USDT:strategy"],
                connection_id=ids["connection"],
                contract="ETH_USDT",
                observed_at=NOW + timedelta(seconds=1),
                consistency_status="unavailable",
            )
        )
        session.commit()

    with pytest.raises(MarketEngineSnapshotError, match="Gate position"):
        MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")


def test_snapshot_breaks_equal_observation_time_ties_by_descending_id(
    snapshot_context,
):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        session.add(
            _position_audit(
                run_id=ids["ETH_USDT:run"],
                strategy_id=ids["ETH_USDT:strategy"],
                connection_id=ids["connection"],
                contract="ETH_USDT",
                observed_at=NOW,
                consistency_status="mismatch",
                gate_short_size=Decimal("3"),
            )
        )
        session.commit()

    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    eth = next(item for item in snapshot.positions if item.contract == "ETH_USDT")

    assert eth.gate_short_size == "3.000000000000000000"


@pytest.mark.parametrize(
    ("contract", "environment"),
    (("BTC_USDT", "live"), ("ETH_USDT", "testnet")),
)
def test_snapshot_rejects_latest_observation_identity_mismatch(
    snapshot_context, contract, environment
):
    database, ids, _secrets = snapshot_context
    with database.session() as session:
        session.add(
            _position_audit(
                run_id=ids["ETH_USDT:run"],
                strategy_id=ids["ETH_USDT:strategy"],
                connection_id=ids["connection"],
                contract=contract,
                environment=environment,
                observed_at=NOW + timedelta(seconds=1),
            )
        )
        session.commit()

    with pytest.raises(MarketEngineSnapshotError, match="observation identity"):
        MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")


def test_snapshot_schema_rejects_wrong_types_enums_and_ranges(snapshot_context):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    invalid_symbols = (
        replace(snapshot.symbols[0], replenishment_enabled="yes"),
        replace(snapshot.symbols[0], max_layers="thirty"),
        replace(snapshot.symbols[0], lifecycle_state="sleeping"),
        replace(snapshot.symbols[0], max_layers=31),
    )
    for symbol in invalid_symbols:
        with pytest.raises(ValueError):
            replace(snapshot, symbols=(symbol, *snapshot.symbols[1:]))

    invalid_cycle = replace(snapshot.cycles[0], status=42)
    with pytest.raises(ValueError):
        replace(snapshot, cycles=(invalid_cycle, *snapshot.cycles[1:]))

    with pytest.raises(ValueError):
        replace(snapshot, group_status="mystery")


def test_decoder_rejects_wrong_nested_snapshot_field_type(snapshot_context):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    payload = snapshot.to_payload()
    payload["symbols"][0]["replenishment_enabled"] = "yes"
    wire = {
        "protocol_version": 1,
        "engine_generation": "gen-1",
        "strategy_group_id": ids["group"],
        "message_id": "123e4567-e89b-12d3-a456-426614174000",
        "sent_at": 1,
        "type": "state_snapshot",
        "payload": payload,
    }

    with pytest.raises(ValueError):
        decode_client_frame(json.dumps(wire, separators=(",", ":")).encode())


def test_snapshot_selects_do_not_load_sensitive_execution_columns(snapshot_context):
    database, ids, _secrets = snapshot_context
    statements: list[str] = []

    def capture_selects(_conn, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().lower().startswith("select"):
            statements.append(statement.lower())

    event.listen(database.engine, "before_cursor_execute", capture_selects)
    try:
        MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    finally:
        event.remove(database.engine, "before_cursor_execute", capture_selects)

    selected_columns = "\n".join(
        statement.split("\nfrom ", 1)[0] for statement in statements
    )
    for forbidden_column in (
        "strategy_runs.source_namespace",
        "managed_orders.source_namespace",
        "execution_intents.idempotency_key",
        "execution_intents.payload_json",
        "api_connections.account_identity",
        "api_connections.api_key_masked",
        "api_connections.api_key_encrypted",
        "api_connections.api_secret_encrypted",
    ):
        assert forbidden_column not in selected_columns


@pytest.mark.parametrize(
    ("tracker_index", "changes"),
    (
        (0, {"replenishment_target_price": None}),
        (1, {"replenishment_target_price": PRICE_FIXED}),
    ),
)
def test_snapshot_rejects_inconsistent_replenishment_tracker_pair(
    snapshot_context, tracker_index, changes
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="cycle_trackers",
        index=tracker_index,
        changes=changes,
    )


@pytest.mark.parametrize(
    "changes",
    (
        {"rolling_base_refill_order_id": 1},
        {"rolling_base_batch_id": 1},
        {"rolling_base_reference_quantity": ONE_FIXED},
        {"rolling_base_reference_average_price": PRICE_FIXED},
        {
            "rolling_base_batch_id": 1,
            "rolling_base_reference_quantity": ONE_FIXED,
        },
        {
            "rolling_base_batch_id": 1,
            "rolling_base_reference_average_price": PRICE_FIXED,
        },
        {
            "rolling_base_reference_quantity": ONE_FIXED,
            "rolling_base_reference_average_price": PRICE_FIXED,
        },
    ),
)
def test_snapshot_rejects_incomplete_rolling_base_tracker_tuple(
    snapshot_context, changes
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="cycle_trackers",
        index=1,
        changes=changes,
    )


@pytest.mark.parametrize(
    "changes",
    (
        {"local_long_size": ONE_FIXED, "local_long_average_price": None},
        {"local_long_size": ZERO_FIXED, "local_long_average_price": PRICE_FIXED},
        {"local_short_size": ONE_FIXED, "local_short_average_price": None},
        {"local_short_size": ZERO_FIXED, "local_short_average_price": PRICE_FIXED},
        {
            "local_long_size": ONE_FIXED,
            "local_long_average_price": "-100.000000000000000000",
        },
        {
            "local_short_size": "-1.000000000000000000",
            "local_short_average_price": PRICE_FIXED,
        },
    ),
)
def test_snapshot_rejects_inconsistent_local_position_size_and_average(
    snapshot_context, changes
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="positions",
        index=0,
        changes=changes,
    )


@pytest.mark.parametrize(
    "changes",
    (
        {"gate_long_size": None},
        {"gate_short_size": None},
        {"gate_long_size": None, "gate_short_size": None},
        {"gate_observation_id": None},
        {"gate_observation_id": None, "gate_long_size": None},
        {"gate_observation_id": None, "gate_short_size": None},
    ),
)
def test_snapshot_rejects_partial_gate_position_observation_tuple(
    snapshot_context, changes
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="positions",
        index=0,
        changes=changes,
    )


@pytest.mark.parametrize(
    "drawdown",
    (ZERO_FIXED, "100.000000000000000000"),
)
def test_snapshot_rejects_take_profit_drawdown_boundaries(
    snapshot_context, drawdown
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")

    _assert_snapshot_record_rejected_at_both_boundaries(
        snapshot,
        collection="take_profit_tiers",
        index=0,
        changes={"peak_drawdown_rate": drawdown},
    )


@pytest.mark.parametrize(
    "drawdown",
    ("0.000000000000000001", "99.999999999999999999"),
)
def test_snapshot_accepts_take_profit_drawdown_strictly_inside_bounds(
    snapshot_context, drawdown
):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    tiers = list(snapshot.take_profit_tiers)
    tiers[0] = replace(tiers[0], peak_drawdown_rate=drawdown)

    replaced = replace(snapshot, take_profit_tiers=tuple(tiers))
    header = FrameHeader(
        1,
        "gen-1",
        ids["group"],
        "123e4567-e89b-12d3-a456-426614174000",
        1,
    )
    encoded = encode_frame(state_snapshot_frame(header, replaced))

    assert replaced.take_profit_tiers[0].peak_drawdown_rate == drawdown
    assert decode_client_frame(encoded[4:]).message_type == "state_snapshot"


def test_snapshot_accepts_complete_persisted_state_pairs(snapshot_context):
    database, ids, _secrets = snapshot_context
    snapshot = MarketEngineSnapshotBuilder(database).build(ids["group"], "gen-1")
    trackers = list(snapshot.cycle_trackers)
    trackers[0] = replace(
        trackers[0],
        rolling_base_refill_order_id=snapshot.pending_order_locks[0].id,
    )
    positions = list(snapshot.positions)
    positions[0] = replace(
        positions[0],
        local_short_size=ONE_FIXED,
        local_short_average_price=PRICE_FIXED,
        gate_observation_id=None,
        gate_long_size=None,
        gate_short_size=None,
    )

    replaced = replace(
        snapshot,
        cycle_trackers=tuple(trackers),
        positions=tuple(positions),
    )

    assert replaced.cycle_trackers[0].rolling_base_refill_order_id is not None
    assert replaced.positions[0].local_short_average_price == PRICE_FIXED
