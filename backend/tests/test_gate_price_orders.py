from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
import gc
import json
import threading
import time

from cryptography.fernet import Fernet
import httpx
import pytest
from sqlalchemy import select

import app.services.execution_repository as execution_repository_module
from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    AccountContractExecutionLease,
    ApiConnection,
    CrossAggregateGroup,
    CrossAggregateAllocation,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)
from app.services.connections import execution_source_namespace, gate_account_identity_hash
from app.services.execution_repository import (
    ExecutionRepository,
    FillConflict,
    IdempotencyConflict,
    RepositoryValidationError,
    StateConflict,
)
from app.services.gate_client import GateApiError, GateClockError, GateOutcomeUnknown
from app.services.gate_trading_client import (
    GateLatestTrade,
    GatePreSendValidationError,
    GatePriceTriggerCrossed,
    GatePriceOrderCoordinator,
    GateTradingClient,
    GateTradingProtocolError,
    build_gate_trading_client,
)


NOW = datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc)


@pytest.fixture
def price_domain(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'price-orders.db'}")
    database.migrate()
    repository = ExecutionRepository(database, clock=lambda: NOW)
    secret_box = SecretBox(Fernet.generate_key().decode())
    identity = gate_account_identity_hash(secret_box, "123456")
    namespace = execution_source_namespace("testnet", identity, "usdt")
    with database.session() as session:
        connection = ApiConnection(
            name="price-order-fixture",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=secret_box.encrypt("fixture-key"),
            api_secret_encrypted=secret_box.encrypt("fixture-secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="price-order-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=namespace,
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json='{"leverage":"20","settle":"usdt","symbol":"BTC_USDT"}',
            status="running",
            started_at=NOW,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(run)
        session.flush()
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="BTC_USDT",
                holder_id="price-worker",
                heartbeat_at=NOW,
                expires_at=NOW + timedelta(minutes=5),
            )
        )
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
            cycles[side] = cycle.id
        session.commit()
        ids = connection.id, run.id, cycles
    return database, repository, secret_box, namespace, ids


def _client(price_domain, handler):
    _database, repository, secret_box, _namespace, (connection_id, _run_id, _cycles) = price_domain
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = build_gate_trading_client(
        repository,
        secret_box,
        connection_id,
        http_client=http_client,
        timeout_seconds=1,
    )
    return client, http_client


def test_price_create_rejects_stale_run_version_before_insertion(price_domain):
    database, repository, _secret_box, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = price_domain
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        stale_version = run.version
        run.version += 1
        session.commit()

    with pytest.raises(StateConflict, match="version"):
        repository.prepare_price_order_create(
            run_id,
            cycles["long"],
            expected_run_version=stale_version,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-stale-price-version",
            requested_quantity=Decimal("2"),
            trigger_price=Decimal("101"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="stale-price-version",
            layer_no=1,
        )

    with database.session() as session:
        assert session.scalar(select(ManagedOrder.id).limit(1)) is None
        assert session.scalar(select(ExecutionIntent.id).limit(1)) is None


def _price_response(
    *,
    parent_id: object = 9007199254740993,
    size: object = 2,
    reduce_only: object = False,
    trigger_price: object = "101",
    rule: object = 1,
    expiration: object = 3600,
    status: object = "open",
    finish_as: object = "",
    trade_id: object = 0,
    auto_size: object | None = None,
    order_type: object | None = None,
    create_time: object = int(NOW.timestamp()),
):
    initial = {
        "contract": "BTC_USDT",
        "size": size,
        "price": "0",
        "tif": "ioc",
        "reduce_only": reduce_only,
    }
    if auto_size is not None:
        initial["auto_size"] = auto_size
    payload = {
        "initial": initial,
        "trigger": {
            "strategy_type": 0,
            "price_type": 0,
            "price": trigger_price,
            "rule": rule,
            "expiration": expiration,
        },
        "id": parent_id,
        "id_string": str(parent_id),
        "trade_id": trade_id,
        "status": status,
        "finish_as": finish_as,
        "reason": "",
        "create_time": create_time,
    }
    if order_type is not None:
        payload["order_type"] = order_type
    return payload


def _prepare(
    price_domain,
    *,
    operation="long_replenishment",
    side="long",
    purpose="replenishment",
    quantity=Decimal("2"),
    trigger=Decimal("101"),
    full_close=False,
    tag="t-price-create-1",
    key="price-create-1",
    attempt=1,
    layer_no=None,
    cross_aggregate_group_id=None,
    cross_aggregate_leg=None,
    cross_aggregate_group_version=None,
    allocation_mode=None,
    base_allocation_quantity=None,
):
    _database, repository, _secret_box, _namespace, (_connection_id, run_id, cycles) = price_domain
    return repository.prepare_price_order_create(
        run_id,
        cycles[side],
        expected_run_version=1,
        operation=operation,
        purpose=purpose,
        client_tag=tag,
        requested_quantity=quantity,
        trigger_price=trigger,
        expiration=3600,
        max_trade_age_seconds=5,
        full_close=full_close,
        idempotency_key=key,
        attempt_no=attempt,
        layer_no=layer_no,
        cross_aggregate_group_id=cross_aggregate_group_id,
        cross_aggregate_leg=cross_aggregate_leg,
        cross_aggregate_group_version=cross_aggregate_group_version,
        allocation_mode=allocation_mode,
        base_allocation_quantity=base_allocation_quantity,
    )


def _permit(price_domain, prepared):
    repository = price_domain[1]
    return repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "price-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )


@pytest.mark.parametrize(
    ("operation", "side", "purpose", "signed", "rule", "reduce_only"),
    [
        ("long_replenishment", "long", "replenishment", "2", 1, False),
        ("short_replenishment", "short", "replenishment", "-2", 2, False),
        ("long_base_refill", "long", "base_refill", "2", 1, False),
        ("short_base_refill", "short", "base_refill", "-2", 2, False),
        ("long_take_profit", "long", "take_profit", "-2", 2, True),
        ("short_take_profit", "short", "take_profit", "2", 1, True),
    ],
)
def test_prepare_price_order_atomically_freezes_direction_rule_and_reduce_only(
    price_domain, operation, side, purpose, signed, rule, reduce_only
):
    prepared = _prepare(
        price_domain,
        operation=operation,
        side=side,
        purpose=purpose,
        trigger=Decimal("99") if rule == 2 else Decimal("101"),
        tag=f"t-{operation}",
        key=operation,
        layer_no=0 if purpose == "base_refill" else None,
    )
    payload = json.loads(prepared.intent.payload_json)
    assert prepared.order.kind == "price_triggered"
    assert prepared.order.trigger_price == Decimal(payload["trigger_price"])
    assert payload["signed_size"] == signed
    assert payload["rule"] == rule
    assert payload["reduce_only"] is reduce_only
    assert payload["strategy_type"] == 0
    assert payload["price_type"] == 0
    assert payload["initial_price"] == "0"
    assert payload["tif"] == "ioc"
    assert prepared.intent.managed_order_id == prepared.order.id


@pytest.mark.parametrize(
    ("allocation_mode", "base_allocation_quantity"),
    (("aggregate", Decimal("13")), ("tail_only", Decimal("0"))),
)
def test_take_profit_reconcile_route_accepts_allocation_metadata(
    price_domain,
    allocation_mode,
    base_allocation_quantity,
):
    prepared = _prepare(
        price_domain,
        operation="short_take_profit",
        side="short",
        purpose="take_profit",
        quantity=Decimal("52"),
        trigger=Decimal("113.55"),
        tag="t-short-tp-allocation",
        key="short-tp-allocation-reconcile",
        layer_no=0,
        allocation_mode=allocation_mode,
        base_allocation_quantity=base_allocation_quantity,
    )
    price_domain[1].begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "price-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )

    route = price_domain[1].inspect_order_reconcile_route(
        prepared.intent.id,
        prepared.order.id,
    )

    assert route.intent_id == prepared.intent.id
    assert route.managed_order_id == prepared.order.id
    assert route.intent_status == "prepared"
    assert route.order_status == "prepared"


def test_take_profit_reconcile_route_rejects_invalid_allocation_provenance(
    price_domain,
):
    database, repository = price_domain[:2]
    prepared = _prepare(
        price_domain,
        operation="short_take_profit",
        side="short",
        purpose="take_profit",
        quantity=Decimal("52"),
        trigger=Decimal("113.55"),
        tag="t-short-tp-invalid-allocation",
        key="short-tp-invalid-allocation",
        layer_no=0,
        allocation_mode="aggregate",
        base_allocation_quantity=Decimal("13"),
    )
    with database.session() as session:
        intent = session.get(ExecutionIntent, prepared.intent.id)
        payload = json.loads(intent.payload_json)
        payload["base_allocation_quantity"] = "53"
        intent.payload_json = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
        )
        session.commit()

    with pytest.raises(StateConflict, match="provenance"):
        repository.inspect_order_reconcile_route(
            prepared.intent.id,
            prepared.order.id,
        )


def test_cross_take_profit_legs_share_trigger_but_keep_exact_side_and_binding(
    price_domain,
):
    database, repository, _box, _namespace, (_connection, run_id, cycles) = (
        price_domain
    )
    with database.session() as session:
        batches = {}
        for side, quantity, price in (
            ("long", Decimal("2"), Decimal("100")),
            ("short", Decimal("1"), Decimal("99")),
        ):
            source = ManagedOrder(
                run_id=run_id,
                side_cycle_id=cycles[side],
                side=side,
                source_namespace=price_domain[3],
                purpose="initial",
                kind="ordinary",
                client_tag=f"t-cross-source-{side[0]}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=price,
                reduce_only=False,
                layer_no=0,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(source)
            session.flush()
            batch = VirtualBatch(
                side_cycle_id=cycles[side],
                sequence_no=1,
                layer_no=0,
                source_order_id=source.id,
                original_quantity=quantity,
                remaining_quantity=quantity,
                average_price=price,
                opened_at=NOW,
            )
            session.add(batch)
            session.flush()
            batches[side] = batch.id
        group = CrossAggregateGroup(
            run_id=run_id,
            initiator_cycle_id=cycles["long"],
            opposite_cycle_id=cycles["short"],
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("2"),
            aggregate_quantity=Decimal("1"),
            net_quantity=Decimal("1"),
            initiator_reference_price=Decimal("100"),
            opposite_reference_price=Decimal("99"),
            virtual_price=Decimal("101"),
            active_tier=1,
            peak_profit_rate=Decimal("2"),
            trigger_price=Decimal("101.5"),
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
                    batch_id=batches["long"],
                    planned_quantity=Decimal("2"),
                    applied_quantity=Decimal("0"),
                ),
                CrossAggregateAllocation(
                    group_id=group.id,
                    leg="opposite",
                    batch_id=batches["short"],
                    planned_quantity=Decimal("1"),
                    applied_quantity=Decimal("0"),
                ),
            )
        )
        session.commit()
        group_id = group.id
        group_version = group.version

    initiator = _prepare(
        price_domain,
        operation="long_cross_take_profit_lte",
        side="long",
        purpose="cross_take_profit",
        quantity=Decimal("2"),
        trigger=Decimal("101.5"),
        tag="t-cross-long",
        key="cross-long",
        layer_no=0,
        cross_aggregate_group_id=group_id,
        cross_aggregate_leg="initiator",
        cross_aggregate_group_version=group_version,
    )
    opposite = _prepare(
        price_domain,
        operation="short_cross_take_profit_lte",
        side="short",
        purpose="cross_take_profit",
        quantity=Decimal("1"),
        trigger=Decimal("101.5"),
        tag="t-cross-short",
        key="cross-short",
        layer_no=0,
        cross_aggregate_group_id=group_id,
        cross_aggregate_leg="opposite",
        cross_aggregate_group_version=group_version,
    )

    initiator_payload = json.loads(initiator.intent.payload_json)
    opposite_payload = json.loads(opposite.intent.payload_json)
    assert initiator_payload["signed_size"] == "-2"
    assert opposite_payload["signed_size"] == "1"
    assert initiator_payload["rule"] == opposite_payload["rule"] == 2
    assert initiator_payload["reduce_only"] is True
    assert opposite_payload["reduce_only"] is True
    assert initiator.order.cross_aggregate_group_id == group_id
    assert initiator.order.cross_aggregate_leg == "initiator"
    assert opposite.order.cross_aggregate_leg == "opposite"


def test_price_child_database_guard_requires_parent(price_domain):
    prepared = _prepare(price_domain)
    with pytest.raises(Exception, match="CHECK|constraint"):
        with price_domain[0].engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE managed_orders SET gate_order_id='88' WHERE id=?",
                (prepared.order.id,),
            )


@pytest.mark.parametrize("side", ["long", "short"])
def test_full_close_is_fail_closed_before_any_durable_write(price_domain, side):
    database = price_domain[0]
    with pytest.raises(RepositoryValidationError, match="full close.*disabled"):
        _prepare(
            price_domain,
            operation=f"{side}_take_profit",
            side=side,
            purpose="take_profit",
            trigger=Decimal("99") if side == "long" else Decimal("101"),
            full_close=True,
            tag=f"t-full-{side}",
            key=f"full-{side}",
        )
    with database.session() as session:
        assert session.query(ManagedOrder).count() == 0
        assert session.query(ExecutionIntent).count() == 0


@pytest.mark.parametrize(
    "overrides",
    [
        {"operation": "long_replenishment", "side": "short"},
        {"operation": "long_take_profit", "side": "long", "purpose": "replenishment"},
        {"operation": "long_replenishment", "side": "long", "full_close": True},
        {"operation": "long_take_profit", "side": "long", "purpose": "take_profit", "quantity": Decimal("1.5")},
    ],
)
def test_prepare_rejects_mixed_reversal_or_invalid_full_close(price_domain, overrides):
    with pytest.raises(RepositoryValidationError, match="conflicts|integral|disabled"):
        _prepare(price_domain, **overrides)


@pytest.mark.parametrize("expiration", [0, -1, 2_147_483_648, True, "60"])
def test_expiration_is_positive_bounded_protocol_integer(price_domain, expiration):
    _database, repository, _secret_box, _namespace, (_connection_id, run_id, cycles) = price_domain
    with pytest.raises(RepositoryValidationError, match="expiration"):
        repository.prepare_price_order_create(
            run_id,
            cycles["long"],
            expected_run_version=1,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-bad-expiration",
            requested_quantity=Decimal("1"),
            trigger_price=Decimal("101"),
            expiration=expiration,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key=f"bad-expiration-{expiration}",
        )


@pytest.mark.asyncio
async def test_get_and_bounded_list_parse_strict_price_order_dto(price_domain):
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("/price_orders/9007199254740993"):
            return httpx.Response(200, json=_price_response())
        return httpx.Response(200, json=[_price_response()])

    client, http_client = _client(price_domain, handler)
    try:
        fetched = await client.get_price_order("usdt", "BTC_USDT", "9007199254740993")
        listed = await client.list_price_orders("usdt", "BTC_USDT", "open")
    finally:
        await http_client.aclose()
    assert fetched.parent_id == "9007199254740993"
    assert fetched.lifecycle_state == "open"
    assert listed == (fetched,)
    assert dict(requests[1].url.params)["status"] == "open"


@pytest.mark.asyncio
async def test_price_order_response_uses_official_is_reduce_only_shape(price_domain):
    payload = _price_response()
    payload["initial"]["is_reduce_only"] = payload["initial"].pop("reduce_only")
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        result = await client.get_price_order(
            "usdt", "BTC_USDT", "9007199254740993"
        )
    finally:
        await http_client.aclose()
    assert result.reduce_only is False


@pytest.mark.asyncio
async def test_price_order_response_accepts_gate_empty_optional_fields(price_domain):
    payload = _price_response(
        size=-1,
        reduce_only=True,
        trigger_price="65.39",
        rule=2,
        expiration=86400,
        order_type="plan-close-long-position",
    )
    payload["initial"]["is_reduce_only"] = payload["initial"].pop("reduce_only")
    payload["initial"]["auto_size"] = ""
    payload["finish_as"] = None
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        result = await client.get_price_order(
            "usdt", "BTC_USDT", "9007199254740993"
        )
    finally:
        await http_client.aclose()
    assert result.auto_size is None
    assert result.finish_as == ""
    assert result.lifecycle_state == "open"


@pytest.mark.asyncio
async def test_live_partial_price_order_normalizes_unset_order_type(price_domain):
    payload = _price_response(
        parent_id=2086984311256387584,
        size=-7,
        trigger_price="132.61",
        rule=2,
        expiration=86400,
    )
    payload["initial"]["is_reduce_only"] = payload["initial"].pop("reduce_only")
    payload["initial"]["auto_size"] = ""
    payload["order_type"] = ""
    payload["reduce_only"] = None
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        result = await client.get_price_order(
            "usdt", "BTC_USDT", "2086984311256387584"
        )
    finally:
        await http_client.aclose()
    assert result.parent_id == "2086984311256387584"
    assert result.signed_size == -7
    assert result.reduce_only is False
    assert result.auto_size is None
    assert result.order_type is None
    assert result.lifecycle_state == "open"


@pytest.mark.asyncio
async def test_price_order_rejects_unknown_nonempty_order_type(price_domain):
    payload = _price_response(order_type="unknown-close-mode")
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="type is unsupported"):
            await client.get_price_order(
                "usdt", "BTC_USDT", "9007199254740993"
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "auto_size", "order_type"),
    [
        ("long", "close_long", "close-long-position"),
        ("short", "close_short", "close-short-position"),
    ],
)
async def test_full_close_response_infers_omitted_auto_size_from_exact_order_type(
    price_domain, side, auto_size, order_type
):
    payload = _price_response(
        size=0,
        reduce_only=True,
        auto_size=None,
        order_type=order_type,
    )
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        result = await client.get_price_order(
            "usdt", "BTC_USDT", "9007199254740993"
        )
    finally:
        await http_client.aclose()
    assert result.auto_size == auto_size


@pytest.mark.asyncio
async def test_full_close_response_rejects_explicit_auto_size_order_type_mismatch(
    price_domain,
):
    payload = _price_response(
        size=0,
        reduce_only=True,
        auto_size="close_short",
        order_type="close-long-position",
    )
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="full-close|auto_size"):
            await client.get_price_order(
                "usdt", "BTC_USDT", "9007199254740993"
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("id_string",), "9007199254740994"),
        (("initial", "size"), "2"),
        (("initial", "reduce_only"), 1),
        (("trigger", "strategy_type"), 1),
        (("trigger", "price_type"), 1),
        (("trigger", "rule"), 3),
        (("trigger", "expiration"), 0),
        (("trade_id",), "01"),
        (("create_time",), 1_787_046_303_075_290),
    ],
)
async def test_price_order_dto_rejects_malformed_or_conflicting_fields(
    price_domain, path, value
):
    payload = _price_response()
    target = payload
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value

    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        with pytest.raises(GateTradingProtocolError):
            await client.get_price_order("usdt", "BTC_USDT", "9007199254740993")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "size", [1, -1, "1", "-1", "9223372036854775807", "-9223372036854775808"]
)
async def test_latest_trade_accepts_canonical_int64_size_and_optional_ms(
    price_domain, size
):
    payload = [{
        "id": 91,
        "create_time": 1786180000,
        "contract": "BTC_USDT",
        "size": size,
        "price": "100",
    }]
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        trade = await client.get_latest_trade("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()
    assert trade.occurred_at == datetime.fromtimestamp(1786180000, tz=timezone.utc)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "size",
    [True, 0, "0", "01", "+1", " 1", "1 ", "1.0", "1e1", 1.5,
     "9223372036854775808", "-9223372036854775809"],
)
async def test_latest_trade_rejects_noncanonical_or_out_of_range_size(
    price_domain, size
):
    payload = [{
        "id": 91,
        "create_time": 1786180000,
        "contract": "BTC_USDT",
        "size": size,
        "price": "100",
    }]
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=payload)
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="latest trade fields"):
            await client.get_latest_trade("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("create_time", "create_time_ms", "accepted"),
    [
        (1786180000, 1786180000.999, True),
        (1786180000.250, 1786180000.251, True),
        (1786180000.250, 1786180000.252, False),
        (1786180000, 1786180001.000, False),
        (0, None, False),
    ],
)
async def test_latest_trade_time_fields_use_exact_decimal_consistency(
    price_domain, create_time, create_time_ms, accepted
):
    item = {
        "id": 91,
        "create_time": create_time,
        "contract": "BTC_USDT",
        "size": "1",
        "price": "100",
    }
    if create_time_ms is not None:
        item["create_time_ms"] = create_time_ms
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=[item])
    )
    try:
        if accepted:
            assert (await client.get_latest_trade("usdt", "BTC_USDT")).occurred_at
        else:
            with pytest.raises(GateTradingProtocolError):
                await client.get_latest_trade("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_create_checks_fresh_latest_trade_then_sends_exact_market_ioc(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    seen = []

    def handler(request):
        seen.append(request)
        if request.method == "GET" and request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 91,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.method == "GET" and "/price_orders/" in request.url.path:
            return httpx.Response(200, json=_price_response())
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(201, json={"id": 9007199254740993, "id_string": "9007199254740993"})

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        ack = await coordinator.create_price_order(permit)
    finally:
        await http_client.aclose()
    assert ack.parent_id == "9007199254740993"
    body = json.loads(next(item for item in seen if item.method == "POST").content)
    assert body == {
        "initial": {
            "contract": "BTC_USDT",
            "price": "0",
            "reduce_only": False,
            "size": 2,
            "tif": "ioc",
        },
        "trigger": {
            "expiration": 3600,
            "price": "101",
            "price_type": 0,
            "rule": 1,
            "strategy_type": 0,
        },
    }
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.gate_price_order_id == "9007199254740993"
        assert order.gate_order_id is None
        assert order.status == "open"
        assert intent.status == "submitted"


@pytest.mark.asyncio
async def test_execution_fence_is_rechecked_at_price_http_send_boundary(price_domain):
    from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed

    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    fence = ExecutionFence()
    sent_methods = []

    def handler(request):
        sent_methods.append(request.method)
        if request.method == "GET" and request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 91,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            fence.poison("PRIVATE_STREAM_FAILED")
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        raise AssertionError("closed execution fence must block the price-order POST")

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(
        client,
        price_domain[1],
        execution_guard=fence.assert_open,
    )
    try:
        with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
            await coordinator.create_price_order(permit)
    finally:
        await http_client.aclose()

    assert "POST" not in sent_methods


@pytest.mark.asyncio
async def test_post_create_confirmation_retries_exact_parent_after_transient_404(
    price_domain
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0
    exact_paths = []
    delays = []

    async def fake_sleep(seconds):
        delays.append(seconds)

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 91,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 907, "id_string": "907"})
        exact_paths.append(request.url.path)
        if len(exact_paths) == 1:
            return httpx.Response(
                404,
                json={"label": "ORDER_NOT_FOUND", "message": "not visible yet"},
            )
        return httpx.Response(200, json=_price_response(parent_id=907))

    client, http_client = _client(price_domain, handler)
    try:
        ack = await GatePriceOrderCoordinator(
            client, price_domain[1], sleep=fake_sleep
        ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert ack.parent_id == "907"
    assert posts == 1
    assert exact_paths == [
        "/api/v4/futures/usdt/price_orders/907",
        "/api/v4/futures/usdt/price_orders/907",
    ]
    assert delays == [0.1]
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "open"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "submitted"


@pytest.mark.asyncio
async def test_post_create_confirmation_exhaustion_keeps_parent_and_never_reposts(
    price_domain
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0
    exact_paths = []
    delays = []

    async def fake_sleep(seconds):
        delays.append(seconds)

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91,
                "create_time": NOW.timestamp() - 0.125,
                "create_time_ms": NOW.timestamp() - 0.125,
                "contract": "BTC_USDT",
                "size": 1,
                "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 908, "id_string": "908"})
        exact_paths.append(request.url.path)
        return httpx.Response(
            404,
            json={"label": "ORDER_NOT_FOUND", "message": "not visible yet"},
        )

    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await GatePriceOrderCoordinator(
                client, price_domain[1], sleep=fake_sleep
            ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert posts == 1
    assert exact_paths == [
        "/api/v4/futures/usdt/price_orders/908",
    ] * 4
    assert delays == [0.1, 0.2, 0.4]
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.gate_price_order_id == "908"
        assert order.status == "submitted"
        assert intent.gate_order_id == "908"
        assert intent.status == "submitted"


@pytest.mark.asyncio
async def test_post_create_confirmation_does_not_retry_definite_order_conflict(
    price_domain
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0
    exact_paths = []
    delays = []

    async def fake_sleep(seconds):
        delays.append(seconds)

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91,
                "create_time": NOW.timestamp() - 0.125,
                "create_time_ms": NOW.timestamp() - 0.125,
                "contract": "BTC_USDT",
                "size": 1,
                "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 909, "id_string": "909"})
        exact_paths.append(request.url.path)
        return httpx.Response(200, json=_price_response(parent_id=909, size=3))

    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await GatePriceOrderCoordinator(
                client, price_domain[1], sleep=fake_sleep
            ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert posts == 1
    assert exact_paths == ["/api/v4/futures/usdt/price_orders/909"]
    assert delays == []
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        assert order.gate_price_order_id == "909"
        assert order.status == "submitted"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("last", "seconds_old"),
    [("101", 0), ("102", 0)],
)
async def test_create_rejects_equal_or_reverse_latest_trade_without_post(
    price_domain, last, seconds_old
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    methods = []

    def handler(request):
        methods.append(request.method)
        return httpx.Response(
            200,
            json=[{
                "id": 91,
                "create_time": int((NOW - timedelta(seconds=seconds_old)).timestamp()),
                "create_time_ms": int((NOW - timedelta(seconds=seconds_old)).timestamp()),
                "contract": "BTC_USDT",
                "size": 1,
                "price": last,
            }],
        )

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        with pytest.raises(GatePriceTriggerCrossed, match="strictly beyond"):
            await coordinator.create_price_order(permit)
    finally:
        await http_client.aclose()
    assert methods == ["GET"]
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.status == "canceled"
        assert order.terminal_fill_quantity == Decimal("0")
        assert order.gate_price_order_id is None
        assert intent.status == "failed"
        assert intent.error_code == "price_trigger_crossed_before_send"


def test_stale_price_preflight_is_not_a_crossed_trigger_subtype(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    latest = GateLatestTrade(
        trade_id="91",
        contract="BTC_USDT",
        price=Decimal("100"),
        occurred_at=NOW - timedelta(seconds=6),
    )

    with pytest.raises(GatePreSendValidationError, match="stale") as caught:
        GateTradingClient._validate_price_create_latest(
            binding,
            latest,
            now=NOW,
        )

    assert not isinstance(caught.value, GatePriceTriggerCrossed)


@pytest.mark.asyncio
async def test_create_accepts_recent_observation_of_illiquid_latest_trade(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    methods = []

    def handler(request):
        methods.append(request.method)
        if request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 91,
                    "create_time": int((NOW - timedelta(minutes=10)).timestamp()),
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            return httpx.Response(201, json={"id": 906, "id_string": "906"})
        return httpx.Response(200, json=_price_response(parent_id=906))

    client, http_client = _client(price_domain, handler)
    try:
        ack = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert ack.parent_id == "906"
    assert "POST" in methods


@pytest.mark.asyncio
async def test_latest_trade_read_failure_retries_same_durable_intent_with_one_post(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    methods = []
    latest_reads = 0

    def handler(request):
        nonlocal latest_reads
        methods.append(request.method)
        if request.url.path.endswith("/trades"):
            latest_reads += 1
            if latest_reads <= 3:
                raise httpx.ReadTimeout("latest unavailable", request=request)
            return httpx.Response(
                200,
                json=[{
                    "id": 91,
                    "create_time": int(NOW.timestamp()),
                    "contract": "BTC_USDT",
                    "size": "1",
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            return httpx.Response(
                201,
                json={"id": 9007199254740993, "id_string": "9007199254740993"},
            )
        return httpx.Response(200, json=_price_response())

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        with pytest.raises(Exception, match="Gate|latest|request"):
            await coordinator.create_price_order(permit)
        ack = await coordinator.create_price_order(permit)
    finally:
        await http_client.aclose()
    assert ack.parent_id == "9007199254740993"
    assert methods.count("POST") == 1
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "open"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "submitted"


@pytest.mark.asyncio
async def test_latest_trade_logical_failure_survives_permit_gc_and_repository_restart(
    price_domain,
):
    database, repository, secret_box, _namespace, (connection_id, _run_id, _cycles) = price_domain
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    latest_reads = 0
    posts = 0

    def handler(request):
        nonlocal latest_reads, posts
        if request.url.path.endswith("/trades"):
            latest_reads += 1
            if latest_reads <= 3:
                raise httpx.ReadTimeout("logical latest failure", request=request)
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 903, "id_string": "903"})
        return httpx.Response(200, json=_price_response(parent_id=903))

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = build_gate_trading_client(
        repository, secret_box, connection_id, http_client=http_client, timeout_seconds=1
    )
    try:
        with pytest.raises(Exception, match="Gate|latest|request"):
            await GatePriceOrderCoordinator(client, repository).create_price_order(permit)
        del permit
        gc.collect()
        restarted = ExecutionRepository(database, clock=lambda: NOW)
        with database.session() as session:
            order = session.get(ManagedOrder, prepared.order.id)
            intent = session.get(ExecutionIntent, prepared.intent.id)
            assert order.status == "prepared"
            assert intent.status == "prepared"
            restarted_permit = restarted.begin_intent_dispatch(
                intent.id,
                order.id,
                "price-worker",
                expected_intent_version=intent.version,
                expected_order_version=order.version,
            )
        restarted_client = build_gate_trading_client(
            restarted,
            secret_box,
            connection_id,
            http_client=http_client,
            timeout_seconds=1,
        )
        ack = await GatePriceOrderCoordinator(
            restarted_client, restarted
        ).create_price_order(restarted_permit)
    finally:
        await http_client.aclose()
    assert ack.parent_id == "903"
    assert posts == 1


@pytest.mark.asyncio
async def test_latest_trade_transport_retry_recovers_within_one_coordinator_call(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    latest_reads = 0
    posts = 0

    def handler(request):
        nonlocal latest_reads, posts
        if request.url.path.endswith("/trades"):
            latest_reads += 1
            if latest_reads == 1:
                raise httpx.ReadTimeout("one attempt failed", request=request)
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 901, "id_string": "901"})
        return httpx.Response(200, json=_price_response(parent_id=901))

    client, http_client = _client(price_domain, handler)
    try:
        ack = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).create_price_order(permit)
    finally:
        await http_client.aclose()
    assert ack.parent_id == "901"
    assert latest_reads == 2
    assert posts == 1


@pytest.mark.asyncio
async def test_second_latest_validation_rearms_for_a_fresh_permit(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 902, "id_string": "902"})
        return httpx.Response(200, json=_price_response(parent_id=902))

    current = {"now": NOW}
    price_domain[1]._clock = lambda: current["now"]
    original_consume = price_domain[1].consume_intent_dispatch

    def delayed_consume(*args, **kwargs):
        capability = original_consume(*args, **kwargs)
        current["now"] = NOW + timedelta(seconds=6)
        return capability

    price_domain[1].consume_intent_dispatch = delayed_consume
    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        with pytest.raises(GatePreSendValidationError, match="stale"):
            await coordinator.create_price_order(permit)
        assert posts == 0
        with pytest.raises(StateConflict, match="unavailable|binding"):
            await coordinator.create_price_order(permit)
        price_domain[1].consume_intent_dispatch = original_consume
        price_domain[1]._clock = lambda: NOW
        with price_domain[0].session() as session:
            order = session.get(ManagedOrder, prepared.order.id)
            intent = session.get(ExecutionIntent, prepared.intent.id)
            fresh = price_domain[1].begin_intent_dispatch(
                intent.id,
                order.id,
                "price-worker",
                expected_intent_version=intent.version,
                expected_order_version=order.version,
            )
        ack = await coordinator.create_price_order(fresh)
    finally:
        await http_client.aclose()
    assert ack.parent_id == "902"
    assert posts == 1


def test_concurrent_price_preflight_permits_require_fresh_begin_after_abort(
    price_domain,
):
    prepared = _prepare(price_domain)
    first = _permit(price_domain, prepared)
    second = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(first)
    assert price_domain[1].inspect_intent_dispatch(second) == binding
    capability = price_domain[1].consume_intent_dispatch(
        first, expected_binding=binding, lease_ttl_seconds=30
    )
    price_domain[1].abort_price_create_dispatch(
        capability, expected_binding=binding
    )
    with pytest.raises(StateConflict, match="changed|binding|prepared"):
        price_domain[1].consume_intent_dispatch(
            second, expected_binding=binding, lease_ttl_seconds=30
        )
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        fresh = price_domain[1].begin_intent_dispatch(
            intent.id,
            order.id,
            "price-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    assert price_domain[1].inspect_intent_dispatch(fresh).intent_version > binding.intent_version


def test_price_preflight_abort_rejects_changed_lease_binding(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    with price_domain[0].engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE account_contract_execution_leases SET version=version+1"
        )
    with pytest.raises(StateConflict, match="lease|binding"):
        price_domain[1].abort_price_create_dispatch(
            capability, expected_binding=binding
        )
    with price_domain[0].session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "dispatching"
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"


def test_crossed_price_create_preflight_is_locally_canceled_once(price_domain):
    prepared = _prepare(price_domain, layer_no=1)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)

    result = price_domain[1].cancel_crossed_price_create_before_send(
        permit,
        expected_binding=binding,
    )

    assert result.order.status == "canceled"
    assert result.order.terminal_fill_quantity == Decimal("0")
    assert result.order.gate_price_order_id is None
    assert result.order.gate_order_id is None
    assert result.intent.status == "failed"
    assert result.intent.error_code == "price_trigger_crossed_before_send"
    assert result.intent.gate_order_id is None
    route = price_domain[1].inspect_order_reconcile_route(
        prepared.intent.id,
        prepared.order.id,
    )
    assert route.intent_error_code == "price_trigger_crossed_before_send"

    with pytest.raises(StateConflict, match="permit|binding|unavailable"):
        price_domain[1].cancel_crossed_price_create_before_send(
            permit,
            expected_binding=binding,
        )


def test_crossed_price_create_allows_only_the_exact_next_attempt(price_domain):
    prepared = _prepare(price_domain, layer_no=1)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    price_domain[1].cancel_crossed_price_create_before_send(
        permit,
        expected_binding=binding,
    )

    replacement = _prepare(
        price_domain,
        layer_no=1,
        attempt=2,
        tag="t-crossed-price-next-2",
        key="crossed-price-next-2",
    )
    assert replacement.order.attempt_no == 2

    with pytest.raises(StateConflict, match="attempt|predecessor|slot"):
        _prepare(
            price_domain,
            layer_no=1,
            attempt=4,
            tag="t-crossed-price-next-4",
            key="crossed-price-next-4",
        )


@pytest.mark.asyncio
async def test_client_rejects_legacy_full_close_binding_before_claim_or_post(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    payload = json.loads(binding.payload_json)
    payload.update(
        full_close=True,
        signed_size="0",
        auto_size="close_long",
        order_type="close-long-position",
        reduce_only=True,
    )
    legacy_binding = replace(
        binding,
        payload_json=json.dumps(payload, sort_keys=True, separators=(",", ":")),
    )
    posts = 0

    def handler(request):
        nonlocal posts
        if request.method == "POST":
            posts += 1
        return httpx.Response(500)

    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(StateConflict, match="full.close.*disabled|no.*authority"):
            await client._create_price_order(
                legacy_binding,
                capability,
                GateLatestTrade(
                    trade_id="91",
                    contract="BTC_USDT",
                    price=Decimal("100"),
                    occurred_at=NOW,
                ),
                now=NOW,
            )
    finally:
        await http_client.aclose()
    assert posts == 0


@pytest.mark.asyncio
async def test_consume_delay_revalidates_real_clock_and_rearms_without_post(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0
    current = {"now": NOW}
    price_domain[1]._clock = lambda: current["now"]

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 904, "id_string": "904"})
        return httpx.Response(200, json=_price_response(parent_id=904))

    original_consume = price_domain[1].consume_intent_dispatch

    def delayed_consume(*args, **kwargs):
        capability = original_consume(*args, **kwargs)
        current["now"] = NOW + timedelta(seconds=6)
        return capability

    price_domain[1].consume_intent_dispatch = delayed_consume
    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(GatePreSendValidationError, match="stale"):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).create_price_order(permit)
    finally:
        await http_client.aclose()
    assert posts == 0
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


@pytest.mark.asyncio
async def test_transport_clock_delay_expires_final_claim_before_actual_post(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    current = {"now": NOW}
    price_domain[1]._clock = lambda: current["now"]
    posts = 0

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.method == "POST":
            posts += 1
            return httpx.Response(201, json={"id": 905, "id_string": "905"})
        return httpx.Response(500)

    client, http_client = _client(price_domain, handler)

    async def delayed_write_clock():
        # Model waiting for the transport clock lock/server calibration after
        # the coordinator's preliminary validation and consumed capability.
        await asyncio.sleep(0)
        current["now"] = NOW + timedelta(seconds=6)
        return int(time.time() * 1_000)

    client._transport._write_server_now_ms = delayed_write_clock
    try:
        with pytest.raises(GatePreSendValidationError, match="final.*claim|expired"):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert posts == 0
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


@pytest.mark.asyncio
async def test_transport_clock_failure_before_final_claim_rearms_without_post(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.method == "POST":
            posts += 1
        return httpx.Response(500)

    client, http_client = _client(price_domain, handler)

    async def broken_write_clock():
        await asyncio.sleep(0)
        raise GateClockError("Gate calibration failed")

    client._transport._write_server_now_ms = broken_write_clock
    try:
        with pytest.raises(GateClockError, match="calibration"):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).create_price_order(permit)
    finally:
        await http_client.aclose()

    assert posts == 0
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


@pytest.mark.asyncio
async def test_local_final_claim_transport_error_rearms_and_never_posts(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1_000)})
        if request.method == "POST":
            posts += 1
        return httpx.Response(500)

    original_claim = price_domain[1].claim_price_create_dispatch

    def local_claim_failure(*args, **kwargs):
        raise httpx.ReadTimeout("local final-claim failure")

    price_domain[1].claim_price_create_dispatch = local_claim_failure
    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(httpx.ReadTimeout, match="local final-claim"):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).create_price_order(permit)
    finally:
        price_domain[1].claim_price_create_dispatch = original_claim
        await http_client.aclose()

    assert posts == 0
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


def test_final_price_claim_rechecks_deadline_and_rearms_atomically(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    price_domain[1]._clock = lambda: NOW + timedelta(seconds=6)

    claimed = price_domain[1].claim_price_create_dispatch(
        capability,
        expected_binding=binding,
        latest_occurred_at=NOW,
        max_trade_age_seconds=5,
    )

    assert claimed is False
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.status == "prepared"
        assert intent.status == "prepared"
        fresh = price_domain[1].begin_intent_dispatch(
            intent.id,
            order.id,
            "price-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    assert price_domain[1].inspect_intent_dispatch(fresh).intent_version > binding.intent_version


def test_final_price_claim_rechecks_current_lease_expiry(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    claim_time = NOW + timedelta(minutes=6)
    price_domain[1]._clock = lambda: claim_time

    with pytest.raises(StateConflict, match="lease"):
        price_domain[1].claim_price_create_dispatch(
            capability,
            expected_binding=binding,
            latest_occurred_at=claim_time,
            max_trade_age_seconds=5,
        )

    price_domain[1].abort_price_create_dispatch(
        capability, expected_binding=binding
    )
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


@pytest.mark.asyncio
async def test_clock_failure_after_consume_aborts_without_post_and_survives_restart(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    posts = 0

    def handler(request):
        nonlocal posts
        if request.url.path.endswith("/trades"):
            return httpx.Response(200, json=[{
                "id": 91, "create_time": int(NOW.timestamp()),
                "contract": "BTC_USDT", "size": "1", "price": "100",
            }])
        if request.method == "POST":
            posts += 1
        return httpx.Response(500)

    original_consume = price_domain[1].consume_intent_dispatch

    def consume_then_break_clock(*args, **kwargs):
        capability = original_consume(*args, **kwargs)

        def broken_clock():
            raise RuntimeError("clock unavailable")

        price_domain[1]._clock = broken_clock
        return capability

    price_domain[1].consume_intent_dispatch = consume_then_break_clock
    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(RepositoryValidationError, match="clock failed"):
            await GatePriceOrderCoordinator(client, price_domain[1]).create_price_order(
                permit
            )
    finally:
        await http_client.aclose()
    assert posts == 0
    del permit
    gc.collect()
    restarted = ExecutionRepository(price_domain[0], clock=lambda: NOW)
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.status == "prepared"
        assert intent.status == "prepared"
        fresh = restarted.begin_intent_dispatch(
            intent.id,
            order.id,
            "price-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    assert restarted.inspect_intent_dispatch(fresh).kind == "create_price_triggered"


@pytest.mark.asyncio
async def test_create_timeout_remains_unknown_and_never_scans_price_order_lists(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    paths = []

    def handler(request):
        paths.append(request.url.path)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "GET":
            return httpx.Response(
                200,
                json=[{
                    "id": 1,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        raise httpx.ReadTimeout("ambiguous", request=request)

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.create_price_order(permit)
    finally:
        await http_client.aclose()
    assert not any(path.endswith("/price_orders") for path in paths[:-1])
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        assert order.status == "unknown"
        assert intent.status == "unknown"
        restarted = ExecutionRepository(price_domain[0], clock=lambda: NOW)
        with pytest.raises(StateConflict, match="fresh|prepared"):
            restarted.begin_intent_dispatch(
                intent.id,
                order.id,
                "price-worker",
                expected_intent_version=intent.version,
                expected_order_version=order.version,
            )


def _unknown_price_create(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    repository = price_domain[1]
    dispatch = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit,
        expected_binding=dispatch,
        lease_ttl_seconds=30,
    )
    assert repository.claim_price_create_dispatch(
        capability,
        expected_binding=dispatch,
        latest_occurred_at=NOW,
        max_trade_age_seconds=5,
    )
    return repository.mark_price_dispatch_unknown(
        dispatch,
        error_code="gate_price_create_unknown",
    )


def test_unknown_price_parent_recovery_atomically_binds_explicit_parent(
    price_domain,
):
    unknown = _unknown_price_create(price_domain)
    repository = price_domain[1]

    binding = repository.inspect_unknown_price_parent_recovery(
        unknown.intent.id,
        unknown.order.id,
    )
    recovered = repository.complete_unknown_price_parent_recovery(
        binding,
        gate_price_order_id="2089594125333565440",
    )

    assert recovered.intent.status == "submitted"
    assert recovered.intent.error_code is None
    assert recovered.intent.gate_order_id == "2089594125333565440"
    assert recovered.order.status == "submitted"
    assert recovered.order.gate_price_order_id == "2089594125333565440"
    assert recovered.order.gate_order_id is None
    replay = repository.complete_unknown_price_parent_recovery(
        binding,
        gate_price_order_id="2089594125333565440",
    )
    assert replay.intent.version == recovered.intent.version
    assert replay.order.version == recovered.order.version


@pytest.mark.asyncio
async def test_unknown_price_parent_recovery_queries_exact_id_and_verifies_time(
    price_domain,
):
    unknown = _unknown_price_create(price_domain)
    paths = []

    def handler(request):
        paths.append((request.method, request.url.path))
        return httpx.Response(
            200,
            json=_price_response(parent_id=2089594125333565440),
        )

    client, http_client = _client(price_domain, handler)
    try:
        recovered = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).recover_unknown_price_parent(
            unknown.intent.id,
            unknown.order.id,
            "2089594125333565440",
        )
    finally:
        await http_client.aclose()

    assert recovered.parent_id == "2089594125333565440"
    assert paths == [
        ("GET", "/api/v4/futures/usdt/price_orders/2089594125333565440")
    ]
    with price_domain[0].session() as session:
        intent = session.get(ExecutionIntent, unknown.intent.id)
        order = session.get(ManagedOrder, unknown.order.id)
        assert intent.status == "submitted"
        assert order.status == "submitted"
        assert order.gate_price_order_id == "2089594125333565440"


@pytest.mark.asyncio
async def test_unknown_price_parent_recovery_rejects_order_outside_create_window(
    price_domain,
):
    unknown = _unknown_price_create(price_domain)

    client, http_client = _client(
        price_domain,
        lambda _request: httpx.Response(
            200,
            json=_price_response(
                parent_id=2089594125333565440,
                create_time=int((NOW - timedelta(minutes=1)).timestamp()),
            ),
        ),
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="create time"):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).recover_unknown_price_parent(
                unknown.intent.id,
                unknown.order.id,
                "2089594125333565440",
            )
    finally:
        await http_client.aclose()

    with price_domain[0].session() as session:
        intent = session.get(ExecutionIntent, unknown.intent.id)
        order = session.get(ManagedOrder, unknown.order.id)
        assert intent.status == "unknown"
        assert order.status == "unknown"
        assert order.gate_price_order_id is None


@pytest.mark.asyncio
async def test_explicit_create_rejection_is_failed_not_unknown(price_domain):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)

    def handler(request):
        if request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 1,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(400, json={"label": "INVALID_PARAM_VALUE", "message": "rejected"})

    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(GateApiError):
            await GatePriceOrderCoordinator(client, price_domain[1]).create_price_order(
                permit
            )
    finally:
        await http_client.aclose()
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "failed"
        assert session.get(ExecutionIntent, prepared.intent.id).status == "failed"


@pytest.mark.asyncio
async def test_known_parent_recovery_queries_only_by_id_and_atomically_binds_child(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    first_paths = []

    def first_handler(request):
        first_paths.append(request.url.path)
        if request.url.path.endswith("/trades"):
            return httpx.Response(
                200,
                json=[{
                    "id": 1,
                    "create_time": NOW.timestamp() - 0.125,
                    "create_time_ms": NOW.timestamp() - 0.125,
                    "contract": "BTC_USDT",
                    "size": 1,
                    "price": "100",
                }],
            )
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            return httpx.Response(201, json={"id": 880, "id_string": "880"})
        raise httpx.ReadTimeout("query after ack failed", request=request)

    client, http_client = _client(price_domain, first_handler)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await GatePriceOrderCoordinator(client, price_domain[1]).create_price_order(
                permit
            )
    finally:
        await http_client.aclose()
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).gate_price_order_id == "880"

    queried = []

    def recovery_handler(request):
        queried.append(request.url.path)
        return httpx.Response(
            200,
            json=_price_response(
                parent_id=880,
                status="finished",
                finish_as="succeeded",
                trade_id=990,
            ),
        )

    client, http_client = _client(price_domain, recovery_handler)
    try:
        result = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).reconcile_price_order(prepared.intent.id, prepared.order.id)
    finally:
        await http_client.aclose()
    assert result.lifecycle_state == "triggered"
    assert queried == ["/api/v4/futures/usdt/price_orders/880"]
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        assert order.gate_price_order_id == "880"
        assert order.gate_order_id == "990"
        assert order.status == "submitted"
        assert price_domain[1].price_order_replacement_allowed(order.id) is False


def _bind_parent_open(price_domain, prepared, parent_id="77"):
    repository = price_domain[1]
    permit = _permit(price_domain, prepared)
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    assert repository.claim_price_create_dispatch(
        capability,
        expected_binding=binding,
        latest_occurred_at=NOW,
        max_trade_age_seconds=5,
    )
    completed = repository.complete_price_create_dispatch(
        binding,
        gate_price_order_id=parent_id,
    )
    return completed


def _seed_legacy_dynamic_full_close(
    price_domain, *, parent_id="774", child_id="874", side="long"
):
    database, _repository, _secret_box, namespace, (_connection_id, run_id, cycles) = price_domain
    operation = f"{side}_take_profit"
    trigger = Decimal("99") if side == "long" else Decimal("101")
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id,
            side_cycle_id=cycles[side],
            side=side,
            source_namespace=namespace,
            purpose="take_profit",
            kind="price_triggered",
            client_tag=f"t-legacy-full-{side}",
            gate_price_order_id=parent_id,
            gate_order_id=child_id,
            status="submitted" if child_id is not None else "open",
            requested_quantity=Decimal("5"),
            trigger_price=trigger,
            reduce_only=True,
            dynamic_full_close=True,
            authorized_max_quantity=Decimal("5"),
            layer_no=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(order)
        session.flush()
        payload = {
            "auto_size": "close_long" if side == "long" else "close_short",
            "client_tag": order.client_tag,
            "contract": "BTC_USDT",
            "expiration": 3600,
            "full_close": True,
            "initial_price": "0",
            "managed_order_id": order.id,
            "max_trade_age_seconds": 5,
            "operation": operation,
            "order_kind": "price_triggered",
            "order_type": f"close-{side}-position",
            "price_type": 0,
            "purpose": "take_profit",
            "quantity": "5",
            "reduce_only": True,
            "rule": 2 if side == "long" else 1,
            "settle": "usdt",
            "side": side,
            "signed_size": "0",
            "source_namespace": namespace,
            "strategy_type": 0,
            "tif": "ioc",
            "trigger_price": str(trigger),
        }
        intent = ExecutionIntent(
            run_id=run_id,
            managed_order_id=order.id,
            side=side,
            kind="create_price_triggered",
            idempotency_key=f"legacy-full-{side}",
            payload_json=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            status="confirmed" if child_id is not None else "submitted",
            gate_order_id=parent_id,
            gate_order_id_format_version=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(intent)
        session.commit()
        session.expunge(order)
        session.expunge(intent)
    return order, intent


def test_legacy_prepared_full_close_cannot_mint_dispatch_authority(price_domain):
    order, intent = _seed_legacy_dynamic_full_close(
        price_domain, parent_id="799", child_id=None
    )
    with price_domain[0].engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE managed_orders SET status='prepared', gate_price_order_id=NULL "
            "WHERE id=?",
            (order.id,),
        )
        connection.exec_driver_sql(
            "UPDATE execution_intents SET status='prepared', gate_order_id=NULL, "
            "gate_order_id_format_version=NULL WHERE id=?",
            (intent.id,),
        )
    with pytest.raises(StateConflict, match="full.close|dynamic|authority"):
        price_domain[1].begin_intent_dispatch(
            intent.id,
            order.id,
            "price-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, order.id).status == "prepared"
        assert session.get(ExecutionIntent, intent.id).status == "prepared"


@pytest.mark.parametrize(
    ("terminal_quantity", "expected_status", "accepted"),
    [
        (Decimal("3"), "filled", True),
        (Decimal("0"), "canceled", True),
        (Decimal("6"), None, False),
    ],
)
def test_legacy_dynamic_full_close_child_cap_remains_safely_reconcilable(
    price_domain, terminal_quantity, expected_status, accepted
):
    order, _intent = _seed_legacy_dynamic_full_close(price_domain)
    if not accepted:
        with pytest.raises(StateConflict, match="authorized"):
            price_domain[1].apply_price_child_snapshot(
                order.id,
                expected_order_version=order.version,
                gate_order_id="874",
                order_status="filled",
                terminal_fill_quantity=terminal_quantity,
            )
        return
    child = price_domain[1].apply_price_child_snapshot(
        order.id,
        expected_order_version=order.version,
        gate_order_id="874",
        order_status="filled",
        terminal_fill_quantity=terminal_quantity,
    )
    assert child.status == expected_status
    assert child.authorized_max_quantity == Decimal("5")
    assert child.requested_quantity == (
        terminal_quantity if terminal_quantity else Decimal("5")
    )
    assert child.terminal_fill_quantity == terminal_quantity


@pytest.mark.asyncio
async def test_legacy_full_close_parent_reconcile_accepts_omitted_auto_size(
    price_domain,
):
    order, intent = _seed_legacy_dynamic_full_close(
        price_domain, parent_id="776", child_id=None
    )
    response = _price_response(
        parent_id=776,
        size=0,
        reduce_only=True,
        auto_size=None,
        order_type="close-long-position",
        status="finished",
        finish_as="succeeded",
        trade_id=876,
        trigger_price="99",
        rule=2,
    )
    client, http_client = _client(
        price_domain, lambda _request: httpx.Response(200, json=response)
    )
    try:
        reconciled = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).reconcile_price_order(intent.id, order.id)
    finally:
        await http_client.aclose()
    assert reconciled.auto_size == "close_long"
    with price_domain[0].session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.gate_price_order_id == "776"
        assert stored.gate_order_id == "876"
        assert stored.status == "submitted"


def test_triggered_snapshot_binds_child_without_overwriting_parent_and_is_idempotent(price_domain):
    prepared = _prepare(price_domain)
    completed = _bind_parent_open(price_domain, prepared)
    bound = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="77",
        lifecycle_state="triggered",
        gate_order_id="88",
    )
    assert bound.order.gate_price_order_id == "77"
    assert bound.order.gate_order_id == "88"
    assert bound.order.status == "submitted"
    replay = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=bound.intent.version,
        expected_order_version=bound.order.version,
        gate_price_order_id="77",
        lifecycle_state="triggered",
        gate_order_id="88",
    )
    assert replay.order.gate_order_id == "88"
    with pytest.raises(IdempotencyConflict, match="child|Gate order"):
        price_domain[1].apply_price_order_snapshot(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=replay.intent.version,
            expected_order_version=replay.order.version,
            gate_price_order_id="77",
            lifecycle_state="triggered",
            gate_order_id="89",
        )


@pytest.mark.parametrize(
    ("lifecycle_state", "child_id"),
    [("open", None), ("triggered", "889"), ("canceled", None), ("failed", None)],
)
def test_price_snapshot_same_binding_is_idempotent_for_concurrent_recovery(
    price_domain, lifecycle_state, child_id
):
    prepared = _prepare(
        price_domain,
        tag=f"t-stale-snapshot-{lifecycle_state}",
        key=f"stale-snapshot-{lifecycle_state}",
    )
    completed = _bind_parent_open(price_domain, prepared, "779")
    first = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="779",
        lifecycle_state=lifecycle_state,
        gate_order_id=child_id,
    )
    replay = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="779",
        lifecycle_state=lifecycle_state,
        gate_order_id=child_id,
    )

    assert replay.order.version == first.order.version
    assert replay.intent.version == first.intent.version
    assert replay.order.status == first.order.status
    assert replay.order.gate_order_id == child_id


@pytest.mark.parametrize(
    ("first_lifecycle", "later_lifecycle", "later_child", "expected_status"),
    [
        ("unknown", "open", None, "open"),
        ("unknown", "triggered", "890", "submitted"),
        ("open", "triggered", "891", "submitted"),
        ("open", "canceled", None, "canceled"),
        ("open", "failed", None, "failed"),
    ],
)
def test_price_snapshot_same_binding_applies_monotonic_concurrent_successor(
    price_domain,
    first_lifecycle,
    later_lifecycle,
    later_child,
    expected_status,
):
    prepared = _prepare(
        price_domain,
        tag=f"t-monotonic-{first_lifecycle}-{later_lifecycle}",
        key=f"monotonic-{first_lifecycle}-{later_lifecycle}",
    )
    completed = _bind_parent_open(price_domain, prepared, "780")
    price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="780",
        lifecycle_state=first_lifecycle,
        gate_order_id=None,
    )

    later = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="780",
        lifecycle_state=later_lifecycle,
        gate_order_id=later_child,
    )

    assert later.order.status == expected_status
    assert later.order.gate_order_id == later_child


def test_price_snapshot_stale_open_cannot_regress_concurrent_triggered_child(
    price_domain,
):
    prepared = _prepare(
        price_domain,
        tag="t-stale-open-after-trigger",
        key="stale-open-after-trigger",
    )
    completed = _bind_parent_open(price_domain, prepared, "781")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="781",
        lifecycle_state="triggered",
        gate_order_id="892",
    )

    stale = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="781",
        lifecycle_state="open",
        gate_order_id=None,
    )

    assert stale.order.gate_order_id == "892"
    assert stale.order.status == triggered.order.status
    assert stale.intent.status == "confirmed"


@pytest.mark.parametrize("advance", ["child", "fill"])
def test_stale_triggered_snapshot_cannot_cross_later_child_or_fill_evolution(
    price_domain, advance
):
    prepared = _prepare(
        price_domain,
        tag=f"t-stale-trigger-{advance}",
        key=f"stale-trigger-{advance}",
    )
    completed = _bind_parent_open(price_domain, prepared, "783")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="783",
        lifecycle_state="triggered",
        gate_order_id="895",
    )
    if advance == "child":
        price_domain[1].apply_price_child_snapshot(
            triggered.order.id,
            expected_order_version=triggered.order.version,
            gate_order_id="895",
            order_status="open",
        )
    else:
        price_domain[1].record_fill(
            triggered.order.side_cycle_id,
            triggered.order.id,
            "979",
            1,
            Decimal("1"),
            Decimal("101"),
            Decimal("0"),
            occurred_at=NOW,
        )

    with pytest.raises(StateConflict, match="snapshot binding"):
        price_domain[1].apply_price_order_snapshot(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=completed.intent.version,
            expected_order_version=completed.order.version,
            gate_price_order_id="783",
            lifecycle_state="triggered",
            gate_order_id="895",
        )


@pytest.mark.parametrize(
    ("later_lifecycle", "later_child"),
    [("triggered", "894"), ("canceled", None), ("failed", None)],
)
def test_price_snapshot_rejects_conflicting_concurrent_terminal(
    price_domain, later_lifecycle, later_child
):
    prepared = _prepare(
        price_domain,
        tag=f"t-conflict-{later_lifecycle}",
        key=f"conflicting-terminal-{later_lifecycle}",
    )
    completed = _bind_parent_open(price_domain, prepared, "782")
    price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="782",
        lifecycle_state="triggered",
        gate_order_id="893",
    )

    with pytest.raises((IdempotencyConflict, StateConflict)):
        price_domain[1].apply_price_order_snapshot(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=completed.intent.version,
            expected_order_version=completed.order.version,
            gate_price_order_id="782",
            lifecycle_state=later_lifecycle,
            gate_order_id=later_child,
        )


def test_price_order_without_bound_child_cannot_accept_fill(price_domain):
    prepared = _prepare(price_domain)
    completed = _bind_parent_open(price_domain, prepared)
    with pytest.raises(FillConflict, match="child"):
        price_domain[1].record_fill(
            completed.order.side_cycle_id,
            completed.order.id,
            "991",
            1,
            Decimal("1"),
            Decimal("101"),
            Decimal("0"),
            occurred_at=NOW,
        )


def test_prepare_atomically_blocks_new_tag_for_unresolved_business_slot(price_domain):
    _prepare(price_domain)
    with pytest.raises(StateConflict, match="predecessor|slot|replacement"):
        _prepare(
            price_domain,
            tag="t-price-create-2",
            key="price-create-2",
            attempt=2,
        )


@pytest.mark.parametrize("blocked_status", ["prepared", "unknown", "failed"])
def test_active_price_slot_is_shared_across_layers_and_blocks_unresolved_statuses(
    price_domain, blocked_status
):
    first = _prepare(price_domain, layer_no=1)
    if blocked_status != "prepared":
        with price_domain[0].session() as session:
            order = session.get(ManagedOrder, first.order.id)
            order.status = blocked_status
            session.commit()
    with pytest.raises(StateConflict, match="active|predecessor|slot|replacement"):
        _prepare(
            price_domain,
            layer_no=2,
            tag=f"t-price-layer-2-{blocked_status}",
            key=f"price-layer-2-{blocked_status}",
            attempt=1,
        )


def test_concurrent_cross_layer_prepare_allows_only_one_active_business_slot(
    price_domain,
):
    barrier = threading.Barrier(2)

    def prepare(number, layer_no):
        barrier.wait()
        return _prepare(
            price_domain,
            layer_no=layer_no,
            tag=f"t-race-layer-{number}",
            key=f"race-layer-{number}",
        )

    outcomes = []
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(prepare, 1, None), executor.submit(prepare, 2, 1)]
        for future in futures:
            try:
                outcomes.append(future.result())
            except StateConflict as error:
                outcomes.append(error)
    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, StateConflict) for item in outcomes) == 1
    with price_domain[0].session() as session:
        assert session.query(ManagedOrder).count() == 1
        assert session.query(ExecutionIntent).count() == 1


def test_filled_layer_allows_only_strategy_progress_next_layer(price_domain):
    first = _prepare(price_domain, layer_no=1)
    parent = _bind_parent_open(price_domain, first, "1880")
    triggered = price_domain[1].apply_price_order_snapshot(
        first.intent.id,
        first.order.id,
        expected_intent_version=parent.intent.version,
        expected_order_version=parent.order.version,
        gate_price_order_id="1880",
        lifecycle_state="triggered",
        gate_order_id="1881",
    )
    price_domain[1].apply_price_child_snapshot(
        triggered.order.id,
        expected_order_version=triggered.order.version,
        gate_order_id="1881",
        order_status="filled",
        terminal_fill_quantity=Decimal("2"),
    )
    with price_domain[0].session() as session:
        cycle = session.get(SideCycle, first.order.side_cycle_id)
        cycle.next_layer = 2
        session.commit()
    second = _prepare(
        price_domain,
        layer_no=2,
        tag="t-filled-next-layer",
        key="filled-next-layer",
        attempt=1,
    )
    assert second.order.layer_no == 2
    assert second.order.attempt_no == 1


def test_new_take_profit_slot_uses_current_tail_layer(price_domain):
    with price_domain[0].session() as session:
        cycle = session.get(SideCycle, price_domain[4][2]["short"])
        cycle.next_layer = 2
        session.commit()

    prepared = _prepare(
        price_domain,
        operation="short_take_profit",
        side="short",
        purpose="take_profit",
        trigger=Decimal("101"),
        layer_no=1,
        tag="t-short-tp-tail-layer",
        key="short-tp-tail-layer",
    )

    assert prepared.order.layer_no == 1


def test_new_take_profit_slot_rebases_promoted_active_batches(price_domain):
    database, _repository, _secret_box, namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = price_domain
    with database.session() as session:
        cycle = session.get(SideCycle, cycles["long"])
        cycle.next_layer = 3
        for order_id, layer, quantity, price in (
            (8101, 1, Decimal("7"), Decimal("101")),
            (8102, 2, Decimal("8"), Decimal("102")),
        ):
            order = ManagedOrder(
                id=order_id,
                run_id=run_id,
                side_cycle_id=cycle.id,
                side="long",
                source_namespace=namespace,
                purpose="replenishment",
                kind="price_triggered",
                client_tag=f"t-promoted-entry-{layer}",
                gate_order_id=str(9100 + layer),
                gate_price_order_id=str(9200 + layer),
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=price,
                reduce_only=False,
                layer_no=layer,
                attempt_no=1,
                created_at=NOW,
                updated_at=NOW,
            )
            session.add(order)
            session.flush()
            session.add(
                VirtualBatch(
                    side_cycle_id=cycle.id,
                    sequence_no=layer,
                    layer_no=layer,
                    source_order_id=order.id,
                    original_quantity=quantity,
                    remaining_quantity=quantity,
                    average_price=price,
                    opened_at=NOW,
                )
            )
        session.commit()

    with pytest.raises(StateConflict, match="layer conflicts with strategy progress"):
        _prepare(
            price_domain,
            operation="long_take_profit",
            side="long",
            purpose="take_profit",
            trigger=Decimal("103"),
            quantity=Decimal("10"),
            layer_no=2,
            tag="t-promoted-tp-historical-2",
            key="promoted-tp-historical-2",
        )

    prepared = _prepare(
        price_domain,
        operation="long_take_profit",
        side="long",
        purpose="take_profit",
        trigger=Decimal("103"),
        quantity=Decimal("12"),
        layer_no=1,
        tag="t-promoted-tp-effective-1",
        key="promoted-tp-effective-1",
    )

    assert prepared.order.layer_no == 1


@pytest.mark.parametrize(
    ("operation", "purpose", "layer_no"),
    [
        ("short_take_profit", "take_profit", 2),
        ("short_replenishment", "replenishment", 1),
    ],
)
def test_new_price_slot_rejects_wrong_purpose_specific_layer(
    price_domain, operation, purpose, layer_no
):
    with price_domain[0].session() as session:
        cycle = session.get(SideCycle, price_domain[4][2]["short"])
        cycle.next_layer = 2
        session.commit()

    with pytest.raises(StateConflict, match="layer conflicts with strategy progress"):
        _prepare(
            price_domain,
            operation=operation,
            side="short",
            purpose=purpose,
            trigger=Decimal("101"),
            layer_no=layer_no,
            tag=f"t-wrong-{purpose}-layer",
            key=f"wrong-{purpose}-layer",
        )


def test_create_payload_tamper_is_blocked_before_dispatch_permit(price_domain):
    prepared = _prepare(price_domain)
    with price_domain[0].session() as session:
        intent = session.get(ExecutionIntent, prepared.intent.id)
        payload = json.loads(intent.payload_json)
        payload["rule"] = 2
        intent.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        session.commit()

    with pytest.raises(StateConflict, match="payload"):
        _permit(price_domain, prepared)


def test_prepare_allows_exact_next_attempt_only_after_explicit_cancel(price_domain):
    first = _prepare(price_domain)
    created = _bind_parent_open(price_domain, first, "770")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="confirm-price-cancel-770",
    )
    cancel_permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    cancel_binding = price_domain[1].inspect_intent_dispatch(cancel_permit)
    capability = price_domain[1].consume_intent_dispatch(
        cancel_permit, expected_binding=cancel_binding, lease_ttl_seconds=30
    )
    price_domain[1].claim_consumed_intent_dispatch(
        capability, expected_binding=cancel_binding
    )
    canceled = price_domain[1].complete_price_cancel_dispatch(cancel_binding)
    assert canceled.order.terminal_fill_quantity == Decimal("0")
    assert price_domain[1].price_order_replacement_allowed(canceled.order.id) is True
    second = _prepare(
        price_domain,
        tag="t-price-create-2",
        key="price-create-2",
        attempt=2,
    )
    assert second.order.attempt_no == 2
    with pytest.raises(StateConflict, match="attempt|predecessor|slot"):
        _prepare(
            price_domain,
            tag="t-price-create-3",
            key="price-create-3",
            attempt=4,
        )


@pytest.mark.parametrize(
    ("operation", "side", "trigger"),
    (
        ("long_base_refill", "long", Decimal("101")),
        ("short_base_refill", "short", Decimal("99")),
    ),
)
def test_base_refill_cancel_route_preserves_create_operation(
    price_domain, operation, side, trigger
):
    prepared = _prepare(
        price_domain,
        operation=operation,
        side=side,
        purpose="base_refill",
        trigger=trigger,
        layer_no=0,
        tag=f"t-{side}-base-refill-cancel",
        key=f"{side}-base-refill-cancel-create",
    )
    created = _bind_parent_open(price_domain, prepared, "771")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key=f"{side}-base-refill-cancel",
    )

    route = price_domain[1].inspect_order_reconcile_route(
        cancel.id, created.order.id
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    binding = price_domain[1].inspect_intent_dispatch(permit)

    assert route.kind == "cancel_price_triggered"
    assert route.order_status in {"submitted", "open"}
    assert binding.kind == "cancel_price_triggered"


def test_take_profit_stream_allows_next_attempt_after_filled_child(price_domain):
    with price_domain[0].session() as session:
        cycle = session.get(SideCycle, price_domain[4][2]["long"])
        cycle.next_layer = 2
        session.commit()

    prepared = _prepare(
        price_domain,
        operation="long_take_profit",
        side="long",
        purpose="take_profit",
        trigger=Decimal("99"),
        layer_no=1,
        tag="t-tp-filled-1",
        key="tp-filled-1",
    )
    created = _bind_parent_open(price_domain, prepared, "7901")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=created.intent.version,
        expected_order_version=created.order.version,
        gate_price_order_id="7901",
        lifecycle_state="triggered",
        gate_order_id="8901",
    )
    price_domain[1].apply_price_child_snapshot(
        prepared.order.id,
        expected_order_version=triggered.order.version,
        gate_order_id="8901",
        order_status="filled",
        terminal_fill_quantity=Decimal("2"),
    )
    price_domain[1].record_fill(
        prepared.order.side_cycle_id,
        prepared.order.id,
        "9901",
        1,
        Decimal("2"),
        Decimal("99"),
        Decimal("0"),
        occurred_at=NOW,
    )
    replacement = _prepare(
        price_domain,
        operation="long_take_profit",
        side="long",
        purpose="take_profit",
        trigger=Decimal("98"),
        layer_no=1,
        attempt=2,
        tag="t-tp-filled-2",
        key="tp-filled-2",
    )
    assert replacement.order.attempt_no == 2


def _filled_replenishment_with_batch(price_domain, *, suffix: str):
    prepared = _prepare(
        price_domain,
        layer_no=1,
        tag=f"t-depleted-replenishment-{suffix}-1",
        key=f"depleted-replenishment-{suffix}-1",
    )
    created = _bind_parent_open(price_domain, prepared, f"81{suffix}")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=created.intent.version,
        expected_order_version=created.order.version,
        gate_price_order_id=f"81{suffix}",
        lifecycle_state="triggered",
        gate_order_id=f"91{suffix}",
    )
    price_domain[1].apply_price_child_snapshot(
        prepared.order.id,
        expected_order_version=triggered.order.version,
        gate_order_id=f"91{suffix}",
        order_status="filled",
        terminal_fill_quantity=Decimal("2"),
    )
    price_domain[1].record_fill(
        prepared.order.side_cycle_id,
        prepared.order.id,
        f"71{suffix}",
        1,
        Decimal("2"),
        Decimal("99"),
        Decimal("0"),
        occurred_at=NOW,
    )
    return prepared


def test_depleted_replenishment_layer_allows_exact_next_attempt(price_domain):
    first = _filled_replenishment_with_batch(price_domain, suffix="01")
    with price_domain[0].session() as session:
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == first.order.id)
        )
        assert batch is not None
        batch.remaining_quantity = Decimal("0")
        cycle = session.get(SideCycle, first.order.side_cycle_id)
        cycle.next_layer = 1
        session.commit()

    replacement = _prepare(
        price_domain,
        layer_no=1,
        attempt=2,
        tag="t-depleted-replenishment-01-2",
        key="depleted-replenishment-01-2",
    )

    assert replacement.order.layer_no == 1
    assert replacement.order.attempt_no == 2


def test_depleted_replenishment_layer_rejects_batch_with_remaining_quantity(
    price_domain,
):
    _filled_replenishment_with_batch(price_domain, suffix="02")

    with pytest.raises(StateConflict, match="predecessor|slot|replacement"):
        _prepare(
            price_domain,
            layer_no=1,
            attempt=2,
            tag="t-depleted-replenishment-02-2",
            key="depleted-replenishment-02-2",
        )


def test_depleted_replenishment_layer_rejects_missing_source_batch(price_domain):
    first = _filled_replenishment_with_batch(price_domain, suffix="03")
    with price_domain[0].session() as session:
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == first.order.id)
        )
        assert batch is not None
        session.delete(batch)
        session.commit()

    with pytest.raises(StateConflict, match="predecessor|slot|replacement"):
        _prepare(
            price_domain,
            layer_no=1,
            attempt=2,
            tag="t-depleted-replenishment-03-2",
            key="depleted-replenishment-03-2",
        )


def _tamper_price_create_link_to_decoy(price_domain, prepared, *, suffix: str):
    decoy = price_domain[1].create_managed_order(
        prepared.order.run_id,
        prepared.order.side_cycle_id,
        kind="ordinary",
        purpose="initial",
        client_tag=f"t-provenance-decoy-{suffix}",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with price_domain[0].engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, prepared.intent.id),
        )
    return decoy


def test_price_child_terminal_rejects_tampered_create_provenance(price_domain):
    prepared = _prepare(price_domain)
    parent = _bind_parent_open(price_domain, prepared, "1991")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=parent.intent.version,
        expected_order_version=parent.order.version,
        gate_price_order_id="1991",
        lifecycle_state="triggered",
        gate_order_id="1992",
    )
    _tamper_price_create_link_to_decoy(price_domain, prepared, suffix="child")

    with pytest.raises(StateConflict, match="provenance|link|create intent"):
        price_domain[1].apply_price_child_snapshot(
            triggered.order.id,
            expected_order_version=triggered.order.version,
            gate_order_id="1992",
            order_status="filled",
            terminal_fill_quantity=Decimal("2"),
        )
    with price_domain[0].session() as session:
        stored = session.get(ManagedOrder, triggered.order.id)
        assert stored.status == "submitted"
        assert stored.terminal_fill_quantity is None


def test_generic_order_transition_rejects_tampered_price_provenance(price_domain):
    prepared = _prepare(price_domain)
    _tamper_price_create_link_to_decoy(price_domain, prepared, suffix="transition")

    with pytest.raises(StateConflict, match="provenance|link|create intent"):
        price_domain[1].transition_managed_order(
            prepared.order.id,
            "unknown",
            expected_version=prepared.order.version,
        )
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"


def test_specialized_provenance_guard_uses_indexed_link_not_json_scan():
    import inspect

    source = inspect.getsource(
        execution_repository_module._specialized_create_intent_for_order
    )
    assert "json_extract" not in source
    assert "ExecutionIntent.managed_order_id == order.id" in source


def test_replacement_check_rejects_tampered_price_create_provenance(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "1993")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="tampered-replacement-cancel",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    price_domain[1].claim_consumed_intent_dispatch(
        capability, expected_binding=binding
    )
    canceled = price_domain[1].complete_price_cancel_dispatch(binding)
    _tamper_price_create_link_to_decoy(price_domain, prepared, suffix="replacement")

    with pytest.raises(StateConflict, match="provenance|link|create intent"):
        price_domain[1].price_order_replacement_allowed(canceled.order.id)
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, canceled.order.id).status == "canceled"


def test_replacement_check_keeps_foundation_ordinary_order_behavior(price_domain):
    order = price_domain[1].create_managed_order(
        price_domain[4][1],
        price_domain[4][2]["long"],
        kind="ordinary",
        purpose="initial",
        client_tag="t-foundation-replacement-check",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    assert price_domain[1].price_order_replacement_allowed(order.id) is False


def test_price_order_allows_only_one_durable_cancel_intent(price_domain):
    prepared = _prepare(price_domain)
    opened = _bind_parent_open(price_domain, prepared, "1771")
    first = price_domain[1].prepare_price_order_cancel(
        opened.order.run_id,
        opened.order.id,
        idempotency_key="unique-price-cancel-first",
    )
    with pytest.raises((StateConflict, IdempotencyConflict), match="cancel|already"):
        price_domain[1].prepare_price_order_cancel(
            opened.order.run_id,
            opened.order.id,
            idempotency_key="unique-price-cancel-second",
        )
    with price_domain[0].session() as session:
        stored = session.get(ExecutionIntent, first.id)
        assert stored.status == "prepared"
        assert session.query(ExecutionIntent).filter_by(
            managed_order_id=opened.order.id,
            kind="cancel_price_triggered",
        ).count() == 1


@pytest.mark.parametrize("intent_role", ["create", "cancel"])
def test_price_dispatch_rejects_tampered_managed_order_link_before_permit(
    price_domain, intent_role
):
    _database, repository, _secret_box, _namespace, (_connection_id, run_id, cycles) = price_domain
    prepared = _prepare(price_domain)
    order = prepared.order
    intent = prepared.intent
    if intent_role == "cancel":
        opened = _bind_parent_open(price_domain, prepared, "1772")
        order = opened.order
        intent = repository.prepare_price_order_cancel(
            run_id, order.id, idempotency_key="tampered-price-cancel-link"
        )
    decoy = repository.create_managed_order(
        run_id,
        cycles["long"],
        kind="ordinary",
        purpose="initial",
        client_tag=f"t-price-link-decoy-{intent_role}",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with price_domain[0].engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, intent.id),
        )
    with pytest.raises(StateConflict, match="link|binding|managed"):
        repository.begin_intent_dispatch(
            intent.id,
            order.id,
            "price-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    with price_domain[0].session() as session:
        assert session.get(ExecutionIntent, intent.id).status == "prepared"
        assert session.get(ManagedOrder, order.id).status == (
            "submitted" if intent_role == "cancel" else "prepared"
        )


def test_price_complete_rejects_tampered_managed_order_link_after_claim(
    price_domain,
):
    prepared = _prepare(price_domain)
    permit = _permit(price_domain, prepared)
    binding = price_domain[1].inspect_intent_dispatch(permit)
    capability = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    assert price_domain[1].claim_price_create_dispatch(
        capability,
        expected_binding=binding,
        latest_occurred_at=NOW,
        max_trade_age_seconds=5,
    )
    decoy = price_domain[1].create_managed_order(
        prepared.order.run_id,
        prepared.order.side_cycle_id,
        kind="ordinary",
        purpose="initial",
        client_tag="t-price-complete-decoy",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with price_domain[0].engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, prepared.intent.id),
        )
    with pytest.raises(StateConflict, match="link|binding|managed"):
        price_domain[1].complete_price_create_dispatch(
            binding, gate_price_order_id="1773"
        )
    with price_domain[0].session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "dispatching"
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"


def test_price_intent_association_scales_past_one_thousand_without_run_scan(
    price_domain,
):
    database, _repository, _secret_box, namespace, (_connection_id, run_id, cycles) = price_domain
    with price_domain[0].session() as session:
        orders = [
            ManagedOrder(
                run_id=run_id,
                side_cycle_id=cycles["long"],
                side="long",
                source_namespace=namespace,
                purpose="replenishment",
                kind="price_triggered",
                client_tag=f"t-hist-price-{number:04d}",
                gate_price_order_id=str(10000 + number),
                status="canceled",
                requested_quantity=Decimal("2"),
                terminal_fill_quantity=Decimal("0"),
                trigger_price=Decimal("101"),
                reduce_only=False,
                attempt_no=number,
                created_at=NOW,
                updated_at=NOW,
            )
            for number in range(1, 2002)
        ]
        session.add_all(orders)
        session.flush()
        intents = []
        for order in orders:
            parent_id = order.gate_price_order_id
            create_payload = json.dumps(
                {"managed_order_id": order.id}, sort_keys=True, separators=(",", ":")
            )
            intents.extend(
                [
                    ExecutionIntent(
                        run_id=run_id,
                        managed_order_id=order.id,
                        side="long",
                        kind="create_price_triggered",
                        idempotency_key=f"hist-create-{order.attempt_no}",
                        payload_json=create_payload,
                        status="confirmed",
                        gate_order_id=parent_id,
                        gate_order_id_format_version=1,
                        created_at=NOW,
                        updated_at=NOW,
                    ),
                    ExecutionIntent(
                        run_id=run_id,
                        managed_order_id=order.id,
                        side="long",
                        kind="cancel_price_triggered",
                        idempotency_key=f"hist-cancel-{order.attempt_no}",
                        payload_json=create_payload,
                        status="confirmed",
                        gate_order_id=parent_id,
                        gate_order_id_format_version=1,
                        created_at=NOW,
                        updated_at=NOW,
                    ),
                ]
            )
        session.add_all(intents)
        session.commit()
    replacement = _prepare(
        price_domain,
        tag="t-price-after-2001",
        key="price-after-2001",
        attempt=2002,
    )
    assert replacement.order.attempt_no == 2002
    assert not hasattr(execution_repository_module, "MAX_RELATED_PRICE_INTENTS")
    assert not hasattr(execution_repository_module, "MAX_PRICE_SLOT_ORDERS")
    with database.engine.connect() as connection:
        intent_plan = " ".join(
            row[-1]
            for row in connection.exec_driver_sql(
                "EXPLAIN QUERY PLAN SELECT id FROM execution_intents "
                "WHERE managed_order_id=? AND kind=? AND status=?",
                (orders[-1].id, "cancel_price_triggered", "confirmed"),
            )
        )
        slot_plan = " ".join(
            row[-1]
            for row in connection.exec_driver_sql(
                "EXPLAIN QUERY PLAN SELECT id FROM managed_orders WHERE "
                "run_id=? AND side_cycle_id=? AND side=? AND purpose=? AND kind=? "
                "AND layer_no IS NULL ORDER BY attempt_no DESC LIMIT 1",
                (run_id, cycles["long"], "long", "replenishment", "price_triggered"),
            )
        )
        forced_active_plan = " ".join(
            row[-1]
            for row in connection.exec_driver_sql(
                "EXPLAIN QUERY PLAN SELECT id FROM managed_orders INDEXED BY "
                "uq_managed_orders_active_price_stream WHERE "
                "run_id=? AND side_cycle_id=? AND side=? AND purpose=? AND "
                "kind='price_triggered' AND status IN "
                "('prepared','submitted','open','partially_filled','cancel_pending',"
                "'failed','unknown') LIMIT 1",
                (run_id, cycles["long"], "long", "replenishment"),
            )
        )
        latest_plan = " ".join(
            row[-1]
            for row in connection.exec_driver_sql(
                "EXPLAIN QUERY PLAN SELECT id FROM managed_orders WHERE "
                "run_id=? AND side_cycle_id=? AND side=? AND purpose=? AND kind=? "
                "ORDER BY id DESC LIMIT 1",
                (run_id, cycles["long"], "long", "replenishment", "price_triggered"),
            )
        )
    assert "ix_execution_intents_managed_order_kind_status" in intent_plan
    assert "ix_managed_orders_price_stream_attempt" in slot_plan
    assert "uq_managed_orders_active_price_stream" in forced_active_plan
    assert "ix_managed_orders_price_stream_latest" in latest_plan


@pytest.mark.parametrize(
    ("child_status", "terminal_quantity"),
    [
        ("open", None),
        ("partially_filled", None),
        ("filled", Decimal("2")),
        ("canceled", Decimal("0")),
    ],
)
def test_parent_triggered_replay_never_regresses_child_lifecycle(
    price_domain, child_status, terminal_quantity
):
    prepared = _prepare(price_domain)
    parent = _bind_parent_open(price_domain, prepared, "773")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=parent.intent.version,
        expected_order_version=parent.order.version,
        gate_price_order_id="773",
        lifecycle_state="triggered",
        gate_order_id="873",
    )
    child = price_domain[1].apply_price_child_snapshot(
        triggered.order.id,
        expected_order_version=triggered.order.version,
        gate_order_id="873",
        order_status=child_status,
        terminal_fill_quantity=terminal_quantity,
    )

    replay = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=triggered.intent.version,
        expected_order_version=child.version,
        gate_price_order_id="773",
        lifecycle_state="triggered",
        gate_order_id="873",
    )
    assert replay.order.status == child_status
    assert replay.order.terminal_fill_quantity == terminal_quantity


def test_parent_triggered_replay_preserves_partially_filled_canceled_child(
    price_domain,
):
    prepared = _prepare(price_domain)
    parent = _bind_parent_open(price_domain, prepared, "778")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=parent.intent.version,
        expected_order_version=parent.order.version,
        gate_price_order_id="778",
        lifecycle_state="triggered",
        gate_order_id="878",
    )
    child = price_domain[1].apply_price_child_snapshot(
        triggered.order.id,
        expected_order_version=triggered.order.version,
        gate_order_id="878",
        order_status="canceled",
        terminal_fill_quantity=Decimal("1"),
    )
    price_domain[1].record_fill(
        child.side_cycle_id,
        child.id,
        "978",
        1,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=NOW,
    )
    with price_domain[0].session() as session:
        current = session.get(ManagedOrder, child.id)
        expected_version = current.version
    replay = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=triggered.intent.version,
        expected_order_version=expected_version,
        gate_price_order_id="778",
        lifecycle_state="triggered",
        gate_order_id="878",
    )
    assert replay.order.status == "canceled"
    assert replay.order.filled_quantity == Decimal("1")
    assert replay.order.terminal_fill_quantity == Decimal("1")


def test_static_price_child_still_requires_exact_filled_quantity(price_domain):
    prepared = _prepare(
        price_domain,
        operation="long_take_profit",
        side="long",
        purpose="take_profit",
        quantity=Decimal("5"),
        trigger=Decimal("99"),
    )
    assert prepared.order.dynamic_full_close is False
    parent = _bind_parent_open(price_domain, prepared, "776")
    triggered = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=parent.intent.version,
        expected_order_version=parent.order.version,
        gate_price_order_id="776",
        lifecycle_state="triggered",
        gate_order_id="876",
    )
    with pytest.raises(StateConflict, match="full requested quantity"):
        price_domain[1].apply_price_child_snapshot(
            triggered.order.id,
            expected_order_version=triggered.order.version,
            gate_order_id="876",
            order_status="filled",
            terminal_fill_quantity=Decimal("3"),
        )


@pytest.mark.parametrize(
    ("lifecycle", "child_id", "expected"),
    [
        ("canceled", None, False),
        ("triggered", "88", False),
        ("failed", None, False),
        ("unknown", None, False),
    ],
)
def test_only_explicit_cancelled_price_order_can_be_replaced(
    price_domain, lifecycle, child_id, expected
):
    prepared = _prepare(price_domain)
    completed = _bind_parent_open(price_domain, prepared, "101")
    result = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=completed.intent.version,
        expected_order_version=completed.order.version,
        gate_price_order_id="101",
        lifecycle_state=lifecycle,
        gate_order_id=child_id,
    )
    assert price_domain[1].price_order_replacement_allowed(result.order.id) is expected


@pytest.mark.asyncio
async def test_cancel_requires_explicit_cancelled_response_and_persists_terminal_zero_cap(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "701")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-701",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        assert request.method in {"DELETE", "GET"}
        return httpx.Response(
            200,
            json=_price_response(
                parent_id=701,
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        result = await coordinator.cancel_price_order(permit)
    finally:
        await http_client.aclose()
    assert result.lifecycle_state == "canceled"
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, created.order.id)
        assert order.status == "canceled"
        assert order.terminal_fill_quantity == Decimal("0")
        assert order.gate_price_order_id == "701"
    cancel_route = price_domain[1].inspect_order_reconcile_route(
        cancel.id, created.order.id
    )
    create_route = price_domain[1].inspect_order_reconcile_route(
        prepared.intent.id, created.order.id
    )
    assert cancel_route.replacement_allowed is True
    assert create_route.replacement_allowed is False
    with price_domain[0].session() as session:
        session.get(ExecutionIntent, cancel.id).error_code = "stale_cancel_error"
        session.commit()
    assert (
        price_domain[1]
        .inspect_order_reconcile_route(cancel.id, created.order.id)
        .replacement_allowed
        is False
    )


@pytest.mark.asyncio
async def test_cancel_accepts_nonterminal_delete_echo_when_followup_is_canceled(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "714")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-714",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    deletes = 0
    reads = 0

    def handler(request):
        nonlocal deletes, reads
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "DELETE":
            deletes += 1
            return httpx.Response(200, json=_price_response(parent_id=714))
        reads += 1
        if reads == 1:
            return httpx.Response(200, json=_price_response(parent_id=714))
        return httpx.Response(
            200,
            json=_price_response(
                parent_id=714,
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _client(price_domain, handler)
    try:
        result = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).cancel_price_order(permit)
    finally:
        await http_client.aclose()
    assert deletes == 1
    assert reads == 2
    assert result.lifecycle_state == "canceled"
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, created.order.id).status == "canceled"
        assert session.get(ExecutionIntent, cancel.id).status == "confirmed"


@pytest.mark.asyncio
@pytest.mark.parametrize("delete_create_time", [None, 1_787_046_303_075_290])
async def test_cancel_ignores_noncanonical_delete_echo_create_time(
    price_domain, delete_create_time
):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "715")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-715",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    requests = []

    def handler(request):
        requests.append((request.method, request.url.path))
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        payload = _price_response(
            parent_id=715,
            status="finished",
            finish_as="cancelled",
        )
        if request.method == "DELETE":
            if delete_create_time is None:
                payload.pop("create_time")
            else:
                payload["create_time"] = delete_create_time
        return httpx.Response(200, json=payload)

    client, http_client = _client(price_domain, handler)
    try:
        result = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).cancel_price_order(permit)
    finally:
        await http_client.aclose()

    assert sum(method == "DELETE" for method, _path in requests) == 1
    assert sum(
        method == "GET" and path.endswith("/price_orders/715")
        for method, path in requests
    ) == 1
    assert result.lifecycle_state == "canceled"
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, created.order.id).status == "canceled"
        assert session.get(ExecutionIntent, cancel.id).status == "confirmed"


def test_price_cancel_route_and_replacement_reject_cross_intent_tamper(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "711")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-711",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    binding = price_domain[1].inspect_intent_dispatch(permit)
    price_domain[1].complete_price_cancel_dispatch(
        binding, lifecycle_state="canceled", gate_order_id=None
    )
    with price_domain[0].session() as session:
        stored = session.get(ExecutionIntent, cancel.id)
        payload = json.loads(stored.payload_json)
        payload["expiration"] += 1
        stored.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        session.commit()

    with pytest.raises(StateConflict, match="create intent|provenance|match"):
        price_domain[1].inspect_order_reconcile_route(cancel.id, created.order.id)
    with pytest.raises(StateConflict, match="create intent|provenance|match"):
        price_domain[1].price_order_replacement_allowed(created.order.id)


def test_price_cancel_route_rejects_confirmed_submitted_without_child(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "712")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-712",
    )
    with price_domain[0].session() as session:
        session.get(ExecutionIntent, cancel.id).status = "confirmed"
        session.get(ManagedOrder, created.order.id).status = "submitted"
        session.commit()

    with pytest.raises(StateConflict, match="lifecycle"):
        price_domain[1].inspect_order_reconcile_route(cancel.id, created.order.id)


def test_price_create_route_rejects_legacy_intent_result_id_format(price_domain):
    prepared = _prepare(
        price_domain,
        tag="t-legacy-parent-format",
        key="legacy-parent-format",
    )
    created = _bind_parent_open(price_domain, prepared, "714")
    with price_domain[0].session() as session:
        intent = session.get(ExecutionIntent, prepared.intent.id)
        intent.gate_order_id_format_version = 0
        session.commit()

    with pytest.raises(StateConflict, match="format|canonical"):
        price_domain[1].inspect_order_reconcile_route(
            prepared.intent.id, created.order.id
        )
    with pytest.raises(StateConflict, match="format|canonical"):
        price_domain[1].inspect_price_order_for_reconcile(
            prepared.intent.id, created.order.id
        )


def test_price_cancel_route_rejects_legacy_create_result_id_format(price_domain):
    prepared = _prepare(
        price_domain,
        tag="t-cancel-legacy-create",
        key="cancel-legacy-create",
    )
    created = _bind_parent_open(price_domain, prepared, "715")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-route-legacy-create",
    )
    with price_domain[0].session() as session:
        create_intent = session.get(ExecutionIntent, prepared.intent.id)
        create_intent.gate_order_id_format_version = 0
        session.commit()

    with pytest.raises(StateConflict, match="format|canonical"):
        price_domain[1].inspect_order_reconcile_route(
            cancel.id, created.order.id
        )


@pytest.mark.parametrize("tamper", ["full_close", "result_id"])
def test_price_cancel_route_uses_durable_full_close_and_rejects_result_id(
    price_domain, tamper
):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "713")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-713",
    )
    if tamper == "result_id":
        price_domain[1].begin_intent_dispatch(
            cancel.id,
            created.order.id,
            "price-worker",
            expected_intent_version=cancel.version,
            expected_order_version=created.order.version,
        )
    with price_domain[0].session() as session:
        if tamper == "full_close":
            for intent_id in (prepared.intent.id, cancel.id):
                intent = session.get(ExecutionIntent, intent_id)
                payload = json.loads(intent.payload_json)
                payload["full_close"] = True
                payload["auto_size"] = "close_long"
                payload["order_type"] = "close-long-position"
                payload["signed_size"] = "0"
                intent.payload_json = json.dumps(
                    payload, sort_keys=True, separators=(",", ":")
                )
        else:
            cancel_intent = session.get(ExecutionIntent, cancel.id)
            cancel_intent.gate_order_id = "9992"
            cancel_intent.gate_order_id_format_version = 1
        session.commit()

    with pytest.raises(
        (StateConflict, RepositoryValidationError),
        match="full-close|result ID|provenance",
    ):
        price_domain[1].inspect_order_reconcile_route(cancel.id, created.order.id)


def test_cancel_payload_tamper_is_blocked_before_dispatch_permit(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "706")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-706",
    )
    with price_domain[0].session() as session:
        intent = session.get(ExecutionIntent, cancel.id)
        payload = json.loads(intent.payload_json)
        payload["gate_price_order_id"] = "707"
        intent.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        session.commit()

    with pytest.raises(StateConflict, match="payload"):
        price_domain[1].begin_intent_dispatch(
            cancel.id,
            created.order.id,
            "price-worker",
            expected_intent_version=cancel.version,
            expected_order_version=created.order.version,
        )


@pytest.mark.asyncio
async def test_cancel_timeout_never_allows_replacement(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "702")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-702",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        raise httpx.ReadTimeout("ambiguous", request=request)

    client, http_client = _client(price_domain, handler)
    coordinator = GatePriceOrderCoordinator(client, price_domain[1])
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.cancel_price_order(permit)
    finally:
        await http_client.aclose()
    assert price_domain[1].price_order_replacement_allowed(created.order.id) is False


def test_unresolved_cancel_intent_blocks_replacement_even_if_parent_later_reads_canceled(
    price_domain,
):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "705")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-705",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    binding = price_domain[1].inspect_intent_dispatch(permit)
    consumed = price_domain[1].consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    price_domain[1].claim_consumed_intent_dispatch(
        consumed, expected_binding=binding
    )
    unknown = price_domain[1].mark_price_dispatch_unknown(
        binding, error_code="gate_price_cancel_unknown"
    )
    assert unknown.order.status == "unknown"
    canceled = price_domain[1].apply_price_order_snapshot(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=created.intent.version,
        expected_order_version=unknown.order.version,
        gate_price_order_id="705",
        lifecycle_state="canceled",
        gate_order_id=None,
    )
    assert canceled.order.status == "canceled"
    assert price_domain[1].price_order_replacement_allowed(canceled.order.id) is False
    with pytest.raises(StateConflict, match="cancel intent|predecessor|replacement"):
        _prepare(
            price_domain,
            tag="t-price-after-unknown-cancel",
            key="price-after-unknown-cancel",
            attempt=2,
        )


@pytest.mark.asyncio
async def test_cancel_that_lost_race_to_trigger_binds_child_instead_of_canceling(
    price_domain,
):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "703")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-703",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            200,
            json=_price_response(
                parent_id=703,
                status="finished",
                finish_as="succeeded",
                trade_id=803,
            ),
        )

    client, http_client = _client(price_domain, handler)
    try:
        result = await GatePriceOrderCoordinator(
            client, price_domain[1]
        ).cancel_price_order(permit)
    finally:
        await http_client.aclose()
    assert result.lifecycle_state == "triggered"
    with price_domain[0].session() as session:
        order = session.get(ManagedOrder, created.order.id)
        assert order.status == "submitted"
        assert order.gate_price_order_id == "703"
        assert order.gate_order_id == "803"
        assert order.terminal_fill_quantity is None
        assert session.get(ExecutionIntent, cancel.id).status == "confirmed"
        create_intent = session.get(ExecutionIntent, prepared.intent.id)
        assert create_intent.status == "confirmed"
        assert create_intent.error_code is None
    create_route = price_domain[1].inspect_order_reconcile_route(
        prepared.intent.id, created.order.id
    )
    cancel_route = price_domain[1].inspect_order_reconcile_route(
        cancel.id, created.order.id
    )
    assert create_route.gate_order_id == "803"
    assert cancel_route.gate_order_id == "803"
    opened = price_domain[1].apply_price_child_snapshot(
        created.order.id,
        expected_order_version=cancel_route.managed_order_version,
        gate_order_id="803",
        order_status="open",
    )
    assert opened.status == "open"
    evolved_cancel_route = price_domain[1].inspect_order_reconcile_route(
        cancel.id, created.order.id
    )
    assert evolved_cancel_route.order_status == "open"
    assert evolved_cancel_route.replacement_allowed is False


@pytest.mark.parametrize(
    ("lifecycle", "child_id", "expected_status"),
    [("canceled", None, "canceled"), ("triggered", "8803", "submitted")],
)
def test_price_cancel_recovery_completion_is_idempotent_for_prefetched_bindings(
    price_domain, lifecycle, child_id, expected_status
):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "7803")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-recovery-7803",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )
    dispatch = price_domain[1].inspect_intent_dispatch(permit)
    price_domain[1].mark_price_dispatch_unknown(
        dispatch, error_code="gate_price_cancel_unknown"
    )
    first_binding = price_domain[1].inspect_price_cancel_for_reconcile(
        cancel.id, created.order.id
    )
    second_binding = price_domain[1].inspect_price_cancel_for_reconcile(
        cancel.id, created.order.id
    )

    first = price_domain[1].complete_price_cancel_dispatch(
        first_binding,
        lifecycle_state=lifecycle,
        gate_order_id=child_id,
    )
    repeated = price_domain[1].complete_price_cancel_dispatch(
        second_binding,
        lifecycle_state=lifecycle,
        gate_order_id=child_id,
    )

    assert first.intent.id == repeated.intent.id
    assert first.intent.version == repeated.intent.version
    assert first.order.id == repeated.order.id
    assert first.order.version == repeated.order.version
    assert repeated.intent.status == "confirmed"
    assert repeated.intent.error_code is None
    assert repeated.order.status == expected_status


@pytest.mark.asyncio
async def test_cancel_rejects_same_parent_with_conflicting_trigger_identity(price_domain):
    prepared = _prepare(price_domain)
    created = _bind_parent_open(price_domain, prepared, "704")
    cancel = price_domain[1].prepare_price_order_cancel(
        created.order.run_id,
        created.order.id,
        idempotency_key="cancel-price-704",
    )
    permit = price_domain[1].begin_intent_dispatch(
        cancel.id,
        created.order.id,
        "price-worker",
        expected_intent_version=cancel.version,
        expected_order_version=created.order.version,
    )

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            200,
            json=_price_response(
                parent_id=704,
                trigger_price="102",
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _client(price_domain, handler)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await GatePriceOrderCoordinator(
                client, price_domain[1]
            ).cancel_price_order(permit)
    finally:
        await http_client.aclose()
    with price_domain[0].session() as session:
        assert session.get(ManagedOrder, created.order.id).status == "unknown"
        assert session.get(ExecutionIntent, cancel.id).status == "unknown"
