from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import gc
import weakref

from cryptography.fernet import Fernet
import httpx
import pytest
from sqlalchemy import event, select

import app.services.execution_repository as repository_module
from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    AccountContractExecutionLease,
    ApiConnection,
    ExecutionIntent,
    ExecutionFill,
    FillWatermark,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
)
from app.services.connections import (
    execution_source_namespace,
    gate_account_identity_hash,
)
from app.services.execution_repository import (
    ExecutionRepository,
    FillConflict,
    ManagedFillOrderBinding,
    StateConflict,
)
from app.services.gate_trading_client import (
    GateFillRecovery,
    GateFuturesFill,
    GatePaginationTruncated,
    GateTradingClient,
    GateTradingProtocolError,
    build_gate_trading_client,
)


FROM_TIME = datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc)
TO_TIME = datetime(2026, 8, 8, 9, 1, tzinfo=timezone.utc)


@pytest.fixture
def recovery_client_factory(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'gate-recovery.db'}")
    database.migrate()
    repository = ExecutionRepository(database, clock=lambda: TO_TIME)
    secret_box = SecretBox(Fernet.generate_key().decode())
    identity = gate_account_identity_hash(secret_box, "123456")
    with database.session() as session:
        connection = ApiConnection(
            name="recovery-fixture",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT","ETH_USDT"]',
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=secret_box.encrypt("fixture-key"),
            api_secret_encrypted=secret_box.encrypt("fixture-secret"),
            status="valid",
        )
        session.add(connection)
        strategy = StrategyConfig(
            name="recovery-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        namespace = execution_source_namespace("testnet", identity, "usdt")
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=namespace,
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json='{"settle":"usdt","symbol":"BTC_USDT"}',
            status="running",
            started_at=FROM_TIME,
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(run)
        session.flush()
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="BTC_USDT",
                holder_id="recovery-fixture",
                heartbeat_at=FROM_TIME,
                expires_at=FROM_TIME + timedelta(minutes=5),
            )
        )
        cycle = SideCycle(
            run_id=run.id,
            side="long",
            cycle_no=1,
            status="running",
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(cycle)
        session.flush()
        order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-recovery-fill",
            gate_order_id="9007199254740995",
            status="open",
            requested_quantity=Decimal("5"),
            reduce_only=False,
            layer_no=0,
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run.id,
                managed_order_id=order.id,
                side="long",
                kind="create_ordinary",
                idempotency_key="fixture-btc-create",
                payload_json=(
                    f'{{"managed_order_id":{order.id},"order_kind":"ordinary"}}'
                ),
                status="confirmed",
                gate_order_id="9007199254740995",
                gate_order_id_format_version=1,
                created_at=FROM_TIME,
                updated_at=FROM_TIME,
            )
        )
        eth_strategy = StrategyConfig(
            name="recovery-eth-strategy",
            connection=connection,
            symbol="ETH_USDT",
            settle="usdt",
        )
        session.add(eth_strategy)
        session.flush()
        eth_run = StrategyRun(
            strategy_id=eth_strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=namespace,
            settle="usdt",
            contract="ETH_USDT",
            config_snapshot_json='{"settle":"usdt","symbol":"ETH_USDT"}',
            status="running",
            started_at=FROM_TIME,
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(eth_run)
        session.flush()
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="ETH_USDT",
                holder_id="recovery-eth-fixture",
                heartbeat_at=FROM_TIME,
                expires_at=FROM_TIME + timedelta(minutes=5),
            )
        )
        eth_cycle = SideCycle(
            run_id=eth_run.id,
            side="long",
            cycle_no=1,
            status="running",
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(eth_cycle)
        session.flush()
        eth_order = ManagedOrder(
            run_id=eth_run.id,
            side_cycle_id=eth_cycle.id,
            side="long",
            source_namespace=namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-eth-fill",
            gate_order_id="800",
            status="open",
            requested_quantity=Decimal("5"),
            reduce_only=False,
            layer_no=0,
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(eth_order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=eth_run.id,
                managed_order_id=eth_order.id,
                side="long",
                kind="create_ordinary",
                idempotency_key="fixture-eth-create",
                payload_json=(
                    f'{{"managed_order_id":{eth_order.id},"order_kind":"ordinary"}}'
                ),
                status="confirmed",
                gate_order_id="800",
                gate_order_id_format_version=1,
                created_at=FROM_TIME,
                updated_at=FROM_TIME,
            )
        )
        session.commit()
        connection_id = connection.id
        order_id = order.id

    clients = []

    def build(handler):
        http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        client = build_gate_trading_client(
            repository,
            secret_box,
            connection_id,
            http_client=http_client,
            timeout_seconds=1,
        )
        clients.append(http_client)
        return client

    build.database = database
    build.repository = repository
    build.connection_id = connection_id
    build.order_id = order_id
    build.namespace = namespace
    build.identity = identity

    yield build

    for http_client in clients:
        if not http_client.is_closed:
            import asyncio

            asyncio.run(http_client.aclose())


def _fill_payload(**overrides):
    payload = {
        "trade_id": "9007199254740993",
        "order_id": "9007199254740995",
        "contract": "BTC_USDT",
        "text": "t-recovery-fill",
        "size": "2",
        "close_size": "0",
        "price": "100.125",
        "fee": "-0.02",
        "create_time": Decimal("1786179600.125"),
        "create_time_ms": 1786179600125,
    }
    payload.update(overrides)
    return payload


@pytest.mark.asyncio
async def test_timerange_fill_uses_string_trade_id_and_aware_utc(
    recovery_client_factory,
):
    seen = []

    def handler(request):
        seen.append((request.url.path, dict(request.url.params)))
        return httpx.Response(200, json=[{
            **_fill_payload(),
            "create_time": 1786179600.125,
        }])

    client = recovery_client_factory(handler)
    fills = await client.list_fills_timerange(
        "usdt", from_time=FROM_TIME, to_time=TO_TIME
    )

    assert fills[0].trade_id == "9007199254740993"
    assert fills[0].order_id == "9007199254740995"
    assert fills[0].signed_size == 2
    assert fills[0].close_size == 0
    assert fills[0].price == Decimal("100.125")
    assert fills[0].fee == Decimal("-0.02")
    assert fills[0].occurred_at == datetime(
        2026, 8, 8, 9, 0, 0, 125000, tzinfo=timezone.utc
    )
    assert seen == [
        (
            "/api/v4/futures/usdt/my_trades_timerange",
            {
                "from": str(int(FROM_TIME.timestamp())),
                "limit": "100",
                "offset": "0",
                "to": str(int(TO_TIME.timestamp())),
            },
        )
    ]


@pytest.mark.asyncio
async def test_timerange_fills_ignore_unmanaged_contract_history(
    recovery_client_factory,
):
    def handler(_request):
        return httpx.Response(
            200,
            json=[
                _fill_payload(
                    trade_id="9007199254740991",
                    order_id="9007199254740992",
                    contract="XRP_USDT",
                    create_time=1786179600.125,
                ),
                _fill_payload(create_time=1786179600.125),
            ],
        )

    client = recovery_client_factory(handler)
    fills = await client.list_fills_timerange(
        "usdt", from_time=FROM_TIME, to_time=TO_TIME
    )

    assert [(fill.trade_id, fill.contract) for fill in fills] == [
        ("9007199254740993", "BTC_USDT")
    ]


@pytest.mark.asyncio
async def test_timerange_fill_pagination_keeps_one_frozen_window(
    recovery_client_factory,
):
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        if request.url.params["offset"] == "0":
            return httpx.Response(
                200,
                json=[{**_fill_payload(), "create_time": 1786179600.125}],
            )
        return httpx.Response(200, json=[])

    client = recovery_client_factory(handler)
    client._page_size = 1
    fills = await client.list_fills_timerange(
        "usdt", from_time=FROM_TIME, to_time=TO_TIME
    )

    assert len(fills) == 1
    assert seen == [
        {
            "from": str(int(FROM_TIME.timestamp())),
            "limit": "1",
            "offset": "0",
            "to": str(int(TO_TIME.timestamp())),
        },
        {
            "from": str(int(FROM_TIME.timestamp())),
            "limit": "1",
            "offset": "1",
            "to": str(int(TO_TIME.timestamp())),
        },
    ]


@pytest.mark.asyncio
async def test_order_fill_uses_integer_id_and_rejects_conflicting_alias(
    recovery_client_factory,
):
    responses = [
        [{**_fill_payload(trade_id=None), "id": 9007199254740993, "create_time": 1786179600.125}],
        [{**_fill_payload(), "id": 9007199254740994, "create_time": 1786179600.125}],
    ]

    def handler(_request):
        return httpx.Response(200, json=responses.pop(0))

    client = recovery_client_factory(handler)
    fills = await client.list_order_fills(
        "usdt", "BTC_USDT", "9007199254740995"
    )
    assert fills[0].trade_id == "9007199254740993"
    with pytest.raises(GateTradingProtocolError, match="trade.*ID|identity"):
        await client.list_order_fills(
            "usdt", "BTC_USDT", "9007199254740995"
        )


def _managed_binding(
    *,
    side="long",
    purpose="initial",
    reduce_only=False,
    contract="BTC_USDT",
    gate_order_id="9007199254740995",
    client_tag="t-recovery-fill",
    kind="ordinary",
):
    return ManagedFillOrderBinding(
        managed_order_id=1,
        managed_order_version=1,
        side_cycle_id=2,
        source_namespace="gate:testnet:identity:usdt",
        settle="usdt",
        contract=contract,
        gate_order_id=gate_order_id,
        gate_price_order_id="99" if kind == "price_triggered" else None,
        client_tag=client_tag,
        kind=kind,
        side=side,
        purpose=purpose,
        reduce_only=reduce_only,
        layer_no=0,
        requested_quantity=Decimal("5"),
        signed_size=(
            -5
            if (side == "short") != reduce_only
            else 5
        ),
        status="open",
        created_at=FROM_TIME,
        create_intent_id=1,
        create_intent_version=1,
        create_intent_status="confirmed",
        create_intent_gate_order_id=(
            "99" if kind == "price_triggered" else gate_order_id
        ),
    )


def _fill(**overrides):
    values = dict(
        trade_id="9007199254740993",
        order_id="9007199254740995",
        contract="BTC_USDT",
        text="t-recovery-fill",
        signed_size=2,
        close_size=0,
        price=Decimal("100.125"),
        fee=Decimal("-0.02"),
        occurred_at=datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc),
    )
    values.update(overrides)
    return GateFuturesFill(**values)


@pytest.mark.parametrize(
    ("binding", "fill"),
    [
        (_managed_binding(side="long"), _fill(signed_size=2, close_size=0)),
        (_managed_binding(side="short"), _fill(signed_size=-2, close_size=0)),
        (
            _managed_binding(side="long", purpose="take_profit", reduce_only=True),
            _fill(signed_size=-2, close_size=-3),
        ),
        (
            _managed_binding(side="short", purpose="take_profit", reduce_only=True),
            _fill(signed_size=2, close_size=3),
        ),
        (
            _managed_binding(
                side="long",
                purpose="cross_take_profit",
                reduce_only=True,
                kind="price_triggered",
            ),
            _fill(text="ao-price-child", signed_size=-2, close_size=-2),
        ),
        (
            _managed_binding(
                side="short",
                purpose="cross_take_profit",
                reduce_only=True,
                kind="price_triggered",
            ),
            _fill(text="ao-price-child", signed_size=2, close_size=2),
        ),
    ],
)
def test_fill_proof_accepts_only_pure_open_or_reduce(binding, fill):
    item = GateTradingClient.validate_fill_for_order(fill, binding)
    assert item == {
        "side_cycle_id": 2,
        "managed_order_id": 1,
        "gate_trade_id": "9007199254740993",
        "layer_no": 0,
        "quantity": Decimal("2"),
        "price": Decimal("100.125"),
        "fee": Decimal("-0.02"),
        "occurred_at": datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc),
    }


@pytest.mark.parametrize(
    ("binding", "fill"),
    [
        (
            _managed_binding(side="long", purpose="take_profit", reduce_only=True),
            _fill(signed_size=-4, close_size=-3),
        ),
        (
            _managed_binding(side="short", purpose="take_profit", reduce_only=True),
            _fill(signed_size=4, close_size=3),
        ),
        (
            _managed_binding(side="long", purpose="take_profit", reduce_only=True),
            _fill(signed_size=2, close_size=-2),
        ),
        (_managed_binding(side="long"), _fill(signed_size=-2, close_size=0)),
        (_managed_binding(), _fill(contract="ETH_USDT")),
        (_managed_binding(), _fill(order_id="7")),
        (_managed_binding(), _fill(text="t-other")),
        (_managed_binding(), _fill(signed_size=6)),
    ],
)
def test_fill_proof_rejects_reversal_mixed_direction_and_identity(binding, fill):
    with pytest.raises(GateTradingProtocolError, match="fill|reversal|identity|quantity"):
        GateTradingClient.validate_fill_for_order(fill, binding)


def test_price_child_fill_uses_confirmed_numeric_child_not_unpromised_tag():
    binding = _managed_binding(kind="price_triggered")
    item = GateTradingClient.validate_fill_for_order(
        _fill(text="api-generated-child"), binding
    )
    assert item["managed_order_id"] == binding.managed_order_id


def test_official_fill_without_milliseconds_allows_empty_child_text_and_int64_min():
    payload = _fill_payload(
        text="",
        size=-9_223_372_036_854_775_808,
        close_size=-9_223_372_036_854_775_808,
    )
    payload.pop("create_time_ms")
    fill = GateTradingClient._parse_fill(
        payload, expected_contract="BTC_USDT", id_field="trade_id"
    )
    assert fill.text == ""
    assert fill.signed_size == -9_223_372_036_854_775_808


def test_fill_time_rejects_precision_that_cannot_round_trip_to_database():
    payload = _fill_payload(create_time=Decimal("1786179600.1234567"))
    payload.pop("create_time_ms")
    with pytest.raises(GateTradingProtocolError, match="time|precision"):
        GateTradingClient._parse_fill(
            payload, expected_contract="BTC_USDT", id_field="trade_id"
        )


def test_repository_exposes_bounded_fill_bindings_and_watermark(
    recovery_client_factory,
):
    repository = recovery_client_factory.repository
    state = repository.inspect_fill_recovery(
        recovery_client_factory.connection_id, "usdt"
    )
    assert state.source_namespace == recovery_client_factory.namespace
    assert state.watermark is None
    assert len(state.orders) == 2
    assert state.orders[0].managed_order_id == recovery_client_factory.order_id
    assert state.orders[0].gate_order_id == "9007199254740995"
    assert state.orders[0].client_tag == "t-recovery-fill"
    assert state.orders[0].side == "long"

    with recovery_client_factory.database.session() as session:
        session.add(
            FillWatermark(
                source_namespace=recovery_client_factory.namespace,
                settle="usdt",
                last_gate_time=FROM_TIME,
                last_gate_trade_id="10",
                overlap_window_version=1,
                created_at=FROM_TIME,
                updated_at=FROM_TIME,
            )
        )
        session.commit()
    state = repository.inspect_fill_recovery(
        recovery_client_factory.connection_id, "usdt"
    )
    assert state.watermark.last_gate_time == FROM_TIME
    assert state.watermark.last_gate_trade_id == "10"


def test_fill_recovery_includes_terminal_fill_deficit_and_ignores_old_accounted_order(
    recovery_client_factory,
):
    with recovery_client_factory.database.session() as session:
        recovery_order = session.get(ManagedOrder, recovery_client_factory.order_id)
        recovery_order.status = "filled"
        recovery_order.terminal_fill_quantity = Decimal("5")
        recovery_order.filled_quantity = Decimal("0")

        historical_order = session.scalar(
            select(ManagedOrder).where(ManagedOrder.gate_order_id == "800")
        )
        historical_order.status = "filled"
        historical_order.terminal_fill_quantity = Decimal("5")
        historical_order.filled_quantity = Decimal("5")
        historical_order.average_fill_price = Decimal("100")
        historical_order.created_at = FROM_TIME - timedelta(hours=2)
        session.commit()

    state = recovery_client_factory.repository.inspect_fill_recovery(
        recovery_client_factory.connection_id, "usdt"
    )

    assert state.earliest_linked_order_at == FROM_TIME
    assert [order.managed_order_id for order in state.orders] == [
        recovery_client_factory.order_id
    ]


@pytest.mark.parametrize("mutation", ["delete", "mismatched_gate_id"])
def test_fill_recovery_rejects_ordinary_order_without_exact_create_provenance(
    recovery_client_factory,
    mutation,
):
    with recovery_client_factory.database.session() as session:
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id
                == recovery_client_factory.order_id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        if mutation == "delete":
            session.delete(intent)
        else:
            intent.gate_order_id = "777"
        session.commit()

    with pytest.raises(StateConflict, match="provenance|intent"):
        recovery_client_factory.repository.inspect_fill_recovery(
            recovery_client_factory.connection_id, "usdt"
        )


def _ordinary_open_payload(**overrides):
    payload = {
        "id": "9007199254740995",
        "text": "t-recovery-fill",
        "contract": "BTC_USDT",
        "size": "5",
        "left": "3",
        "price": "0",
        "tif": "ioc",
        "is_reduce_only": False,
        "status": "open",
        "finish_as": "",
    }
    payload.update(overrides)
    return payload


def _price_open_payload(**overrides):
    payload = {
        "id": 999,
        "id_string": "999",
        "create_time": int(TO_TIME.timestamp()),
        "initial": {
            "contract": "BTC_USDT",
            "size": 1,
            "price": "0",
            "tif": "ioc",
            "is_reduce_only": False,
        },
        "trigger": {
            "strategy_type": 0,
            "price_type": 0,
            "price": "101",
            "rule": 1,
            "expiration": 3600,
        },
        "status": "open",
        "finish_as": "",
        "trade_id": 0,
    }
    payload.update(overrides)
    return payload


def _clean_recovery_handler(request):
    path = request.url.path
    if path.endswith("/spot/time"):
        return httpx.Response(
            200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
        )
    if path.endswith("/accounts"):
        return httpx.Response(
            200,
            json={
                "margin_mode": 0,
                "position_mode": "dual",
                "enable_credit": False,
            },
        )
    if path.endswith("/positions") or path.endswith("/price_orders"):
        return httpx.Response(200, json=[])
    if path.endswith("/orders"):
        if request.url.params.get("contract") is None:
            return httpx.Response(
                200,
                json=[
                    _ordinary_open_payload(),
                    _ordinary_open_payload(
                        id="800", text="t-eth-fill", contract="ETH_USDT"
                    ),
                ],
            )
        if request.url.params.get("contract") == "ETH_USDT":
            return httpx.Response(
                200,
                json=[
                    _ordinary_open_payload(
                        id="800", text="t-eth-fill", contract="ETH_USDT"
                    )
                ],
            )
        return httpx.Response(200, json=[_ordinary_open_payload()])
    if path.endswith("/my_trades"):
        return httpx.Response(200, json=[])
    if path.endswith("/my_trades_timerange"):
        return httpx.Response(200, json=[])
    raise AssertionError(path)


@pytest.mark.asyncio
async def test_account_wide_active_order_outside_allowlist_blocks_ingest(
    recovery_client_factory,
):
    def handler(request):
        path = request.url.path
        contract = request.url.params.get("contract")
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if contract is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="777", text="t-external", contract="XRP_USDT"
                        )
                    ],
                )
            if contract == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(200, json=[_ordinary_open_payload()])
        if path.endswith("/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/my_trades") or path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    rendered = " ".join(snapshot.discrepancies).lower()
    assert "account-wide" in rendered and (
        "outside" in rendered or "uncovered" in rendered or "xrp_usdt" in rendered
    )
    with pytest.raises(GateTradingProtocolError, match="discrepancy"):
        recovery.ingest(snapshot)


@pytest.mark.asyncio
async def test_cross_contract_duplicate_detailed_order_ids_are_discrepancies(
    recovery_client_factory,
):
    def handler(request):
        path = request.url.path
        contract = request.url.params.get("contract")
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if contract is None:
                return httpx.Response(
                    200, json=[_ordinary_open_payload()]
                )
            return httpx.Response(
                200,
                json=[_ordinary_open_payload(contract=contract)],
            )
        if path.endswith("/price_orders"):
            if contract is None:
                return httpx.Response(200, json=[_price_open_payload()])
            return httpx.Response(
                200,
                json=[
                    _price_open_payload(
                        initial={
                            **_price_open_payload()["initial"],
                            "contract": contract,
                        }
                    )
                ],
            )
        if path.endswith("/my_trades") or path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    snapshot = await GateFillRecovery(
        client, recovery_client_factory.repository
    ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    rendered = " ".join(snapshot.discrepancies).lower()
    assert "duplicate active ordinary order id" in rendered
    assert "duplicate active price order id" in rendered


@pytest.mark.asyncio
async def test_initial_recovery_allows_an_account_with_no_managed_orders(
    recovery_client_factory,
):
    with recovery_client_factory.database.session() as session:
        for intent in session.scalars(select(ExecutionIntent)).all():
            session.delete(intent)
        session.flush()
        for order in session.scalars(select(ManagedOrder)).all():
            session.delete(order)
        session.commit()

    def handler(request):
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if (
            path.endswith("/positions")
            or path.endswith("/orders")
            or path.endswith("/price_orders")
            or path.endswith("/my_trades_timerange")
        ):
            return httpx.Response(200, json=[])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert snapshot.discrepancies == ()
    recovery.ingest(snapshot)


@pytest.mark.asyncio
async def test_initial_recovery_rejects_old_terminal_fill_deficit_history(
    recovery_client_factory,
):
    old_time = FROM_TIME - timedelta(hours=2)
    with recovery_client_factory.database.session() as session:
        for order in session.scalars(select(ManagedOrder)).all():
            order.status = "canceled"
            order.terminal_fill_quantity = Decimal("2")
            order.created_at = old_time
        session.commit()

    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        raise AssertionError(request.url.path)

    client = recovery_client_factory(handler)
    with pytest.raises(GatePaginationTruncated, match="earliest|initial"):
        await GateFillRecovery(
            client, recovery_client_factory.repository
        ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    assert calls == ["/api/v4/spot/time"]


@pytest.mark.asyncio
async def test_recovery_rejects_too_many_unresolved_orders_before_network(
    recovery_client_factory,
):
    with recovery_client_factory.database.session() as session:
        existing = session.get(ManagedOrder, recovery_client_factory.order_id)
        for index in range(99):
            session.add(
                ManagedOrder(
                    run_id=existing.run_id,
                    side_cycle_id=existing.side_cycle_id,
                    side="long",
                    source_namespace=existing.source_namespace,
                    purpose="initial",
                    kind="ordinary",
                    client_tag=f"t-bounded-{index}",
                    gate_order_id=str(10_000 + index),
                    status="open",
                    requested_quantity=Decimal("1"),
                    reduce_only=False,
                    layer_no=0,
                    created_at=FROM_TIME,
                    updated_at=FROM_TIME,
                )
            )
        session.commit()

    calls = []

    def handler(request):
        calls.append(request.url.path)
        raise AssertionError("network must not be called")

    client = recovery_client_factory(handler)
    with pytest.raises(StateConflict, match="bounded|limit|too many|truncated"):
        await GateFillRecovery(
            client, recovery_client_factory.repository
        ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    assert calls == []


@pytest.mark.asyncio
async def test_recovery_freezes_window_prioritizes_order_and_ingests_atomically(
    recovery_client_factory,
):
    paths = []
    params = []
    fill_payload = {**_fill_payload(), "create_time": 1786179600.125}

    def handler(request):
        paths.append(request.url.path)
        params.append(dict(request.url.params))
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if request.url.params.get("contract") is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(),
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        ),
                    ],
                )
            if request.url.params.get("contract") == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(200, json=[_ordinary_open_payload()])
        if path.endswith("/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/my_trades"):
            if request.url.params.get("order") == "800":
                return httpx.Response(200, json=[])
            return httpx.Response(
                200,
                json=[{**fill_payload, "trade_id": None, "id": 9007199254740993}],
            )
        if path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[fill_payload])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt",
        "BTC_USDT",
        overlap_seconds=10,
        bootstrap_window_seconds=60,
        max_lookback_seconds=3600,
    )

    assert snapshot.to_time == TO_TIME
    assert snapshot.from_time == FROM_TIME
    assert snapshot.clock_skew_ms == 0
    assert snapshot.watermark is None
    assert len(snapshot.fills) == 1
    assert len(snapshot.validated_fills) == 1
    assert snapshot.discrepancies == ()
    assert paths.index("/api/v4/futures/usdt/my_trades") < paths.index(
        "/api/v4/futures/usdt/my_trades_timerange"
    )
    timerange_params = params[
        paths.index("/api/v4/futures/usdt/my_trades_timerange")
    ]
    assert timerange_params["from"] == str(int(FROM_TIME.timestamp()))
    assert timerange_params["to"] == str(int(TO_TIME.timestamp()))

    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)) is None

    accepted, watermark = recovery.ingest(snapshot)
    assert len(accepted) == 1
    assert watermark.last_gate_time == TO_TIME
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(ExecutionFill)).occurred_at == datetime(
            2026, 8, 8, 9, 0, 0, 125000, tzinfo=timezone.utc
        )


@pytest.mark.asyncio
async def test_unknown_fill_returns_discrepancy_and_cannot_advance_watermark(
    recovery_client_factory,
):
    fill_payload = {
        **_fill_payload(order_id="700"),
        "create_time": 1786179600.125,
    }

    def handler(request):
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions") or path.endswith("/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if request.url.params.get("contract") is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(),
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        ),
                    ],
                )
            if request.url.params.get("contract") == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(200, json=[_ordinary_open_payload()])
        if path.endswith("/my_trades"):
            return httpx.Response(200, json=[])
        if path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[fill_payload])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert snapshot.validated_fills == ()
    assert len(snapshot.discrepancies) == 1
    assert "unknown" in snapshot.discrepancies[0].lower()
    with pytest.raises(GateTradingProtocolError, match="discrepancy"):
        recovery.ingest(snapshot)
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(FillWatermark)) is None


@pytest.mark.asyncio
async def test_timerange_result_after_frozen_upper_bound_is_rejected_even_if_priority_saw_it(
    recovery_client_factory,
):
    future_fill = {
        **_fill_payload(),
        "create_time": 1786179661.125,
        "create_time_ms": 1786179661125,
    }

    def handler(request):
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions") or path.endswith("/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if request.url.params.get("contract") is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(),
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        ),
                    ],
                )
            if request.url.params.get("contract") == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(200, json=[_ordinary_open_payload()])
        if path.endswith("/my_trades"):
            if request.url.params.get("order") == "800":
                return httpx.Response(200, json=[])
            return httpx.Response(
                200,
                json=[{**future_fill, "trade_id": None, "id": 9007199254740993}],
            )
        if path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[future_fill])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    with pytest.raises(GateTradingProtocolError, match="frozen|bound"):
        await recovery.snapshot(
            "usdt", "BTC_USDT", bootstrap_window_seconds=60
        )


@pytest.mark.asyncio
async def test_settle_watermark_ingests_all_allowlisted_contracts_before_advance(
    recovery_client_factory,
):
    btc = {**_fill_payload(), "create_time": 1786179600.125}
    eth = {
        **_fill_payload(
            trade_id="901",
            order_id="800",
            contract="ETH_USDT",
            text="t-eth-fill",
            price="50",
        ),
        "create_time": 1786179600.250,
        "create_time_ms": 1786179600250,
    }

    def handler(request):
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions") or path.endswith("/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            if request.url.params.get("contract") is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(),
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        ),
                    ],
                )
            if request.url.params.get("contract") == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(200, json=[_ordinary_open_payload()])
        if path.endswith("/my_trades_timerange"):
            assert "contract" not in request.url.params
            return httpx.Response(200, json=[btc, eth])
        if path.endswith("/my_trades"):
            return httpx.Response(200, json=[])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert {fill.contract for fill in snapshot.fills} == {
        "BTC_USDT",
        "ETH_USDT",
    }
    assert len(snapshot.validated_fills) == 2
    recovery.ingest(snapshot)
    with recovery_client_factory.database.session() as session:
        assert {
            fill.gate_trade_id
            for fill in session.scalars(select(ExecutionFill)).all()
        } == {"9007199254740993", "901"}
        assert session.scalar(select(FillWatermark)).last_gate_time == TO_TIME


@pytest.mark.asyncio
async def test_recovery_checks_all_contract_active_identity_and_reports_conflicts(
    recovery_client_factory,
):
    queried_order_contracts = []

    def handler(request):
        path = request.url.path
        contract = request.url.params.get("contract")
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/orders"):
            queried_order_contracts.append(contract)
            if contract is None:
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(),
                        _ordinary_open_payload(id="777"),
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        ),
                    ],
                )
            if contract == "ETH_USDT":
                return httpx.Response(
                    200,
                    json=[
                        _ordinary_open_payload(
                            id="800", text="t-eth-fill", contract="ETH_USDT"
                        )
                    ],
                )
            return httpx.Response(
                200,
                json=[
                    _ordinary_open_payload(size="-5", left="-3"),
                    _ordinary_open_payload(id="777"),
                ],
            )
        if path.endswith("/price_orders"):
            if contract == "ETH_USDT":
                return httpx.Response(200, json=[])
            return httpx.Response(
                200,
                json=[{
                    "id": 999,
                    "id_string": "999",
                    "create_time": int(TO_TIME.timestamp()),
                    "initial": {
                        "contract": "BTC_USDT",
                        "size": 1,
                        "price": "0",
                        "tif": "ioc",
                        "is_reduce_only": False,
                    },
                    "trigger": {
                        "strategy_type": 0,
                        "price_type": 0,
                        "price": "101",
                        "rule": 1,
                        "expiration": 3600,
                    },
                    "status": "open",
                    "finish_as": "",
                    "trade_id": 0,
                }],
            )
        if path.endswith("/my_trades") or path.endswith("/my_trades_timerange"):
            return httpx.Response(200, json=[])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    snapshot = await GateFillRecovery(
        client, recovery_client_factory.repository
    ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    assert set(queried_order_contracts) == {None, "BTC_USDT", "ETH_USDT"}
    rendered = " ".join(snapshot.discrepancies).lower()
    assert "multiple" in rendered and "client tag" in rendered
    assert "unknown active ordinary" in rendered
    assert "size" in rendered or "direction" in rendered
    assert "unknown active price" in rendered


@pytest.mark.asyncio
async def test_ingest_rejects_replaced_future_cross_instance_and_replay(
    recovery_client_factory,
):
    client = recovery_client_factory(_clean_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    forged = replace(snapshot, to_time=TO_TIME.replace(year=2027))
    with pytest.raises(Exception, match="snapshot|issued|binding|permit"):
        recovery.ingest(forged)
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(FillWatermark)) is None
    with pytest.raises(Exception, match="snapshot|issued|binding|permit"):
        recovery.ingest(snapshot)

    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    other = GateFillRecovery(client, recovery_client_factory.repository)
    with pytest.raises(Exception, match="snapshot|issued|binding|permit"):
        other.ingest(snapshot)
    with pytest.raises(Exception, match="snapshot|issued|binding|permit"):
        recovery.ingest(snapshot)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    recovery.ingest(snapshot)
    with pytest.raises(Exception, match="snapshot|issued|binding|permit"):
        recovery.ingest(snapshot)


@pytest.mark.asyncio
async def test_clock_skew_uses_local_midpoint_for_fixed_rtt(
    recovery_client_factory,
):
    samples = iter(
        [
            TO_TIME.replace(microsecond=0) - timedelta(milliseconds=50),
            TO_TIME.replace(microsecond=0) + timedelta(milliseconds=50),
        ]
    )
    recovery_client_factory.repository._clock = lambda: next(samples)
    client = recovery_client_factory(_clean_recovery_handler)
    snapshot = await GateFillRecovery(
        client, recovery_client_factory.repository
    ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    assert snapshot.clock_skew_ms == 0


@pytest.mark.asyncio
async def test_abandoned_recovery_snapshot_permit_is_weakly_collected(
    recovery_client_factory,
):
    client = recovery_client_factory(_clean_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    before = recovery._issued_snapshot_count()
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    permit_ref = weakref.ref(snapshot._permit)
    assert recovery._issued_snapshot_count() == before + 1
    del snapshot
    gc.collect()
    assert permit_ref() is None
    assert recovery._issued_snapshot_count() == before


@pytest.mark.asyncio
async def test_recovery_request_budget_rejects_known_minimum_before_network(
    recovery_client_factory,
):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        raise AssertionError("recovery budget must reject before network")

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    before = recovery._issued_snapshot_count()
    with pytest.raises(GatePaginationTruncated, match="budget|request"):
        await recovery.snapshot(
            "usdt",
            "BTC_USDT",
            bootstrap_window_seconds=60,
            max_recovery_requests=35,
        )
    assert calls == []
    assert recovery._issued_snapshot_count() == before
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(FillWatermark)) is None


@pytest.mark.asyncio
async def test_recovery_item_budget_counts_raw_list_items_before_parsing(
    recovery_client_factory,
):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(
                200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
            )
        if path.endswith("/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/positions"):
            return httpx.Response(200, json=[{}, {}])
        raise AssertionError(path)

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    before = recovery._issued_snapshot_count()
    with pytest.raises(GatePaginationTruncated, match="budget|item"):
        await recovery.snapshot(
            "usdt",
            "BTC_USDT",
            bootstrap_window_seconds=60,
            max_recovery_items=1,
        )
    assert calls == [
        "/api/v4/spot/time",
        "/api/v4/futures/usdt/accounts",
        "/api/v4/futures/usdt/positions",
    ]
    assert recovery._issued_snapshot_count() == before


@pytest.mark.asyncio
async def test_recovery_budget_cannot_exceed_hard_operation_caps(
    recovery_client_factory,
):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        raise AssertionError("invalid budget must reject before network")

    client = recovery_client_factory(handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    with pytest.raises(ValueError, match="budget|request"):
        await recovery.snapshot(
            "usdt", "BTC_USDT", max_recovery_requests=1_537
        )
    with pytest.raises(ValueError, match="budget|item"):
        await recovery.snapshot(
            "usdt", "BTC_USDT", max_recovery_items=20_001
        )
    assert calls == []


def _add_sql_scale_orders(recovery_client_factory, count: int = 98) -> list[str]:
    gate_order_ids: list[str] = []
    with recovery_client_factory.database.session() as session:
        existing = session.get(ManagedOrder, recovery_client_factory.order_id)
        for index in range(count):
            gate_order_id = str(20_000 + index)
            order = ManagedOrder(
                run_id=existing.run_id,
                side_cycle_id=existing.side_cycle_id,
                side="long",
                source_namespace=existing.source_namespace,
                purpose="initial",
                kind="ordinary",
                client_tag=f"t-sql-{index}",
                gate_order_id=gate_order_id,
                status="open",
                requested_quantity=Decimal("1"),
                reduce_only=False,
                layer_no=0,
                created_at=FROM_TIME,
                updated_at=FROM_TIME,
            )
            session.add(order)
            session.flush()
            session.add(
                ExecutionIntent(
                    run_id=existing.run_id,
                    managed_order_id=order.id,
                    side="long",
                    kind="create_ordinary",
                    idempotency_key=f"fixture-sql-create-{index}",
                    payload_json=(
                        f'{{"managed_order_id":{order.id},'
                        '"order_kind":"ordinary"}'
                    ),
                    status="confirmed",
                    gate_order_id=gate_order_id,
                    gate_order_id_format_version=1,
                    created_at=FROM_TIME,
                    updated_at=FROM_TIME,
                )
            )
            gate_order_ids.append(gate_order_id)
        session.commit()
    return gate_order_ids


def _count_selects(engine, operation):
    statements = []

    def capture(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        result = operation()
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    return result, statements


def _capture_selects_with_parameters(engine, operation):
    statements = []

    def capture(_connection, _cursor, statement, parameters, _context, _many):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append((statement, parameters))

    event.listen(engine, "before_cursor_execute", capture)
    try:
        result = operation()
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    return result, statements


def test_fill_recovery_inspection_prefetches_100_create_intents_setwise(
    recovery_client_factory,
):
    _add_sql_scale_orders(recovery_client_factory)
    state, statements = _count_selects(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.inspect_fill_recovery(
            recovery_client_factory.connection_id, "usdt"
        ),
    )
    assert len(state.orders) == 100
    assert len(statements) <= 8


def test_fill_recovery_production_queries_use_scoped_indexes_without_temp_scans(
    recovery_client_factory,
):
    _state, statements = _capture_selects_with_parameters(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.inspect_fill_recovery(
            recovery_client_factory.connection_id, "usdt"
        ),
    )
    recovery_statements = [
        (statement, parameters)
        for statement, parameters in statements
        if (
            "managed_orders" in statement and "strategy_runs" in statement
        )
        or "account_contract_execution_leases" in statement
    ]
    assert recovery_statements
    plans = []
    with recovery_client_factory.database.engine.connect() as connection:
        for statement, parameters in recovery_statements:
            plans.append(
                " ".join(
                    row[3]
                    for row in connection.exec_driver_sql(
                        f"EXPLAIN QUERY PLAN {statement}", parameters
                    )
                ).lower()
            )
    active_gate_plan = next(
        plan
        for (statement, _parameters), plan in zip(recovery_statements, plans)
        if "managed_orders.gate_order_id IS NOT NULL" in statement
        and "managed_orders.status IN" in statement
    )
    active_price_plan = next(
        plan
        for (statement, _parameters), plan in zip(recovery_statements, plans)
        if "managed_orders.gate_price_order_id IS NOT NULL" in statement
        and "managed_orders.status IN" in statement
    )
    terminal_gate_plan = next(
        plan
        for (statement, _parameters), plan in zip(recovery_statements, plans)
        if "managed_orders.gate_order_id IS NOT NULL" in statement
        and "managed_orders.terminal_fill_quantity IS NOT NULL" in statement
    )
    terminal_price_plan = next(
        plan
        for (statement, _parameters), plan in zip(recovery_statements, plans)
        if "managed_orders.gate_price_order_id IS NOT NULL" in statement
        and "managed_orders.terminal_fill_quantity IS NOT NULL" in statement
    )
    registry_plan = next(
        plan
        for (statement, _parameters), plan in zip(recovery_statements, plans)
        if "FROM account_contract_execution_leases" in statement
    )
    registry_statement = next(
        statement
        for statement, _parameters in recovery_statements
        if "FROM account_contract_execution_leases" in statement
    )
    combined_plan = " ".join(plans)
    assert (
        "ix_managed_orders_recovery_gate_active" in active_gate_plan
        or "uq_managed_orders_namespace_gate_order" in active_gate_plan
    ), combined_plan
    assert (
        "ix_managed_orders_recovery_price_active" in active_price_plan
        or "uq_managed_orders_namespace_gate_price_order" in active_price_plan
    ), combined_plan
    assert "uq_managed_orders_namespace_gate_order" in terminal_gate_plan, combined_plan
    assert (
        "uq_managed_orders_namespace_gate_price_order" in terminal_price_plan
    ), combined_plan
    assert (
        "sqlite_autoindex_account_contract_execution_leases_1" in registry_plan
    ), combined_plan
    assert "LIMIT ? OFFSET ?" in registry_statement
    assert "scan strategy_runs" not in combined_plan
    assert "scan managed_orders" not in combined_plan
    assert "temp b-tree" not in combined_plan


def test_fill_recovery_conservatively_requires_allowlist_for_empty_account_lease(
    recovery_client_factory,
):
    with recovery_client_factory.database.session() as session:
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=recovery_client_factory.identity,
                settle="usdt",
                contract="XRP_USDT",
                holder_id="abandoned-preflight",
                heartbeat_at=FROM_TIME - timedelta(hours=1),
                expires_at=FROM_TIME - timedelta(minutes=30),
            )
        )
        session.commit()

    with pytest.raises(StateConflict, match="allowlist"):
        recovery_client_factory.repository.inspect_fill_recovery(
            recovery_client_factory.connection_id, "usdt"
        )


def test_fill_binding_resolution_prefetches_100_create_intents_setwise(
    recovery_client_factory,
):
    added_ids = _add_sql_scale_orders(recovery_client_factory)
    all_ids = ["800", "9007199254740995", *added_ids]
    bindings, statements = _count_selects(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.resolve_fill_order_bindings(
            recovery_client_factory.connection_id, "usdt", all_ids
        ),
    )
    assert len(bindings) == 100
    assert len(statements) <= 4


def test_ingest_100_same_order_fills_uses_bounded_selects_and_is_idempotent(
    recovery_client_factory,
):
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        order.requested_quantity = Decimal("100")
        session.commit()
        cycle_id = order.side_cycle_id
    fills = [
        {
            "side_cycle_id": cycle_id,
            "managed_order_id": recovery_client_factory.order_id,
            "gate_trade_id": str(30_000 + index),
            "layer_no": 0,
            "quantity": Decimal("1"),
            "price": Decimal("100"),
            "fee": Decimal("-0.01"),
            "occurred_at": FROM_TIME + timedelta(microseconds=index),
        }
        for index in range(100)
    ]

    first, statements = _count_selects(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.ingest_fill_batch(
            recovery_client_factory.namespace,
            "usdt",
            fills,
            complete_through=TO_TIME,
            overlap_window_version=1,
        ),
    )
    accepted, watermark = first
    assert len(accepted) == 100
    assert watermark.last_gate_time == TO_TIME
    assert len(statements) <= 12

    replay, replay_statements = _count_selects(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.ingest_fill_batch(
            recovery_client_factory.namespace,
            "usdt",
            fills,
            complete_through=TO_TIME,
            overlap_window_version=1,
        ),
    )
    assert len(replay[0]) == 100
    assert len(replay_statements) <= 12


def test_ingest_rejects_prior_history_budget_before_materializing_history_rows(
    recovery_client_factory,
    monkeypatch,
):
    for trade_id in ("41001", "41002", "41003"):
        recovery_client_factory.repository.record_fill(
            1,
            recovery_client_factory.order_id,
            trade_id,
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FROM_TIME,
        )
    monkeypatch.setattr(
        repository_module, "MAX_BATCH_PRIOR_FILL_ROWS", 2, raising=False
    )
    statements = []

    def capture(_connection, _cursor, statement, parameters, _context, _many):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append((statement, parameters))

    event.listen(
        recovery_client_factory.database.engine, "before_cursor_execute", capture
    )
    try:
        with pytest.raises(FillConflict, match="batch fill history.*safety limit"):
            recovery_client_factory.repository.ingest_fill_batch(
                recovery_client_factory.namespace,
                "usdt",
                [
                    {
                        "side_cycle_id": 1,
                        "managed_order_id": recovery_client_factory.order_id,
                        "gate_trade_id": "41004",
                        "layer_no": 0,
                        "quantity": Decimal("1"),
                        "price": Decimal("100"),
                        "fee": Decimal("0"),
                        "occurred_at": FROM_TIME,
                    }
                ],
                complete_through=TO_TIME,
                overlap_window_version=1,
            )
    finally:
        event.remove(
            recovery_client_factory.database.engine,
            "before_cursor_execute",
            capture,
        )
    history_preflights = [
        (statement, parameters)
        for statement, parameters in statements
        if "SELECT execution_fills.managed_order_id \nFROM execution_fills"
        in statement
        and "execution_fills.managed_order_id IN" in statement
    ]
    assert len(history_preflights) == 1
    statement, parameters = history_preflights[0]
    assert "count(" not in statement.lower()
    assert "ORDER BY execution_fills.managed_order_id, execution_fills.id" in statement
    assert "LIMIT ? OFFSET ?" in statement
    assert parameters[-2:] == (3, 0)
    assert not any(
        "ORDER BY execution_fills.managed_order_id, execution_fills.id" in statement
        and not statement.startswith("SELECT execution_fills.managed_order_id \n")
        for statement, _parameters in statements
    )
    with recovery_client_factory.database.session() as session:
        assert session.scalar(
            select(ExecutionFill).where(ExecutionFill.gate_trade_id == "41004")
        ) is None
        assert session.scalar(select(FillWatermark)) is None


def test_prior_history_preflight_applies_million_row_budget_before_detail_load(
    recovery_client_factory,
    monkeypatch,
):
    for trade_id in ("42001", "42002", "42003"):
        recovery_client_factory.repository.record_fill(
            1,
            recovery_client_factory.order_id,
            trade_id,
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FROM_TIME,
        )
    monkeypatch.setattr(
        repository_module, "MAX_BATCH_PRIOR_FILL_ROWS", 1_000_000
    )
    (_accepted, _watermark), statements = _capture_selects_with_parameters(
        recovery_client_factory.database.engine,
        lambda: recovery_client_factory.repository.ingest_fill_batch(
            recovery_client_factory.namespace,
            "usdt",
            [
                {
                    "side_cycle_id": 1,
                    "managed_order_id": recovery_client_factory.order_id,
                    "gate_trade_id": "42004",
                    "layer_no": 0,
                    "quantity": Decimal("1"),
                    "price": Decimal("100"),
                    "fee": Decimal("0"),
                    "occurred_at": FROM_TIME,
                }
            ],
            complete_through=TO_TIME,
            overlap_window_version=1,
        ),
    )
    preflight_index, preflight = next(
        (index, item)
        for index, item in enumerate(statements)
        if "SELECT execution_fills.managed_order_id \nFROM execution_fills"
        in item[0]
        and "execution_fills.managed_order_id IN" in item[0]
    )
    detail_index = next(
        index
        for index, (statement, _parameters) in enumerate(statements)
        if "ORDER BY execution_fills.managed_order_id, execution_fills.id"
        in statement
        and not statement.startswith("SELECT execution_fills.managed_order_id \n")
    )
    assert "count(" not in preflight[0].lower()
    assert "LIMIT ? OFFSET ?" in preflight[0]
    assert preflight[1][-2:] == (1_000_001, 0)
    assert preflight_index < detail_index


def _single_fill_recovery_handler(request):
    path = request.url.path
    contract = request.url.params.get("contract")
    if path.endswith("/spot/time"):
        return httpx.Response(
            200, json={"server_time": int(TO_TIME.timestamp() * 1_000)}
        )
    if path.endswith("/accounts"):
        return httpx.Response(
            200,
            json={
                "margin_mode": 0,
                "position_mode": "dual",
                "enable_credit": False,
            },
        )
    if path.endswith("/positions") or path.endswith("/price_orders"):
        return httpx.Response(200, json=[])
    if path.endswith("/orders"):
        if contract is None:
            return httpx.Response(
                200,
                json=[
                    _ordinary_open_payload(),
                    _ordinary_open_payload(
                        id="800", text="t-eth-fill", contract="ETH_USDT"
                    ),
                ],
            )
        if contract == "ETH_USDT":
            return httpx.Response(
                200,
                json=[
                    _ordinary_open_payload(
                        id="800", text="t-eth-fill", contract="ETH_USDT"
                    )
                ],
            )
        return httpx.Response(200, json=[_ordinary_open_payload()])
    if path.endswith("/my_trades"):
        return httpx.Response(200, json=[])
    if path.endswith("/my_trades_timerange"):
        return httpx.Response(
            200,
            json=[{**_fill_payload(), "create_time": 1786179600.125}],
        )
    raise AssertionError(path)


@pytest.mark.asyncio
async def test_snapshot_ingest_rejects_rebound_ordinary_order_authority(
    recovery_client_factory,
):
    client = recovery_client_factory(_single_fill_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order.id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        order.gate_order_id = "777"
        intent.gate_order_id = "777"
        session.commit()

    with pytest.raises((StateConflict, GateTradingProtocolError), match="stale|authority|binding|provenance"):
        recovery.ingest(snapshot)
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        assert order.filled_quantity == Decimal("0")
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)) is None


@pytest.mark.asyncio
async def test_snapshot_ingest_rejects_deleted_ordinary_create_intent(
    recovery_client_factory,
):
    client = recovery_client_factory(_single_fill_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    with recovery_client_factory.database.session() as session:
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id
                == recovery_client_factory.order_id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        session.delete(intent)
        session.commit()

    with pytest.raises((StateConflict, GateTradingProtocolError), match="stale|authority|binding|provenance"):
        recovery.ingest(snapshot)
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        assert order.filled_quantity == Decimal("0")
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)) is None


@pytest.mark.parametrize(
    "mutation",
    [
        "intent_version",
        "intent_delete",
        "order_version",
        "order_id",
        "order_tag",
        "order_status",
    ],
)
@pytest.mark.asyncio
async def test_zero_fill_snapshot_revalidates_every_inspected_binding_before_watermark(
    recovery_client_factory,
    mutation,
):
    client = recovery_client_factory(_clean_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert snapshot.validated_fills == ()
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order.id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        if mutation == "intent_version":
            intent.version += 1
        elif mutation == "intent_delete":
            session.delete(intent)
        elif mutation == "order_version":
            order.version += 1
        elif mutation == "order_id":
            order.gate_order_id = "777"
        elif mutation == "order_tag":
            order.client_tag = "t-mutated"
        else:
            order.status = "submitted"
        session.commit()

    with pytest.raises(
        (StateConflict, GateTradingProtocolError),
        match="stale|authority|binding|provenance",
    ):
        recovery.ingest(snapshot)
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, recovery_client_factory.order_id)
        assert order.filled_quantity == Decimal("0")
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)) is None


def _add_untriggered_price_parent(recovery_client_factory) -> int:
    with recovery_client_factory.database.session() as session:
        ordinary = session.get(ManagedOrder, recovery_client_factory.order_id)
        order = ManagedOrder(
            run_id=ordinary.run_id,
            side_cycle_id=ordinary.side_cycle_id,
            side="long",
            source_namespace=ordinary.source_namespace,
            purpose="initial",
            kind="price_triggered",
            client_tag="t-price-parent",
            gate_price_order_id="999",
            status="submitted",
            requested_quantity=Decimal("5"),
            trigger_price=Decimal("101"),
            reduce_only=False,
            layer_no=0,
            created_at=FROM_TIME,
            updated_at=FROM_TIME,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=order.run_id,
                managed_order_id=order.id,
                side="long",
                kind="create_price_triggered",
                idempotency_key="fixture-price-parent-create",
                payload_json=(
                    f'{{"managed_order_id":{order.id},'
                    '"order_kind":"price_triggered"}'
                ),
                status="submitted",
                gate_order_id="999",
                gate_order_id_format_version=1,
                created_at=FROM_TIME,
                updated_at=FROM_TIME,
            )
        )
        session.commit()
        return order.id


def _open_price_parent_recovery_handler(request):
    if request.url.path.endswith("/price_orders"):
        if request.url.params.get("contract") == "ETH_USDT":
            return httpx.Response(200, json=[])
        payload = _price_open_payload(
            initial={
                **_price_open_payload()["initial"],
                "size": 5,
            }
        )
        return httpx.Response(200, json=[payload])
    return _clean_recovery_handler(request)


@pytest.mark.asyncio
async def test_zero_fill_untriggered_price_parent_advances_watermark(
    recovery_client_factory,
):
    parent_order_id = _add_untriggered_price_parent(recovery_client_factory)
    client = recovery_client_factory(_open_price_parent_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert snapshot.validated_fills == ()
    assert snapshot.discrepancies == ()
    assert parent_order_id in {
        binding.managed_order_id for binding in snapshot.inspected_bindings
    }

    accepted, watermark = recovery.ingest(snapshot)

    assert accepted == ()
    assert watermark.last_gate_time == TO_TIME
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)).last_gate_time == TO_TIME


@pytest.mark.parametrize(
    "mutation",
    [
        "parent_id",
        "intent_version",
        "intent_delete",
        "order_version",
        "order_tag",
        "order_status",
    ],
)
@pytest.mark.asyncio
async def test_zero_fill_price_parent_snapshot_rejects_stale_parent_authority(
    recovery_client_factory,
    mutation,
):
    parent_order_id = _add_untriggered_price_parent(recovery_client_factory)
    client = recovery_client_factory(_open_price_parent_recovery_handler)
    recovery = GateFillRecovery(client, recovery_client_factory.repository)
    snapshot = await recovery.snapshot(
        "usdt", "BTC_USDT", bootstrap_window_seconds=60
    )
    assert snapshot.validated_fills == ()
    assert snapshot.discrepancies == ()
    with recovery_client_factory.database.session() as session:
        order = session.get(ManagedOrder, parent_order_id)
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == parent_order_id,
                ExecutionIntent.kind == "create_price_triggered",
            )
        )
        if mutation == "parent_id":
            order.gate_price_order_id = "1000"
        elif mutation == "intent_version":
            intent.version += 1
        elif mutation == "intent_delete":
            session.delete(intent)
        elif mutation == "order_version":
            order.version += 1
        elif mutation == "order_tag":
            order.client_tag = "t-price-parent-mutated"
        else:
            order.status = "open"
        session.commit()

    with pytest.raises(
        (StateConflict, GateTradingProtocolError),
        match="stale|authority|binding|provenance",
    ) as error:
        recovery.ingest(snapshot)
    assert "price child create intent provenance is incomplete" not in str(error.value)
    with recovery_client_factory.database.session() as session:
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(FillWatermark)) is None


@pytest.mark.asyncio
async def test_recovery_rejects_same_account_managed_contract_outside_current_key_allowlist(
    recovery_client_factory,
):
    old_time = FROM_TIME - timedelta(hours=2)
    with recovery_client_factory.database.session() as session:
        current = session.get(ApiConnection, recovery_client_factory.connection_id)
        connection = ApiConnection(
            name="same-account-other-key",
            environment="testnet",
            purpose="trading",
            account_identity=current.account_identity,
            allowed_contracts_json='["XRP_USDT"]',
            api_key_masked="OTHE••••KEY",
            api_key_encrypted=current.api_key_encrypted,
            api_secret_encrypted=current.api_secret_encrypted,
            status="valid",
        )
        session.add(connection)
        strategy = StrategyConfig(
            name="old-xrp-strategy",
            connection=connection,
            symbol="XRP_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=recovery_client_factory.namespace,
            settle="usdt",
            contract="XRP_USDT",
            config_snapshot_json='{"settle":"usdt","symbol":"XRP_USDT"}',
            status="stopped",
            desired_state="stopped",
            started_at=old_time,
            stopped_at=old_time,
            created_at=old_time,
            updated_at=old_time,
        )
        session.add(run)
        session.flush()
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=current.account_identity,
                settle="usdt",
                contract="XRP_USDT",
                holder_id="old-xrp-worker",
                heartbeat_at=old_time,
                expires_at=old_time + timedelta(minutes=5),
            )
        )
        cycle = SideCycle(
            run_id=run.id,
            side="long",
            cycle_no=1,
            status="complete",
            created_at=old_time,
            updated_at=old_time,
        )
        session.add(cycle)
        session.flush()
        order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side="long",
            source_namespace=recovery_client_factory.namespace,
            purpose="initial",
            kind="ordinary",
            client_tag="t-old-xrp",
            gate_order_id="555",
            status="canceled",
            requested_quantity=Decimal("1"),
            filled_quantity=Decimal("0"),
            terminal_fill_quantity=Decimal("0"),
            reduce_only=False,
            layer_no=0,
            created_at=old_time,
            updated_at=old_time,
        )
        session.add(order)
        session.flush()
        session.add(
            ExecutionIntent(
                run_id=run.id,
                managed_order_id=order.id,
                side="long",
                kind="create_ordinary",
                idempotency_key="old-xrp-create",
                payload_json=(
                    f'{{"managed_order_id":{order.id},'
                    '"order_kind":"ordinary"}'
                ),
                status="confirmed",
                gate_order_id="555",
                gate_order_id_format_version=1,
                created_at=old_time,
                updated_at=old_time,
            )
        )
        session.commit()

    calls = []

    def handler(request):
        calls.append(request.url.path)
        raise AssertionError("allowlist coverage must fail before network")

    client = recovery_client_factory(handler)
    with pytest.raises(StateConflict, match="allowlist|contract|coverage"):
        await GateFillRecovery(
            client, recovery_client_factory.repository
        ).snapshot("usdt", "BTC_USDT", bootstrap_window_seconds=60)
    assert calls == []
