from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import gc
from threading import Barrier
from types import SimpleNamespace
from urllib.parse import parse_qs
import weakref

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from app.core.database import Database
from app.core.security import SecretBox
from app.models import (
    AccountActionJournal,
    AccountContractExecutionLease,
    ApiConnection,
    StrategyConfig,
    StrategyRun,
)
from app.services.connections import execution_source_namespace, gate_account_identity_hash
from app.services.execution_repository import (
    AccountActionDispatchPermit,
    ConsumedAccountActionDispatch,
    ExecutionRepository,
    StateConflict,
    ValidatedPreflightProof,
)
from app.services.gate_client import GateOutcomeUnknown, GateSignedTransport
from app.services.gate_client import LiveTradingDisabled
import app.services.gate_trading_client as gate_trading_module
from app.services.gate_trading_client import (
    _target_leverage,
    build_gate_trading_client,
    GateFuturesAccount,
    GateFuturesContract,
    GateFuturesPosition,
    GatePaginationTruncated,
    GatePreflightBlocked,
    GateTradingSnapshot,
    GateTradingClient,
    GateTradingPreflight,
    GateTradingProtocolError,
)


TEST_API_KEY = "fixture-key"
TEST_API_SECRET = "fixture-secret"
SERVER_TIME_MS = 1_700_000_000_000


def _build_gate_trading_client_fixture(
    transport,
    *,
    environment,
    purpose,
    allowed_contracts,
    page_size=100,
    max_pages=20,
    max_items=2_000,
    api_connection_id=None,
    account_identity=None,
    repository=None,
    write_lease_seconds=45,
):
    """Unsafe constructor isolated to tests; production exposes no equivalent."""

    client = GateTradingClient.__new__(GateTradingClient)
    object.__setattr__(client, "_transport", transport)
    object.__setattr__(client, "_repository", repository)
    object.__setattr__(
        client,
        "_binding",
        SimpleNamespace(
            environment=environment,
            purpose=purpose,
            allowed_contracts=allowed_contracts,
            api_connection_id=api_connection_id,
            account_identity=account_identity,
            write_lease_seconds=write_lease_seconds,
        ),
    )
    object.__setattr__(client, "_page_size", page_size)
    object.__setattr__(client, "_max_pages", max_pages)
    object.__setattr__(client, "_max_items", max_items)
    return client


def _request_query(request: httpx.Request) -> dict[str, list[str]]:
    return parse_qs(request.url.query.decode("ascii"), keep_blank_values=True)


def _account(*, position_mode: str = "dual") -> dict[str, object]:
    return {
        "margin_mode": 0,
        "position_mode": position_mode,
        "enable_credit": False,
    }


def _contract(*, status: str = "trading", enable_decimal: bool = False):
    return {
        "name": "BTC_USDT",
        "status": status,
        "enable_decimal": enable_decimal,
    }


@pytest.mark.asyncio
async def test_contract_snapshot_parses_smoke_risk_fields_exactly():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/futures/usdt/contracts/BTC_USDT")
        return httpx.Response(
            200,
            json={
                **_contract(),
                "quanto_multiplier": "0.0001",
                "order_size_min": 1,
                "market_order_slip_ratio": "0.05",
            },
        )

    client, http_client = await _client(handler)
    try:
        contract = await client.get_contract("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()

    assert contract.quanto_multiplier == Decimal("0.0001")
    assert contract.order_size_min == Decimal("1")
    assert contract.market_order_slip_ratio == Decimal("0.05")


def _position(contract: str, mode: str, *, size: str = "0") -> dict[str, object]:
    return {
        "contract": contract,
        "mode": mode,
        "size": size,
        "pos_margin_mode": "cross",
        "leverage": "0",
        "cross_leverage_limit": "20",
        "lever": "20",
    }


def _group_start_snapshot(*, extra_contract: str | None = None) -> GateTradingSnapshot:
    def position(contract: str, mode: str, size: str, leverage: str):
        return GateFuturesPosition(
            contract=contract,
            mode=mode,
            size=Decimal(size),
            pos_margin_mode="cross",
            leverage=Decimal("0"),
            cross_leverage_limit=Decimal(leverage),
            lever=Decimal(leverage),
        )

    positions = [
        position("POL_USDT", "dual_long", "0", "75"),
        position("POL_USDT", "dual_short", "0", "75"),
        position("SOXL_USDT", "dual_long", "228", "20"),
        position("SOXL_USDT", "dual_short", "-52", "20"),
    ]
    if extra_contract is not None:
        positions.append(position(extra_contract, "dual_long", "1", "20"))
    return GateTradingSnapshot(
        account=GateFuturesAccount(0, "dual", False),
        positions=tuple(positions),
        ordinary_orders=(),
        price_orders=(),
        contract=GateFuturesContract("POL_USDT", "trading", False),
    )


def test_group_start_preflight_allows_only_proven_managed_contract_positions():
    snapshot = _group_start_snapshot()

    validated = GateTradingPreflight.validate_startup_snapshot(
        snapshot,
        target_leverage=Decimal("75"),
        managed_position_contracts=frozenset({"SOXL_USDT"}),
    )

    assert validated is snapshot


def test_group_start_preflight_rejects_position_outside_proven_managed_contracts():
    snapshot = _group_start_snapshot(extra_contract="MANUAL_USDT")

    with pytest.raises(GatePreflightBlocked, match="existing futures position"):
        GateTradingPreflight.validate_startup_snapshot(
            snapshot,
            target_leverage=Decimal("75"),
            managed_position_contracts=frozenset({"SOXL_USDT"}),
        )


async def _client(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    purpose: str = "trading",
    environment: str = "testnet",
    page_size: int = 2,
    max_pages: int = 4,
    max_items: int = 8,
    api_connection_id: int | None = None,
    account_identity: str | None = None,
    repository: ExecutionRepository | None = None,
):
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    transport = GateSignedTransport(
        TEST_API_KEY,
        TEST_API_SECRET,
        environment,
        http_client=http_client,
        wall_clock=lambda: SERVER_TIME_MS / 1_000,
        monotonic_clock=lambda: 10.0,
    )
    return (
        _build_gate_trading_client_fixture(
            transport,
            environment=environment,
            purpose=purpose,
            allowed_contracts=("BTC_USDT",),
            page_size=page_size,
            max_pages=max_pages,
            max_items=max_items,
            api_connection_id=api_connection_id,
            account_identity=account_identity,
            repository=repository,
        ),
        http_client,
    )


@pytest.mark.asyncio
async def test_snapshot_reads_every_settle_page_and_validates_contract():
    requests: list[tuple[str, dict[str, list[str]]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        query = _request_query(request)
        requests.append((request.url.path, query))
        path = request.url.path
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            offset = int(query["offset"][0])
            pages = {
                0: [_position("BTC_USDT", "dual_long"), _position("BTC_USDT", "dual_short")],
                2: [_position("ETH_USDT", "dual_long")],
            }
            return httpx.Response(200, json=pages.get(offset, []))
        if path.endswith("/futures/usdt/orders"):
            assert query["status"] == ["open"]
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/price_orders"):
            assert query["status"] == ["open"]
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(handler)
    try:
        snapshot = await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()

    assert snapshot.account.position_mode == "dual"
    assert [position.contract for position in snapshot.positions] == [
        "BTC_USDT",
        "BTC_USDT",
        "ETH_USDT",
    ]
    assert snapshot.ordinary_orders == ()
    assert snapshot.price_orders == ()
    assert snapshot.contract.enable_decimal is False
    position_queries = [
        query for path, query in requests if path.endswith("/positions")
    ]
    assert position_queries == [
        {"limit": ["2"], "offset": ["0"]},
        {"limit": ["2"], "offset": ["2"]},
    ]


@pytest.mark.asyncio
async def test_snapshot_fails_closed_when_any_settle_list_is_truncated():
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(
                200,
                json=[
                    _position("BTC_USDT", "dual_long"),
                    _position("BTC_USDT", "dual_short"),
                ],
            )
        raise AssertionError(f"pagination must stop before {request.url}")

    client, http_client = await _client(handler, max_pages=2, max_items=4)
    try:
        with pytest.raises(GatePaginationTruncated, match="positions"):
            await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ("positions", "ordinary", "price"))
async def test_paginated_account_lists_reject_cross_page_duplicate_identities(kind):
    def handler(request: httpx.Request) -> httpx.Response:
        offset = int(_request_query(request)["offset"][0])
        if kind == "positions":
            first = [
                _position("BTC_USDT", "dual_long"),
                _position("BTC_USDT", "dual_short"),
            ]
            duplicate = [_position("BTC_USDT", "dual_long")]
        elif kind == "ordinary":
            first = [
                {"id": "1", "contract": "BTC_USDT", "status": "open"},
                {"id": "2", "contract": "BTC_USDT", "status": "open"},
            ]
            duplicate = [first[0]]
        else:
            first = [
                {
                    "id": "1",
                    "initial": {"contract": "BTC_USDT"},
                    "status": "open",
                },
                {
                    "id": "2",
                    "initial": {"contract": "BTC_USDT"},
                    "status": "open",
                },
            ]
            duplicate = [first[0]]
        return httpx.Response(200, json=first if offset == 0 else duplicate)

    client, http_client = await _client(handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="duplicate"):
            if kind == "positions":
                await client.list_positions()
            elif kind == "ordinary":
                await client.list_open_orders()
            else:
                await client.list_open_price_orders()
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_pagination_rejects_repeated_nonempty_page_fingerprint():
    repeated = [
        {"id": "1", "contract": "BTC_USDT", "status": "open"},
        {"id": "2", "contract": "BTC_USDT", "status": "open"},
    ]

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=repeated)

    client, http_client = await _client(handler)
    try:
        with pytest.raises(GatePaginationTruncated, match="repeated"):
            await client.list_open_orders()
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("settle", ["btc", "USDT", "", None])
async def test_client_rejects_every_noncanonical_settle_without_network(settle):
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"network must not be reached: {request.url}")

    client, http_client = await _client(handler)
    try:
        with pytest.raises(ValueError, match="settle"):
            await client.snapshot(settle, "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_client_rejects_contract_outside_connection_allowlist_without_network():
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"network must not be reached: {request.url}")

    client, http_client = await _client(handler)
    try:
        with pytest.raises(GatePreflightBlocked, match="allowlist"):
            await client.snapshot("usdt", "ETH_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_snapshot_rejects_unknown_position_shape_instead_of_treating_it_as_empty():
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            position = _position("BTC_USDT", "dual_long")
            position.pop("size")
            return httpx.Response(200, json=[position])
        raise AssertionError(f"validation must stop before {request.url}")

    client, http_client = await _client(handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="position size"):
            await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


def test_position_size_accepts_gate_integer_json_and_canonical_signed_string():
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_long", size=0)
    ).size == Decimal("0")
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_short", size=7)
    ).size == Decimal("7")
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_long", size=-7)
    ).size == Decimal("-7")
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_long", size="-9440")
    ).size == Decimal("-9440")
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_short", size="9223372036854775807")
    ).size == Decimal("9223372036854775807")
    assert GateTradingClient._parse_position(
        _position("BTC_USDT", "dual_short", size="-9223372036854775808")
    ).size == Decimal("-9223372036854775808")
    for invalid in (
        True,
        1.0,
        "+1",
        "01",
        "-0",
        "1.0",
        "9223372036854775808",
        "-9223372036854775809",
    ):
        position = _position("BTC_USDT", "dual_long")
        position["size"] = invalid
        with pytest.raises(GateTradingProtocolError, match="position size"):
            GateTradingClient._parse_position(position)


def test_position_parser_preserves_optional_audit_values_without_float_conversion():
    position = _position("BTC_USDT", "dual_long", size="7")
    position.update(
        {
            "entry_price": "132.123456789012345678",
            "mark_price": "133.5",
            "margin": "4.25",
            "unrealised_pnl": "-0.125",
            "liq_price": "71.75",
        }
    )

    parsed = GateTradingClient._parse_position(position)

    assert parsed.entry_price == Decimal("132.123456789012345678")
    assert parsed.mark_price == Decimal("133.5")
    assert parsed.margin == Decimal("4.25")
    assert parsed.unrealized_pnl == Decimal("-0.125")
    assert parsed.liquidation_price == Decimal("71.75")


def test_target_leverage_accepts_exact_integer_decimal_encodings_and_canonicalizes():
    for value in (Decimal("20"), Decimal("20.00000000"), Decimal("2E+1")):
        normalized = _target_leverage(value)
        assert normalized == Decimal("20")
        assert str(normalized) == "20"


@pytest.mark.parametrize(
    "value",
    (Decimal("20.1"), Decimal("0"), Decimal("101"), 20.0),
)
def test_target_leverage_rejects_fractional_out_of_bounds_or_binary_float(value):
    with pytest.raises(ValueError, match="target_leverage"):
        _target_leverage(value)


def test_gate_client_identity_metadata_and_transport_are_immutable():
    assert not hasattr(gate_trading_module, "_GATE_CLIENT_CONSTRUCTION_TOKEN")
    assert not {
        name
        for name in vars(gate_trading_module)
        if "construction" in name.lower()
    }
    with pytest.raises(TypeError, match="controlled factory"):
        GateTradingClient(
            object(),
            environment="testnet",
            purpose="trading",
            allowed_contracts=("BTC_USDT",),
        )
    client = _build_gate_trading_client_fixture(
        object(),
        environment="testnet",
        purpose="trading",
        allowed_contracts=("BTC_USDT",),
    )
    for name, value in (
        ("environment", "live"),
        ("purpose", "read_only"),
        ("api_connection_id", 99),
        ("_binding", object()),
        ("_transport", object()),
    ):
        with pytest.raises(AttributeError):
            setattr(client, name, value)


@pytest.mark.asyncio
async def test_controlled_factory_derives_binding_and_signer_from_verified_connection(
    tmp_path,
):
    database = Database(f"sqlite:///{tmp_path / 'factory.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    repository = ExecutionRepository(database)
    api_key = "persisted-fixture-key"
    api_secret = "persisted-fixture-secret"
    identity = gate_account_identity_hash(secret_box, "12345")
    with database.session() as session:
        connection = ApiConnection(
            name="factory-testnet",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="PERS••••KEY",
            api_key_encrypted=secret_box.encrypt(api_key),
            api_secret_encrypted=secret_box.encrypt(api_secret),
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id
    seen_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        seen_keys.append(request.headers["KEY"])
        return httpx.Response(200, json=_account())

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = build_gate_trading_client(
        repository,
        secret_box,
        connection_id,
        http_client=http_client,
    )
    try:
        await client.get_account()
    finally:
        await http_client.aclose()
    assert client.environment == "testnet"
    assert client.purpose == "trading"
    assert client.api_connection_id == connection_id
    assert client.account_identity == identity
    assert client.allowed_contracts == ("BTC_USDT",)
    assert seen_keys == [api_key]


def test_preflight_rejects_forged_dispatch_authorizer():
    class ForgedRepository:
        def authorize_account_action_dispatch(self, *_args, **_kwargs):
            raise AssertionError("must not be trusted")

    client = _build_gate_trading_client_fixture(
        object(),
        environment="testnet",
        purpose="trading",
        allowed_contracts=("BTC_USDT",),
    )
    with pytest.raises(ValueError, match="ExecutionRepository"):
        GateTradingPreflight(client, ForgedRepository())


def test_decimal_fixture_uses_exact_values_not_binary_floats():
    assert _position("BTC_USDT", "dual_long")["lever"] == str(Decimal("20"))


def _preflight_handler(
    *,
    account: dict[str, object] | None = None,
    positions: list[dict[str, object]] | None = None,
    ordinary_orders: list[dict[str, object]] | None = None,
    price_orders: list[dict[str, object]] | None = None,
    contract: dict[str, object] | None = None,
):
    account = _account() if account is None else account
    positions = (
        [
            _position("BTC_USDT", "dual_long"),
            _position("BTC_USDT", "dual_short"),
        ]
        if positions is None
        else positions
    )
    ordinary_orders = [] if ordinary_orders is None else ordinary_orders
    price_orders = [] if price_orders is None else price_orders
    contract = _contract() if contract is None else contract

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        query = _request_query(request)
        offset = int(query.get("offset", ["0"])[0])
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=account)
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(200, json=positions[offset : offset + 2])
        if path.endswith("/futures/usdt/orders"):
            return httpx.Response(200, json=ordinary_orders[offset : offset + 2])
        if path.endswith("/futures/usdt/price_orders"):
            return httpx.Response(200, json=price_orders[offset : offset + 2])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=contract)
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


@pytest.mark.asyncio
async def test_startup_preflight_accepts_only_empty_classic_dual_cross_pair():
    client, http_client = await _client(_preflight_handler())
    try:
        snapshot = GateTradingPreflight.validate_startup_snapshot(
            await client.snapshot("usdt", "BTC_USDT"),
            target_leverage=Decimal("20"),
        )
    finally:
        await http_client.aclose()

    assert snapshot.account.position_mode == "dual"
    assert {position.mode for position in snapshot.positions} == {
        "dual_long",
        "dual_short",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"account": {**_account(), "margin_mode": 1}}, "Classic"),
        ({"account": _account(position_mode="single")}, "dual"),
        ({"account": {**_account(), "enable_credit": True}}, "credit"),
        ({"contract": _contract(status="delisting")}, "trading"),
        ({"contract": _contract(enable_decimal=True)}, "decimal"),
        (
            {
                "positions": [
                    _position("BTC_USDT", "dual_long", size="1"),
                    _position("BTC_USDT", "dual_short"),
                ]
            },
            "position",
        ),
        (
            {
                "ordinary_orders": [
                    {"id": "12", "contract": "ETH_USDT", "status": "open"}
                ]
            },
            "ordinary",
        ),
        (
            {
                "price_orders": [
                    {
                        "id": "13",
                        "initial": {"contract": "ETH_USDT"},
                        "status": "open",
                    }
                ]
            },
            "price",
        ),
    ],
)
async def test_startup_preflight_blocks_every_unsupported_or_nonempty_state(
    overrides, message
):
    client, http_client = await _client(_preflight_handler(**overrides))
    try:
        with pytest.raises(GatePreflightBlocked, match=message):
            GateTradingPreflight.validate_startup_snapshot(
                await client.snapshot("usdt", "BTC_USDT"),
                target_leverage=Decimal("20"),
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("pos_margin_mode", "isolated"),
        ("leverage", "1"),
        ("cross_leverage_limit", "19"),
        ("lever", "21"),
    ],
)
async def test_startup_preflight_cross_checks_every_dual_cross_leverage_field(
    field, value
):
    long_position = _position("BTC_USDT", "dual_long")
    long_position[field] = value
    positions = [long_position, _position("BTC_USDT", "dual_short")]
    client, http_client = await _client(_preflight_handler(positions=positions))
    try:
        with pytest.raises(GatePreflightBlocked, match="leverage|cross"):
            GateTradingPreflight.validate_startup_snapshot(
                await client.snapshot("usdt", "BTC_USDT"),
                target_leverage=Decimal("20"),
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("positions", [[], [_position("BTC_USDT", "dual_long")]])
async def test_startup_preflight_requires_exactly_one_long_and_short_position_view(
    positions
):
    client, http_client = await _client(_preflight_handler(positions=positions))
    try:
        with pytest.raises(GatePreflightBlocked, match="dual position pair"):
            GateTradingPreflight.validate_startup_snapshot(
                await client.snapshot("usdt", "BTC_USDT"),
                target_leverage=Decimal("20"),
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_price_order_preflight_uses_official_nested_initial_contract_shape():
    official = {
        "id": "19",
        "status": "open",
        "initial": {"contract": "BTC_USDT"},
    }
    client, http_client = await _client(
        _preflight_handler(price_orders=[official])
    )
    try:
        snapshot = await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()
    assert snapshot.price_orders[0].contract == "BTC_USDT"

    legacy_shape = {"id": "19", "status": "open", "contract": "BTC_USDT"}
    client, http_client = await _client(
        _preflight_handler(price_orders=[legacy_shape])
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="price order identity"):
            await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("truncated_list", ["positions", "ordinary", "price"])
async def test_each_account_wide_list_has_an_independent_fail_closed_page_bound(
    truncated_list,
):
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            payload = (
                [_position("BTC_USDT", "dual_long"), _position("BTC_USDT", "dual_short")]
                if truncated_list == "positions"
                else []
            )
            return httpx.Response(200, json=payload)
        if path.endswith("/futures/usdt/orders"):
            payload = (
                [
                    {"id": "21", "contract": "BTC_USDT", "status": "open"},
                    {"id": "22", "contract": "ETH_USDT", "status": "open"},
                ]
                if truncated_list == "ordinary"
                else []
            )
            return httpx.Response(200, json=payload)
        if path.endswith("/futures/usdt/price_orders"):
            payload = (
                [
                    {
                        "id": "31",
                        "initial": {"contract": "BTC_USDT"},
                        "status": "open",
                    },
                    {
                        "id": "32",
                        "initial": {"contract": "ETH_USDT"},
                        "status": "open",
                    },
                ]
                if truncated_list == "price"
                else []
            )
            return httpx.Response(200, json=payload)
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(handler, max_pages=2, max_items=4)
    try:
        with pytest.raises(GatePaginationTruncated, match=truncated_list):
            await client.snapshot("usdt", "BTC_USDT")
    finally:
        await http_client.aclose()


@pytest.fixture
def dispatch_setup(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'preflight.db'}")
    database.migrate()
    now = datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc)
    repository = ExecutionRepository(database, clock=lambda: now)
    identity = gate_account_identity_hash(
        SecretBox(Fernet.generate_key().decode()), "12345"
    )
    with database.session() as session:
        connection = ApiConnection(
            name="gate-preflight-testnet",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="FIXT••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id
    return database, repository, connection_id, identity


def _dispatch_action(
    repository, connection_id, identity, *, kind, key, holder, payload
):
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", holder, 30
    )
    action = repository.prepare_account_action(
        connection_id, "usdt", "BTC_USDT", kind, key, payload
    )
    return repository.begin_account_action_dispatch(
        action.id, holder, expected_version=action.version
    )


def test_account_dispatch_capabilities_are_opaque_and_generic_transition_cannot_issue_them(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "opaque-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "opaque-mode",
        {"position_mode": "dual"},
    )
    with pytest.raises(StateConflict, match="begin_account_action_dispatch"):
        repository.transition_account_action(
            action.id, "dispatching", expected_version=action.version
        )
    for capability_type in (
        AccountActionDispatchPermit,
        ConsumedAccountActionDispatch,
        ValidatedPreflightProof,
    ):
        with pytest.raises(TypeError):
            capability_type(object(), "forged")


def test_begin_account_dispatch_is_one_shot_and_dispatching_state_cannot_reissue(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "one-shot-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "one-shot-mode",
        {"position_mode": "dual"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "one-shot-worker", expected_version=action.version
    )
    assert isinstance(permit, AccountActionDispatchPermit)
    with pytest.raises(StateConflict, match="prepared"):
        repository.begin_account_action_dispatch(
            action.id, "one-shot-worker", expected_version=action.version + 1
        )


def test_exact_holder_can_renew_contract_lease_during_protected_recovery(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "recovery-worker", 30
    )
    with database.session() as session:
        strategy = StrategyConfig(
            name="protected-recovery",
            api_connection_id=connection_id,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        session.add(
            StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection_id,
                environment="testnet",
                source_namespace=execution_source_namespace(
                    "testnet", identity, "usdt"
                ),
                settle="usdt",
                contract="BTC_USDT",
                config_snapshot_json='{"leverage":"20","settle":"usdt","symbol":"BTC_USDT"}',
                status="error",
                started_at=datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc),
                created_at=datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc),
                updated_at=datetime(2026, 8, 8, 8, 0, tzinfo=timezone.utc),
            )
        )
        session.commit()

    assert repository.renew_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "recovery-worker", 30
    )
    assert not repository.renew_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "different-worker", 30
    )


def test_equivalent_account_action_is_unique_across_keys_and_connections(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "semantic-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_leverage",
        "semantic-first-key",
        {"leverage": "0", "cross_leverage_limit": "20"},
    )
    with pytest.raises(StateConflict, match="unresolved"):
        repository.prepare_account_action(
            connection_id,
            "usdt",
            "BTC_USDT",
            "set_leverage",
            "semantic-second-key",
            {"leverage": "0", "cross_leverage_limit": "20"},
        )
    repository.begin_account_action_dispatch(
        action.id, "semantic-worker", expected_version=action.version
    )
    with database.session() as session:
        second_connection = ApiConnection(
            name="same-account-second-key",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="SECOND••••KEY",
            api_key_encrypted="encrypted-second-key",
            api_secret_encrypted="encrypted-second-secret",
            status="valid",
        )
        session.add(second_connection)
        session.commit()
        second_connection_id = second_connection.id
    with pytest.raises(StateConflict, match="unresolved"):
        repository.prepare_account_action(
            second_connection_id,
            "usdt",
            "BTC_USDT",
            "set_leverage",
            "semantic-other-connection",
            {"leverage": "0", "cross_leverage_limit": "20"},
        )


def test_repository_cannot_complete_preflight_without_validated_gate_attestation(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "no-io-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "no-gate-validation",
        {"target_leverage": "20"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "no-io-worker", expected_version=action.version
    )
    with pytest.raises(StateConflict, match="attestation"):
        repository._complete_validated_preflight(
            permit,
            attestation=object(),
            expected_payload={"target_leverage": "20"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
            lease_ttl_seconds=30,
        )
    for name in (
        "_VALIDATED_SNAPSHOT_ATTESTATION_TOKEN",
        "_VALIDATED_ATTESTATION_LOCK",
        "_VALIDATED_ATTESTATIONS",
        "_claim_registered_attestation",
        "_register_validated_attestation",
        "_issue_validated_attestation",
        "StartupAttestationBinding",
        "ReconcileAttestationBinding",
    ):
        assert not hasattr(gate_trading_module, name)
    assert not {
        name
        for name in vars(gate_trading_module)
        if any(
            marker in name.lower()
            for marker in ("attestation_token", "issued", "issue", "register", "registry")
        )
    }
    with pytest.raises(TypeError, match="opaque"):
        gate_trading_module.ValidatedGateStartupSnapshotAttestation()
    with pytest.raises(TypeError, match="opaque"):
        gate_trading_module.ValidatedGateReconcileAttestation()
    forged = object.__new__(
        gate_trading_module.ValidatedGateStartupSnapshotAttestation
    )
    with pytest.raises(StateConflict, match="not issued"):
        repository._complete_validated_preflight(
            permit,
            attestation=forged,
            expected_payload={"target_leverage": "20"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
            lease_ttl_seconds=30,
        )
    with pytest.raises(StateConflict, match="preflight proof"):
        repository.create_run_after_preflight(
            1,
            connection_id,
            action.id,
            "no-io-worker",
            {},
            proof=object(),
        )


def test_dispatch_permit_is_consumed_before_write_and_renews_the_same_holder_lease(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "consume-worker", 5
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "consume-mode",
        {"position_mode": "dual"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "consume-worker", expected_version=action.version
    )
    consumed = repository.consume_account_action_dispatch(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
        expected_contract="BTC_USDT",
        lease_ttl_seconds=30,
    )
    assert isinstance(consumed, ConsumedAccountActionDispatch)
    with database.session() as session:
        lease = session.scalar(
            select(AccountContractExecutionLease).where(
                AccountContractExecutionLease.account_identity == identity,
                AccountContractExecutionLease.contract == "BTC_USDT",
            )
        )
        assert lease.expires_at == datetime(
            2026, 8, 8, 8, 0, 30, tzinfo=timezone.utc
        )
    with pytest.raises(StateConflict, match="permit"):
        repository.consume_account_action_dispatch(
            permit,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
            lease_ttl_seconds=30,
        )
    repository.claim_consumed_account_dispatch(
        consumed,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
        expected_contract="BTC_USDT",
    )
    with pytest.raises(StateConflict, match="unavailable"):
        repository.claim_consumed_account_dispatch(
            consumed,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
        )


def test_consumed_dispatch_claim_is_atomic_and_drops_all_strong_registry_refs(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="concurrent-consumed-claim",
        holder="concurrent-claim-worker",
        payload={"position_mode": "dual"},
    )
    consumed = repository.consume_account_action_dispatch(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
        expected_contract="BTC_USDT",
        lease_ttl_seconds=30,
    )
    barrier = Barrier(2)

    def claim() -> str:
        barrier.wait()
        try:
            repository.claim_consumed_account_dispatch(
                consumed,
                expected_kind="set_position_mode",
                expected_payload={"position_mode": "dual"},
                expected_api_connection_id=connection_id,
                expected_account_identity=identity,
                expected_contract="BTC_USDT",
            )
        except StateConflict:
            return "rejected"
        return "claimed"

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(lambda _index: claim(), range(2)))
    assert sorted(outcomes) == ["claimed", "rejected"]
    assert len(repository._consumed_dispatches) == 0


def test_failed_consumed_dispatch_binding_is_fail_closed_and_removed(dispatch_setup):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="failed-consumed-binding",
        holder="failed-binding-worker",
        payload={"position_mode": "dual"},
    )
    consumed = repository.consume_account_action_dispatch(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
        expected_contract="BTC_USDT",
        lease_ttl_seconds=30,
    )
    with pytest.raises(StateConflict, match="binding"):
        repository.claim_consumed_account_dispatch(
            consumed,
            expected_kind="set_leverage",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
        )
    assert len(repository._consumed_dispatches) == 0
    with pytest.raises(StateConflict, match="unavailable"):
        repository.claim_consumed_account_dispatch(
            consumed,
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
        )


def test_abandoned_dispatch_capabilities_do_not_remain_strongly_registered(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="abandoned-permit",
        holder="abandoned-permit-worker",
        payload={"position_mode": "dual"},
    )
    permit_ref = weakref.ref(permit)
    assert len(repository._dispatch_permits) == 1
    del permit
    gc.collect()
    assert permit_ref() is None
    assert len(repository._dispatch_permits) == 0


def test_abandoned_consumed_capability_does_not_remain_strongly_registered(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="abandoned-consumed",
        holder="abandoned-consumed-worker",
        payload={"position_mode": "dual"},
    )
    consumed = repository.consume_account_action_dispatch(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
        expected_contract="BTC_USDT",
        lease_ttl_seconds=30,
    )
    consumed_ref = weakref.ref(consumed)
    assert len(repository._consumed_dispatches) == 1
    del consumed
    gc.collect()
    assert consumed_ref() is None
    assert len(repository._consumed_dispatches) == 0


@pytest.mark.asyncio
async def test_failed_repository_completion_consumes_issued_attestation(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="failed-attestation-completion",
        holder="failed-attestation-worker",
        payload={"target_leverage": "20"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="preflight",
        expected_payload={"target_leverage": "20"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    base_handler = _preflight_handler()
    action_changed = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal action_changed
        response = base_handler(request)
        if (
            request.url.path.endswith("/futures/usdt/contracts/BTC_USDT")
            and not action_changed
        ):
            repository.transition_account_action(
                binding.action_id,
                "failed",
                expected_version=binding.action_version,
            )
            action_changed = True
        return response

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    original = repository._complete_validated_preflight
    captured: list[object] = []

    def fail_after_attestation_issue(
        permit_arg,
        *,
        attestation,
        **kwargs,
    ):
        captured.append(attestation)
        return original(permit_arg, attestation=attestation, **kwargs)

    repository._complete_validated_preflight = fail_after_attestation_issue
    try:
        with pytest.raises(StateConflict, match="changed before Gate I/O"):
            await GateTradingPreflight(client, repository).inspect_startup(
                permit, target_leverage=Decimal("20")
            )
    finally:
        repository._complete_validated_preflight = original
        await http_client.aclose()
    assert len(captured) == 1
    with pytest.raises(StateConflict, match="not issued|consumed"):
        original(
            permit,
            attestation=captured[0],
            expected_payload={"target_leverage": "20"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
            lease_ttl_seconds=30,
        )


@pytest.mark.asyncio
async def test_failed_reconcile_confirmation_consumes_issued_attestation(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="failed-reconcile-attestation",
        holder="failed-reconcile-worker",
        payload={"position_mode": "dual"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    original = repository.confirm_reconciled_account_action
    captured: list[object] = []

    def fail_after_attestation_issue(
        action_id,
        *,
        attestation,
        **kwargs,
    ):
        captured.append(attestation)
        kwargs["expected_api_connection_id"] = connection_id + 1
        return original(action_id, attestation=attestation, **kwargs)

    repository.confirm_reconciled_account_action = fail_after_attestation_issue
    try:
        with pytest.raises(StateConflict, match="binding"):
            await GateTradingPreflight(client, repository).reconcile_position_mode(
                binding.action_id
            )
    finally:
        repository.confirm_reconciled_account_action = original
        await http_client.aclose()
    assert len(captured) == 1
    with pytest.raises(StateConflict, match="not issued|consumed"):
        original(
            binding.action_id,
            attestation=captured[0],
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
        )


@pytest.mark.asyncio
async def test_abandoned_preflight_proof_does_not_remain_strongly_registered(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="abandoned-preflight-proof",
        holder="abandoned-proof-worker",
        payload={"target_leverage": "20"},
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        proof = await GateTradingPreflight(client, repository).inspect_startup(
            permit, target_leverage=Decimal("20")
        )
    finally:
        await http_client.aclose()
    proof_ref = weakref.ref(proof)
    assert len(repository._preflight_proofs) == 1
    del proof
    gc.collect()
    assert proof_ref() is None
    assert len(repository._preflight_proofs) == 0


@pytest.mark.asyncio
async def test_startup_attestation_claim_returns_named_binding(dispatch_setup):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="named-startup-attestation",
        holder="named-startup-worker",
        payload={"target_leverage": "20"},
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    claimed: list[object] = []
    original = repository._complete_validated_preflight

    def inspect_named_binding(permit_arg, *, attestation, **_kwargs):
        claimed.append(attestation._claim_for_repository(repository=repository))
        raise RuntimeError("stop after binding inspection")

    repository._complete_validated_preflight = inspect_named_binding
    try:
        with pytest.raises(RuntimeError, match="binding inspection"):
            await GateTradingPreflight(client, repository).inspect_startup(
                permit, target_leverage=Decimal("20")
            )
    finally:
        repository._complete_validated_preflight = original
        await http_client.aclose()
    assert len(claimed) == 1
    binding = claimed[0]
    assert not isinstance(binding, tuple)
    assert binding.permit is permit
    assert binding.api_connection_id == connection_id
    assert binding.account_identity == identity
    assert binding.contract == "BTC_USDT"
    assert binding.target_leverage == "20"


@pytest.mark.asyncio
async def test_abandoned_startup_attestation_is_removed_by_gc(dispatch_setup):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="abandoned-startup-attestation",
        holder="abandoned-startup-attestation-worker",
        payload={"target_leverage": "20"},
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    captured: list[object] = []
    original = repository._complete_validated_preflight

    def abandon(_permit, *, attestation, **_kwargs):
        captured.append(attestation)
        raise RuntimeError("abandon startup attestation")

    repository._complete_validated_preflight = abandon
    try:
        with pytest.raises(RuntimeError, match="abandon startup"):
            await GateTradingPreflight(client, repository).inspect_startup(
                permit, target_leverage=Decimal("20")
            )
    finally:
        repository._complete_validated_preflight = original
        await http_client.aclose()
    attestation = captured.pop()
    attestation_ref = weakref.ref(attestation)
    del attestation
    gc.collect()
    assert attestation_ref() is None


@pytest.mark.asyncio
async def test_abandoned_reconcile_attestation_is_removed_by_gc(dispatch_setup):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="abandoned-reconcile-attestation",
        holder="abandoned-reconcile-attestation-worker",
        payload={"position_mode": "dual"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    captured: list[object] = []
    original = repository.confirm_reconciled_account_action

    def abandon(_action_id, *, attestation, **_kwargs):
        captured.append(attestation)
        raise RuntimeError("abandon reconcile attestation")

    repository.confirm_reconciled_account_action = abandon
    try:
        with pytest.raises(RuntimeError, match="abandon reconcile"):
            await GateTradingPreflight(client, repository).reconcile_position_mode(
                binding.action_id
            )
    finally:
        repository.confirm_reconciled_account_action = original
        await http_client.aclose()
    attestation = captured.pop()
    attestation_ref = weakref.ref(attestation)
    del attestation
    gc.collect()
    assert attestation_ref() is None


@pytest.mark.asyncio
async def test_startup_attestation_is_consumed_before_transaction_failure(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="startup-transaction-failure",
        holder="startup-transaction-failure-worker",
        payload={"target_leverage": "20"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="preflight",
        expected_payload={"target_leverage": "20"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    captured: list[object] = []
    original_completion = repository._complete_validated_preflight
    original_transaction = repository._transaction

    def capture(permit_arg, *, attestation, **kwargs):
        captured.append(attestation)
        return original_completion(permit_arg, attestation=attestation, **kwargs)

    @contextmanager
    def fail_transaction(*, immediate=True):
        del immediate
        raise RuntimeError("injected repository transaction failure")
        yield

    repository._complete_validated_preflight = capture
    repository._transaction = fail_transaction
    try:
        with pytest.raises(RuntimeError, match="transaction failure"):
            await GateTradingPreflight(client, repository).inspect_startup(
                permit, target_leverage=Decimal("20")
            )
    finally:
        repository._transaction = original_transaction
        repository._complete_validated_preflight = original_completion
        await http_client.aclose()
    with database.session() as session:
        assert session.get(AccountActionJournal, binding.action_id).status == "dispatching"
    with pytest.raises(StateConflict, match="not issued|consumed"):
        original_completion(
            permit,
            attestation=captured[0],
            expected_payload={"target_leverage": "20"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
            lease_ttl_seconds=30,
        )


@pytest.mark.asyncio
async def test_reconcile_attestation_is_consumed_before_transaction_failure(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="reconcile-transaction-failure",
        holder="reconcile-transaction-failure-worker",
        payload={"position_mode": "dual"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    captured: list[object] = []
    original_confirmation = repository.confirm_reconciled_account_action
    original_transaction = repository._transaction

    def capture(action_id, *, attestation, **kwargs):
        captured.append(attestation)
        repository._transaction = fail_transaction
        try:
            return original_confirmation(action_id, attestation=attestation, **kwargs)
        finally:
            repository._transaction = original_transaction

    @contextmanager
    def fail_transaction(*, immediate=True):
        del immediate
        raise RuntimeError("injected repository transaction failure")
        yield

    repository.confirm_reconciled_account_action = capture
    try:
        with pytest.raises(RuntimeError, match="transaction failure"):
            await GateTradingPreflight(client, repository).reconcile_position_mode(
                binding.action_id
            )
    finally:
        repository._transaction = original_transaction
        repository.confirm_reconciled_account_action = original_confirmation
        await http_client.aclose()
    with database.session() as session:
        assert session.get(AccountActionJournal, binding.action_id).status == "dispatching"
    with pytest.raises(StateConflict, match="not issued|consumed"):
        original_confirmation(
            binding.action_id,
            attestation=captured[0],
            expected_kind="set_position_mode",
            expected_payload={"position_mode": "dual"},
            expected_api_connection_id=connection_id,
            expected_account_identity=identity,
            expected_contract="BTC_USDT",
        )


def test_dispatch_permit_dies_after_lease_holder_aba_before_consumption(
    dispatch_setup,
):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "old-worker", 5
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_leverage",
        "lease-toctou",
        {"leverage": "0", "cross_leverage_limit": "20"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "old-worker", expected_version=action.version
    )
    with database.session() as session:
        lease = session.scalar(select(AccountContractExecutionLease))
        lease.holder_id = "new-worker"
        lease.version += 1
        session.flush()
        lease.holder_id = "old-worker"
        lease.heartbeat_at = datetime(2026, 8, 8, 8, 0, 10, tzinfo=timezone.utc)
        lease.expires_at = datetime(2026, 8, 8, 8, 1, 10, tzinfo=timezone.utc)
        lease.version += 1
        session.commit()
    kwargs = {
        "expected_kind": "set_leverage",
        "expected_payload": {"leverage": "0", "cross_leverage_limit": "20"},
        "expected_api_connection_id": connection_id,
        "expected_account_identity": identity,
        "expected_contract": "BTC_USDT",
        "lease_ttl_seconds": 30,
    }
    with pytest.raises(StateConflict, match="lease.*version|lease.*epoch"):
        repository.consume_account_action_dispatch(permit, **kwargs)
    with pytest.raises(StateConflict, match="permit"):
        repository.consume_account_action_dispatch(permit, **kwargs)


def test_begin_dispatch_requires_journal_and_active_contract_lease(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "mode-without-lease",
        {"position_mode": "dual"},
    )
    with pytest.raises(StateConflict, match="lease"):
        repository.begin_account_action_dispatch(
            action.id, "mode-worker", expected_version=action.version
        )

    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "mode-worker", 30
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "mode-worker", expected_version=action.version
    )
    assert isinstance(permit, AccountActionDispatchPermit)


@pytest.mark.asyncio
async def test_position_mode_write_uses_exact_official_query_after_full_empty_check(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="set-dual-mode",
        holder="mode-worker",
        payload={"position_mode": "dual"},
    )
    calls: list[tuple[str, str, bytes]] = []
    account_reads = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal account_reads
        calls.append((request.method, str(request.url), request.content))
        path = request.url.path
        query = _request_query(request)
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        if path.endswith("/futures/usdt/accounts"):
            account_reads += 1
            return httpx.Response(
                200,
                json=_account(position_mode="single" if account_reads == 1 else "dual"),
            )
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/orders"):
            assert query["status"] == ["open"]
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/price_orders"):
            assert query["status"] == ["open"]
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        if path.endswith("/futures/usdt/set_position_mode"):
            assert request.method == "POST"
            assert query == {"position_mode": ["dual"]}
            assert request.content == b""
            return httpx.Response(200, json=_account())
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        result = await GateTradingPreflight(client, repository).ensure_dual_mode(permit)
    finally:
        await http_client.aclose()

    assert result.account.position_mode == "dual"
    assert sum("/set_position_mode?" in path for _, path, _ in calls) == 1


@pytest.mark.asyncio
async def test_mode_postcheck_rejects_single_position_shape_after_dual_account(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="mode-single-position-postcheck",
        holder="mode-postcheck-worker",
        payload={"position_mode": "dual"},
    )
    account_reads = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal account_reads
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        if path.endswith("/futures/usdt/accounts"):
            account_reads += 1
            return httpx.Response(
                200,
                json=_account(position_mode="single" if account_reads == 1 else "dual"),
            )
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(
                200,
                json=[] if account_reads == 1 else [_position("BTC_USDT", "single")],
            )
        if path.endswith("/futures/usdt/orders") or path.endswith(
            "/futures/usdt/price_orders"
        ):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        if path.endswith("/futures/usdt/set_position_mode"):
            return httpx.Response(200, json=_account())
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        with pytest.raises(GatePreflightBlocked, match="single"):
            await GateTradingPreflight(client, repository).ensure_dual_mode(permit)
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_low_level_mode_post_requires_one_unclaimed_consumed_capability(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        posts += 1
        return httpx.Response(200, json={})

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        with pytest.raises(StateConflict, match="capability"):
            await client._set_position_mode_dual("usdt", "BTC_USDT", object())
    finally:
        await http_client.aclose()
    assert posts == 0


@pytest.mark.asyncio
async def test_unknown_mode_write_outcome_consumes_permit_and_cannot_post_twice(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="unknown-mode-outcome",
        holder="unknown-worker",
        payload={"position_mode": "dual"},
    )
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account(position_mode="single"))
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        if path.endswith("/futures/usdt/set_position_mode"):
            posts += 1
            return httpx.Response(500, json={"label": "INTERNAL", "message": "unknown"})
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    preflight = GateTradingPreflight(client, repository)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await preflight.ensure_dual_mode(permit)
        with pytest.raises(StateConflict, match="permit"):
            await preflight.ensure_dual_mode(permit)
        with pytest.raises(StateConflict, match="unresolved"):
            repository.prepare_account_action(
                connection_id,
                "usdt",
                "BTC_USDT",
                "set_position_mode",
                "unknown-mode-outcome-second-key",
                {"position_mode": "dual"},
            )
    finally:
        await http_client.aclose()
    assert posts == 1


@pytest.mark.asyncio
async def test_lease_replacement_after_snapshot_blocks_mode_post(dispatch_setup):
    database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="snapshot-to-consume-toctou",
        holder="old-snapshot-worker",
        payload={"position_mode": "dual"},
    )
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        path = request.url.path
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account(position_mode="single"))
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/price_orders"):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            with database.session() as session:
                lease = session.scalar(select(AccountContractExecutionLease))
                lease.holder_id = "replacement-worker"
                lease.version += 1
                session.commit()
            return httpx.Response(200, json=_contract())
        if request.method == "POST":
            posts += 1
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        with pytest.raises(StateConflict, match="lease"):
            await GateTradingPreflight(client, repository).ensure_dual_mode(permit)
    finally:
        await http_client.aclose()
    assert posts == 0


@pytest.mark.asyncio
async def test_query_only_mode_reconcile_confirms_only_exact_dual_snapshot(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="reconcile-mode",
        holder="reconcile-worker",
        payload={"position_mode": "dual"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_position_mode",
        expected_payload={"position_mode": "dual"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    posts = 0
    show_dual_pair = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts, show_dual_pair
        if request.method == "POST":
            posts += 1
        return _preflight_handler(
            positions=None if show_dual_pair else []
        )(request)

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        preflight = GateTradingPreflight(client, repository)
        empty_candidate = await preflight.reconcile_position_mode(binding.action_id)
        with _database.session() as session:
            unknown = session.get(AccountActionJournal, binding.action_id)
            assert unknown.status == "unknown"
            assert unknown.error_code == "gate_reconcile_mismatch"
        show_dual_pair = True
        candidate = await preflight.reconcile_position_mode(binding.action_id)
    finally:
        await http_client.aclose()
    assert empty_candidate.status == "unknown"
    assert "pair" in empty_candidate.reason
    assert candidate.status == "confirmed"
    assert candidate.snapshot.account.position_mode == "dual"
    assert posts == 0
    with _database.session() as session:
        confirmed = session.get(AccountActionJournal, binding.action_id)
        assert confirmed.status == "confirmed"
        assert confirmed.error_code is None
    next_action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "reconcile-mode-next-cycle",
        {"position_mode": "dual"},
    )
    assert next_action.status == "prepared"


@pytest.mark.asyncio
async def test_query_only_leverage_reconcile_returns_unknown_for_any_target_mismatch(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_leverage",
        key="reconcile-leverage",
        holder="reconcile-worker",
        payload={"leverage": "0", "cross_leverage_limit": "20"},
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_leverage",
        expected_payload={"leverage": "0", "cross_leverage_limit": "20"},
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    repository.transition_account_action(
        binding.action_id,
        "unknown",
        expected_version=binding.action_version,
        error_code="gate_write_unknown",
    )
    positions = [
        _position("BTC_USDT", "dual_long"),
        _position("BTC_USDT", "dual_short"),
    ]
    positions[0]["cross_leverage_limit"] = "19"
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        if request.method == "POST":
            posts += 1
        return _preflight_handler(positions=positions)(request)

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        preflight = GateTradingPreflight(
            client, repository
        )
        candidate = await preflight.reconcile_dual_cross_leverage(
            binding.action_id, target_leverage=Decimal("20.00000000")
        )
        repeated = await preflight.reconcile_dual_cross_leverage(
            binding.action_id, target_leverage=Decimal("20.00000000")
        )
    finally:
        await http_client.aclose()
    assert candidate.status == "unknown"
    assert repeated.status == "unknown"
    assert "leverage" in candidate.reason
    assert posts == 0
    with _database.session() as session:
        action = session.get(AccountActionJournal, binding.action_id)
        assert action.status == "unknown"
        assert action.error_code == "gate_write_unknown"
        assert action.version == binding.action_version + 1
    with pytest.raises(StateConflict, match="unresolved"):
        repository.prepare_account_action(
            connection_id,
            "usdt",
            "BTC_USDT",
            "set_leverage",
            "reconcile-leverage-second-key",
            {"leverage": "0", "cross_leverage_limit": "20"},
        )


@pytest.mark.asyncio
async def test_query_only_leverage_reconcile_reuses_bound_managed_position_scope(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    managed = frozenset({"SOXL_USDT"})
    payload = {
        "leverage": "0",
        "cross_leverage_limit": "20",
        "managed_position_contracts": "SOXL_USDT",
    }
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_leverage",
        key="reconcile-leverage-managed-scope",
        holder="reconcile-worker",
        payload=payload,
    )
    binding = repository.inspect_account_action_dispatch_permit(
        permit,
        expected_kind="set_leverage",
        expected_payload=payload,
        expected_api_connection_id=connection_id,
        expected_account_identity=identity,
    )
    repository.transition_account_action(
        binding.action_id,
        "unknown",
        expected_version=binding.action_version,
        error_code="gate_write_unknown",
    )
    positions = [
        _position("BTC_USDT", "dual_long"),
        _position("BTC_USDT", "dual_short"),
        _position("SOXL_USDT", "dual_long", size="12"),
        _position("SOXL_USDT", "dual_short", size="-7"),
    ]
    client, http_client = await _client(
        _preflight_handler(positions=positions),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        preflight = GateTradingPreflight(client, repository)
        assert (
            preflight.inspect_account_action_reconcile_status(
                binding.action_id,
                kind="set_leverage",
                target_leverage=Decimal("20"),
                managed_position_contracts=managed,
            )
            == "unknown"
        )
        candidate = await preflight.reconcile_dual_cross_leverage(
            binding.action_id,
            target_leverage=Decimal("20"),
            managed_position_contracts=managed,
        )
    finally:
        await http_client.aclose()

    assert candidate.status == "confirmed"
    with _database.session() as session:
        action = session.get(AccountActionJournal, binding.action_id)
        assert action.status == "confirmed"
        assert action.payload_json == (
            '{"cross_leverage_limit":"20","leverage":"0",'
            '"managed_position_contracts":"SOXL_USDT"}'
        )


@pytest.mark.asyncio
async def test_position_mode_never_writes_from_read_only_or_live_client(dispatch_setup):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="blocked-mode-write",
        holder="blocked-worker",
        payload={"position_mode": "dual"},
    )

    for purpose, environment, expected in (
        ("read_only", "testnet", GatePreflightBlocked),
        ("trading", "live", LiveTradingDisabled),
        ("read_only", "live", LiveTradingDisabled),
    ):
        def handler(request: httpx.Request) -> httpx.Response:
            raise AssertionError(f"network must not be reached: {request.url}")

        client, http_client = await _client(
            handler,
            purpose=purpose,
            environment=environment,
            api_connection_id=connection_id,
            account_identity=identity,
            repository=repository,
        )
        try:
            with pytest.raises(expected):
                await GateTradingPreflight(client, repository).ensure_dual_mode(permit)
        finally:
            await http_client.aclose()


def test_dispatch_permit_binds_exact_canonical_payload(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_position_mode",
        key="payload-bound-mode",
        holder="payload-worker",
        payload={"position_mode": "dual"},
    )
    for payload in (
        {"position_mode": "single"},
        {"position_mode": "dual", "unexpected": True},
        {},
    ):
        with pytest.raises(StateConflict, match="binding"):
            repository.inspect_account_action_dispatch_permit(
                permit,
                expected_kind="set_position_mode",
                expected_payload=payload,
                expected_api_connection_id=connection_id,
                expected_account_identity=identity,
            )


def test_begin_dispatch_rejects_protected_run(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "protected-worker", 30
    )
    prepared = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "still-prepared",
        {"position_mode": "dual"},
    )
    with _database.session() as session:
        strategy = StrategyConfig(
            name="protected-preflight-strategy",
            api_connection_id=connection_id,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.commit()
        session.add(
            StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection_id,
                environment="testnet",
                source_namespace=execution_source_namespace(
                    "testnet", identity, "usdt"
                ),
                settle="usdt",
                contract="BTC_USDT",
                status="running",
                desired_state="running",
                config_snapshot_json="{}",
            )
        )
        session.commit()
    with pytest.raises(StateConflict, match="protected"):
        repository.begin_account_action_dispatch(
            prepared.id, "protected-worker", expected_version=prepared.version
        )


@pytest.mark.asyncio
async def test_public_startup_preflight_requires_matching_durable_action(dispatch_setup):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "startup-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "authorized-startup",
        {"target_leverage": "20"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "startup-worker", expected_version=action.version
    )
    with database.session() as session:
        strategy = StrategyConfig(
            name="proof-required-strategy",
            api_connection_id=connection_id,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.commit()
        strategy_id = strategy.id
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        proof = await GateTradingPreflight(client, repository).inspect_startup(
            permit,
            target_leverage=Decimal("20"),
        )
    finally:
        await http_client.aclose()
    assert isinstance(proof, ValidatedPreflightProof)
    with database.session() as session:
        persisted = session.get(AccountActionJournal, action.id)
        assert persisted.status == "confirmed"
    run = repository.create_run_after_preflight(
        strategy_id,
        connection_id,
        action.id,
        "startup-worker",
        {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
        proof=proof,
    )
    assert run.status == "starting"
    with pytest.raises(StateConflict, match="proof"):
        repository.create_run_after_preflight(
            strategy_id,
            connection_id,
            action.id,
            "startup-worker",
            {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
            proof=proof,
        )


@pytest.mark.asyncio
async def test_preflight_target_must_match_strategy_and_config_snapshot(dispatch_setup):
    database, repository, connection_id, identity = dispatch_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "target-bind-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "target-bind-preflight",
        {"target_leverage": "20"},
    )
    permit = repository.begin_account_action_dispatch(
        action.id, "target-bind-worker", expected_version=action.version
    )
    with database.session() as session:
        strategy = StrategyConfig(
            name="mismatched-leverage-strategy",
            api_connection_id=connection_id,
            symbol="BTC_USDT",
            settle="usdt",
            leverage=Decimal("50"),
        )
        session.add(strategy)
        session.commit()
        strategy_id = strategy.id
    client, http_client = await _client(
        _preflight_handler(),
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        proof = await GateTradingPreflight(client, repository).inspect_startup(
            permit, target_leverage=Decimal("20")
        )
    finally:
        await http_client.aclose()
    with pytest.raises(StateConflict, match="target conflicts"):
        repository.create_run_after_preflight(
            strategy_id,
            connection_id,
            action.id,
            "target-bind-worker",
            {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "50"},
            proof=proof,
        )
    with database.session() as session:
        assert session.scalar(select(StrategyRun.id)) is None
    with pytest.raises(StateConflict, match="consumed"):
        repository.create_run_after_preflight(
            strategy_id,
            connection_id,
            action.id,
            "target-bind-worker",
            {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
            proof=proof,
        )


@pytest.mark.asyncio
async def test_startup_inspection_rejects_read_only_and_live_before_any_get(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="preflight",
        key="locally-blocked-startup",
        holder="startup-guard-worker",
        payload={"target_leverage": "20"},
    )
    for purpose, environment, expected in (
        ("read_only", "testnet", GatePreflightBlocked),
        ("trading", "live", LiveTradingDisabled),
        ("read_only", "live", LiveTradingDisabled),
    ):
        def handler(request: httpx.Request) -> httpx.Response:
            raise AssertionError(f"network must not be reached: {request.url}")

        client, http_client = await _client(
            handler,
            purpose=purpose,
            environment=environment,
            api_connection_id=connection_id,
            account_identity=identity,
            repository=repository,
        )
        try:
            with pytest.raises(expected):
                await GateTradingPreflight(client, repository).inspect_startup(
                    permit, target_leverage=Decimal("20")
                )
        finally:
            await http_client.aclose()


@pytest.mark.asyncio
async def test_dual_cross_leverage_uses_official_endpoint_and_verifies_both_sides(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_leverage",
        key="set-cross-leverage-20",
        holder="leverage-worker",
        payload={"leverage": "0", "cross_leverage_limit": "20"},
    )
    leverage_written = False
    post_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal leverage_written, post_count
        path = request.url.path
        query = _request_query(request)
        offset = int(query.get("offset", ["0"])[0])
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            lever = "20" if leverage_written else "5"
            positions = [
                {
                    **_position("BTC_USDT", "dual_long"),
                    "cross_leverage_limit": lever,
                    "lever": lever,
                },
                {
                    **_position("BTC_USDT", "dual_short"),
                    "cross_leverage_limit": lever,
                    "lever": lever,
                },
            ]
            return httpx.Response(200, json=positions[offset : offset + 2])
        if path.endswith("/futures/usdt/orders") or path.endswith(
            "/futures/usdt/price_orders"
        ):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        if path.endswith("/futures/usdt/dual_comp/positions/BTC_USDT/leverage"):
            assert request.method == "POST"
            assert query == {
                "cross_leverage_limit": ["20"],
                "leverage": ["0"],
            }
            assert request.content == b""
            leverage_written = True
            post_count += 1
            return httpx.Response(
                200,
                json=[
                    _position("BTC_USDT", "dual_long"),
                    _position("BTC_USDT", "dual_short"),
                ],
            )
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        snapshot = await GateTradingPreflight(
            client, repository
        ).ensure_dual_cross_leverage(
            permit,
            target_leverage=Decimal("20"),
        )
    finally:
        await http_client.aclose()

    assert post_count == 1
    assert {position.lever for position in snapshot.positions} == {Decimal("20")}
    with _database.session() as session:
        action = session.scalar(select(AccountActionJournal).where(
            AccountActionJournal.idempotency_key == "set-cross-leverage-20"
        ))
        assert action.status == "confirmed"


@pytest.mark.asyncio
async def test_leverage_write_rejects_target_inside_managed_scope_before_any_post(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    payload = {
        "leverage": "0",
        "cross_leverage_limit": "20",
        "managed_position_contracts": "BTC_USDT",
    }
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_leverage",
        key="target-inside-managed-scope",
        holder="leverage-worker",
        payload=payload,
    )
    posts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        if request.method == "POST":
            posts += 1
        return _preflight_handler(
            positions=[
                _position("BTC_USDT", "dual_long", size="2"),
                _position("BTC_USDT", "dual_short", size="-2"),
            ]
        )(request)

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        with pytest.raises(ValueError, match="target contract"):
            await GateTradingPreflight(
                client, repository
            ).ensure_dual_cross_leverage(
                permit,
                target_leverage=Decimal("20"),
                managed_position_contracts=frozenset({"BTC_USDT"}),
            )
    finally:
        await http_client.aclose()

    assert posts == 0


@pytest.mark.asyncio
async def test_leverage_write_fails_closed_when_post_write_position_field_is_missing(
    dispatch_setup,
):
    _database, repository, connection_id, identity = dispatch_setup
    permit = _dispatch_action(
        repository,
        connection_id,
        identity,
        kind="set_leverage",
        key="missing-lever-recheck",
        holder="missing-field-worker",
        payload={"leverage": "0", "cross_leverage_limit": "20"},
    )
    leverage_written = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal leverage_written
        path = request.url.path
        query = _request_query(request)
        offset = int(query.get("offset", ["0"])[0])
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": SERVER_TIME_MS})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json=_account())
        if path.endswith("/futures/usdt/positions"):
            positions = [
                _position("BTC_USDT", "dual_long"),
                _position("BTC_USDT", "dual_short"),
            ]
            if leverage_written:
                positions[0].pop("lever")
            return httpx.Response(200, json=positions[offset : offset + 2])
        if path.endswith("/futures/usdt/orders") or path.endswith(
            "/futures/usdt/price_orders"
        ):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(200, json=_contract())
        if path.endswith("/futures/usdt/dual_comp/positions/BTC_USDT/leverage"):
            leverage_written = True
            return httpx.Response(200, json=[])
        raise AssertionError(f"unexpected request: {request.url}")

    client, http_client = await _client(
        handler,
        api_connection_id=connection_id,
        account_identity=identity,
        repository=repository,
    )
    try:
        with pytest.raises(GateTradingProtocolError, match="effective leverage"):
            await GateTradingPreflight(
                client, repository
            ).ensure_dual_cross_leverage(
                permit,
                target_leverage=Decimal("20"),
            )
    finally:
        await http_client.aclose()
    with _database.session() as session:
        action = session.scalar(select(AccountActionJournal).where(
            AccountActionJournal.idempotency_key == "missing-lever-recheck"
        ))
        assert action.status != "confirmed"
