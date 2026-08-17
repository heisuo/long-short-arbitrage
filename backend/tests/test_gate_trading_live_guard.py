from decimal import Decimal

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.config import Settings
from app.core.database import Database
from app.core.security import SecretBox
from app.models import ApiConnection
from app.services.connections import gate_account_identity_hash
from app.services.execution_authority import build_execution_authority
from app.services.execution_repository import ExecutionRepository
from app.services.execution_repository import StateConflict
from app.services.gate_client import GateSignedTransport, LiveTradingDisabled
from app.services.gate_trading_client import build_gate_trading_client


def _authority():
    return build_execution_authority(
        Settings(
            app_master_key=Fernet.generate_key().decode(),
            database_url="sqlite://",
            execution_mode="live",
            live_trading_ack="GATE_LIVE_REAL_FUNDS",
            live_allowed_contracts="SOXL_USDT",
            live_max_leverage=Decimal("20"),
            live_max_base_margin_usdt=Decimal("0.5"),
            live_max_order_contracts=100,
            live_max_strategy_margin_usdt=Decimal("210"),
        )
    )


@pytest.mark.asyncio
async def test_live_transport_requires_settings_derived_authority() -> None:
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(200, json={"id": "1"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        blocked = GateSignedTransport(
            "key", "secret", "live", http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0, monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(LiveTradingDisabled):
            await blocked.post("/futures/usdt/orders", json_body={})

        enabled = GateSignedTransport(
            "key", "secret", "live", http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0, monotonic_clock=lambda: 1.0,
            execution_authority=_authority(),
        )
        assert await enabled.post("/futures/usdt/orders", json_body={}) == {"id": "1"}

    assert requests == ["/api/v4/spot/time", "/api/v4/futures/usdt/orders"]


def test_controlled_factory_builds_only_the_authorized_live_connection(tmp_path) -> None:
    database = Database(f"sqlite:///{tmp_path / 'live-factory.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    repository = ExecutionRepository(database)
    with database.session() as session:
        connection = ApiConnection(
            name="authorized-live",
            environment="live",
            purpose="trading",
            account_identity=gate_account_identity_hash(secret_box, "12345"),
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="LIVE••••KEY",
            api_key_encrypted=secret_box.encrypt("live-key"),
            api_secret_encrypted=secret_box.encrypt("live-secret"),
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})))
    client = build_gate_trading_client(
        repository,
        secret_box,
        connection_id,
        http_client=http_client,
        execution_authority=_authority(),
    )
    try:
        assert client.environment == "live"
        assert client.purpose == "trading"
        assert client.allowed_contracts == ("SOXL_USDT",)
    finally:
        import asyncio

        asyncio.run(http_client.aclose())


def _live_dispatch_fixture(tmp_path, *, repository_authority):
    tmp_path.mkdir(parents=True, exist_ok=True)
    database = Database(f"sqlite:///{tmp_path / 'live-repository.db'}")
    database.migrate()
    repository = ExecutionRepository(
        database, execution_authority=repository_authority
    )
    identity = gate_account_identity_hash(
        SecretBox(Fernet.generate_key().decode()), "12345"
    )
    with database.session() as session:
        connection = ApiConnection(
            name="authorized-live-dispatch",
            environment="live",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["SOXL_USDT"]',
            api_key_masked="LIVE••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id
    assert repository.acquire_execution_lease(
        "live", identity, "usdt", "SOXL_USDT", "live-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "SOXL_USDT",
        "set_leverage",
        "live-leverage",
        {"leverage": "20"},
    )
    return repository, action


def test_live_repository_dispatch_requires_the_same_settings_authority(tmp_path) -> None:
    blocked_repository, blocked_action = _live_dispatch_fixture(
        tmp_path / "blocked", repository_authority=None
    )
    with pytest.raises(StateConflict, match="live execution authority"):
        blocked_repository.begin_account_action_dispatch(
            blocked_action.id, "live-worker", expected_version=blocked_action.version
        )

    enabled_repository, enabled_action = _live_dispatch_fixture(
        tmp_path / "enabled", repository_authority=_authority()
    )
    permit = enabled_repository.begin_account_action_dispatch(
        enabled_action.id, "live-worker", expected_version=enabled_action.version
    )
    assert permit is not None


def test_live_repository_authority_rejects_a_contract_outside_its_allowlist(
    tmp_path,
) -> None:
    database = Database(f"sqlite:///{tmp_path / 'outside.db'}")
    database.migrate()
    repository = ExecutionRepository(database, execution_authority=_authority())
    identity = gate_account_identity_hash(
        SecretBox(Fernet.generate_key().decode()), "12345"
    )
    with database.session() as session:
        connection = ApiConnection(
            name="outside-live-dispatch",
            environment="live",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="LIVE••••KEY",
            api_key_encrypted="encrypted-key",
            api_secret_encrypted="encrypted-secret",
            status="valid",
        )
        session.add(connection)
        session.commit()
        connection_id = connection.id
    assert repository.acquire_execution_lease(
        "live", identity, "usdt", "BTC_USDT", "live-worker", 30
    )
    action = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_leverage",
        "outside-leverage",
        {"leverage": "20"},
    )
    with pytest.raises(StateConflict, match="live execution authority"):
        repository.begin_account_action_dispatch(
            action.id, "live-worker", expected_version=action.version
        )
