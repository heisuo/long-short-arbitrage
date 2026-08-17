import asyncio
from decimal import Decimal
import json

import httpx
import pytest
from sqlalchemy import select

from app.models import (
    AccountActionJournal,
    AuditLog,
    ApiConnection,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
)
from app.services.connections import gate_account_identity_hash
from app.services.execution_repository import ExecutionRepository
from app.services.gate_client import GateReadOnlyClient
from app.services.gate_trading_client import (
    GateTradingPreflight,
    build_gate_trading_client,
)


PASSWORD = "local-admin-password-2026"


class SuccessfulGateClient:
    def __init__(self, api_key: str, api_secret: str, environment: str, **_kwargs):
        self.api_key = api_key
        self.api_secret = api_secret
        self.environment = environment

    async def test_connection(self, *, purpose="read_only"):
        return {
            "permission_summary": "untrusted fixture text",
            "contracts_count": 2,
            "key_enabled": True,
            "withdrawal_enabled": False,
            "main_key_mode": 1,
            "account_mode": "classic",
            "position_mode": "dual",
            "account": {"user_id": "000123"},
            "permissions": [
                {
                    "scope": "futures",
                    "read": True,
                    "write": self.api_key.startswith("TRADE"),
                }
            ],
            "contract_scope": ["BTC_USDT", "ETH_USDT"],
        }


def authenticated_client(client):
    auth = client.post("/api/auth/initialize", json={"password": PASSWORD}).json()
    return {"X-CSRF-Token": auth["csrf_token"]}


def _create_test_run_after_validated_preflight(
    repository,
    *,
    strategy_id,
    connection_id,
    identity,
    secret_box,
    holder_id,
    action,
):
    permit = repository.begin_account_action_dispatch(
        action.id, holder_id, expected_version=action.version
    )
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        offset = int(request.url.params.get("offset", "0"))
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if path.endswith("/futures/usdt/positions"):
            positions = [
                {
                    "contract": "BTC_USDT",
                    "mode": mode,
                    "size": "0",
                    "pos_margin_mode": "cross",
                    "leverage": "0",
                    "cross_leverage_limit": "20",
                    "lever": "20",
                }
                for mode in ("dual_long", "dual_short")
            ]
            return httpx.Response(200, json=positions[offset : offset + 100])
        if path.endswith("/futures/usdt/orders") or path.endswith(
            "/futures/usdt/price_orders"
        ):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(
                200,
                json={
                    "name": "BTC_USDT",
                    "status": "trading",
                    "enable_decimal": False,
                },
            )
        raise AssertionError(f"unexpected Gate request: {request.url}")

    async def inspect_snapshot():
        http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        gate_client = build_gate_trading_client(
            repository,
            secret_box,
            connection_id,
            http_client=http_client,
        )
        try:
            return await GateTradingPreflight(
                gate_client, repository
            ).inspect_startup(permit, target_leverage=Decimal("20"))
        finally:
            await http_client.aclose()

    proof = asyncio.run(inspect_snapshot())
    return repository.create_run_after_preflight(
        strategy_id,
        connection_id,
        action.id,
        holder_id,
        {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
        proof=proof,
    )


def _documented_gate_http_handler(request: httpx.Request) -> httpx.Response:
    api_key = request.headers.get("KEY", "")
    if request.url.path.endswith("/account/detail"):
        return httpx.Response(
            200,
            json={
                "user_id": 1667201533,
                "currency_pairs": ["BTC_USDT"],
                "key": {"mode": 1},
            },
        )
    if request.url.path.endswith("/account/main_keys"):
        return httpx.Response(
            200,
            json=[
                {
                    "state": 1,
                    "mode": 1,
                    "user_id": 1667201533,
                    "key": f"{api_key[:12]}*****",
                    "currency_pairs": ["BTC_USDT"],
                    "perms": [
                        {"name": "account", "read_only": True},
                        {
                            "name": "futures",
                            "read_only": not api_key.startswith("TRADE"),
                        },
                    ],
                }
            ],
        )
    if request.url.path.endswith("/futures/usdt/accounts"):
        return httpx.Response(
            200,
            json={
                "margin_mode": 0,
                "position_mode": "dual",
                "enable_credit": False,
            },
        )
    if request.url.path.endswith("/futures/usdt/contracts"):
        assert "KEY" not in request.headers
        assert "SIGN" not in request.headers
        return httpx.Response(
            200, json=[{"name": "BTC_USDT", "status": "trading"}]
        )
    raise AssertionError(f"unexpected Gate request: {request.url.path}")


def test_connections_api_uses_production_gate_client_for_both_purposes(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(_documented_gate_http_handler)
    )
    client.app.state.gate_client_factory = lambda api_key, api_secret, environment: (
        GateReadOnlyClient(
            api_key,
            api_secret,
            environment,
            http_client=http_client,
        )
    )
    try:
        read_only = client.post(
            "/api/connections",
            headers=headers,
            json={
                "name": "Documented Read Only",
                "environment": "testnet",
                "purpose": "read_only",
                "api_key": "READONLYKEY123456",
                "api_secret": "read-only-secret",
            },
        )
        trading = client.post(
            "/api/connections",
            headers=headers,
            json={
                "name": "Documented Trading",
                "environment": "testnet",
                "purpose": "trading",
                "api_key": "TRADEKEY123456789",
                "api_secret": "trading-secret",
            },
        )
    finally:
        asyncio.run(http_client.aclose())

    assert read_only.status_code == 201
    assert trading.status_code == 201
    assert read_only.json()["permission_summary"] == "永续合约只读"
    assert trading.json()["permission_summary"] == "永续合约读写（最小权限）"
    assert "1667201533" not in read_only.text + trading.text
    assert "secret" not in read_only.text + trading.text
    assert "allowed_contracts" not in read_only.text + trading.text
    with database.session() as session:
        stored = list(session.scalars(select(ApiConnection).order_by(ApiConnection.id)))
        assert [connection.allowed_contracts_json for connection in stored] == [
            '["BTC_USDT"]',
            '["BTC_USDT"]',
        ]


def test_connections_api_does_not_reflect_untrusted_gate_error_details(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    raw_api_key = "SENSITIVEKEY123456"
    raw_user_id = "1667201533"
    raw_label = "SENSITIVEKEY123456"

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            json={
                "label": raw_label,
                "message": f"key {raw_api_key} belongs to user {raw_user_id}",
            },
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client.app.state.gate_client_factory = lambda api_key, api_secret, environment: (
        GateReadOnlyClient(
            api_key,
            api_secret,
            environment,
            http_client=http_client,
        )
    )
    try:
        response = client.post(
            "/api/connections",
            headers=headers,
            json={
                "name": "Untrusted Gate Error",
                "environment": "testnet",
                "purpose": "read_only",
                "api_key": raw_api_key,
                "api_secret": "never-reflect-this-secret",
            },
        )
    finally:
        asyncio.run(http_client.aclose())

    assert response.status_code == 502
    assert response.json()["detail"] == {
        "code": "GATE_API_ERROR",
        "message": "Gate 请求失败，请检查 API Key 与环境",
    }
    assert raw_api_key not in response.text
    assert raw_user_id not in response.text
    assert raw_label not in response.text
    with database.session() as session:
        audit = session.scalar(
            select(AuditLog).where(AuditLog.event_type == "connection.create")
        )
        assert raw_api_key not in audit.redacted_detail
        assert raw_user_id not in audit.redacted_detail
        assert raw_label not in audit.redacted_detail


def test_create_connection_encrypts_credentials_and_never_echoes_secret(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient

    response = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate TestNet",
            "environment": "testnet",
            "api_key": "PUBLICKEY123456789",
            "api_secret": "super-private-secret",
        },
    )

    assert response.status_code == 201
    body_text = response.text
    assert "super-private-secret" not in body_text
    assert "PUBLICKEY123456789" not in body_text
    assert response.json()["api_key_masked"] == "PUBL••••6789"
    assert response.json()["status"] == "valid"
    assert response.json()["purpose"] == "read_only"
    assert "account_identity" not in response.json()

    with database.session() as session:
        stored = session.scalar(select(ApiConnection))
        assert stored is not None
        assert stored.api_key_encrypted != "PUBLICKEY123456789"
        assert stored.api_secret_encrypted != "super-private-secret"
        assert "super-private-secret" not in stored.api_secret_encrypted


def test_connection_list_is_masked_and_secret_update_can_be_omitted(client):
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate Live",
            "environment": "live",
            "api_key": "ABCDEFGHIJKLMNOP",
            "api_secret": "initial-secret",
        },
    ).json()

    updated = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={"name": "Gate Live 只读", "api_secret": ""},
    )
    listed = client.get("/api/connections")

    assert updated.status_code == 200
    assert updated.json()["name"] == "Gate Live 只读"
    assert listed.status_code == 200
    assert listed.json()[0]["api_key_masked"] == "ABCD••••MNOP"
    assert "initial-secret" not in listed.text


def test_connection_test_does_not_persist_credentials(client):
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient

    response = client.post(
        "/api/connections/test",
        headers=headers,
        json={
            "name": "临时测试",
            "environment": "testnet",
            "api_key": "TEMPKEY123456",
            "api_secret": "temporary-secret",
        },
    )

    assert response.status_code == 200
    assert response.json()["permission_summary"] == "永续合约只读"
    assert response.json()["purpose"] == "read_only"
    assert "user_id" not in response.text
    assert client.get("/api/connections").json() == []


def test_trading_connection_purpose_flows_through_validation_storage_and_masked_response(
    test_context,
):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient

    response = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate Trading",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEKEY123456",
            "api_secret": "trading-secret-value",
        },
    )

    assert response.status_code == 201
    assert response.json()["purpose"] == "trading"
    assert response.json()["permission_summary"] == "永续合约读写（最小权限）"
    assert "000123" not in response.text
    identity = gate_account_identity_hash(client.app.state.secret_box, "123")
    assert identity not in response.text
    with database.session() as session:
        stored = session.scalar(select(ApiConnection))
        assert stored.purpose == "trading"
        assert stored.account_identity == identity
        assert stored.allowed_contracts_json == '["BTC_USDT","ETH_USDT"]'
    assert "allowed_contracts" not in response.text


def test_failed_connection_audit_keeps_purpose_but_redacts_credentials(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient

    response = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Rejected Trading",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "READONLYKEY1234",
            "api_secret": "audit-must-not-store-this",
        },
    )

    assert response.status_code == 422
    with database.session() as session:
        audit = session.scalar(
            select(AuditLog).where(AuditLog.event_type == "connection.create")
        )
        detail = json.loads(audit.redacted_detail)
        assert detail == {
            "environment": "testnet",
            "name": "Rejected Trading",
            "purpose": "trading",
        }
        assert "READONLYKEY1234" not in audit.redacted_detail
        assert "audit-must-not-store-this" not in audit.redacted_detail


class IdentityChangingGateClient(SuccessfulGateClient):
    async def test_connection(self, *, purpose="read_only"):
        result = await super().test_connection(purpose=purpose)
        result["permissions"][0]["write"] = True
        result["account"] = {
            "user_id": "999" if self.api_key.startswith("OTHER") else "123"
        }
        return result


class ScopeChangingGateClient(SuccessfulGateClient):
    async def test_connection(self, *, purpose="read_only"):
        result = await super().test_connection(purpose=purpose)
        result["contract_scope"] = [
            "ETH_USDT" if "ETH" in self.api_key else "BTC_USDT"
        ]
        result["contracts_count"] = 1
        return result


def test_key_rotation_requires_revalidation_to_same_stable_account(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = IdentityChangingGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Rotate Trading",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEKEY123456",
            "api_secret": "initial-secret",
        },
    ).json()

    rejected = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={"api_key": "OTHERKEY123456", "api_secret": "replacement-secret"},
    )
    accepted = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={"api_key": "TRADEKEY654321", "api_secret": "replacement-secret"},
    )

    assert rejected.status_code == 409
    assert "999" not in rejected.text
    assert accepted.status_code == 200
    with database.session() as session:
        assert session.get(ApiConnection, created["id"]).account_identity == (
            gate_account_identity_hash(client.app.state.secret_box, "123")
        )


def test_unreferenced_connection_allows_revalidated_execution_identity_update(
    test_context,
):
    class PurposeFollowingGateClient(SuccessfulGateClient):
        async def test_connection(self, *, purpose="read_only"):
            result = await super().test_connection(purpose=purpose)
            result["permissions"][0]["write"] = purpose == "trading"
            return result

    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = PurposeFollowingGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Unreferenced connection",
            "environment": "testnet",
            "purpose": "read_only",
            "api_key": "READONLYKEY123456",
            "api_secret": "initial-unreferenced-secret",
        },
    ).json()

    response = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={"environment": "live", "purpose": "trading"},
    )

    assert response.status_code == 200
    assert response.json()["environment"] == "live"
    assert response.json()["purpose"] == "trading"
    with database.session() as session:
        stored = session.get(ApiConnection, created["id"])
        assert stored.environment == "live"
        assert stored.purpose == "trading"


def test_key_rotation_cannot_drop_contracts_referenced_by_execution_state(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = ScopeChangingGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Scoped Trading",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEBTC123456",
            "api_secret": "initial-scoped-secret",
        },
    ).json()
    ExecutionRepository(database).prepare_account_action(
        created["id"], "usdt", "BTC_USDT", "preflight", "scope-reference", {}
    )
    with database.session() as session:
        before = session.get(ApiConnection, created["id"])
        before_key = before.api_key_encrypted
        before_secret = before.api_secret_encrypted

    response = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={
            "api_key": "TRADEETH123456",
            "api_secret": "replacement-scoped-secret",
        },
    )

    assert response.status_code == 409
    assert "replacement-scoped-secret" not in response.text
    with database.session() as session:
        stored = session.get(ApiConnection, created["id"])
        assert stored.allowed_contracts_json == '["BTC_USDT"]'
        assert stored.api_key_encrypted == before_key
        assert stored.api_secret_encrypted == before_secret


def test_key_rotation_uses_immutable_run_contract_after_raw_strategy_mutation(
    test_context,
):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = ScopeChangingGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Run Scoped Trading",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEBTC123456",
            "api_secret": "initial-run-scoped-secret",
        },
    ).json()
    identity = gate_account_identity_hash(client.app.state.secret_box, "123")
    with database.session() as session:
        strategy = StrategyConfig(
            name="run-scope-strategy",
            api_connection_id=created["id"],
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.commit()
        strategy_id = strategy.id
    repository = ExecutionRepository(database)
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "run-scope-worker", 30
    )
    action = repository.prepare_account_action(
        created["id"],
        "usdt",
        "BTC_USDT",
        "preflight",
        "run-scope-preflight",
        {"target_leverage": "20"},
    )
    run = _create_test_run_after_validated_preflight(
        repository,
        strategy_id=strategy_id,
        connection_id=created["id"],
        identity=identity,
        secret_box=client.app.state.secret_box,
        holder_id="run-scope-worker",
        action=action,
    )
    with database.session() as session:
        session.get(StrategyConfig, strategy_id).symbol = "ETH_USDT"
        session.delete(session.get(AccountActionJournal, action.id))
        session.commit()

    response = client.patch(
        f"/api/connections/{created['id']}",
        headers=headers,
        json={
            "api_key": "TRADEETH123456",
            "api_secret": "replacement-run-scoped-secret",
        },
    )

    assert run.contract == "BTC_USDT"
    assert response.status_code == 409
    with database.session() as session:
        stored = session.get(ApiConnection, created["id"])
        assert stored.allowed_contracts_json == '["BTC_USDT"]'


@pytest.mark.parametrize("reference_kind", ["run", "order", "journal"])
def test_used_connection_freezes_environment_purpose_and_identity(
    test_context, reference_kind
):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = IdentityChangingGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": f"Used {reference_kind}",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEKEY123456",
            "api_secret": "initial-secret",
        },
    ).json()
    with database.session() as session:
        connection = session.get(ApiConnection, created["id"])
        strategy = StrategyConfig(
            name=f"strategy-{reference_kind}",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.commit()
        strategy_id = strategy.id
    repository = ExecutionRepository(database)
    if reference_kind == "journal":
        repository.prepare_account_action(
            created["id"], "usdt", "BTC_USDT", "preflight", f"used-{reference_kind}", {}
        )
    else:
        account_identity = gate_account_identity_hash(
            client.app.state.secret_box, "123"
        )
        holder_id = f"used-{reference_kind}-worker"
        assert repository.acquire_execution_lease(
            "testnet", account_identity, "usdt", "BTC_USDT", holder_id, 30
        )
        preflight = repository.prepare_account_action(
            created["id"],
            "usdt",
            "BTC_USDT",
                "preflight",
                f"used-{reference_kind}",
                {"target_leverage": "20"},
        )
        run = _create_test_run_after_validated_preflight(
            repository,
            strategy_id=strategy_id,
            connection_id=created["id"],
            identity=account_identity,
            secret_box=client.app.state.secret_box,
            holder_id=holder_id,
            action=preflight,
        )
        if reference_kind == "order":
            cycle = repository.create_side_cycle(run.id, "long", 1)
            repository.create_managed_order(
                run.id,
                cycle.id,
                kind="ordinary",
                purpose="initial",
                client_tag="t-used-connection-order",
                requested_quantity=Decimal("1"),
                reduce_only=False,
            )

    for mutation in (
        {"environment": "live"},
        {"purpose": "read_only"},
        {"api_key": "OTHERKEY123456", "api_secret": "other-secret"},
    ):
        response = client.patch(
            f"/api/connections/{created['id']}", headers=headers, json=mutation
        )
        assert response.status_code == 409
        assert "999" not in response.text


def test_connection_referenced_only_by_account_journal_cannot_be_deleted(test_context):
    client, database, _settings = test_context
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient
    created = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Journal only",
            "environment": "testnet",
            "purpose": "trading",
            "api_key": "TRADEKEY123456",
            "api_secret": "journal-secret",
        },
    ).json()
    ExecutionRepository(database).prepare_account_action(
        created["id"], "usdt", "BTC_USDT", "preflight", "delete-protection", {}
    )

    response = client.delete(f"/api/connections/{created['id']}", headers=headers)

    assert response.status_code == 409
    assert "journal-secret" not in response.text
