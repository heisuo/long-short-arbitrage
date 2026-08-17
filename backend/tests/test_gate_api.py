import asyncio

import httpx
import pytest

from app.models import ContractCache
from app.services.gate_client import GateApiError, GateReadOnlyClient


PASSWORD = "local-admin-password-2026"


class FullGateClient:
    def __init__(self, api_key: str, api_secret: str, environment: str, **_kwargs):
        self.environment = environment

    async def test_connection(self, *, purpose="read_only"):
        return {
            "permission_summary": "永续合约只读",
            "contracts_count": 1,
            "key_enabled": True,
            "withdrawal_enabled": False,
            "main_key_mode": 1,
            "account_mode": "classic",
            "position_mode": "dual",
            "account": {"user_id": "123"},
            "permissions": [
                {"scope": "futures", "read": True, "write": False}
            ],
            "contract_scope": ["BTC_USDT"],
        }

    async def get_account(self):
        return {
            "total": "500.25",
            "available": "420.5",
            "unrealised_pnl": "12.75",
            "position_margin": "50",
            "order_margin": "17",
            "in_dual_mode": True,
        }

    async def get_positions(self):
        return [
            {
                "contract": "BTC_USDT",
                "size": "3",
                "entry_price": "62000",
                "mark_price": "62500",
                "leverage": "20",
                "unrealised_pnl": "7.5",
                "liq_price": "59000",
            },
            {
                "contract": "ETH_USDT",
                "size": "-2",
                "entry_price": "3200",
                "mark_price": "3180",
                "leverage": "10",
                "unrealised_pnl": "4",
                "liq_price": "3500",
            },
        ]

    async def get_contracts(self):
        return [
            {
                "name": "BTC_USDT",
                "status": "trading",
                "mark_price": "62500.1",
                "funding_rate": "0.0001",
                "quanto_multiplier": "0.0001",
                "order_size_min": "1",
                "order_size_max": "1000000",
                "order_price_round": "0.1",
                "leverage_max": "100",
                "in_delisting": False,
            }
        ]


class SensitiveGateErrorClient(FullGateClient):
    async def get_account(self):
        raise GateApiError(
            401,
            "SENSITIVEKEY123456",
            "user 1667201533 key SENSITIVEKEY123456",
        )


class CloseTrackingGateClient(FullGateClient):
    instances = []
    failure = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.close_count = 0
        type(self).instances.append(self)

    async def _result(self, value):
        if type(self).failure:
            raise GateApiError(503, "UNAVAILABLE", "fixture failure")
        return value

    async def get_account(self):
        return await self._result(await super().get_account())

    async def get_positions(self):
        return await self._result(await super().get_positions())

    async def get_contracts(self):
        return await self._result(await super().get_contracts())

    async def aclose(self):
        self.close_count += 1


class CloseFailureGateClient(FullGateClient):
    async def aclose(self):
        raise RuntimeError("fixture close failed")


def setup_connection(client):
    auth = client.post("/api/auth/initialize", json={"password": PASSWORD}).json()
    headers = {"X-CSRF-Token": auth["csrf_token"]}
    client.app.state.gate_client_factory = FullGateClient
    connection = client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate TestNet",
            "environment": "testnet",
            "api_key": "PUBLICKEY123456789",
            "api_secret": "super-private-secret",
        },
    ).json()
    return headers, connection


def test_account_summary_and_positions_have_stable_read_only_shape(client):
    _headers, connection = setup_connection(client)

    summary = client.get(
        "/api/gate/account/summary", params={"connection_id": connection["id"]}
    )
    positions = client.get(
        "/api/gate/account/positions", params={"connection_id": connection["id"]}
    )

    assert summary.status_code == 200
    assert summary.json() == {
        "total": "500.25",
        "available": "420.5",
        "unrealized_pnl": "12.75",
        "position_margin": "50",
        "order_margin": "17",
        "in_dual_mode": True,
    }
    assert positions.status_code == 200
    assert positions.json()[0]["side"] == "long"
    assert positions.json()[1]["side"] == "short"
    assert positions.json()[1]["size"] == "2"


def test_gate_read_api_never_reflects_external_error_label_or_message(client):
    _headers, connection = setup_connection(client)
    client.app.state.gate_client_factory = SensitiveGateErrorClient

    response = client.get(
        "/api/gate/account/summary", params={"connection_id": connection["id"]}
    )

    assert response.status_code == 502
    assert response.json()["detail"] == {
        "code": "GATE_API_ERROR",
        "message": "Gate 请求失败，请稍后重试",
    }
    assert "SENSITIVEKEY123456" not in response.text
    assert "1667201533" not in response.text


def test_contract_refresh_caches_rules_and_searches(client, test_context):
    headers, connection = setup_connection(client)
    _client, database, _settings = test_context

    refreshed = client.post(
        "/api/gate/contracts/refresh",
        params={"connection_id": connection["id"]},
        headers=headers,
    )
    listed = client.get(
        "/api/gate/contracts",
        params={"connection_id": connection["id"], "search": "btc"},
    )

    assert refreshed.status_code == 200
    assert refreshed.json()["count"] == 1
    assert listed.status_code == 200
    assert listed.json()["is_stale"] is False
    assert listed.json()["items"][0]["symbol"] == "BTC_USDT"
    assert listed.json()["items"][0]["price_precision"] == 1
    assert listed.json()["items"][0]["leverage_max"] == "100.00000000"

    with database.session() as session:
        assert session.query(ContractCache).count() == 1


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("get", "/api/gate/account/summary"),
        ("get", "/api/gate/account/positions"),
        ("post", "/api/gate/contracts/refresh"),
    ],
)
@pytest.mark.parametrize("failure", [False, True])
def test_gate_routes_close_capable_client_once_on_success_and_error(
    client, method, path, failure
):
    headers, connection = setup_connection(client)
    CloseTrackingGateClient.instances = []
    CloseTrackingGateClient.failure = failure
    client.app.state.gate_client_factory = CloseTrackingGateClient

    response = getattr(client, method)(
        path,
        params={"connection_id": connection["id"]},
        headers=headers if method == "post" else None,
    )

    assert response.status_code == (502 if failure else 200)
    assert len(CloseTrackingGateClient.instances) == 1
    assert CloseTrackingGateClient.instances[0].close_count == 1


def test_gate_route_close_failure_never_returns_success(client):
    _headers, connection = setup_connection(client)
    client.app.state.gate_client_factory = CloseFailureGateClient

    with pytest.raises(RuntimeError, match="fixture close failed"):
        client.get(
            "/api/gate/account/summary",
            params={"connection_id": connection["id"]},
        )


def test_gate_route_closing_read_only_client_preserves_external_http_ownership(client):
    _headers, connection = setup_connection(client)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v4/futures/usdt/accounts"
        return httpx.Response(200, json={"total": "1"})

    external = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        client.app.state.gate_client_factory = lambda api_key, api_secret, environment: GateReadOnlyClient(
            api_key,
            api_secret,
            environment,
            http_client=external,
        )
        response = client.get(
            "/api/gate/account/summary",
            params={"connection_id": connection["id"]},
        )

        assert response.status_code == 200
        assert external.is_closed is False
    finally:
        asyncio.run(external.aclose())
