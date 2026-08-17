from cryptography.fernet import Fernet
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.core.database import Database
from app.main import create_app
from tests.test_connections_api import SuccessfulGateClient, authenticated_client


def test_health_endpoints_report_liveness_and_database_readiness(client):
    assert client.get("/api/health/live").json() == {"status": "ok"}
    assert client.get("/api/health/ready").json() == {
        "status": "ready",
        "database": "ok",
        "encryption": "ok",
    }


def test_audit_log_is_authenticated_and_contains_only_redacted_detail(client):
    assert client.get("/api/audit-logs").status_code == 401
    headers = authenticated_client(client)
    client.app.state.gate_client_factory = SuccessfulGateClient
    client.post(
        "/api/connections",
        headers=headers,
        json={
            "name": "Gate",
            "environment": "testnet",
            "api_key": "PUBLICKEY123456",
            "api_secret": "never-show-this-secret",
        },
    )

    response = client.get("/api/audit-logs")

    assert response.status_code == 200
    assert response.json()[0]["event_type"] == "connection.create"
    assert "never-show-this-secret" not in response.text
    assert "PUBLICKEY123456" not in response.text


def test_openapi_exposes_no_exchange_trading_route(client):
    schema = client.get("/openapi.json").json()
    paths = set(schema["paths"])
    forbidden_fragments = (
        "/orders",
        "/order",
        "/cancel",
        "/amend",
        "/trade",
        "/leverage",
        "/position/close",
    )

    assert all(
        fragment not in path.lower()
        for path in paths
        for fragment in forbidden_fragments
    )
    gate_methods = {
        method.lower()
        for path, operations in schema["paths"].items()
        if path.startswith("/api/gate/")
        for method in operations
    }
    assert gate_methods <= {"get", "post"}
    assert schema["info"]["description"].endswith(
        "受显式权限边界保护的观察或实盘执行 Worker。"
    )
    assert "经验证的交易连接用途" in schema["info"]["description"]
    assert schema["paths"]["/api/connections"]["get"]["tags"] == [
        "Gate connections"
    ]


def test_pushplus_uses_independent_timeout_when_gate_timeout_is_sixty(tmp_path):
    settings = Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url=f"sqlite:///{tmp_path / 'independent-timeout.db'}",
        session_secure=False,
        gate_timeout_seconds=60,
        pushplus_timeout_seconds=7,
        notification_dispatch_enabled=True,
    )
    database = Database(settings.database_url)
    app = create_app(settings=settings, database=database)
    received = []

    class FakeClient:
        async def send(self, token, title, content):
            raise AssertionError("empty outbox must not send")

        async def aclose(self):
            return None

    def factory(*, timeout_seconds):
        received.append(timeout_seconds)
        return FakeClient()

    app.state.pushplus_client_factory = factory
    with TestClient(app) as client:
        assert client.get("/api/health/live").status_code == 200

    assert received == [7]
