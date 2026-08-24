from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from app.services.execution_repository import ExecutionRepository
from app.services.worker_runtime import WorkerRuntimeRepository


PASSWORD = "worker-status-password"


def _authenticate(client) -> None:
    response = client.post("/api/auth/initialize", json={"password": PASSWORD})
    assert response.status_code == 201


def test_worker_status_is_authenticated_disabled_and_redacted(test_context) -> None:
    client, _database, _settings = test_context
    assert client.get("/api/worker/status").status_code == 401
    _authenticate(client)

    response = client.get("/api/worker/status")

    assert response.status_code == 200
    assert response.json() == {
        "enabled": False,
        "phase": "stopped",
        "online": False,
        "environment": "testnet",
        "observer_only": True,
        "active_runs": 0,
        "active_contracts": 0,
        "consecutive_rest_failures": 0,
        "last_heartbeat_at": None,
        "last_ws_message_at": None,
        "last_rest_success_at": None,
        "last_error_code": None,
    }
    assert "holder" not in response.text.lower()
    assert "user_id" not in response.text.lower()


def test_worker_status_requires_matching_unexpired_lease_for_online(test_context) -> None:
    client, database, settings = test_context
    settings.execution_worker_enabled = True
    _authenticate(client)
    leases = ExecutionRepository(database)
    runtime = WorkerRuntimeRepository(database)
    assert leases.acquire_lease("execution-observer", "worker-api-test", 10)
    runtime.claim_holder("worker-api-test")
    now = datetime.now(timezone.utc)
    runtime.transition(
        "worker-api-test",
        "reconciling",
        active_runs=2,
        active_contracts=1,
        last_rest_success_at=now,
    )
    runtime.transition(
        "worker-api-test",
        "observing",
        active_runs=2,
        active_contracts=1,
        last_rest_success_at=now,
    )

    online = client.get("/api/worker/status")
    assert online.status_code == 200
    assert online.json()["online"] is True
    assert online.json()["phase"] == "observing"
    assert online.json()["active_runs"] == 2
    assert "worker-api-test" not in online.text

    assert leases.release_lease("execution-observer", "worker-api-test")
    offline = client.get("/api/worker/status")
    assert offline.status_code == 200
    assert offline.json()["online"] is False
    assert offline.json()["phase"] == "observing"


def test_worker_status_reports_live_execution_instead_of_testnet_observer(
    test_context,
) -> None:
    client, _database, settings = test_context
    settings.execution_mode = "live"
    settings.execution_worker_enabled = True
    _authenticate(client)

    response = client.get("/api/worker/status")

    assert response.status_code == 200
    assert response.json()["environment"] == "live"
    assert response.json()["observer_only"] is False


def test_compose_worker_is_fail_closed_non_root_and_observer_only() -> None:
    repository_root = Path(__file__).resolve().parents[2]
    compose = (repository_root / "compose.yaml").read_text(encoding="utf-8")
    example_env = (repository_root / ".env.example").read_text(encoding="utf-8")
    dockerfile = (repository_root / "backend" / "Dockerfile").read_text(
        encoding="utf-8"
    )

    worker_section = compose.split("\n  worker:\n", 1)[1].split("\n  web:\n", 1)[0]
    assert "python -m app.worker" in worker_section
    assert "EXECUTION_WORKER_ENABLED: ${EXECUTION_WORKER_ENABLED:-false}" in worker_section
    assert "gate_quant_data:/data" in worker_section
    assert "ports:" not in worker_section
    assert "wss://" not in compose
    assert "GATE_WS" not in compose
    assert "EXECUTION_WORKER_ENABLED=false" in example_env
    assert "USER appuser" in dockerfile
