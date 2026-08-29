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


def test_compose_market_engine_is_release_only_non_root_and_socket_isolated() -> None:
    repository_root = Path(__file__).resolve().parents[2]
    compose = (repository_root / "compose.yaml").read_text(encoding="utf-8")
    example_env = (repository_root / ".env.example").read_text(encoding="utf-8")
    dockerfile = (repository_root / "market-engine" / "Dockerfile").read_text(
        encoding="utf-8"
    )

    engine_section = compose.split("\n  market-engine:\n", 1)[1].split(
        "\n  worker:\n", 1
    )[0]
    worker_section = compose.split("\n  worker:\n", 1)[1].split("\n  web:\n", 1)[0]
    api_section = compose.split("\n  api:\n", 1)[1].split(
        "\n  market-engine:\n", 1
    )[0]
    assert "context: ./market-engine" in engine_section
    assert "image: gate-quant-market-engine:local" in engine_section
    assert (
        "MARKET_ENGINE_SOCKET_PATH: ${MARKET_ENGINE_SOCKET_PATH:-/run/gate-quant/market-engine.sock}"
        in engine_section
    )
    assert "gate_quant_market_engine_runtime:/run/gate-quant" in engine_section
    assert "read_only: true" in engine_section
    assert (
        'test: ["CMD-SHELL", "test -S \\"$${MARKET_ENGINE_SOCKET_PATH}\\""]'
        in engine_section
    )
    assert "interval: 10s" in engine_section
    assert "retries: 3" in engine_section
    assert "cap_drop:" in engine_section and '      - "ALL"' in engine_section
    assert "APP_MASTER_KEY" not in engine_section
    assert "DATABASE_URL" not in engine_section
    assert "gate_quant_data" not in engine_section
    assert "gate_quant_market_engine_runtime:/run/gate-quant:ro" in worker_section
    assert "market-engine:\n        condition: service_healthy" in worker_section
    assert "gate_quant_market_engine_runtime" not in api_section
    assert "MARKET_ENGINE_MODE=python" in example_env
    assert "MARKET_ENGINE_SOCKET_PATH=/run/gate-quant/market-engine.sock" in example_env
    assert (
        "FROM rust:1.89.0-bookworm@sha256:"
        "948f9b08a66e7fe01b03a98ef1c7568292e07ec2e4fe90d88c07bb14563c84ff "
        "AS builder"
        in dockerfile
    )
    assert "cargo build --locked --release --bin market-engine" in dockerfile
    assert (
        "FROM debian:bookworm-slim@sha256:"
        "88200866dfff7ea7f5cbcb6ec7c8a701889efe6fe859fe64d6990e4b07ea4171 "
        "AS runtime"
        in dockerfile
    )
    assert "USER 10002:10001" in dockerfile
    assert "COPY --from=builder /build/target/release/market-engine" in dockerfile
    assert "backend" not in dockerfile.lower()
