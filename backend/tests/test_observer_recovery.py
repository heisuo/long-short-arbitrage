from __future__ import annotations

from datetime import datetime, timezone
import json
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet

from app.core.database import Database
from app.core.security import SecretBox
from app.models import ApiConnection, StrategyConfig, StrategyRun
from app.services.connections import (
    encode_allowed_contracts,
    execution_source_namespace,
    gate_account_identity_hash,
)
from app.services.observer_recovery import (
    ObserverRecoveryError,
    ObserverRecoveryService,
)


USER_ID = "20011"
API_KEY = "fixture_key_1234"
API_SECRET = "fixture_secret_5678"
EXECUTION_TABLES = (
    "strategy_runs",
    "side_cycles",
    "managed_orders",
    "virtual_batches",
    "execution_fills",
    "execution_intents",
    "account_action_journal",
    "fill_watermarks",
    "account_contract_execution_leases",
    "worker_leases",
    "worker_runtime_status",
)


def _execution_table_snapshot(database: Database) -> dict[str, tuple[tuple, ...]]:
    with database.engine.connect() as connection:
        return {
            table: tuple(
                tuple(row)
                for row in connection.exec_driver_sql(
                    f'SELECT * FROM "{table}" ORDER BY rowid'
                )
            )
            for table in EXECUTION_TABLES
        }


def _verification_result(
    *,
    user_id: str = USER_ID,
    contracts: tuple[str, ...] = ("BTC_USDT", "ETH_USDT"),
) -> dict[str, object]:
    return {
        "key_enabled": True,
        "withdrawal_enabled": False,
        "main_key_mode": 1,
        "account_mode": "classic",
        "position_mode": "dual",
        "account": {"user_id": user_id},
        "permissions": [
            {"scope": "futures", "read": True, "write": True},
            {"scope": "spot", "read": True, "write": False},
        ],
        "contract_scope": list(contracts),
        "contracts_count": len(contracts),
    }


class IdentityClient:
    def __init__(self, result: dict[str, object], calls: list[object]) -> None:
        self.result = result
        self.calls = calls

    async def test_connection(self, *, purpose: str) -> dict[str, object]:
        self.calls.append(("identity", purpose))
        return self.result

    async def aclose(self) -> None:
        self.calls.append(("identity-close",))


def _snapshot(*, contract: str = "BTC_USDT", position_mode: str = "dual") -> object:
    return SimpleNamespace(
        account=SimpleNamespace(
            margin_mode=0,
            position_mode=position_mode,
            enable_credit=False,
        ),
        contract=SimpleNamespace(name=contract, status="trading"),
        positions=(),
        ordinary_orders=(),
        price_orders=(),
    )


class SnapshotClient:
    def __init__(
        self,
        calls: list[object],
        failure: Exception | None = None,
        result_factory=lambda contract: _snapshot(contract=contract),
    ) -> None:
        self.calls = calls
        self.failure = failure
        self.result_factory = result_factory

    async def snapshot(self, settle: str, contract: str) -> object:
        self.calls.append(("snapshot", settle, contract))
        if self.failure is not None:
            raise self.failure
        return self.result_factory(contract)

    async def aclose(self) -> None:
        self.calls.append(("snapshot-close",))


@pytest.fixture
def setup(tmp_path) -> tuple[Database, SecretBox, int, tuple[int, int]]:
    database = Database(f"sqlite:///{tmp_path / 'observer-recovery.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    identity = gate_account_identity_hash(secret_box, USER_ID)
    with database.session() as session:
        connection = ApiConnection(
            name="observer-testnet",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json=encode_allowed_contracts(
                ("BTC_USDT", "ETH_USDT")
            ),
            api_key_masked="fixt••••1234",
            api_key_encrypted=secret_box.encrypt(API_KEY),
            api_secret_encrypted=secret_box.encrypt(API_SECRET),
            status="valid",
        )
        session.add(connection)
        session.flush()
        run_ids: list[int] = []
        for index, contract in enumerate(("BTC_USDT", "ETH_USDT"), start=1):
            strategy = StrategyConfig(
                name=f"observer-{contract}",
                connection=connection,
                symbol=contract,
            )
            session.add(strategy)
            session.flush()
            run = StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
                environment="testnet",
                source_namespace=execution_source_namespace(
                    "testnet", identity, "usdt"
                ),
                settle="usdt",
                contract=contract,
                status="running" if index == 1 else "reconciling",
                desired_state="running",
                config_snapshot_json=json.dumps({"symbol": contract}),
            )
            session.add(run)
            session.flush()
            run_ids.append(run.id)
        stopped_strategy = StrategyConfig(
            name="observer-stopped",
            connection=connection,
            symbol="BTC_USDT",
        )
        session.add(stopped_strategy)
        session.flush()
        session.add(
            StrategyRun(
                strategy_id=stopped_strategy.id,
                api_connection_id=connection.id,
                environment="testnet",
                source_namespace=execution_source_namespace(
                    "testnet", identity, "usdt"
                ),
                settle="usdt",
                contract="BTC_USDT",
                status="stopped",
                desired_state="stopped",
                config_snapshot_json="{}",
                stopped_at=datetime(2026, 8, 10, tzinfo=timezone.utc),
            )
        )
        session.commit()
        return database, secret_box, connection.id, (run_ids[0], run_ids[1])


def _service(
    database: Database,
    secret_box: SecretBox,
    *,
    verification: dict[str, object] | None = None,
    snapshot_failure: Exception | None = None,
    snapshot_result_factory=lambda contract: _snapshot(contract=contract),
) -> tuple[ObserverRecoveryService, list[object]]:
    calls: list[object] = []

    def identity_factory(key: str, secret: str, environment: str) -> IdentityClient:
        calls.append(("identity-factory", key, secret, environment))
        return IdentityClient(verification or _verification_result(), calls)

    def snapshot_factory(connection_id: int) -> SnapshotClient:
        calls.append(("snapshot-factory", connection_id))
        return SnapshotClient(calls, snapshot_failure, snapshot_result_factory)

    return (
        ObserverRecoveryService(
            database,
            secret_box,
            identity_client_factory=identity_factory,
            snapshot_client_factory=snapshot_factory,
        ),
        calls,
    )


@pytest.mark.asyncio
async def test_discovers_only_active_testnet_runs_and_returns_safe_grouped_accounts(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, connection_id, run_ids = setup
    service, calls = _service(database, secret_box)
    before = _execution_table_snapshot(database)

    result = await service.recover()

    assert result.active_runs == 2
    assert result.active_contracts == 2
    assert len(result.accounts) == 1
    account = result.accounts[0]
    assert account.connection_id == connection_id
    assert account.user_id == USER_ID
    assert account.api_key == API_KEY
    assert account.api_secret == API_SECRET
    assert account.contracts == ("BTC_USDT", "ETH_USDT")
    assert account.run_ids == run_ids
    assert API_KEY not in repr(account)
    assert API_SECRET not in repr(account)
    assert USER_ID not in repr(account)
    assert calls == [
        ("identity-factory", API_KEY, API_SECRET, "testnet"),
        ("identity", "trading"),
        ("identity-close",),
        ("snapshot-factory", connection_id),
        ("snapshot", "usdt", "BTC_USDT"),
        ("snapshot", "usdt", "ETH_USDT"),
        ("snapshot-close",),
    ]
    after = _execution_table_snapshot(database)
    assert after == before


@pytest.mark.asyncio
async def test_identity_or_allowlist_mismatch_fails_before_snapshot(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, _connection_id, _run_ids = setup
    for verification in (
        _verification_result(user_id="20012"),
        _verification_result(contracts=("BTC_USDT",)),
    ):
        service, calls = _service(database, secret_box, verification=verification)
        with pytest.raises(ObserverRecoveryError) as caught:
            await service.recover()
        assert caught.value.code in {"ACCOUNT_IDENTITY_MISMATCH", "ACCOUNT_SCOPE_MISMATCH"}
        assert not any(call[0] == "snapshot-factory" for call in calls)


@pytest.mark.asyncio
async def test_active_live_or_nontrading_connection_blocks_before_credentials(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, _connection_id, _run_ids = setup
    identity = gate_account_identity_hash(secret_box, USER_ID)
    with database.session() as session:
        connection = ApiConnection(
            name="observer-invalid-readonly",
            environment="testnet",
            purpose="read_only",
            account_identity=identity,
            allowed_contracts_json=encode_allowed_contracts(("BTC_USDT",)),
            api_key_masked="inva••••only",
            api_key_encrypted=secret_box.encrypt("invalid_fixture_key"),
            api_secret_encrypted=secret_box.encrypt("invalid_fixture_secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="observer-invalid-readonly-run",
            connection=connection,
            symbol="BTC_USDT",
        )
        session.add(strategy)
        session.flush()
        session.add(
            StrategyRun(
                strategy_id=strategy.id,
                api_connection_id=connection.id,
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
    service, calls = _service(database, secret_box)
    with pytest.raises(ObserverRecoveryError) as caught:
        await service.recover()
    assert caught.value.code == "ACTIVE_RUN_NOT_TESTNET_TRADING"
    assert calls == []


@pytest.mark.asyncio
async def test_bad_ciphertext_and_snapshot_failure_return_only_stable_codes(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, connection_id, _run_ids = setup
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE api_connections SET api_secret_encrypted='upstream-secret-body' WHERE id=?",
            (connection_id,),
        )
    service, _calls = _service(database, secret_box)
    with pytest.raises(ObserverRecoveryError) as caught:
        await service.recover()
    assert caught.value.code == "CREDENTIAL_DECRYPT_FAILED"
    assert "upstream-secret-body" not in str(caught.value)

    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE api_connections SET api_secret_encrypted=? WHERE id=?",
            (secret_box.encrypt(API_SECRET), connection_id),
        )
    service, _calls = _service(
        database,
        secret_box,
        snapshot_failure=RuntimeError("remote secret response"),
    )
    with pytest.raises(ObserverRecoveryError) as caught:
        await service.recover()
    assert caught.value.code == "RECOVERY_SNAPSHOT_FAILED"
    assert "remote secret response" not in str(caught.value)


@pytest.mark.asyncio
async def test_snapshot_rejects_unsafe_account_or_wrong_contract(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, _connection_id, _run_ids = setup
    for factory in (
        lambda contract: _snapshot(contract=contract, position_mode="single"),
        lambda _contract: _snapshot(contract="SOL_USDT"),
    ):
        service, _calls = _service(
            database, secret_box, snapshot_result_factory=factory
        )
        with pytest.raises(ObserverRecoveryError) as caught:
            await service.recover()
        assert caught.value.code == "RECOVERY_SNAPSHOT_UNSAFE"


@pytest.mark.asyncio
async def test_empty_active_run_set_requires_no_credentials_or_gate_calls(
    setup: tuple[Database, SecretBox, int, tuple[int, int]],
) -> None:
    database, secret_box, _connection_id, _run_ids = setup
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE strategy_runs SET status='stopped', desired_state='stopped', "
            "stopped_at='2026-08-10 00:00:00.000000'"
        )
    service, calls = _service(database, secret_box)
    result = await service.recover()
    assert result.accounts == ()
    assert result.active_runs == 0
    assert result.active_contracts == 0
    assert calls == []
