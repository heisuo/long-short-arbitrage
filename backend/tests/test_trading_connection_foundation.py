from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import inspect

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.core.security import SecretBox
import app.models as models
import app.services.execution_repository as repository_module
import app.services.connections as connection_service
from app.services.gate_trading_client import (
    GateTradingPreflight,
    build_gate_trading_client,
)


IDENTITY_SECRET_BOX = SecretBox(Fernet.generate_key().decode())
CONNECTION_IDENTITY_TRIGGER = "trg_api_connections_execution_identity_immutable"


def _bypass_connection_identity_trigger(
    database: Database, connection_id: int, account_identity: str
) -> None:
    with database.engine.begin() as connection:
        schema_version = connection.exec_driver_sql(
            "PRAGMA schema_version"
        ).scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "DELETE FROM sqlite_master WHERE type='trigger' AND name=?",
            (CONNECTION_IDENTITY_TRIGGER,),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version={schema_version + 1}")
        connection.exec_driver_sql(
            "UPDATE api_connections SET account_identity=? WHERE id=?",
            (account_identity, connection_id),
        )


def _classic_result(*, write: bool, user_id: str = "000123") -> dict[str, object]:
    return {
        "permission_summary": "fixture summary must not be trusted",
        "contracts_count": 2,
        "key_enabled": True,
        "withdrawal_enabled": False,
        "main_key_mode": 1,
        "account_mode": "classic",
        "position_mode": "dual",
        "account": {"user_id": user_id},
        "permissions": [
            {"scope": "futures", "read": True, "write": write},
            {"scope": "spot", "read": True, "write": False},
        ],
        "contract_scope": ["BTC_USDT", "ETH_USDT"],
    }


def test_gate_account_identity_requires_installation_secret_and_is_normalized():
    master_key = Fernet.generate_key().decode()
    secret_box = SecretBox(master_key)
    same_installation = SecretBox(master_key)
    another_installation = SecretBox(Fernet.generate_key().decode())
    identity = connection_service.gate_account_identity_hash(
        secret_box, " 000123 "
    )

    assert identity == connection_service.gate_account_identity_hash(
        same_installation, "123"
    )
    assert identity != connection_service.gate_account_identity_hash(
        another_installation, "123"
    )
    assert len(identity) == 64
    assert identity.isascii() and identity.islower()
    assert not hasattr(connection_service, "stable_identity_hash")
    with pytest.raises(TypeError):
        connection_service.gate_account_identity_hash("123")

    for invalid in ("", "0", "-1", "+1", "1.0", "abc", 123, None):
        with pytest.raises(connection_service.ConnectionVerificationError):
            connection_service.gate_account_identity_hash(secret_box, invalid)


def test_execution_namespace_uses_environment_stable_identity_and_settle_only():
    identity = connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "123"
    )

    first = connection_service.execution_source_namespace(
        "testnet", identity, "USDT"
    )
    second = connection_service.execution_source_namespace(
        "testnet", identity, "usdt"
    )

    assert first == second
    assert identity not in first
    assert len(first) <= 80
    assert all(character.isalnum() or character in "_.:-" for character in first)
    assert "connection" not in first

    for values in (
        ("paper", identity, "usdt"),
        ("testnet", "0" * 64, "usdt"),
        ("testnet", identity, "btc"),
    ):
        with pytest.raises(connection_service.ConnectionVerificationError):
            connection_service.execution_source_namespace(*values)


def test_read_only_and_trading_connection_contracts_accept_only_proven_minimum_permissions():
    read_only = connection_service.validate_gate_connection_result(
        IDENTITY_SECRET_BOX, "read_only", _classic_result(write=False)
    )
    trading = connection_service.validate_gate_connection_result(
        IDENTITY_SECRET_BOX, "trading", _classic_result(write=True)
    )

    assert read_only.purpose == "read_only"
    assert read_only.permission_summary == "永续合约只读"
    assert trading.purpose == "trading"
    assert trading.permission_summary == "永续合约读写（最小权限）"
    assert trading.account_identity == connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "123"
    )
    assert trading.allowed_contracts == ("BTC_USDT", "ETH_USDT")
    assert not hasattr(trading, "raw_account_identity")


@pytest.mark.parametrize(
    ("mutation", "purpose"),
    [
        ({"key_enabled": False}, "trading"),
        ({"withdrawal_enabled": True}, "trading"),
        ({"main_key_mode": 2}, "trading"),
        ({"main_key_mode": 3}, "trading"),
        ({"account_mode": "unified"}, "trading"),
        ({"account_mode": "multi_currency"}, "trading"),
        ({"position_mode": "dual_plus"}, "trading"),
        ({"position_mode": "split"}, "trading"),
        ({"position_mode": "unknown"}, "trading"),
        ({"contract_scope": []}, "trading"),
        ({"contract_scope": ["btc_usdt"]}, "trading"),
        ({"contracts_count": 1}, "trading"),
        ({"permissions": [{"scope": "futures", "read": True, "write": False}]}, "trading"),
        ({"permissions": [{"scope": "futures", "read": True, "write": True}]}, "read_only"),
        (
            {
                "permissions": [
                    {"scope": "futures", "read": True, "write": True},
                    {"scope": "spot", "read": True, "write": True},
                ]
            },
            "trading",
        ),
        (
            {
                "permissions": [
                    {"scope": "futures", "read": True, "write": True},
                    {"scope": "future-new-scope", "read": True, "write": False},
                ]
            },
            "trading",
        ),
    ],
)
def test_gate_connection_contract_fails_closed_for_unsupported_or_unprovable_access(
    mutation: dict[str, object], purpose: str
):
    result = _classic_result(write=purpose == "trading")
    result.update(mutation)

    with pytest.raises(connection_service.ConnectionVerificationError):
        connection_service.validate_gate_connection_result(
            IDENTITY_SECRET_BOX, purpose, result
        )


@pytest.mark.parametrize(
    "missing",
    [
        "key_enabled",
        "withdrawal_enabled",
        "main_key_mode",
        "account_mode",
        "position_mode",
        "account",
        "permissions",
        "contract_scope",
    ],
)
def test_gate_connection_contract_rejects_missing_proof(missing: str):
    result = _classic_result(write=True)
    del result[missing]

    with pytest.raises(connection_service.ConnectionVerificationError):
        connection_service.validate_gate_connection_result(
            IDENTITY_SECRET_BOX, "trading", result
        )


@pytest.fixture
def trading_database(tmp_path) -> Database:
    database = Database(f"sqlite:///{tmp_path / 'trading-foundation.db'}")
    database.migrate()
    return database


@pytest.fixture
def trading_setup(trading_database: Database):
    identity = connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "123"
    )
    with trading_database.session() as session:
        connection = models.ApiConnection(
            name="gate-trading-test",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="TEST••••KEY",
            api_key_encrypted=IDENTITY_SECRET_BOX.encrypt("foundation-fixture-key"),
            api_secret_encrypted=IDENTITY_SECRET_BOX.encrypt(
                "foundation-fixture-secret"
            ),
            status="valid",
        )
        strategy = models.StrategyConfig(
            name="trading-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.commit()
        return strategy.id, connection.id, identity


def test_database_rejects_trading_connection_without_stable_identity(trading_database):
    with pytest.raises(IntegrityError):
        with trading_database.session() as session:
            session.add(
                models.ApiConnection(
                    name="identity-required-for-trading",
                    environment="testnet",
                    purpose="trading",
                    account_identity=None,
                    allowed_contracts_json='["BTC_USDT"]',
                    api_key_masked="NONE••••NONE",
                    api_key_encrypted="encrypted-key",
                    api_secret_encrypted="encrypted-secret",
                    status="valid",
                )
            )
            session.commit()


@pytest.fixture
def trading_repository(trading_database: Database):
    return repository_module.ExecutionRepository(
        trading_database,
        clock=lambda: datetime(2026, 8, 8, 3, 4, 5, tzinfo=timezone.utc),
    )


def _validated_test_preflight_proof(
    repository, connection_id, identity, permit
):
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
        client = build_gate_trading_client(
            repository,
            IDENTITY_SECRET_BOX,
            connection_id,
            http_client=http_client,
        )
        try:
            return await GateTradingPreflight(client, repository).inspect_startup(
                permit, target_leverage=Decimal("20")
            )
        finally:
            await http_client.aclose()

    return asyncio.run(inspect_snapshot())


def _run_cycle_order(
    repository,
    trading_setup,
    *,
    order_kind="ordinary",
    purpose="initial",
    tag="t-trading-foundation",
    quantity="2",
    trigger_price=None,
):
    strategy_id, connection_id, identity = trading_setup
    namespace = connection_service.execution_source_namespace(
        "testnet", identity, "usdt"
    )
    holder_id = f"holder-{tag}"
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", holder_id, 30
    )
    preflight = repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        f"preflight-{tag}",
        {"target_leverage": "20"},
    )
    permit = repository.begin_account_action_dispatch(
        preflight.id, holder_id, expected_version=preflight.version
    )
    proof = _validated_test_preflight_proof(
        repository, connection_id, identity, permit
    )
    run = repository.create_run_after_preflight(
        strategy_id,
        connection_id,
        preflight.id,
        holder_id,
        {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
        proof=proof,
    )
    assert run.source_namespace == namespace
    cycle = repository.create_side_cycle(run.id, "long", 1)
    order = repository.create_managed_order(
        run.id,
        cycle.id,
        kind=order_kind,
        purpose=purpose,
        client_tag=tag,
        requested_quantity=Decimal(quantity),
        reduce_only=purpose in {"take_profit", "emergency_close"},
        trigger_price=trigger_price,
    )
    return run, cycle, order


def _begin_test_account_action(
    repository, trading_setup, action, holder_id
):
    _strategy_id, _connection_id, identity = trading_setup
    assert repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", holder_id, 30
    )
    permit = repository.begin_account_action_dispatch(
        action.id, holder_id, expected_version=action.version
    )
    with repository._database.session() as session:
        persisted = session.get(models.AccountActionJournal, action.id)
        session.expunge(persisted)
    return persisted, permit


def test_trading_connection_cannot_bypass_preflight_with_arbitrary_namespace(
    trading_repository, trading_database, trading_setup
):
    strategy_id, connection_id, _identity = trading_setup

    with pytest.raises(repository_module.StateConflict, match="preflight"):
        trading_repository.create_run(
            strategy_id,
            connection_id,
            "testnet",
            {"symbol": "BTC_USDT"},
            source_namespace="attacker-controlled-namespace",
        )

    with trading_database.session() as session:
        assert session.scalar(select(func.count()).select_from(models.StrategyRun)) == 0


def test_account_action_journal_is_run_independent_scoped_and_deterministically_idempotent(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, identity = trading_setup
    first = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_leverage",
        "leverage-btc-2",
        {"leverage": "2", "mode": "cross"},
    )
    repeated = trading_repository.prepare_account_action(
        connection_id,
        "USDT",
        "BTC_USDT",
        "set_leverage",
        "leverage-btc-2",
        {"mode": "cross", "leverage": "2"},
    )

    assert first.id == repeated.id
    assert not hasattr(first, "run_id")
    assert first.account_identity == identity
    assert first.payload_json == '{"leverage":"2","mode":"cross"}'
    with pytest.raises(repository_module.IdempotencyConflict):
        trading_repository.prepare_account_action(
            connection_id,
            "usdt",
            "BTC_USDT",
            "set_leverage",
            "leverage-btc-2",
            {"leverage": "3", "mode": "cross"},
        )
    with trading_database.session() as session:
        alias = models.ApiConnection(
            name="same-account-second-key",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="ALIA••••KEY",
            api_key_encrypted="encrypted-alias-key",
            api_secret_encrypted="encrypted-alias-secret",
            status="valid",
        )
        session.add(alias)
        session.commit()
        alias_id = alias.id
    alias_replay = trading_repository.prepare_account_action(
        alias_id,
        "usdt",
        "BTC_USDT",
        "set_leverage",
        "leverage-btc-2",
        {"leverage": "2", "mode": "cross"},
    )
    assert alias_replay.id == first.id
    with pytest.raises(repository_module.RepositoryValidationError):
        trading_repository.prepare_account_action(
            connection_id,
            "usdt",
            "BTC_USDT",
            "unreviewed_write",
            "unknown-action",
            {},
        )
    with trading_database.session() as session:
        assert session.scalar(
            select(func.count()).select_from(models.AccountActionJournal)
        ) == 1


def test_account_actions_require_canonical_persisted_contract_allowlist(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, _identity = trading_setup
    allowed = trading_repository.prepare_account_action(
        connection_id, "usdt", "BTC_USDT", "preflight", "allowed-btc", {}
    )
    assert allowed.contract == "BTC_USDT"

    with pytest.raises(repository_module.StateConflict, match="allowlist"):
        trading_repository.prepare_account_action(
            connection_id, "usdt", "ETH_USDT", "preflight", "blocked-eth", {}
        )

    with trading_database.session() as session:
        connection = session.get(models.ApiConnection, connection_id)
        connection.allowed_contracts_json = "oops"
        session.commit()
    with pytest.raises(repository_module.StateConflict, match="allowlist"):
        trading_repository.prepare_account_action(
            connection_id, "usdt", "BTC_USDT", "preflight", "malformed-scope", {}
        )


def test_journal_and_intent_dispatching_are_durable_and_never_revert_to_prepared(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, _identity = trading_setup
    journal = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "preflight-one",
        {"position_mode": "dual"},
    )
    with trading_database.session() as session:
        assert session.get(models.AccountActionJournal, journal.id).status == "prepared"
    dispatching, _permit = _begin_test_account_action(
        trading_repository,
        trading_setup,
        journal,
        "holder-t-dispatching-durable",
    )
    assert dispatching.status == "dispatching"

    run, _cycle, _order = _run_cycle_order(
        trading_repository, trading_setup, tag="t-dispatching-durable"
    )
    intent = trading_repository.prepare_intent(
        run.id, "long", "create_order", "intent-dispatch", {"size": "2"}
    )
    intent = trading_repository.transition_intent(
        intent.id, "dispatching", expected_version=intent.version
    )

    # These persisted states cover crashes after the durable commit and before
    # call, before response, and after response but before local result commit.
    for _crash_window in range(3):
        with trading_database.session() as session:
            assert session.get(models.AccountActionJournal, journal.id).status == "dispatching"
            assert session.get(models.ExecutionIntent, intent.id).status == "dispatching"
    with pytest.raises(repository_module.StateConflict):
        trading_repository.transition_intent(
            intent.id, "prepared", expected_version=intent.version
        )
    with pytest.raises(repository_module.StateConflict):
        trading_repository.transition_account_action(
            journal.id, "prepared", expected_version=dispatching.version
        )


def test_intent_and_journal_converge_only_through_explicit_allowed_transitions(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, _identity = trading_setup
    action = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "set_position_mode",
        "preflight-two",
        {"position_mode": "dual"},
    )
    action, _permit = _begin_test_account_action(
        trading_repository,
        trading_setup,
        action,
        "holder-t-intent-convergence",
    )
    action = trading_repository.transition_account_action(
        action.id, "unknown", expected_version=action.version
    )
    with pytest.raises(repository_module.StateConflict, match="validated exchange"):
        trading_repository.transition_account_action(
            action.id,
            "confirmed",
            gate_result_id="123",
            expected_version=action.version,
        )
    action = trading_repository.transition_account_action(
        action.id,
        "failed",
        error_code="manual_reconcile_failed",
        expected_version=action.version,
    )
    assert action.status == "failed"

    run, _cycle, _order = _run_cycle_order(
        trading_repository, trading_setup, tag="t-intent-convergence"
    )
    intent = trading_repository.prepare_intent(
        run.id, "long", "create_order", "intent-convergence", {}
    )
    for status in ("dispatching", "unknown"):
        intent = trading_repository.transition_intent(
            intent.id, status, expected_version=intent.version
        )
    intent = trading_repository.transition_intent(
        intent.id,
        "submitted",
        gate_order_id="456",
        expected_version=intent.version,
    )
    intent = trading_repository.transition_intent(
        intent.id, "confirmed", expected_version=intent.version
    )
    assert intent.status == "confirmed"
    assert intent.gate_order_id == "456"
    assert intent.gate_order_id_format_version == 1
    with pytest.raises(IntegrityError):
        with trading_database.engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE execution_intents SET gate_order_id='00456' WHERE id=?",
                (intent.id,),
            )

    failed = trading_repository.prepare_intent(
        run.id, "short", "cancel_order", "intent-failed", {}
    )
    failed = trading_repository.transition_intent(
        failed.id, "dispatching", expected_version=failed.version
    )
    failed = trading_repository.transition_intent(
        failed.id,
        "failed",
        error_code="gate_rejected",
        expected_version=failed.version,
    )
    assert failed.status == "failed"
    with pytest.raises(repository_module.StateConflict):
        trading_repository.transition_intent(
            failed.id, "confirmed", expected_version=failed.version
        )


def test_prepared_account_action_rejects_result_metadata_until_dispatching_commits(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, _identity = trading_setup
    action = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "prepared-action-metadata-boundary",
        {},
    )

    for status in ("prepared", "dispatching"):
        for metadata in (
            {"gate_result_id": "123"},
            {"error_code": "gate_rejected"},
            {"gate_result_id": "123", "error_code": "gate_rejected"},
        ):
            with pytest.raises(
                repository_module.StateConflict, match="prepared.*metadata"
            ):
                trading_repository.transition_account_action(
                    action.id,
                    status,
                    expected_version=action.version,
                    **metadata,
                )
            with trading_database.session() as session:
                stored = session.get(models.AccountActionJournal, action.id)
                assert stored.status == "prepared"
                assert stored.gate_result_id is None
                assert stored.error_code is None
                assert stored.version == action.version

    dispatching, _permit = _begin_test_account_action(
        trading_repository,
        trading_setup,
        action,
        "prepared-action-worker",
    )
    assert dispatching.status == "dispatching"
    assert dispatching.gate_result_id is None
    assert dispatching.error_code is None
    assert dispatching.version == action.version + 1


def test_prepared_intent_rejects_result_metadata_until_dispatching_commits(
    trading_repository, trading_database, trading_setup
):
    run, _cycle, _order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-prep-intent-boundary",
    )
    intent = trading_repository.prepare_intent(
        run.id,
        "long",
        "create_order",
        "prepared-intent-metadata-boundary",
        {},
    )

    for status in ("prepared", "dispatching"):
        for metadata in (
            {"gate_order_id": "456"},
            {"error_code": "gate_rejected"},
            {"gate_order_id": "456", "error_code": "gate_rejected"},
        ):
            with pytest.raises(
                repository_module.StateConflict, match="prepared.*metadata"
            ):
                trading_repository.transition_intent(
                    intent.id,
                    status,
                    expected_version=intent.version,
                    **metadata,
                )
            with trading_database.session() as session:
                stored = session.get(models.ExecutionIntent, intent.id)
                assert stored.status == "prepared"
                assert stored.gate_order_id is None
                assert stored.error_code is None
                assert stored.version == intent.version

    dispatching = trading_repository.transition_intent(
        intent.id, "dispatching", expected_version=intent.version
    )
    assert dispatching.status == "dispatching"
    assert dispatching.gate_order_id is None
    assert dispatching.error_code is None
    assert dispatching.version == intent.version + 1


def test_same_status_replay_binds_missing_account_action_metadata_once(
    trading_repository, trading_setup
):
    _strategy_id, connection_id, _identity = trading_setup
    action = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "same-status-action-metadata",
        {},
    )
    action, _permit = _begin_test_account_action(
        trading_repository,
        trading_setup,
        action,
        "same-status-action-worker",
    )
    bound = trading_repository.transition_account_action(
        action.id,
        "dispatching",
        expected_version=action.version,
        gate_result_id="123",
        error_code="response_uncertain",
    )
    repeated = trading_repository.transition_account_action(
        action.id,
        "dispatching",
        expected_version=bound.version,
        gate_result_id="123",
        error_code="response_uncertain",
    )
    preserved = trading_repository.transition_account_action(
        action.id,
        "unknown",
        expected_version=repeated.version,
    )

    assert bound.gate_result_id == "123"
    assert bound.error_code == "response_uncertain"
    assert bound.version == action.version + 1
    assert repeated.version == bound.version
    assert preserved.gate_result_id == "123"
    assert preserved.error_code == "response_uncertain"
    with pytest.raises(repository_module.IdempotencyConflict):
        trading_repository.transition_account_action(
            action.id,
            "unknown",
            expected_version=preserved.version,
            gate_result_id="456",
        )
    with pytest.raises(repository_module.IdempotencyConflict):
        trading_repository.transition_account_action(
            action.id,
            "unknown",
            expected_version=preserved.version,
            error_code="different_error",
        )


def test_same_status_replay_binds_missing_intent_metadata_once(
    trading_repository, trading_setup
):
    run, _cycle, _order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-same-status-intent-metadata",
    )
    intent = trading_repository.prepare_intent(
        run.id,
        "long",
        "create_order",
        "same-status-intent-metadata",
        {},
    )
    intent = trading_repository.transition_intent(
        intent.id, "dispatching", expected_version=intent.version
    )
    bound = trading_repository.transition_intent(
        intent.id,
        "dispatching",
        expected_version=intent.version,
        gate_order_id="789",
        error_code="response_uncertain",
    )
    repeated = trading_repository.transition_intent(
        intent.id,
        "dispatching",
        expected_version=bound.version,
        gate_order_id="789",
        error_code="response_uncertain",
    )
    preserved = trading_repository.transition_intent(
        intent.id,
        "unknown",
        expected_version=repeated.version,
    )

    assert bound.gate_order_id == "789"
    assert bound.gate_order_id_format_version == 1
    assert bound.error_code == "response_uncertain"
    assert bound.version == intent.version + 1
    assert repeated.version == bound.version
    assert preserved.gate_order_id == "789"
    assert preserved.error_code == "response_uncertain"
    with pytest.raises(repository_module.IdempotencyConflict):
        trading_repository.transition_intent(
            intent.id,
            "unknown",
            expected_version=preserved.version,
            gate_order_id="790",
        )
    with pytest.raises(repository_module.IdempotencyConflict):
        trading_repository.transition_intent(
            intent.id,
            "unknown",
            expected_version=preserved.version,
            error_code="different_error",
        )


def test_generic_binding_rejects_all_price_parent_child_combinations(
    trading_repository, trading_database, trading_setup
):
    run, cycle, price_order = _run_cycle_order(
        trading_repository,
        trading_setup,
        order_kind="price_triggered",
        purpose="replenishment",
        tag="t-price-parent-child",
        trigger_price=Decimal("90"),
    )
    for supplied in (
        {"gate_price_order_id": "100"},
        {"gate_order_id": "200"},
        {"gate_order_id": "200", "gate_price_order_id": "100"},
    ):
        with pytest.raises(repository_module.StateConflict, match="specialized"):
            trading_repository.bind_managed_order_ids(
                price_order.id,
                expected_version=price_order.version,
                **supplied,
            )

    ordinary = trading_repository.create_managed_order(
        run.id,
        cycle.id,
        kind="ordinary",
        purpose="initial",
        client_tag="t-ordinary-shared-domain",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    assert ordinary.gate_order_id_format_version == 1
    bound = trading_repository.bind_managed_order_ids(
        ordinary.id, gate_order_id="200", expected_version=ordinary.version
    )
    assert bound.gate_order_id == "200"
    with pytest.raises(repository_module.RepositoryValidationError):
        trading_repository.bind_managed_order_ids(
            ordinary.id, gate_order_id="00201", expected_version=ordinary.version
        )
    with pytest.raises(IntegrityError):
        with trading_database.engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE managed_orders SET gate_order_id='00201' WHERE id=?",
                (ordinary.id,),
            )


def test_price_fill_requires_specialized_trigger_provenance_not_only_two_ids(
    trading_repository, trading_database, trading_setup
):
    _run, cycle, order = _run_cycle_order(
        trading_repository,
        trading_setup,
        order_kind="price_triggered",
        purpose="replenishment",
        tag="t-price-fake-child",
        trigger_price=Decimal("90"),
    )
    with trading_database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE managed_orders SET gate_price_order_id='100', gate_order_id='200', "
            "status='submitted' WHERE id=?",
            (order.id,),
        )
    with pytest.raises(repository_module.FillConflict, match="provenance|trigger"):
        trading_repository.record_fill(
            cycle.id,
            order.id,
            "990",
            1,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=datetime(2026, 8, 8, 2, 1, tzinfo=timezone.utc),
        )


def test_managed_order_status_uses_optimistic_explicit_state_machine(
    trading_repository, trading_setup
):
    _run, _cycle, order = _run_cycle_order(
        trading_repository, trading_setup, tag="t-order-state-machine"
    )
    submitted = trading_repository.transition_managed_order(
        order.id, "submitted", expected_version=order.version
    )
    opened = trading_repository.transition_managed_order(
        order.id, "open", expected_version=submitted.version
    )
    with pytest.raises(repository_module.StateConflict):
        trading_repository.transition_managed_order(
            order.id, "prepared", expected_version=opened.version
        )
    with pytest.raises(repository_module.StateConflict):
        trading_repository.transition_managed_order(
            order.id, "filled", expected_version=submitted.version
        )


def test_generic_terminal_transition_and_capless_terminal_fill_fail_closed(
    trading_repository, trading_database, trading_setup
):
    _run, cycle, order = _run_cycle_order(
        trading_repository, trading_setup, tag="t-terminal-order-fill"
    )
    submitted = trading_repository.transition_managed_order(
        order.id, "submitted", expected_version=order.version
    )
    opened = trading_repository.transition_managed_order(
        order.id, "open", expected_version=submitted.version
    )
    with pytest.raises(repository_module.StateConflict, match="specialized"):
        trading_repository.transition_managed_order(
            order.id, "canceled", expected_version=opened.version
        )
    with trading_database.engine.begin() as connection:
        connection.exec_driver_sql("PRAGMA ignore_check_constraints=ON")
        connection.exec_driver_sql(
            "UPDATE managed_orders SET status='canceled', "
            "terminal_fill_quantity=NULL WHERE id=?",
            (order.id,),
        )
        connection.exec_driver_sql("PRAGMA ignore_check_constraints=OFF")
    with pytest.raises(repository_module.FillConflict, match="missing terminal"):
        trading_repository.record_fill(
            cycle.id,
            order.id,
            "91",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=datetime(2026, 8, 8, 2, 1, tzinfo=timezone.utc),
        )
    with trading_database.session() as session:
        stored = session.get(models.ManagedOrder, order.id)
        assert stored.status == "canceled"
        assert stored.version == opened.version
        assert stored.filled_quantity == Decimal("0")
        assert session.scalar(select(func.count()).select_from(models.ExecutionFill)) == 0


def _fill(order, cycle, trade_id, quantity="1", price="100"):
    return {
        "side_cycle_id": cycle.id,
        "managed_order_id": order.id,
        "gate_trade_id": trade_id,
        "layer_no": 0,
        "quantity": Decimal(quantity),
        "price": Decimal(price),
        "fee": Decimal("0"),
        "occurred_at": datetime(2026, 8, 8, 2, int(trade_id), tzinfo=timezone.utc),
    }


def test_complete_fill_batch_is_atomic_idempotent_and_advances_watermark(
    trading_repository, trading_database, trading_setup
):
    _run, cycle, order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-fill-watermark-success",
        quantity="2",
    )
    through = datetime(2026, 8, 8, 2, 30, tzinfo=timezone.utc)
    fills, watermark = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [_fill(order, cycle, "1"), _fill(order, cycle, "2")],
        complete_through=through,
        overlap_window_version=1,
    )
    repeated, repeated_watermark = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [_fill(order, cycle, "1"), _fill(order, cycle, "2")],
        complete_through=through,
        overlap_window_version=1,
    )
    assert len(fills) == len(repeated) == 2
    assert watermark.last_gate_time == through
    assert watermark.last_gate_trade_id == "2"
    assert repeated_watermark.version == watermark.version
    with trading_database.session() as session:
        assert session.scalar(select(func.count()).select_from(models.ExecutionFill)) == 2


def test_empty_fill_windows_advance_time_without_fabricating_a_trade_cursor(
    trading_repository, trading_setup
):
    _strategy_id, _connection_id, identity = trading_setup
    namespace = connection_service.execution_source_namespace(
        "testnet", identity, "usdt"
    )
    first_time = datetime(2026, 8, 8, 2, 30, tzinfo=timezone.utc)
    _fills, first = trading_repository.ingest_fill_batch(
        namespace,
        "usdt",
        [],
        complete_through=first_time,
        overlap_window_version=1,
    )
    _fills, later = trading_repository.ingest_fill_batch(
        namespace,
        "usdt",
        [],
        complete_through=first_time + timedelta(minutes=1),
        overlap_window_version=1,
    )
    _fills, wider = trading_repository.ingest_fill_batch(
        namespace,
        "usdt",
        [],
        complete_through=later.last_gate_time,
        overlap_window_version=2,
    )
    _fills, repeated = trading_repository.ingest_fill_batch(
        namespace,
        "usdt",
        [],
        complete_through=wider.last_gate_time,
        overlap_window_version=2,
    )

    assert "last_gate_trade_id" not in inspect.signature(
        trading_repository.ingest_fill_batch
    ).parameters
    assert first.last_gate_trade_id is None
    assert later.last_gate_trade_id is None
    assert later.version == first.version + 1
    assert wider.version == later.version + 1
    assert repeated.version == wider.version


def test_fill_watermark_cursor_is_numeric_batch_max_and_never_moves_backwards(
    trading_repository, trading_database, trading_setup
):
    _run, cycle, order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-fill-derived-cursor",
        quantity="4",
    )
    through = datetime(2026, 8, 8, 2, 30, tzinfo=timezone.utc)
    _fills, first = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [_fill(order, cycle, "9"), _fill(order, cycle, "10")],
        complete_through=through,
        overlap_window_version=1,
    )
    _fills, empty = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [],
        complete_through=through + timedelta(minutes=1),
        overlap_window_version=1,
    )
    _fills, overlap = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [_fill(order, cycle, "8")],
        complete_through=through + timedelta(minutes=2),
        overlap_window_version=1,
    )
    _fills, advanced = trading_repository.ingest_fill_batch(
        order.source_namespace,
        "usdt",
        [_fill(order, cycle, "11")],
        complete_through=overlap.last_gate_time,
        overlap_window_version=1,
    )

    assert first.last_gate_trade_id == "10"
    assert empty.last_gate_trade_id == "10"
    assert overlap.last_gate_trade_id == "10"
    assert advanced.last_gate_trade_id == "11"
    assert advanced.version == overlap.version + 1
    with pytest.raises(repository_module.StateConflict, match="backwards"):
        trading_repository.ingest_fill_batch(
            order.source_namespace,
            "usdt",
            [],
            complete_through=through + timedelta(minutes=1),
            overlap_window_version=1,
        )
    with trading_database.session() as session:
        stored = session.scalar(select(models.FillWatermark))
        assert stored.last_gate_time == advanced.last_gate_time
        assert stored.last_gate_trade_id == "11"
        assert stored.version == advanced.version


def test_fill_after_closed_upper_bound_rolls_back_fills_and_watermark(
    trading_repository, trading_database, trading_setup
):
    _run, cycle, order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-fill-closed-bound",
        quantity="2",
    )
    fills = [_fill(order, cycle, "21"), _fill(order, cycle, "22")]
    fills[1]["occurred_at"] = datetime(
        2026, 8, 8, 3, 1, tzinfo=timezone.utc
    )

    with pytest.raises(repository_module.StateConflict, match="complete"):
        trading_repository.ingest_fill_batch(
            order.source_namespace,
            "usdt",
            fills,
            complete_through=datetime(2026, 8, 8, 3, tzinfo=timezone.utc),
            overlap_window_version=1,
        )

    with trading_database.session() as session:
        assert session.scalar(select(func.count()).select_from(models.ExecutionFill)) == 0
        assert session.scalar(select(func.count()).select_from(models.FillWatermark)) == 0
        assert session.get(models.ManagedOrder, order.id).filled_quantity == Decimal("0")


@pytest.mark.parametrize("failure", ["truncated", "conflict", "invalid"])
def test_failed_or_truncated_fill_batch_rolls_back_every_fill_and_watermark(
    trading_repository, trading_database, trading_setup, failure
):
    _run, cycle, order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag=f"t-fill-watermark-{failure}",
        quantity="2",
    )
    fills = [_fill(order, cycle, "11"), _fill(order, cycle, "12")]
    if failure == "conflict":
        fills[1]["quantity"] = Decimal("2")
    if failure == "invalid":
        fills[1]["occurred_at"] = datetime(2026, 8, 8)
    with pytest.raises(repository_module.ExecutionRepositoryError):
        trading_repository.ingest_fill_batch(
            order.source_namespace,
            "usdt",
            fills,
            complete_through=datetime(2026, 8, 8, 3, tzinfo=timezone.utc),
            overlap_window_version=1,
            truncated=failure == "truncated",
        )
    with trading_database.session() as session:
        assert session.scalar(select(func.count()).select_from(models.ExecutionFill)) == 0
        assert session.scalar(select(func.count()).select_from(models.FillWatermark)) == 0
        assert session.get(models.ManagedOrder, order.id).filled_quantity == Decimal("0")


def test_account_contract_execution_lease_is_database_serialized_across_keys(
    trading_database, trading_setup
):
    _strategy_id, _connection_id, identity = trading_setup

    def acquire(holder):
        repository = repository_module.ExecutionRepository(trading_database)
        return repository.acquire_execution_lease(
            "testnet", identity, "usdt", "BTC_USDT", holder, 30
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, ("key-one", "key-two")))
    assert sorted(results) == [False, True]
    with trading_database.session() as session:
        assert session.scalar(
            select(func.count()).select_from(models.AccountContractExecutionLease)
        ) == 1


def test_confirmed_preflight_and_run_creation_are_atomic_inside_identity_lease(
    trading_repository, trading_database, trading_setup
):
    strategy_id, connection_id, identity = trading_setup
    assert trading_repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "preflight-worker", 30
    )
    action = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "preflight-run",
        {"target_leverage": "20"},
    )
    permit = trading_repository.begin_account_action_dispatch(
        action.id, "preflight-worker", expected_version=action.version
    )
    proof = _validated_test_preflight_proof(
        trading_repository, connection_id, identity, permit
    )
    run = trading_repository.create_run_after_preflight(
        strategy_id,
        connection_id,
        action.id,
        "preflight-worker",
        {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
        proof=proof,
    )
    assert run.status == "starting"
    assert run.settle == "usdt"
    assert run.contract == "BTC_USDT"
    assert run.source_namespace == connection_service.execution_source_namespace(
        "testnet", identity, "usdt"
    )
    with trading_database.session() as session:
        assert session.get(models.AccountActionJournal, action.id).status == "confirmed"
    with pytest.raises(repository_module.StateConflict):
        trading_repository.create_run_after_preflight(
            strategy_id,
            connection_id,
            action.id,
            "preflight-worker",
            {"symbol": "BTC_USDT", "settle": "usdt", "leverage": "20"},
            proof=proof,
        )
    with trading_database.session() as session:
        assert session.scalar(select(func.count()).select_from(models.StrategyRun)) == 1


def test_run_creation_rechecks_contract_allowlist_even_for_persisted_preflight(
    trading_repository, trading_database, trading_setup
):
    _strategy_id, connection_id, identity = trading_setup
    with trading_database.session() as session:
        strategy = models.StrategyConfig(
            name="blocked-eth-strategy",
            api_connection_id=connection_id,
            symbol="ETH_USDT",
            settle="usdt",
        )
        action = models.AccountActionJournal(
            api_connection_id=connection_id,
            environment="testnet",
            account_identity=identity,
            settle="usdt",
            contract="ETH_USDT",
            kind="preflight",
            idempotency_key="persisted-eth-preflight",
            payload_json="{}",
            status="prepared",
        )
        session.add_all([strategy, action])
        session.commit()
        strategy_id = strategy.id
        action_id = action.id
        action_version = action.version
    assert trading_repository.acquire_execution_lease(
        "testnet", identity, "usdt", "ETH_USDT", "blocked-eth-worker", 30
    )

    with pytest.raises(repository_module.StateConflict, match="allowlist"):
        trading_repository.begin_account_action_dispatch(
            action_id,
            "blocked-eth-worker",
            expected_version=action_version,
        )

    with trading_database.session() as session:
        assert session.get(models.AccountActionJournal, action_id).status == "prepared"
        assert session.scalar(select(func.count()).select_from(models.StrategyRun)) == 0


@pytest.mark.parametrize(
    "protected_status", ["starting", "running", "paused", "reconciling", "error"]
)
def test_execution_lease_rejects_every_run_state_that_may_still_own_positions(
    trading_repository, trading_database, trading_setup, protected_status
):
    run, _cycle, _order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag=f"t-protected-{protected_status}",
    )
    with trading_database.session() as session:
        session.get(models.StrategyRun, run.id).status = protected_status
        session.commit()
    _strategy_id, _connection_id, identity = trading_setup
    assert not trading_repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "other-key", 30
    )


def test_run_snapshot_survives_raw_strategy_mutation_and_blocks_second_btc_run(
    trading_repository, trading_database, trading_setup
):
    first_run, _cycle, _order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-immutable-btc-run",
    )
    _strategy_id, connection_id, identity = trading_setup
    with trading_database.session() as session:
        first_strategy = session.get(models.StrategyConfig, first_run.strategy_id)
        first_strategy.symbol = "ETH_USDT"
        first_lease = session.scalar(select(models.AccountContractExecutionLease))
        session.delete(first_lease)
        second_strategy = models.StrategyConfig(
            name="second-btc-strategy",
            api_connection_id=connection_id,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(second_strategy)
        session.commit()
        second_strategy_id = second_strategy.id

    with pytest.raises(
        IntegrityError, match="strategy run execution identity is immutable"
    ):
        with trading_database.engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE strategy_runs SET contract='ETH_USDT' WHERE id=?",
                (first_run.id,),
            )

    assert first_run.settle == "usdt"
    assert first_run.contract == "BTC_USDT"
    assert not trading_repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "second-btc-worker", 30
    )

    action = trading_repository.prepare_account_action(
        connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "second-btc-preflight",
        {},
    )
    with trading_database.session() as session:
        session.add(
            models.AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="BTC_USDT",
                holder_id="second-btc-worker",
                heartbeat_at=datetime(2026, 8, 8, 3, 4, 5, tzinfo=timezone.utc),
                expires_at=datetime(2026, 8, 8, 3, 5, 5, tzinfo=timezone.utc),
            )
        )
        session.commit()

    with pytest.raises(repository_module.StateConflict, match="protected"):
        trading_repository.begin_account_action_dispatch(
            action.id,
            "second-btc-worker",
            expected_version=action.version,
        )


@pytest.mark.parametrize("reference_kind", ["run", "journal"])
def test_referenced_connection_execution_identity_is_database_immutable(
    trading_repository, trading_database, trading_setup, reference_kind
):
    _strategy_id, connection_id, _identity = trading_setup
    if reference_kind == "run":
        _run_cycle_order(
            trading_repository,
            trading_setup,
            tag="t-connection-identity-trigger",
        )
    else:
        trading_repository.prepare_account_action(
            connection_id,
            "usdt",
            "BTC_USDT",
            "preflight",
            "connection-identity-trigger",
            {},
        )

    another_identity = connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "456"
    )
    for assignment, parameters in (
        ("environment='live'", ()),
        ("purpose='read_only'", ()),
        ("account_identity=?", (another_identity,)),
    ):
        with pytest.raises(
            IntegrityError, match="referenced connection execution identity is immutable"
        ):
            with trading_database.engine.begin() as connection:
                connection.exec_driver_sql(
                    f"UPDATE api_connections SET {assignment} WHERE id=?",
                    (*parameters, connection_id),
                )

    with trading_database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT environment, purpose, account_identity "
            "FROM api_connections WHERE id=?",
            (connection_id,),
        ).one() == ("testnet", "trading", trading_setup[2])


def test_protected_lease_uses_frozen_run_namespace_after_connection_corruption(
    trading_repository, trading_database, trading_setup
):
    first_run, _cycle, _order = _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-corrupt-connection-lease",
    )
    _strategy_id, connection_id, identity = trading_setup
    with trading_database.session() as session:
        session.delete(session.scalar(select(models.AccountContractExecutionLease)))
        session.commit()
    corrupted_identity = connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "456"
    )
    _bypass_connection_identity_trigger(
        trading_database, connection_id, corrupted_identity
    )

    assert first_run.source_namespace == connection_service.execution_source_namespace(
        "testnet", identity, "usdt"
    )
    assert not trading_repository.acquire_execution_lease(
        "testnet", identity, "usdt", "BTC_USDT", "corruption-worker", 30
    )


def test_protected_run_creation_uses_frozen_namespace_after_other_connection_corruption(
    trading_repository, trading_database, trading_setup
):
    _run_cycle_order(
        trading_repository,
        trading_setup,
        tag="t-corrupt-connection-run",
    )
    _strategy_id, first_connection_id, identity = trading_setup
    with trading_database.session() as session:
        session.delete(session.scalar(select(models.AccountContractExecutionLease)))
        session.commit()
    corrupted_identity = connection_service.gate_account_identity_hash(
        IDENTITY_SECRET_BOX, "456"
    )
    _bypass_connection_identity_trigger(
        trading_database, first_connection_id, corrupted_identity
    )

    with trading_database.session() as session:
        second_connection = models.ApiConnection(
            name="same-account-second-connection",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="TEST••••KEY",
            api_key_encrypted="encrypted-key-two",
            api_secret_encrypted="encrypted-secret-two",
            status="valid",
        )
        second_strategy = models.StrategyConfig(
            name="same-account-second-strategy",
            connection=second_connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(second_strategy)
        session.commit()
        second_connection_id = second_connection.id
        second_strategy_id = second_strategy.id
    action = trading_repository.prepare_account_action(
        second_connection_id,
        "usdt",
        "BTC_USDT",
        "preflight",
        "same-account-second-preflight",
        {},
    )
    with trading_database.session() as session:
        session.add(
            models.AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="BTC_USDT",
                holder_id="same-account-second-worker",
                heartbeat_at=datetime(2026, 8, 8, 3, 4, 5, tzinfo=timezone.utc),
                expires_at=datetime(2026, 8, 8, 3, 5, 5, tzinfo=timezone.utc),
            )
        )
        session.commit()

    with pytest.raises(repository_module.StateConflict, match="protected"):
        trading_repository.begin_account_action_dispatch(
            action.id,
            "same-account-second-worker",
            expected_version=action.version,
        )
