"""Read-only discovery and restart evidence for the Gate TestNet observer."""

from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Any, Callable, Protocol

from sqlalchemy import select

from app.core.database import Database
from app.core.security import SecretBox
from app.models import ApiConnection, StrategyRun
from app.services.connections import (
    ConnectionVerificationError,
    gate_account_identity_hash,
    parse_allowed_contracts,
    validate_gate_connection_result,
)
from app.services.execution_repository import ExecutionRepository
from app.services.gate_client import GateReadOnlyClient
from app.services.gate_trading_client import build_gate_trading_client


_ACTIVE_STATUSES = frozenset({"starting", "running", "reconciling", "paused"})
_USER_ID_RE = re.compile(r"[1-9][0-9]{0,18}\Z")
_MAX_ACTIVE_RUNS = 10_000


class ObserverRecoveryError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class _IdentityClient(Protocol):
    async def test_connection(self, *, purpose: str) -> dict[str, object]: ...
    async def aclose(self) -> None: ...


class _SnapshotClient(Protocol):
    async def snapshot(self, settle: str, contract: str) -> object: ...
    async def aclose(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ObserverAccount:
    connection_id: int
    user_id: str = field(repr=False)
    api_key: str = field(repr=False)
    api_secret: str = field(repr=False)
    contracts: tuple[str, ...]
    run_ids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class ObserverRecoveryResult:
    accounts: tuple[ObserverAccount, ...]
    active_runs: int
    active_contracts: int


@dataclass(frozen=True, slots=True)
class _ConnectionTargets:
    connection: ApiConnection
    contracts: tuple[str, ...]
    run_ids: tuple[int, ...]


async def _safe_close(client: object) -> None:
    close = getattr(client, "aclose", None)
    if callable(close):
        await close()


class ObserverRecoveryService:
    def __init__(
        self,
        database: Database,
        secret_box: SecretBox,
        *,
        identity_client_factory: Callable[[str, str, str], _IdentityClient] | None = None,
        snapshot_client_factory: Callable[[int], _SnapshotClient] | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        if not isinstance(database, Database) or not isinstance(secret_box, SecretBox):
            raise ValueError("observer recovery dependencies are invalid")
        if type(timeout_seconds) not in {int, float} or not 0 < float(timeout_seconds) <= 30:
            raise ValueError("observer recovery timeout is outside bounds")
        self._database = database
        self._secret_box = secret_box
        self._repository = ExecutionRepository(database)
        timeout = float(timeout_seconds)
        self._identity_client_factory = identity_client_factory or (
            lambda key, secret, environment: GateReadOnlyClient(
                key, secret, environment, timeout_seconds=timeout
            )
        )
        self._snapshot_client_factory = snapshot_client_factory or (
            lambda connection_id: build_gate_trading_client(
                self._repository,
                self._secret_box,
                connection_id,
                timeout_seconds=timeout,
            )
        )
        if not callable(self._identity_client_factory) or not callable(
            self._snapshot_client_factory
        ):
            raise ValueError("observer recovery factories are invalid")

    def _discover(self) -> tuple[_ConnectionTargets, ...]:
        try:
            with self._database.session() as session:
                rows = session.execute(
                    select(StrategyRun, ApiConnection)
                    .join(ApiConnection, ApiConnection.id == StrategyRun.api_connection_id)
                    .where(
                        StrategyRun.desired_state == "running",
                        StrategyRun.status.in_(_ACTIVE_STATUSES),
                    )
                    .order_by(StrategyRun.api_connection_id, StrategyRun.id)
                    .limit(_MAX_ACTIVE_RUNS + 1)
                ).all()
                if len(rows) > _MAX_ACTIVE_RUNS:
                    raise ObserverRecoveryError("ACTIVE_RUN_LIMIT_EXCEEDED")
                grouped: dict[int, tuple[ApiConnection, list[str], list[int]]] = {}
                for run, connection in rows:
                    if (
                        run.environment != "testnet"
                        or connection.environment != "testnet"
                        or connection.purpose != "trading"
                        or connection.status != "valid"
                        or connection.account_identity is None
                        or run.settle != "usdt"
                        or run.contract is None
                    ):
                        raise ObserverRecoveryError(
                            "ACTIVE_RUN_NOT_TESTNET_TRADING"
                        )
                    try:
                        allowed = parse_allowed_contracts(
                            connection.allowed_contracts_json
                        )
                    except ConnectionVerificationError:
                        raise ObserverRecoveryError("PERSISTED_SCOPE_INVALID") from None
                    if run.contract not in allowed:
                        raise ObserverRecoveryError("ACTIVE_CONTRACT_OUTSIDE_SCOPE")
                    existing = grouped.get(connection.id)
                    if existing is None:
                        grouped[connection.id] = (connection, [run.contract], [run.id])
                    else:
                        existing[1].append(run.contract)
                        existing[2].append(run.id)
                results: list[_ConnectionTargets] = []
                for connection_id in sorted(grouped):
                    connection, contracts, run_ids = grouped[connection_id]
                    session.expunge(connection)
                    results.append(
                        _ConnectionTargets(
                            connection=connection,
                            contracts=tuple(sorted(set(contracts))),
                            run_ids=tuple(run_ids),
                        )
                    )
                return tuple(results)
        except ObserverRecoveryError:
            raise
        except Exception:
            raise ObserverRecoveryError("DISCOVERY_FAILED") from None

    def _decrypt(self, connection: ApiConnection) -> tuple[str, str]:
        try:
            key = self._secret_box.decrypt(connection.api_key_encrypted)
            secret = self._secret_box.decrypt(connection.api_secret_encrypted)
        except Exception:
            raise ObserverRecoveryError("CREDENTIAL_DECRYPT_FAILED") from None
        return key, secret

    async def _validate_identity(
        self,
        target: _ConnectionTargets,
        api_key: str,
        api_secret: str,
    ) -> str:
        try:
            client = self._identity_client_factory(api_key, api_secret, "testnet")
        except Exception:
            raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED") from None
        result: dict[str, object] | None = None
        try:
            result = await client.test_connection(purpose="trading")
        except Exception:
            raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED") from None
        finally:
            try:
                await _safe_close(client)
            except Exception:
                if result is not None:
                    raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED") from None
        try:
            verified = validate_gate_connection_result(
                self._secret_box, "trading", result
            )
        except ConnectionVerificationError:
            raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED") from None
        account = result.get("account") if isinstance(result, dict) else None
        user_id = account.get("user_id") if isinstance(account, dict) else None
        if not isinstance(user_id, str):
            raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED")
        canonical_user_id = user_id.lstrip("0")
        if _USER_ID_RE.fullmatch(canonical_user_id) is None:
            raise ObserverRecoveryError("ACCOUNT_VALIDATION_FAILED")
        connection = target.connection
        if (
            verified.account_identity != connection.account_identity
            or gate_account_identity_hash(
                self._secret_box, canonical_user_id
            )
            != connection.account_identity
        ):
            raise ObserverRecoveryError("ACCOUNT_IDENTITY_MISMATCH")
        try:
            persisted_scope = parse_allowed_contracts(
                connection.allowed_contracts_json
            )
        except ConnectionVerificationError:
            raise ObserverRecoveryError("PERSISTED_SCOPE_INVALID") from None
        if verified.allowed_contracts != persisted_scope:
            raise ObserverRecoveryError("ACCOUNT_SCOPE_MISMATCH")
        if any(contract not in verified.allowed_contracts for contract in target.contracts):
            raise ObserverRecoveryError("ACTIVE_CONTRACT_OUTSIDE_SCOPE")
        return canonical_user_id

    async def _snapshot(self, target: _ConnectionTargets) -> None:
        try:
            client = self._snapshot_client_factory(target.connection.id)
        except Exception:
            raise ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED") from None
        succeeded = False
        try:
            for contract in target.contracts:
                snapshot = await client.snapshot("usdt", contract)
                self._validate_snapshot(snapshot, contract)
            succeeded = True
        except ObserverRecoveryError:
            raise
        except Exception:
            raise ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED") from None
        finally:
            try:
                await _safe_close(client)
            except Exception:
                if succeeded:
                    raise ObserverRecoveryError("RECOVERY_SNAPSHOT_FAILED") from None

    @staticmethod
    def _validate_snapshot(snapshot: object, expected_contract: str) -> None:
        account = getattr(snapshot, "account", None)
        contract = getattr(snapshot, "contract", None)
        positions = getattr(snapshot, "positions", None)
        ordinary_orders = getattr(snapshot, "ordinary_orders", None)
        price_orders = getattr(snapshot, "price_orders", None)
        if (
            type(getattr(account, "margin_mode", None)) is not int
            or account.margin_mode != 0
            or getattr(account, "position_mode", None) != "dual"
            or type(getattr(account, "enable_credit", None)) is not bool
            or account.enable_credit
            or getattr(contract, "name", None) != expected_contract
            or getattr(contract, "status", None) != "trading"
            or type(positions) is not tuple
            or type(ordinary_orders) is not tuple
            or type(price_orders) is not tuple
        ):
            raise ObserverRecoveryError("RECOVERY_SNAPSHOT_UNSAFE")
        for position in positions:
            if getattr(position, "contract", None) != expected_contract:
                continue
            if (
                getattr(position, "mode", None) not in {"dual_long", "dual_short"}
                or getattr(position, "pos_margin_mode", None) != "cross"
            ):
                raise ObserverRecoveryError("RECOVERY_SNAPSHOT_UNSAFE")

    async def recover(self) -> ObserverRecoveryResult:
        targets = self._discover()
        accounts: list[ObserverAccount] = []
        for target in targets:
            api_key, api_secret = self._decrypt(target.connection)
            user_id = await self._validate_identity(
                target, api_key, api_secret
            )
            await self._snapshot(target)
            accounts.append(
                ObserverAccount(
                    connection_id=target.connection.id,
                    user_id=user_id,
                    api_key=api_key,
                    api_secret=api_secret,
                    contracts=target.contracts,
                    run_ids=target.run_ids,
                )
            )
        return ObserverRecoveryResult(
            accounts=tuple(accounts),
            active_runs=sum(len(account.run_ids) for account in accounts),
            active_contracts=sum(len(account.contracts) for account in accounts),
        )
