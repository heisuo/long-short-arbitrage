from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re
from typing import Any, Callable

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.security import SecretBox
from app.models import (
    AccountActionJournal,
    ApiConnection,
    ManagedOrder,
    StrategyRun,
)


_IDENTITY_DOMAIN = "gate-account-user-id-v1"
_KNOWN_PERMISSION_SCOPES = frozenset(
    {
        "wallet",
        "spot",
        "futures",
        "delivery",
        "earn",
        "custody",
        "options",
        "account",
        "loan",
        "margin",
        "unified",
        "copy",
        "pilot",
        "otc",
        "alpha",
        "crossx",
    }
)
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_IDENTITY_HASH_RE = re.compile(r"[0-9a-f]{64}\Z")
_MAX_ALLOWED_CONTRACTS = 30


class ConnectionVerificationError(ValueError):
    """A Gate response cannot prove the requested least-privilege contract."""


@dataclass(frozen=True)
class VerifiedGateConnection:
    purpose: str
    account_identity: str
    permission_summary: str
    contracts_count: int
    allowed_contracts: tuple[str, ...]


def encode_allowed_contracts(contracts: object) -> str:
    if not isinstance(contracts, (list, tuple)):
        raise ConnectionVerificationError("allowed contracts are invalid")
    if not 1 <= len(contracts) <= _MAX_ALLOWED_CONTRACTS:
        raise ConnectionVerificationError("allowed contracts are empty or too large")
    if any(
        not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None
        for contract in contracts
    ):
        raise ConnectionVerificationError("allowed contract is invalid")
    canonical = tuple(sorted(set(contracts)))
    if len(canonical) != len(contracts):
        raise ConnectionVerificationError("allowed contracts are ambiguous")
    return json.dumps(canonical, ensure_ascii=True, separators=(",", ":"))


def parse_allowed_contracts(raw: object) -> tuple[str, ...]:
    if not isinstance(raw, str) or not 2 <= len(raw) <= 1600:
        raise ConnectionVerificationError("persisted allowed contracts are invalid")
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError) as error:
        raise ConnectionVerificationError(
            "persisted allowed contracts are invalid"
        ) from error
    if not isinstance(decoded, list):
        raise ConnectionVerificationError("persisted allowed contracts are invalid")
    if not decoded:
        if raw != "[]":
            raise ConnectionVerificationError("persisted allowed contracts are not canonical")
        return ()
    canonical = encode_allowed_contracts(decoded)
    if canonical != raw:
        raise ConnectionVerificationError("persisted allowed contracts are not canonical")
    return tuple(decoded)


def _canonical_gate_user_id(value: object) -> str:
    if not isinstance(value, str):
        raise ConnectionVerificationError("Gate account identity is not text")
    normalized = value.strip()
    if (
        not normalized
        or not normalized.isascii()
        or not normalized.isdigit()
        or len(normalized) > 32
    ):
        raise ConnectionVerificationError("Gate account identity is invalid")
    canonical = normalized.lstrip("0")
    if not canonical:
        raise ConnectionVerificationError("Gate account identity must be positive")
    return canonical


def gate_account_identity_hash(
    secret_box: SecretBox, raw_user_id: object
) -> str:
    if not isinstance(secret_box, SecretBox):
        raise ConnectionVerificationError("installation secret is unavailable")
    return secret_box.blind_index(
        _IDENTITY_DOMAIN, _canonical_gate_user_id(raw_user_id)
    )


def execution_source_namespace(
    environment: object, account_identity: object, settle: object
) -> str:
    if environment not in {"testnet", "live"}:
        raise ConnectionVerificationError("execution environment is unsupported")
    if (
        not isinstance(account_identity, str)
        or _IDENTITY_HASH_RE.fullmatch(account_identity) is None
        or account_identity == "0" * 64
    ):
        raise ConnectionVerificationError("account identity hash is invalid")
    if not isinstance(settle, str) or settle.lower() != "usdt":
        raise ConnectionVerificationError("execution settle is unsupported")
    compact_identity = base64.urlsafe_b64encode(bytes.fromhex(account_identity)).decode("ascii").rstrip("=")
    namespace = f"gate:{environment}:{compact_identity}:usdt"
    if len(namespace) > 80:
        raise ConnectionVerificationError("execution source namespace is too long")
    return namespace


def _required_bool(result: dict[str, Any], name: str) -> bool:
    value = result.get(name)
    if type(value) is not bool:
        raise ConnectionVerificationError(f"Gate verification field {name} is unproven")
    return value


def validate_gate_connection_result(
    secret_box: SecretBox, purpose: object, result: object
) -> VerifiedGateConnection:
    if purpose not in {"read_only", "trading"}:
        raise ConnectionVerificationError("connection purpose is unsupported")
    if type(result) is not dict:
        raise ConnectionVerificationError("Gate verification result is invalid")
    if not _required_bool(result, "key_enabled"):
        raise ConnectionVerificationError("Gate API key is disabled")
    if _required_bool(result, "withdrawal_enabled"):
        raise ConnectionVerificationError("withdrawal permission is forbidden")
    if type(result.get("main_key_mode")) is not int or result["main_key_mode"] != 1:
        raise ConnectionVerificationError("only Gate Classic key mode is supported")
    if result.get("account_mode") != "classic":
        raise ConnectionVerificationError("only Gate Classic account mode is supported")
    if result.get("position_mode") not in {"single", "dual"}:
        raise ConnectionVerificationError("Gate position mode is unsupported")

    account = result.get("account")
    if type(account) is not dict or set(account) != {"user_id"}:
        raise ConnectionVerificationError("Gate stable account identity is unproven")
    account_identity = gate_account_identity_hash(secret_box, account["user_id"])

    permissions = result.get("permissions")
    if type(permissions) is not list or not permissions:
        raise ConnectionVerificationError("Gate permission proof is missing")
    futures_permission: tuple[bool, bool] | None = None
    seen_scopes: set[str] = set()
    for grant in permissions:
        if type(grant) is not dict or set(grant) != {"scope", "read", "write"}:
            raise ConnectionVerificationError("Gate permission proof shape is invalid")
        scope = grant["scope"]
        read = grant["read"]
        write = grant["write"]
        if (
            not isinstance(scope, str)
            or scope not in _KNOWN_PERMISSION_SCOPES
            or scope in seen_scopes
            or type(read) is not bool
            or type(write) is not bool
        ):
            raise ConnectionVerificationError("Gate permission proof is ambiguous")
        seen_scopes.add(scope)
        if scope != "futures" and write:
            raise ConnectionVerificationError("non-futures write permission is forbidden")
        if scope == "futures":
            futures_permission = (read, write)
    required_permission = (True, purpose == "trading")
    if futures_permission != required_permission:
        raise ConnectionVerificationError("Gate futures permission does not match purpose")

    contract_scope = result.get("contract_scope")
    if (
        type(contract_scope) is not list
        or not 1 <= len(contract_scope) <= _MAX_ALLOWED_CONTRACTS
    ):
        raise ConnectionVerificationError("Gate contract scope is unproven")
    if any(
        not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None
        for contract in contract_scope
    ):
        raise ConnectionVerificationError("Gate contract scope is invalid")
    allowed_contracts = tuple(sorted(set(contract_scope)))
    if len(allowed_contracts) != len(contract_scope):
        raise ConnectionVerificationError("Gate contract scope is ambiguous")

    contracts_count = result.get("contracts_count")
    if (
        type(contracts_count) is not int
        or contracts_count < 0
        or contracts_count != len(allowed_contracts)
    ):
        raise ConnectionVerificationError("Gate contracts count is invalid")
    summary = (
        "永续合约读写（最小权限）" if purpose == "trading" else "永续合约只读"
    )
    return VerifiedGateConnection(
        purpose=str(purpose),
        account_identity=account_identity,
        permission_summary=summary,
        contracts_count=contracts_count,
        allowed_contracts=allowed_contracts,
    )


def mask_api_key(api_key: str) -> str:
    if len(api_key) <= 8:
        return f"{api_key[:2]}••••{api_key[-2:]}"
    return f"{api_key[:4]}••••{api_key[-4:]}"


async def verify_credentials(
    gate_client_factory: Callable[..., Any],
    *,
    secret_box: SecretBox,
    api_key: str,
    api_secret: str,
    environment: str,
    purpose: str = "read_only",
) -> VerifiedGateConnection:
    client = gate_client_factory(api_key, api_secret, environment)
    try:
        result = await client.test_connection(purpose=purpose)
        return validate_gate_connection_result(secret_box, purpose, result)
    finally:
        close = getattr(client, "aclose", None)
        if callable(close):
            await close()


def create_connection(
    session: Session,
    secret_box: SecretBox,
    *,
    name: str,
    environment: str,
    purpose: str,
    api_key: str,
    api_secret: str,
    test_result: VerifiedGateConnection,
) -> ApiConnection:
    connection = ApiConnection(
        name=name,
        environment=environment,
        purpose=purpose,
        account_identity=test_result.account_identity,
        allowed_contracts_json=encode_allowed_contracts(test_result.allowed_contracts),
        api_key_masked=mask_api_key(api_key),
        api_key_encrypted=secret_box.encrypt(api_key),
        api_secret_encrypted=secret_box.encrypt(api_secret),
        status="valid",
        permission_summary=test_result.permission_summary,
        last_tested_at=datetime.now(timezone.utc),
    )
    session.add(connection)
    session.flush()
    return connection


def connection_has_execution_references(session: Session, connection_id: int) -> bool:
    if session.scalar(
        select(StrategyRun.id)
        .where(StrategyRun.api_connection_id == connection_id)
        .limit(1)
    ) is not None:
        return True
    if session.scalar(
        select(ManagedOrder.id)
        .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
        .where(StrategyRun.api_connection_id == connection_id)
        .limit(1)
    ) is not None:
        return True
    return session.scalar(
        select(AccountActionJournal.id)
        .where(AccountActionJournal.api_connection_id == connection_id)
        .limit(1)
    ) is not None


def connection_execution_contracts(
    session: Session, connection_id: int
) -> frozenset[str]:
    journal_contracts = session.scalars(
        select(AccountActionJournal.contract).where(
            AccountActionJournal.api_connection_id == connection_id
        )
    ).all()
    run_contracts = session.scalars(
        select(StrategyRun.contract).where(
            StrategyRun.api_connection_id == connection_id
        )
    ).all()
    return frozenset((*journal_contracts, *run_contracts))
