from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable

from sqlalchemy import delete, insert, select
from sqlalchemy.orm import Session

from app.core.security import SecretBox
from app.models import ApiConnection, ContractCache


def build_client_for_connection(
    connection: ApiConnection,
    secret_box: SecretBox,
    gate_client_factory: Callable[..., Any],
):
    return gate_client_factory(
        secret_box.decrypt(connection.api_key_encrypted),
        secret_box.decrypt(connection.api_secret_encrypted),
        connection.environment,
    )


def price_precision(price_round: str | None) -> int:
    if not price_round:
        return 8
    exponent = Decimal(price_round).normalize().as_tuple().exponent
    return max(0, -exponent)


def cache_contracts(
    session: Session,
    environment: str,
    raw_contracts: list[dict[str, Any]],
) -> datetime:
    synced_at = datetime.now(timezone.utc)
    rows = []
    for item in raw_contracts:
        symbol = str(item.get("name") or item.get("contract") or "")
        if not symbol:
            continue
        status = "delisting" if item.get("in_delisting") is True else str(item.get("status", "unknown"))
        rows.append(
            dict(
                environment=environment,
                settle="usdt",
                symbol=symbol,
                status=status,
                mark_price=_optional_decimal(item.get("mark_price")),
                funding_rate=_optional_decimal(item.get("funding_rate")),
                quanto_multiplier=Decimal(str(item.get("quanto_multiplier", "1"))),
                order_size_min=Decimal(str(item.get("order_size_min", "1"))),
                order_size_max=_optional_decimal(item.get("order_size_max")),
                order_size_step=Decimal("1"),
                price_precision=price_precision(item.get("order_price_round")),
                leverage_max=Decimal(str(item.get("leverage_max", "1"))),
                raw_version="gate-v4",
                synced_at=synced_at,
            )
        )
    # The caller owns a fresh, short write transaction including the audit entry.
    session.execute(delete(ContractCache).where(ContractCache.environment == environment))
    if rows:
        session.execute(insert(ContractCache), rows)
    return synced_at


def find_contracts(
    session: Session,
    environment: str,
    search: str | None,
) -> list[ContractCache]:
    statement = select(ContractCache).where(ContractCache.environment == environment)
    if search:
        statement = statement.where(ContractCache.symbol.ilike(f"%{search}%"))
    return list(session.scalars(statement.order_by(ContractCache.symbol)))


def _optional_decimal(value: Any) -> Decimal | None:
    return None if value in (None, "") else Decimal(str(value))

