from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import InvalidOperation

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.orm import Session
from sqlalchemy.exc import OperationalError
from starlette.concurrency import run_in_threadpool

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import ApiConnection, ContractCache, UserSession
from app.schemas.gate import (
    AccountSummaryResponse,
    ContractListResponse,
    ContractRefreshResponse,
    ContractResponse,
    PositionResponse,
)
from app.services.audit import add_audit_log
from app.services.gate_client import GateApiError
from app.services.gate_data import build_client_for_connection, cache_contracts, find_contracts


router = APIRouter(prefix="/gate", tags=["Gate read-only data"])


def _connection(db: Session, connection_id: int) -> ApiConnection:
    connection = db.get(ApiConnection, connection_id)
    if connection is None:
        raise HTTPException(status_code=404, detail="API 连接不存在")
    if connection.status != "valid":
        raise HTTPException(status_code=409, detail="API 连接尚未通过校验")
    return connection


@asynccontextmanager
async def _gate_client(request: Request, connection: ApiConnection):
    client = build_client_for_connection(
        connection, request.app.state.secret_box, request.app.state.gate_client_factory
    )
    try:
        yield client
    finally:
        close = getattr(client, "aclose", None)
        if callable(close):
            await close()


def _upstream_error(_error: GateApiError) -> HTTPException:
    return HTTPException(
        status_code=502,
        detail={"code": "GATE_API_ERROR", "message": "Gate 请求失败，请稍后重试"},
    )


@router.get("/account/summary", response_model=AccountSummaryResponse)
async def account_summary(
    connection_id: int,
    request: Request,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> AccountSummaryResponse:
    try:
        async with _gate_client(request, _connection(db, connection_id)) as client:
            data = await client.get_account()
    except GateApiError as error:
        raise _upstream_error(error) from error
    return AccountSummaryResponse(
        total=str(data.get("total", "0")),
        available=str(data.get("available", "0")),
        unrealized_pnl=str(data.get("unrealised_pnl", data.get("unrealized_pnl", "0"))),
        position_margin=str(data.get("position_margin", "0")),
        order_margin=str(data.get("order_margin", "0")),
        in_dual_mode=bool(data.get("in_dual_mode", False)),
    )


@router.get("/account/positions", response_model=list[PositionResponse])
async def positions(
    connection_id: int,
    request: Request,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[PositionResponse]:
    try:
        async with _gate_client(request, _connection(db, connection_id)) as client:
            items = await client.get_positions()
    except GateApiError as error:
        raise _upstream_error(error) from error
    result: list[PositionResponse] = []
    for item in items:
        size = str(item.get("size", "0"))
        numeric_size = float(size)
        if numeric_size == 0:
            continue
        result.append(
            PositionResponse(
                symbol=str(item.get("contract", "")),
                side="long" if numeric_size > 0 else "short",
                size=str(abs(numeric_size)).rstrip("0").rstrip(".") if "." in str(abs(numeric_size)) else str(abs(int(numeric_size))),
                entry_price=str(item.get("entry_price", "0")),
                mark_price=str(item.get("mark_price", "0")),
                leverage=str(item.get("leverage", "0")),
                margin=str(item.get("margin", "0")),
                unrealized_pnl=str(item.get("unrealised_pnl", item.get("unrealized_pnl", "0"))),
                liquidation_price=(str(item["liq_price"]) if item.get("liq_price") not in (None, "") else None),
            )
        )
    return result


@router.post("/contracts/refresh", response_model=ContractRefreshResponse)
async def refresh_contracts(
    request: Request,
    connection_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> ContractRefreshResponse:
    connection = _connection(db, connection_id)
    environment, actor_id = connection.environment, current.user_id
    try:
        async with _gate_client(request, connection) as client:
            # Credentials have been copied into the client. End the request's
            # read snapshot before a network wait and concurrent worker writes.
            db.rollback()
            contracts = await client.get_contracts()
    except GateApiError as error:
        raise _upstream_error(error) from error

    def store_catalog():
        with request.app.state.database.immediate_session() as session:
            synced_at = cache_contracts(session, environment, contracts)
            add_audit_log(session, event_type="contracts.refresh", result="success",
                          actor_user_id=actor_id, resource_type="api_connection",
                          resource_id=connection_id, detail={"count": len(contracts), "environment": environment})
        return synced_at

    try:
        synced_at = await run_in_threadpool(store_catalog)
    except (InvalidOperation, ValueError, TypeError):
        raise HTTPException(status_code=502, detail="Gate 合约目录数据异常，已保留旧目录") from None
    except OperationalError:
        raise HTTPException(status_code=503, detail="合约目录暂时忙，请稍后刷新；旧目录已保留") from None
    return ContractRefreshResponse(count=len(contracts), synced_at=synced_at.isoformat())


@router.get("/contracts", response_model=ContractListResponse)
def contracts(
    connection_id: int,
    request: Request,
    search: str | None = Query(default=None, max_length=80),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> ContractListResponse:
    connection = _connection(db, connection_id)
    items = find_contracts(db, connection.environment, search)
    latest = max((item.synced_at for item in items), default=None)
    if latest is not None and latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    is_stale = latest is None or (
        datetime.now(timezone.utc) - latest
    ).total_seconds() > request.app.state.settings.contract_cache_ttl_seconds
    return ContractListResponse(
        items=[_contract_response(item) for item in items],
        is_stale=is_stale,
        synced_at=latest.isoformat() if latest else None,
    )


def _decimal_string(value) -> str | None:
    return None if value is None else format(value, "f")


def _contract_response(item: ContractCache) -> ContractResponse:
    return ContractResponse(
        symbol=item.symbol,
        status=item.status,
        mark_price=_decimal_string(item.mark_price),
        funding_rate=_decimal_string(item.funding_rate),
        quanto_multiplier=_decimal_string(item.quanto_multiplier) or "0",
        order_size_min=_decimal_string(item.order_size_min) or "0",
        order_size_max=_decimal_string(item.order_size_max),
        order_size_step=_decimal_string(item.order_size_step) or "1",
        price_precision=item.price_precision,
        leverage_max=_decimal_string(item.leverage_max) or "0",
        synced_at=item.synced_at.isoformat(),
    )
