from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, selectinload

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import StrategyGroup, UserSession
from app.schemas.strategy_groups import (
    StrategyGroupCreate,
    StrategyGroupResponse,
    StrategyGroupSymbolCreate,
    StrategyGroupSymbolResponse,
    StrategyGroupSymbolUpdate,
    StrategyGroupUpdate,
)
from app.services.audit import add_audit_log
from app.api.gate import _gate_client, _connection, _upstream_error
from app.services.gate_client import GateApiError
from app.services.strategy_group_removal import removable_symbol, check_exchange_empty, remove_symbol, removable_group, remove_group
from app.services.strategy_groups import (
    StrategyGroupConflict,
    StrategyGroupError,
    add_strategy_group_symbol,
    create_strategy_group,
    load_strategy_group,
    request_symbol_state,
    update_strategy_group,
    update_strategy_group_symbol,
)


router = APIRouter(prefix="/strategy-groups", tags=["strategy groups"])


def _error(error: StrategyGroupError) -> HTTPException:
    code = 409 if isinstance(error, StrategyGroupConflict) else 422
    if str(error) == "策略组不存在":
        code = 404
    return HTTPException(status_code=code, detail=str(error))


def _commit(session: Session) -> None:
    try:
        session.commit()
    except IntegrityError as error:
        session.rollback()
        raise HTTPException(status_code=409, detail="策略组状态或币种发生冲突") from error


@router.get("", response_model=list[StrategyGroupResponse])
def list_groups(
    include_removed: bool = False,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[StrategyGroup]:
    return list(
        db.scalars(
            select(StrategyGroup)
            .where(True if include_removed else StrategyGroup.removed_at.is_(None))
            .options(
                selectinload(StrategyGroup.symbols),
                selectinload(StrategyGroup.replenishment_rules),
                selectinload(StrategyGroup.take_profit_tiers),
            )
            .order_by(StrategyGroup.created_at.desc(), StrategyGroup.id.desc())
        ).all()
    )


@router.post("", response_model=StrategyGroupResponse, status_code=status.HTTP_201_CREATED)
def create_group(
    payload: StrategyGroupCreate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyGroup:
    try:
        group = create_strategy_group(db, payload)
    except StrategyGroupError as error:
        raise _error(error) from error
    add_audit_log(
        db,
        event_type="strategy_group.create",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy_group",
        resource_id=group.id,
        detail={"name": group.name, "symbols": [item.contract for item in group.symbols]},
    )
    _commit(db)
    return load_strategy_group(db, group.id)


@router.get("/{group_id}", response_model=StrategyGroupResponse)
def get_group(
    group_id: int,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> StrategyGroup:
    try:
        return load_strategy_group(db, group_id, include_removed=True)
    except StrategyGroupError as error:
        raise _error(error) from error


@router.delete("/{group_id}", status_code=204)
async def delete_group(
    group_id: int, request: Request,
    current=Depends(require_csrf), db: Session = Depends(get_db_session),
):
    try:
        group, signature = removable_group(db, group_id)
        actor_id, connection_id = current.user_id, group.api_connection_id
        contracts = [item.contract for item in group.symbols]
        async with _gate_client(request, _connection(db, connection_id)) as client:
            db.rollback()
            for contract in contracts:
                await check_exchange_empty(client, contract)
        with request.app.state.database.immediate_session() as session:
            stored = remove_group(session, group_id, expected_signature=signature)
            add_audit_log(session, event_type='strategy_group.remove', result='success',
                          actor_user_id=actor_id, resource_type='strategy_group', resource_id=stored.id,
                          detail={'contracts': contracts, 'history_preserved': True})
    except GateApiError as error:
        raise _upstream_error(error) from None
    except StrategyGroupError as error:
        raise _error(error) from None
    return Response(status_code=204)


@router.patch("/{group_id}", response_model=StrategyGroupResponse)
def update_group(
    group_id: int,
    payload: StrategyGroupUpdate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyGroup:
    try:
        group = update_strategy_group(db, group_id, payload)
    except StrategyGroupError as error:
        raise _error(error) from error
    add_audit_log(
        db,
        event_type="strategy_group.update",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy_group",
        resource_id=group.id,
        detail={"fields": sorted(payload.model_fields_set)},
    )
    _commit(db)
    return load_strategy_group(db, group.id)


@router.post(
    "/{group_id}/symbols",
    response_model=StrategyGroupSymbolResponse,
    status_code=status.HTTP_201_CREATED,
)
def add_symbol(
    group_id: int,
    payload: StrategyGroupSymbolCreate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
):
    try:
        symbol = add_strategy_group_symbol(db, group_id, payload)
    except StrategyGroupError as error:
        raise _error(error) from error
    add_audit_log(
        db,
        event_type="strategy_group.symbol.add",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy_group_symbol",
        resource_id=symbol.id,
        detail={"group_id": group_id, "contract": symbol.contract},
    )
    _commit(db)
    return symbol


@router.patch(
    "/{group_id}/symbols/{symbol_id}",
    response_model=StrategyGroupSymbolResponse,
)
def update_symbol(
    group_id: int,
    symbol_id: int,
    payload: StrategyGroupSymbolUpdate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
):
    try:
        symbol = update_strategy_group_symbol(
            db, group_id, symbol_id, payload
        )
    except StrategyGroupError as error:
        raise _error(error) from error
    add_audit_log(
        db,
        event_type="strategy_group.symbol.update",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy_group_symbol",
        resource_id=symbol.id,
        detail={"group_id": group_id, "fields": sorted(payload.model_fields_set)},
    )
    _commit(db)
    return symbol


@router.delete("/{group_id}/symbols/{symbol_id}", status_code=204)
async def delete_symbol(
    group_id: int, symbol_id: int, request: Request,
    current=Depends(require_csrf), db: Session = Depends(get_db_session),
):
    try:
        group, symbol = removable_symbol(db, group_id, symbol_id)
        expected_version, actor_id = symbol.version, current.user_id
        async with _gate_client(request, _connection(db, group.api_connection_id)) as client:
            await check_exchange_empty(client, symbol.contract)
        # Do not hold a database write lock while waiting for the exchange.
        # Recheck under the same serialized write lock used by the executor.
        with request.app.state.database.immediate_session() as session:
            stored = remove_symbol(session, group_id, symbol_id, expected_version=expected_version)
            add_audit_log(session, event_type='strategy_group.symbol.remove', result='success',
                          actor_user_id=actor_id, resource_type='strategy_group_symbol', resource_id=stored.id,
                          detail={'group_id': group_id, 'contract': stored.contract, 'history_preserved': True})
    except GateApiError as error:
        raise _upstream_error(error) from None
    except StrategyGroupError as error:
        raise _error(error) from None
    return Response(status_code=204)


def _command(group_id: int, symbol_id: int, state: str, current, db):
    try:
        symbol = request_symbol_state(db, group_id, symbol_id, state)
    except StrategyGroupError as error:
        raise _error(error) from error
    add_audit_log(
        db,
        event_type=f"strategy_group.symbol.{state}",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy_group_symbol",
        resource_id=symbol.id,
        detail={"group_id": group_id, "state": state},
    )
    _commit(db)
    return symbol


@router.post("/{group_id}/symbols/{symbol_id}/start", response_model=StrategyGroupSymbolResponse)
def start_symbol(group_id: int, symbol_id: int, current=Depends(require_csrf), db: Session = Depends(get_db_session)):
    return _command(group_id, symbol_id, "start_requested", current, db)


@router.post("/{group_id}/symbols/{symbol_id}/exit-only", response_model=StrategyGroupSymbolResponse)
def exit_only_symbol(group_id: int, symbol_id: int, current=Depends(require_csrf), db: Session = Depends(get_db_session)):
    return _command(group_id, symbol_id, "exit_only_requested", current, db)


@router.post("/{group_id}/symbols/{symbol_id}/close", response_model=StrategyGroupSymbolResponse)
def close_symbol(group_id: int, symbol_id: int, current=Depends(require_csrf), db: Session = Depends(get_db_session)):
    return _command(group_id, symbol_id, "close_requested", current, db)
