from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import ApiConnection, StrategyConfig, UserSession
from app.schemas.connections import (
    ConnectionCredentials,
    ConnectionResponse,
    ConnectionTestResponse,
    ConnectionUpdate,
)
from app.services.audit import add_audit_log
from app.services.connections import (
    ConnectionVerificationError,
    connection_execution_contracts,
    connection_has_execution_references,
    create_connection,
    encode_allowed_contracts,
    mask_api_key,
    verify_credentials,
)
from app.services.gate_client import GateApiError, GatePermissionError


router = APIRouter(prefix="/connections", tags=["Gate connections"])


def _safe_gate_error(error: Exception) -> HTTPException:
    if isinstance(error, ConnectionVerificationError):
        return HTTPException(status_code=422, detail="Gate 连接无法证明所需最小权限或账户模式")
    if isinstance(error, GatePermissionError):
        return HTTPException(status_code=422, detail=str(error))
    if isinstance(error, GateApiError):
        return HTTPException(
            status_code=502,
            detail={
                "code": "GATE_API_ERROR",
                "message": "Gate 请求失败，请检查 API Key 与环境",
            },
        )
    return HTTPException(status_code=502, detail="无法连接 Gate，请检查网络和 API 环境")


@router.get("", response_model=list[ConnectionResponse])
def list_connections(
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[ApiConnection]:
    return list(db.scalars(select(ApiConnection).order_by(ApiConnection.created_at.desc())))


@router.post("/test", response_model=ConnectionTestResponse)
async def test_unsaved_connection(
    payload: ConnectionCredentials,
    request: Request,
    _current: UserSession = Depends(require_csrf),
) -> ConnectionTestResponse:
    try:
        result = await verify_credentials(
            request.app.state.gate_client_factory,
            secret_box=request.app.state.secret_box,
            api_key=payload.api_key,
            api_secret=payload.api_secret,
            environment=payload.environment,
            purpose=payload.purpose,
        )
    except Exception as error:
        raise _safe_gate_error(error) from error
    return ConnectionTestResponse(
        purpose=result.purpose,
        permission_summary=result.permission_summary,
        contracts_count=result.contracts_count,
    )


@router.post("", response_model=ConnectionResponse, status_code=status.HTTP_201_CREATED)
async def add_connection(
    payload: ConnectionCredentials,
    request: Request,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> ApiConnection:
    try:
        result = await verify_credentials(
            request.app.state.gate_client_factory,
            secret_box=request.app.state.secret_box,
            api_key=payload.api_key,
            api_secret=payload.api_secret,
            environment=payload.environment,
            purpose=payload.purpose,
        )
    except Exception as error:
        add_audit_log(
            db,
            event_type="connection.create",
            result="failed",
            actor_user_id=current.user_id,
            detail={
                "name": payload.name,
                "environment": payload.environment,
                "purpose": payload.purpose,
            },
        )
        db.commit()
        raise _safe_gate_error(error) from error
    connection = create_connection(
        db,
        request.app.state.secret_box,
        name=payload.name,
        environment=payload.environment,
        purpose=payload.purpose,
        api_key=payload.api_key,
        api_secret=payload.api_secret,
        test_result=result,
    )
    add_audit_log(
        db,
        event_type="connection.create",
        result="success",
        actor_user_id=current.user_id,
        resource_type="api_connection",
        resource_id=connection.id,
        detail={
            "name": connection.name,
            "environment": connection.environment,
            "purpose": connection.purpose,
        },
    )
    try:
        db.commit()
    except IntegrityError as error:
        db.rollback()
        raise HTTPException(status_code=409, detail="连接名称已经存在") from error
    db.refresh(connection)
    return connection


@router.patch("/{connection_id}", response_model=ConnectionResponse)
async def update_connection(
    connection_id: int,
    payload: ConnectionUpdate,
    request: Request,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> ApiConnection:
    connection = db.get(ApiConnection, connection_id)
    if connection is None:
        raise HTTPException(status_code=404, detail="API 连接不存在")

    secret_box = request.app.state.secret_box
    api_key = payload.api_key or secret_box.decrypt(connection.api_key_encrypted)
    api_secret = payload.api_secret or secret_box.decrypt(connection.api_secret_encrypted)
    environment = payload.environment or connection.environment
    purpose = payload.purpose or connection.purpose
    credentials_changed = bool(payload.api_key or payload.api_secret)
    execution_scope_changed = (
        environment != connection.environment or purpose != connection.purpose
    )
    referenced = connection_has_execution_references(db, connection.id)
    if execution_scope_changed and referenced:
        raise HTTPException(
            status_code=409,
            detail="连接已被执行记录引用，环境、用途和账户身份不可修改",
        )
    if credentials_changed or execution_scope_changed:
        try:
            result = await verify_credentials(
                request.app.state.gate_client_factory,
                secret_box=request.app.state.secret_box,
                api_key=api_key,
                api_secret=api_secret,
                environment=environment,
                purpose=purpose,
            )
        except Exception as error:
            raise _safe_gate_error(error) from error
        if result.account_identity != connection.account_identity:
            if credentials_changed or referenced:
                raise HTTPException(
                    status_code=409,
                    detail="重新验证的 Gate 账户身份与原连接不一致",
                )
            connection.account_identity = result.account_identity
        required_contracts = connection_execution_contracts(db, connection.id)
        if not required_contracts.issubset(result.allowed_contracts):
            raise HTTPException(
                status_code=409,
                detail="重新验证的合约范围不包含已有执行记录",
            )
        connection.permission_summary = result.permission_summary
        connection.allowed_contracts_json = encode_allowed_contracts(
            result.allowed_contracts
        )
        connection.status = "valid"
        if payload.api_key:
            connection.api_key_encrypted = secret_box.encrypt(api_key)
            connection.api_key_masked = mask_api_key(api_key)
        if payload.api_secret:
            connection.api_secret_encrypted = secret_box.encrypt(api_secret)
        connection.environment = environment
        connection.purpose = purpose
        connection.last_tested_at = datetime.now(timezone.utc)
    if payload.name is not None:
        connection.name = payload.name
    add_audit_log(
        db,
        event_type="connection.update",
        result="success",
        actor_user_id=current.user_id,
        resource_type="api_connection",
        resource_id=connection.id,
        detail={
            "name": connection.name,
            "environment": connection.environment,
            "purpose": connection.purpose,
        },
    )
    db.commit()
    db.refresh(connection)
    return connection


@router.delete("/{connection_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_connection(
    connection_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> None:
    connection = db.get(ApiConnection, connection_id)
    if connection is None:
        raise HTTPException(status_code=404, detail="API 连接不存在")
    if db.scalar(
        select(StrategyConfig.id).where(StrategyConfig.api_connection_id == connection_id).limit(1)
    ) or connection_has_execution_references(db, connection_id):
        raise HTTPException(status_code=409, detail="该连接仍被策略或执行记录引用，不能删除")
    add_audit_log(
        db,
        event_type="connection.delete",
        result="success",
        actor_user_id=current.user_id,
        resource_type="api_connection",
        resource_id=connection.id,
        detail={"name": connection.name},
    )
    db.delete(connection)
    db.commit()
