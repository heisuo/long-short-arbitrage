from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import UserSession
from app.schemas.auth import (
    AuthStatusResponse,
    PasswordChangeRequest,
    PasswordRequest,
    SessionResponse,
)
from app.services.auth import (
    authenticate,
    change_admin_password,
    initialize_admin,
    is_initialized,
    resolve_session,
    rotate_csrf,
)


router = APIRouter(prefix="/auth", tags=["authentication"])


def _set_session_cookie(request: Request, response: Response, token: str) -> None:
    settings = request.app.state.settings
    response.set_cookie(
        key=settings.session_cookie_name,
        value=token,
        max_age=settings.session_lifetime_hours * 3600,
        httponly=True,
        secure=settings.session_secure,
        samesite="strict",
        path="/",
    )


@router.get("/status", response_model=AuthStatusResponse)
def auth_status(request: Request, db: Session = Depends(get_db_session)) -> AuthStatusResponse:
    cookie_name = request.app.state.settings.session_cookie_name
    stored = resolve_session(db, request.cookies.get(cookie_name))
    return AuthStatusResponse(
        initialized=is_initialized(db), authenticated=stored is not None
    )


@router.post("/initialize", response_model=SessionResponse, status_code=status.HTTP_201_CREATED)
def initialize(
    payload: PasswordRequest,
    request: Request,
    response: Response,
    db: Session = Depends(get_db_session),
) -> SessionResponse:
    try:
        issued = initialize_admin(
            db, payload.password, request.app.state.settings.session_lifetime_hours
        )
    except ValueError as error:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="系统已经初始化") from error
    _set_session_cookie(request, response, issued.session_token)
    return SessionResponse(csrf_token=issued.csrf_token)


@router.post("/login", response_model=SessionResponse)
def login(
    payload: PasswordRequest,
    request: Request,
    response: Response,
    db: Session = Depends(get_db_session),
) -> SessionResponse:
    issued = authenticate(
        db, payload.password, request.app.state.settings.session_lifetime_hours
    )
    if issued is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="账号或密码错误")
    _set_session_cookie(request, response, issued.session_token)
    return SessionResponse(csrf_token=issued.csrf_token)


@router.get("/session", response_model=SessionResponse)
def session_info(
    stored: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> SessionResponse:
    return SessionResponse(csrf_token=rotate_csrf(db, stored))


@router.post("/logout", status_code=status.HTTP_204_NO_CONTENT)
def logout(
    request: Request,
    response: Response,
    stored: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> None:
    db.delete(stored)
    db.commit()
    response.delete_cookie(
        request.app.state.settings.session_cookie_name,
        path="/",
        secure=request.app.state.settings.session_secure,
        httponly=True,
        samesite="strict",
    )


@router.post("/change-password", status_code=status.HTTP_204_NO_CONTENT)
def change_password(
    payload: PasswordChangeRequest,
    request: Request,
    response: Response,
    stored: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> None:
    changed = change_admin_password(
        db,
        stored.user_id,
        payload.current_password,
        payload.new_password,
    )
    if not changed:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="当前密码错误",
        )
    response.delete_cookie(
        request.app.state.settings.session_cookie_name,
        path="/",
        secure=request.app.state.settings.session_secure,
        httponly=True,
        samesite="strict",
    )
