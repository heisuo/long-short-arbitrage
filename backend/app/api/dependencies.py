from collections.abc import Generator

from fastapi import Depends, Header, HTTPException, Request, status
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.models import UserSession
from app.services.auth import resolve_session, token_hash


def get_db_session(request: Request) -> Generator[Session, None, None]:
    with request.app.state.database.session() as session:
        yield session


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_current_session(
    request: Request,
    db: Session = Depends(get_db_session),
) -> UserSession:
    cookie_name = request.app.state.settings.session_cookie_name
    stored = resolve_session(db, request.cookies.get(cookie_name))
    if stored is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="请先登录")
    return stored


def require_csrf(
    session: UserSession = Depends(get_current_session),
    csrf_token: str | None = Header(default=None, alias="X-CSRF-Token"),
) -> UserSession:
    if not csrf_token or token_hash(csrf_token) != session.csrf_token_hash:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="CSRF 校验失败")
    return session

