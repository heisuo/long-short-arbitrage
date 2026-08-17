from __future__ import annotations

import hashlib
import secrets
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete, select, update
from sqlalchemy.orm import Session

from app.core.security import hash_password, verify_password
from app.models import User, UserSession, utc_now


_SESSION_TOUCH_INTERVAL = timedelta(minutes=5)


def token_hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def normalized_utc(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class IssuedSession:
    session_token: str
    csrf_token: str
    expires_at: datetime


def is_initialized(session: Session) -> bool:
    return session.scalar(select(User.id).limit(1)) is not None


def initialize_admin(session: Session, password: str, lifetime_hours: int) -> IssuedSession:
    if is_initialized(session):
        raise ValueError("already initialized")
    user = User(password_hash=hash_password(password))
    session.add(user)
    session.flush()
    issued = issue_session(session, user.id, lifetime_hours)
    session.commit()
    return issued


def authenticate(session: Session, password: str, lifetime_hours: int) -> IssuedSession | None:
    user = session.scalar(select(User).limit(1))
    if user is None or not verify_password(user.password_hash, password):
        return None
    issued = issue_session(session, user.id, lifetime_hours)
    session.commit()
    return issued


def change_admin_password(
    session: Session,
    user_id: int,
    current_password: str,
    new_password: str,
) -> bool:
    user = session.get(User, user_id)
    if user is None or not verify_password(user.password_hash, current_password):
        return False
    user.password_hash = hash_password(new_password)
    session.execute(delete(UserSession).where(UserSession.user_id == user.id))
    session.commit()
    return True


def issue_session(session: Session, user_id: int, lifetime_hours: int) -> IssuedSession:
    raw_session = secrets.token_urlsafe(48)
    raw_csrf = secrets.token_urlsafe(32)
    expires_at = datetime.now(timezone.utc) + timedelta(hours=lifetime_hours)
    session.add(
        UserSession(
            user_id=user_id,
            token_hash=token_hash(raw_session),
            csrf_token_hash=token_hash(raw_csrf),
            expires_at=expires_at,
        )
    )
    return IssuedSession(raw_session, raw_csrf, expires_at)


def resolve_session(session: Session, raw_token: str | None) -> UserSession | None:
    if not raw_token:
        return None
    stored = session.scalar(
        select(UserSession).where(UserSession.token_hash == token_hash(raw_token))
    )
    if stored is None:
        return None
    now = utc_now()
    if normalized_utc(stored.expires_at) <= now:
        stored_id = stored.id
        session.commit()
        session.execute(delete(UserSession).where(UserSession.id == stored_id))
        session.commit()
        return None
    if normalized_utc(stored.last_seen_at) <= now - _SESSION_TOUCH_INTERVAL:
        stored_id = stored.id
        session.commit()
        result = session.execute(
            update(UserSession)
            .where(UserSession.id == stored_id)
            .values(last_seen_at=now)
            .execution_options(synchronize_session=False)
        )
        session.commit()
        if result.rowcount != 1:
            return None
        stored.last_seen_at = now
    return stored


def rotate_csrf(session: Session, stored: UserSession) -> str:
    raw_csrf = secrets.token_urlsafe(32)
    stored.csrf_token_hash = token_hash(raw_csrf)
    session.commit()
    return raw_csrf
