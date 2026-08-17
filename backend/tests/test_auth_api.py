from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient
from sqlalchemy import select

from app.models import UserSession


PASSWORD = "local-admin-password-2026"


def test_auth_status_before_initialization(client):
    response = client.get("/api/auth/status")

    assert response.status_code == 200
    assert response.json() == {"initialized": False, "authenticated": False}


def test_initialization_creates_admin_and_secure_session_cookie(client):
    response = client.post("/api/auth/initialize", json={"password": PASSWORD})

    assert response.status_code == 201
    assert response.json()["authenticated"] is True
    assert response.json()["csrf_token"]
    cookie = response.headers["set-cookie"]
    assert "gate_quant_session=" in cookie
    assert "HttpOnly" in cookie
    assert "SameSite=strict" in cookie

    session_response = client.get("/api/auth/session")
    assert session_response.status_code == 200
    assert session_response.json()["csrf_token"]


def test_initialization_is_allowed_only_once(client):
    assert client.post("/api/auth/initialize", json={"password": PASSWORD}).status_code == 201

    response = client.post("/api/auth/initialize", json={"password": PASSWORD + "x"})

    assert response.status_code == 409


def test_login_failure_is_generic_and_success_returns_csrf(client):
    initialized = client.post("/api/auth/initialize", json={"password": PASSWORD})
    csrf = initialized.json()["csrf_token"]
    client.post("/api/auth/logout", headers={"X-CSRF-Token": csrf})

    failed = client.post("/api/auth/login", json={"password": "wrong-password-value"})
    assert failed.status_code == 401
    assert failed.json()["detail"] == "账号或密码错误"

    success = client.post("/api/auth/login", json={"password": PASSWORD})
    assert success.status_code == 200
    assert success.json()["authenticated"] is True
    assert success.json()["csrf_token"]


def test_mutating_authenticated_route_requires_csrf(client):
    initialized = client.post("/api/auth/initialize", json={"password": PASSWORD})

    rejected = client.post("/api/auth/logout")
    assert rejected.status_code == 403

    accepted = client.post(
        "/api/auth/logout",
        headers={"X-CSRF-Token": initialized.json()["csrf_token"]},
    )
    assert accepted.status_code == 204
    assert client.get("/api/auth/session").status_code == 401


def test_expired_session_is_rejected_and_deleted(test_context):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})

    with database.session() as session:
        stored = session.scalar(select(UserSession))
        assert stored is not None
        stored.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        session.commit()

    response = client.get("/api/auth/session")

    assert response.status_code == 401
    with database.session() as session:
        assert session.scalar(select(UserSession)) is None


def test_authenticated_polling_touches_session_only_after_bounded_interval(
    test_context,
):
    client, database, _settings = test_context
    client.post("/api/auth/initialize", json={"password": PASSWORD})

    with database.session() as session:
        stored = session.scalar(select(UserSession))
        assert stored is not None
        initial_last_seen = stored.last_seen_at

    assert client.get("/api/auth/session").status_code == 200
    with database.session() as session:
        stored = session.scalar(select(UserSession))
        assert stored is not None
        assert stored.last_seen_at == initial_last_seen
        stale_last_seen = datetime.now(timezone.utc) - timedelta(minutes=10)
        stored.last_seen_at = stale_last_seen
        session.commit()

    assert client.get("/api/auth/session").status_code == 200
    with database.session() as session:
        stored = session.scalar(select(UserSession))
        assert stored is not None
        persisted_last_seen = stored.last_seen_at
        if persisted_last_seen.tzinfo is None:
            persisted_last_seen = persisted_last_seen.replace(tzinfo=timezone.utc)
        assert persisted_last_seen > stale_last_seen


def test_password_change_requires_csrf_and_valid_lengths(client):
    initialized = client.post("/api/auth/initialize", json={"password": PASSWORD})
    csrf = initialized.json()["csrf_token"]

    missing_csrf = client.post(
        "/api/auth/change-password",
        json={
            "current_password": PASSWORD,
            "new_password": "replacement-admin-password-2026",
        },
    )
    assert missing_csrf.status_code == 403

    short_password = client.post(
        "/api/auth/change-password",
        headers={"X-CSRF-Token": csrf},
        json={"current_password": PASSWORD, "new_password": "too-short"},
    )
    assert short_password.status_code == 422


def test_wrong_current_password_does_not_change_password_or_sessions(test_context):
    client, database, _settings = test_context
    initialized = client.post("/api/auth/initialize", json={"password": PASSWORD})
    csrf = initialized.json()["csrf_token"]

    response = client.post(
        "/api/auth/change-password",
        headers={"X-CSRF-Token": csrf},
        json={
            "current_password": "wrong-current-password",
            "new_password": "replacement-admin-password-2026",
        },
    )

    assert response.status_code == 401
    assert response.json()["detail"] == "当前密码错误"
    assert client.get("/api/auth/session").status_code == 200
    with database.session() as session:
        assert len(session.scalars(select(UserSession)).all()) == 1
    with TestClient(client.app) as other:
        assert other.post("/api/auth/login", json={"password": PASSWORD}).status_code == 200
        assert other.post(
            "/api/auth/login",
            json={"password": "replacement-admin-password-2026"},
        ).status_code == 401


def test_password_change_revokes_all_sessions_and_replaces_login_password(
    test_context,
):
    client, database, _settings = test_context
    initialized = client.post("/api/auth/initialize", json={"password": PASSWORD})
    csrf = initialized.json()["csrf_token"]

    with TestClient(client.app) as other:
        second_login = other.post("/api/auth/login", json={"password": PASSWORD})
        assert second_login.status_code == 200
        with database.session() as session:
            assert len(session.scalars(select(UserSession)).all()) == 2

        response = client.post(
            "/api/auth/change-password",
            headers={"X-CSRF-Token": csrf},
            json={
                "current_password": PASSWORD,
                "new_password": "replacement-admin-password-2026",
            },
        )

        assert response.status_code == 204
        assert "Max-Age=0" in response.headers["set-cookie"]
        assert client.get("/api/auth/session").status_code == 401
        assert other.get("/api/auth/session").status_code == 401

    with database.session() as session:
        assert session.scalars(select(UserSession)).all() == []
    assert client.post("/api/auth/login", json={"password": PASSWORD}).status_code == 401
    assert client.post(
        "/api/auth/login",
        json={"password": "replacement-admin-password-2026"},
    ).status_code == 200
