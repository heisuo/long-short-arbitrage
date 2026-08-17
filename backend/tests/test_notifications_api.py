import json

from sqlalchemy import select

from app.core.security import SecretBox
from app.models import AuditLog, NotificationOutbox, NotificationSetting


PASSWORD = "notification-api-password"
FIXTURE_TOKEN = "fixture_pushplus_token_1234567890"


def _authenticate(client):
    payload = client.post("/api/auth/initialize", json={"password": PASSWORD}).json()
    return {"X-CSRF-Token": payload["csrf_token"]}


def test_notification_settings_are_authenticated_and_safe_by_default(client):
    assert client.get("/api/notifications/settings").status_code == 401
    _authenticate(client)

    response = client.get("/api/notifications/settings")

    assert response.status_code == 200
    assert response.json() == {
        "configured": False,
        "enabled": False,
        "token_masked": None,
        "transaction_enabled": True,
        "network_enabled": True,
        "risk_enabled": True,
        "service_enabled": True,
        "quiet_minutes": 5,
        "version": 1,
        "last_request_at": None,
        "last_request_status": None,
        "last_message_id": None,
    }


def test_notification_patch_encrypts_token_and_never_returns_or_audits_it(test_context):
    client, database, settings = test_context
    headers = _authenticate(client)

    response = client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": FIXTURE_TOKEN, "enabled": True, "quiet_minutes": 9},
    )

    assert response.status_code == 200
    rendered = response.text
    assert FIXTURE_TOKEN not in rendered
    assert response.json()["configured"] is True
    assert response.json()["enabled"] is True
    assert response.json()["token_masked"].endswith(FIXTURE_TOKEN[-4:])
    with database.session() as session:
        stored = session.get(NotificationSetting, 1)
        assert stored.token_encrypted != FIXTURE_TOKEN
        assert SecretBox(settings.app_master_key).decrypt(stored.token_encrypted) == FIXTURE_TOKEN
        audits = list(session.scalars(select(AuditLog)))
        assert audits
        assert all(FIXTURE_TOKEN not in audit.redacted_detail for audit in audits)
        detail = json.loads(audits[-1].redacted_detail)
        assert detail["token_changed"] is True


def test_notification_patch_blank_token_keeps_existing_ciphertext(test_context):
    client, database, _settings = test_context
    headers = _authenticate(client)
    first = client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": FIXTURE_TOKEN, "enabled": True},
    )
    assert first.status_code == 200
    with database.session() as session:
        before = session.get(NotificationSetting, 1).token_encrypted

    second = client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": "", "risk_enabled": False, "quiet_minutes": 60},
    )

    assert second.status_code == 200
    assert second.json()["risk_enabled"] is False
    assert second.json()["quiet_minutes"] == 60
    with database.session() as session:
        assert session.get(NotificationSetting, 1).token_encrypted == before


def test_notification_settings_reject_enable_without_token_and_require_csrf(client):
    headers = _authenticate(client)

    assert client.patch(
        "/api/notifications/settings", json={"enabled": True}
    ).status_code == 403
    response = client.patch(
        "/api/notifications/settings", headers=headers, json={"enabled": True}
    )
    assert response.status_code == 422
    assert "token" not in response.text.lower()


def test_notification_patch_never_echoes_invalid_token_input(client):
    headers = _authenticate(client)
    invalid_token = "sensitive-invalid-token-" + ("x" * 300)

    response = client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": invalid_token, "enabled": True},
    )

    assert response.status_code == 422
    assert invalid_token not in response.text
    assert "sensitive-invalid-token" not in response.text

    wrong_type_secret = "wrong_type_secret_1234567890"
    wrong_type = client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": [wrong_type_secret]},
    )
    assert wrong_type.status_code == 422
    assert wrong_type_secret not in wrong_type.text


def test_notification_test_endpoint_only_queues_and_does_not_claim(test_context):
    client, database, _settings = test_context
    headers = _authenticate(client)
    assert client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": FIXTURE_TOKEN, "enabled": True},
    ).status_code == 200

    response = client.post("/api/notifications/test", headers=headers)

    assert response.status_code == 202
    assert response.json() == {"status": "queued", "accepted": False}
    with database.session() as session:
        event = session.scalar(select(NotificationOutbox))
        assert event.event_code == "pushplus_test"
        assert event.status == "pending"
        assert event.claim_token is None


def test_notification_test_endpoint_always_creates_a_fresh_queue_item(test_context):
    client, database, _settings = test_context
    headers = _authenticate(client)
    assert client.patch(
        "/api/notifications/settings",
        headers=headers,
        json={"token": FIXTURE_TOKEN, "enabled": True},
    ).status_code == 200

    assert client.post("/api/notifications/test", headers=headers).status_code == 202
    assert client.post("/api/notifications/test", headers=headers).status_code == 202

    with database.session() as session:
        events = list(
            session.scalars(
                select(NotificationOutbox).order_by(NotificationOutbox.id)
            )
        )
        assert len(events) == 2
        assert all(event.status == "pending" for event in events)
