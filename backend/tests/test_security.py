from cryptography.fernet import Fernet, InvalidToken
from pydantic import ValidationError

from app.core.config import Settings
from app.core.logging import redact_sensitive
from app.core.security import SecretBox, hash_password, verify_password


def test_secret_box_encrypts_and_decrypts_without_plaintext():
    box = SecretBox(Fernet.generate_key().decode())

    encrypted = box.encrypt("gate-secret-value")

    assert encrypted != "gate-secret-value"
    assert "gate-secret-value" not in encrypted
    assert box.decrypt(encrypted) == "gate-secret-value"


def test_secret_box_rejects_a_different_master_key():
    encrypted = SecretBox(Fernet.generate_key().decode()).encrypt("secret")

    try:
        SecretBox(Fernet.generate_key().decode()).decrypt(encrypted)
    except InvalidToken:
        pass
    else:
        raise AssertionError("ciphertext must not decrypt with another key")


def test_secret_box_blind_index_is_keyed_stable_and_domain_separated():
    master_key = Fernet.generate_key().decode()
    first = SecretBox(master_key)
    same_installation = SecretBox(master_key)
    another_installation = SecretBox(Fernet.generate_key().decode())

    identity = first.blind_index("gate-account-user-id-v1", "123")

    assert identity == same_installation.blind_index(
        "gate-account-user-id-v1", "123"
    )
    assert identity != first.blind_index("gate-api-key-v1", "123")
    assert identity != another_installation.blind_index(
        "gate-account-user-id-v1", "123"
    )
    assert len(identity) == 64
    assert identity.isascii() and identity.islower()


def test_password_hash_uses_one_way_argon2():
    password_hash = hash_password("a-long-local-admin-password")

    assert "a-long-local-admin-password" not in password_hash
    assert password_hash.startswith("$argon2id$")
    assert verify_password(password_hash, "a-long-local-admin-password") is True
    assert verify_password(password_hash, "wrong-password") is False


def test_redactor_removes_nested_sensitive_values():
    event = {
        "api_key": "full-key",
        "api_secret": "secret",
        "headers": {"SIGN": "signed-value", "Cookie": "session=raw"},
        "request": {"password": "password", "name": "safe"},
        "items": [{"app_master_key": "master"}, {"symbol": "BTC_USDT"}],
    }

    redacted = redact_sensitive(event)

    assert redacted["api_key"] == "[REDACTED]"
    assert redacted["api_secret"] == "[REDACTED]"
    assert redacted["headers"]["SIGN"] == "[REDACTED]"
    assert redacted["headers"]["Cookie"] == "[REDACTED]"
    assert redacted["request"]["password"] == "[REDACTED]"
    assert redacted["request"]["name"] == "safe"
    assert redacted["items"][0]["app_master_key"] == "[REDACTED]"
    assert redacted["items"][1]["symbol"] == "BTC_USDT"


def test_redactor_does_not_mutate_original_object():
    original = {"api_secret": "secret", "nested": {"value": 1}}

    redact_sensitive(original)

    assert original["api_secret"] == "secret"


def test_settings_reject_malformed_master_key():
    try:
        Settings(app_master_key="not-a-fernet-key")
    except ValidationError as error:
        assert "APP_MASTER_KEY" in str(error) or "app_master_key" in str(error)
    else:
        raise AssertionError("malformed APP_MASTER_KEY must be rejected")


def test_settings_accept_valid_master_key():
    settings = Settings(app_master_key=Fernet.generate_key().decode())

    assert settings.database_url.startswith("sqlite:")
    assert settings.session_cookie_name == "gate_quant_session"
