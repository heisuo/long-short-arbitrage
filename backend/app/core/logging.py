from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


SENSITIVE_KEYS = {
    "api_key",
    "apikey",
    "key",
    "api_secret",
    "apisecret",
    "secret",
    "sign",
    "signature",
    "cookie",
    "set-cookie",
    "password",
    "app_master_key",
    "authorization",
    "token",
    "csrf_token",
}


def _is_sensitive(key: object) -> bool:
    normalized = str(key).lower().replace("-", "_")
    return normalized in {item.replace("-", "_") for item in SENSITIVE_KEYS}


def redact_sensitive(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {
            key: "[REDACTED]" if _is_sensitive(key) else redact_sensitive(item)
            for key, item in value.items()
        }
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [redact_sensitive(item) for item in value]
    return value
