from __future__ import annotations

from dataclasses import dataclass
import re

import httpx


_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{16,128}\Z")
_MAX_RESPONSE_BYTES = 16_384


@dataclass(frozen=True)
class PushPlusSendResult:
    accepted: bool
    retryable: bool
    message_id: str | None = None
    business_code: int | None = None
    error_code: str | None = None


class PushPlusClient:
    """Small non-raising PushPlus adapter whose results contain no secrets."""

    ENDPOINT = "https://www.pushplus.plus/send"

    def __init__(
        self,
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        if not 0 < timeout_seconds <= 30:
            raise ValueError("PushPlus timeout is outside bounds")
        self._owns_client = http_client is None
        self._http_client = http_client or httpx.AsyncClient(timeout=timeout_seconds)
        self._timeout = timeout_seconds

    async def aclose(self) -> None:
        if self._owns_client and not self._http_client.is_closed:
            await self._http_client.aclose()

    async def send(
        self,
        token: str,
        title: str,
        content: str,
    ) -> PushPlusSendResult:
        if not isinstance(token, str) or _TOKEN_RE.fullmatch(token) is None:
            raise ValueError("PushPlus credential is invalid")
        if not isinstance(title, str) or not title.strip() or len(title) > 160:
            raise ValueError("PushPlus title is invalid")
        if not isinstance(content, str) or not content.strip() or len(content) > 4000:
            raise ValueError("PushPlus content is invalid")
        try:
            response = await self._http_client.post(
                self.ENDPOINT,
                json={
                    "channel": "app",
                    "content": content,
                    "template": "txt",
                    "title": title,
                    "token": token,
                },
                timeout=self._timeout,
            )
        except httpx.HTTPError:
            return PushPlusSendResult(
                accepted=False,
                retryable=True,
                error_code="transport_error",
            )
        if response.status_code == 429:
            return PushPlusSendResult(False, True, error_code="http_429")
        if 500 <= response.status_code <= 599:
            return PushPlusSendResult(False, True, error_code="http_5xx")
        if not 200 <= response.status_code <= 299:
            return PushPlusSendResult(False, False, error_code="http_4xx")
        if len(response.content) > _MAX_RESPONSE_BYTES:
            return PushPlusSendResult(False, True, error_code="invalid_response")
        try:
            payload = response.json()
        except ValueError:
            return PushPlusSendResult(False, True, error_code="invalid_response")
        if not isinstance(payload, dict):
            return PushPlusSendResult(False, True, error_code="invalid_response")
        business_code = payload.get("code")
        if type(business_code) is not int:
            return PushPlusSendResult(False, True, error_code="invalid_response")
        if business_code != 200:
            return PushPlusSendResult(
                False,
                False,
                business_code=business_code,
                error_code="business_rejected",
            )
        message_id = payload.get("data")
        if (
            not isinstance(message_id, str)
            or not message_id
            or len(message_id) > 120
            or any(ord(character) < 33 or ord(character) > 126 for character in message_id)
        ):
            return PushPlusSendResult(False, True, error_code="invalid_response")
        return PushPlusSendResult(
            accepted=True,
            retryable=False,
            message_id=message_id,
            business_code=business_code,
        )
