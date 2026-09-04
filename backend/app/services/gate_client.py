from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import math
import re
import time
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any, Awaitable, Callable, Literal, Mapping
from urllib.parse import urlencode, urlsplit

import httpx


GateEnvironment = Literal["live", "testnet"]
ConnectionPurpose = Literal["read_only", "trading"]

_MAX_INT64 = 9_223_372_036_854_775_807
_MAX_RESPONSE_BYTES = 1_048_576
_MAX_JSON_DEPTH = 20
_MAX_JSON_ITEMS = 10_000
_MAX_JSON_STRING = 16_384
_MAX_JSON_KEY = 128
_MAX_ERROR_MESSAGE = 160
_MAX_CLOCK_DISCONTINUITY_SECONDS = 0.5
_MAX_DECIMAL_TEXT = 96
_MAX_DECIMAL_DIGITS = 60
_MAX_DECIMAL_SCALE = 30
_ALLOWED_METHODS = frozenset({"GET", "POST", "PUT", "DELETE"})
_WRITE_METHODS = frozenset({"POST", "PUT", "DELETE"})
_ERROR_LABEL_RE = re.compile(r"[A-Z][A-Z0-9_]{0,63}\Z")
_ENDPOINT_RE = re.compile(r"/[A-Za-z0-9_./-]{1,255}\Z")
_QUERY_KEY_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}\Z")
_DECIMAL_RE = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z")
_GATE_CREDENTIAL_RE = re.compile(r"[A-Za-z0-9_-]+\Z")
_GATE_BASE_URLS = MappingProxyType(
    {
        "live": "https://api.gateio.ws/api/v4",
        "testnet": "https://api-testnet.gateapi.io/api/v4",
    }
)
_GATE_HOSTS = MappingProxyType(
    {"live": "api.gateio.ws", "testnet": "api-testnet.gateapi.io"}
)
_KNOWN_PERMISSION_SCOPES = frozenset(
    {
        "wallet",
        "spot",
        "futures",
        "delivery",
        "earn",
        "custody",
        "options",
        "account",
        "loan",
        "margin",
        "unified",
        "copy",
        "pilot",
        "otc",
        "alpha",
        "crossx",
    }
)
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")


def _trusted_gate_base_url(environment: object) -> str:
    if environment not in _GATE_BASE_URLS:
        raise ValueError("Gate environment is invalid")
    base_url = _GATE_BASE_URLS[environment]
    expected_host = _GATE_HOSTS[environment]
    parsed = urlsplit(base_url)
    if (
        parsed.scheme != "https"
        or parsed.hostname != expected_host
        or parsed.port is not None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path != "/api/v4"
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("trusted Gate origin is invalid")
    return base_url


def _validated_gate_credential(
    value: object, *, field: str, max_length: int
) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= max_length
        or _GATE_CREDENTIAL_RE.fullmatch(value) is None
    ):
        raise ValueError(f"Gate {field} is invalid")
    return value


class GateApiError(RuntimeError):
    def __init__(self, status_code: int, label: str, message: str) -> None:
        self.status_code = status_code
        self.label = label
        self.message = message
        super().__init__(f"Gate API {label}: {message}")


class GatePermissionError(RuntimeError):
    pass


class GateClockError(RuntimeError):
    """A write was rejected locally because Gate time could not be proven safe."""


class LiveTradingDisabled(RuntimeError):
    """This release has no path that can send writes to Gate live."""


class GateOutcomeUnknown(RuntimeError):
    """Gate may have accepted a write; callers must reconcile instead of retrying."""

    def __init__(
        self,
        *,
        method: str,
        status_code: int | None = None,
        label: str = "OUTCOME_UNKNOWN",
    ) -> None:
        self.method = method
        self.status_code = status_code
        self.label = label
        status = f" HTTP {status_code}" if status_code is not None else ""
        super().__init__(f"Gate write outcome is unknown ({method}{status})")


def _invalid_response(message: str) -> GateApiError:
    return GateApiError(502, "INVALID_RESPONSE", message)


def parse_gate_int64_id(value: object, *, field: str) -> str:
    """Return a canonical positive int64 identifier as text."""

    if not isinstance(field, str) or not field:
        raise ValueError("field is required")
    if type(value) is int:
        candidate = value
    elif isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,18}", value):
        candidate = int(value)
    else:
        raise _invalid_response(f"{field} is not a canonical int64 ID")
    if not 1 <= candidate <= _MAX_INT64:
        raise _invalid_response(f"{field} is outside the int64 ID range")
    return str(candidate)


def parse_gate_decimal(value: object, *, field: str) -> Decimal:
    """Parse Gate's bounded, plain decimal string representation."""

    if not isinstance(field, str) or not field:
        raise ValueError("field is required")
    if (
        not isinstance(value, str)
        or len(value) > _MAX_DECIMAL_TEXT
        or _DECIMAL_RE.fullmatch(value) is None
        or value == "-0"
    ):
        raise _invalid_response(f"{field} is not a bounded decimal string")
    integer, dot, fraction = value.lstrip("-").partition(".")
    digits = integer + fraction
    if len(digits) > _MAX_DECIMAL_DIGITS or (dot and len(fraction) > _MAX_DECIMAL_SCALE):
        raise _invalid_response(f"{field} exceeds decimal precision bounds")
    try:
        result = Decimal(value)
    except InvalidOperation as error:  # Defensive; the grammar above is stricter.
        raise _invalid_response(f"{field} is not a valid decimal string") from error
    if not result.is_finite():
        raise _invalid_response(f"{field} is not finite")
    return result


def _duplicate_safe_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _reject_json_number(_value: str) -> None:
    raise ValueError("non-integer JSON number")


def _parse_bounded_json_decimal(value: str) -> Decimal:
    if re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})\.[0-9]{1,9}", value) is None:
        raise ValueError("JSON decimal exceeds lexical bounds")
    candidate = Decimal(value)
    if not candidate.is_finite():
        raise ValueError("JSON decimal is not finite")
    return candidate


def _parse_bounded_json_int(value: str) -> int:
    if re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})", value) is None:
        raise ValueError("JSON integer exceeds lexical bounds")
    candidate = int(value)
    if not -_MAX_INT64 <= candidate <= _MAX_INT64:
        raise ValueError("JSON integer exceeds int64 bounds")
    return candidate


_INVALID_JSON = object()


def _decode_json(raw: bytes, *, allow_decimal_numbers: bool = False) -> Any:
    value: Any = _INVALID_JSON
    try:
        text = raw.decode("utf-8")
        value = json.loads(
            text,
            object_pairs_hook=_duplicate_safe_object,
            parse_int=_parse_bounded_json_int,
            parse_float=(
                _parse_bounded_json_decimal
                if allow_decimal_numbers
                else _reject_json_number
            ),
            parse_constant=_reject_json_number,
        )
    except (UnicodeDecodeError, ValueError, RecursionError):
        pass
    if value is _INVALID_JSON:
        # Raise outside the except block: JSONDecodeError.doc and
        # UnicodeDecodeError.object must not survive in __context__.
        raise _invalid_response("Gate returned invalid JSON")

    remaining: list[tuple[Any, int]] = [(value, 1)]
    item_count = 0
    while remaining:
        current, depth = remaining.pop()
        if depth > _MAX_JSON_DEPTH:
            raise _invalid_response("Gate JSON exceeds nesting bounds")
        if current is None or type(current) is bool:
            continue
        if type(current) is int:
            if not -_MAX_INT64 <= current <= _MAX_INT64:
                raise _invalid_response("Gate JSON integer exceeds int64 bounds")
            continue
        if allow_decimal_numbers and type(current) is Decimal:
            if not current.is_finite():
                raise _invalid_response("Gate JSON decimal is not finite")
            continue
        if isinstance(current, str):
            if len(current) > _MAX_JSON_STRING:
                raise _invalid_response("Gate JSON string exceeds length bounds")
            continue
        if isinstance(current, list):
            item_count += len(current)
            if item_count > _MAX_JSON_ITEMS:
                raise _invalid_response("Gate JSON exceeds item bounds")
            remaining.extend((item, depth + 1) for item in current)
            continue
        if isinstance(current, dict):
            item_count += len(current)
            if item_count > _MAX_JSON_ITEMS:
                raise _invalid_response("Gate JSON exceeds item bounds")
            for key, item in current.items():
                if not isinstance(key, str) or len(key) > _MAX_JSON_KEY:
                    raise _invalid_response("Gate JSON field name is invalid")
                remaining.append((item, depth + 1))
            continue
        raise _invalid_response("Gate JSON contains an unsupported field type")
    return value


def _canonical_json_bytes(value: object) -> bytes:
    # Reuse inbound structural limits so outbound objects cannot consume unbounded
    # memory or smuggle floats/Decimal values with unstable encodings.
    remaining: list[tuple[object, int]] = [(value, 1)]
    item_count = 0
    while remaining:
        current, depth = remaining.pop()
        if depth > _MAX_JSON_DEPTH:
            raise ValueError("json_body exceeds nesting bounds")
        if current is None or type(current) is bool:
            continue
        if type(current) is int:
            if not -_MAX_INT64 <= current <= _MAX_INT64:
                raise ValueError("json_body integer exceeds int64 bounds")
            continue
        if isinstance(current, str):
            if len(current) > _MAX_JSON_STRING:
                raise ValueError("json_body string exceeds length bounds")
            continue
        if isinstance(current, list):
            item_count += len(current)
            if item_count > _MAX_JSON_ITEMS:
                raise ValueError("json_body exceeds item bounds")
            remaining.extend((item, depth + 1) for item in current)
            continue
        if isinstance(current, dict):
            item_count += len(current)
            if item_count > _MAX_JSON_ITEMS:
                raise ValueError("json_body exceeds item bounds")
            for key, item in current.items():
                if not isinstance(key, str) or len(key) > _MAX_JSON_KEY:
                    raise ValueError("json_body field name is invalid")
                remaining.append((item, depth + 1))
            continue
        raise ValueError("json_body contains an unsupported field type")
    raw: bytes | None = None
    try:
        raw = json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError):
        pass
    if raw is None:
        # UnicodeEncodeError.object can contain the complete outbound body.
        raise ValueError("json_body must use bounded JSON scalar types")
    if len(raw) > _MAX_RESPONSE_BYTES:
        raise ValueError("json_body exceeds size bounds")
    structurally_valid = True
    try:
        _decode_json(raw)
    except GateApiError:
        structurally_valid = False
    if not structurally_valid:
        raise ValueError("json_body exceeds structural bounds")
    return raw


def _safe_label(
    value: object, status_code: int, *, secrets: tuple[str, ...]
) -> str:
    if (
        isinstance(value, str)
        and _ERROR_LABEL_RE.fullmatch(value)
        and not any(secret and secret in value for secret in secrets)
    ):
        return value
    return f"HTTP_{status_code}"


def _safe_message(value: object, *, secrets: tuple[str, ...]) -> str:
    if not isinstance(value, str):
        return "Gate request failed"
    # A control character terminates the trusted display segment. This also
    # prevents a remote body from forging multiline log fields.
    first_line = re.split(r"[\x00-\x1f\x7f]", value, maxsplit=1)[0]
    for secret in secrets:
        if secret:
            first_line = first_line.replace(secret, "[REDACTED]")
    safe = "".join(
        character
        if character.isascii() and (character.isalnum() or character in " .,;:_()/+-=[]")
        else "?"
        for character in first_line
    )
    safe = re.sub(r"\s+", " ", safe).strip()
    return (safe or "Gate request failed")[:_MAX_ERROR_MESSAGE]


class GateSignedTransport:
    """Bounded Gate APIv4 transport with explicit write-uncertainty semantics."""

    LIVE_BASE_URL = "https://api.gateio.ws/api/v4"
    TESTNET_BASE_URL = "https://api-testnet.gateapi.io/api/v4"

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        environment: GateEnvironment,
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
        wall_clock: Callable[[], float] = time.time,
        monotonic_clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        max_clock_skew_seconds: float = 5.0,
        calibration_ttl_seconds: float = 15.0,
        exptime_seconds: float = 5.0,
        execution_authority: object | None = None,
    ) -> None:
        if environment not in {"live", "testnet"}:
            raise ValueError("environment must be live or testnet")
        if not 0 < timeout_seconds <= 60:
            raise ValueError("timeout_seconds is outside bounds")
        if not 0 < max_clock_skew_seconds <= 30:
            raise ValueError("max_clock_skew_seconds is outside bounds")
        if not 0 < calibration_ttl_seconds <= 60:
            raise ValueError("calibration_ttl_seconds is outside bounds")
        if not 1 <= exptime_seconds <= 10:
            raise ValueError("exptime_seconds is outside bounds")
        self._api_key = _validated_gate_credential(
            api_key, field="API key", max_length=128
        )
        self._api_secret = _validated_gate_credential(
            api_secret, field="API secret", max_length=256
        )
        self._environment = environment
        if execution_authority is not None:
            from app.services.execution_authority import ExecutionAuthority

            if not isinstance(execution_authority, ExecutionAuthority):
                raise TypeError("execution_authority is invalid")
        self._execution_authority = execution_authority
        self._owns_http_client = http_client is None
        self._http_client = http_client or httpx.AsyncClient(timeout=timeout_seconds)
        self._timeout_seconds = float(timeout_seconds)
        self._wall_clock = wall_clock
        self._monotonic_clock = monotonic_clock
        self._sleep = sleep
        self._max_clock_skew = max_clock_skew_seconds
        self._calibration_ttl = calibration_ttl_seconds
        self._exptime_ms = int(exptime_seconds * 1_000)
        self._clock_lock = asyncio.Lock()
        self._calibration: tuple[float, float, float] | None = None

    @property
    def base_url(self) -> str:
        return _trusted_gate_base_url(self._environment)

    async def __aenter__(self) -> GateSignedTransport:
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_http_client and not self._http_client.is_closed:
            await self._http_client.aclose()

    @staticmethod
    def build_auth_headers(
        *,
        api_key: str,
        api_secret: str,
        method: str,
        path: str,
        query: str,
        payload: bytes,
        timestamp: int,
    ) -> dict[str, str]:
        validated_key = _validated_gate_credential(
            api_key, field="API key", max_length=128
        )
        validated_secret = _validated_gate_credential(
            api_secret, field="API secret", max_length=256
        )
        payload_hash = hashlib.sha512(payload).hexdigest()
        signature_string = "\n".join(
            (method.upper(), path, query, payload_hash, str(timestamp))
        )
        signature = hmac.new(
            validated_secret.encode("ascii"), signature_string.encode(), hashlib.sha512
        ).hexdigest()
        return {"KEY": validated_key, "Timestamp": str(timestamp), "SIGN": signature}

    async def get(
        self,
        endpoint: str,
        *,
        authenticated: bool,
        params: Mapping[str, str | int] | None = None,
        idempotent: bool = False,
    ) -> Any:
        return await self.request(
            "GET",
            endpoint,
            authenticated=authenticated,
            params=params,
            idempotent=idempotent,
        )

    async def get_decimal_response(
        self,
        endpoint: str,
        *,
        authenticated: bool,
        params: Mapping[str, str | int] | None = None,
        idempotent: bool = False,
    ) -> Any:
        """Decode official trade timestamps as bounded Decimals only."""

        if not self._decimal_response_allowed(endpoint, authenticated=authenticated):
            raise ValueError(
                "decimal responses are restricted to public futures trades "
                "or authenticated futures fill feeds"
            )
        return await self.request(
            "GET",
            endpoint,
            authenticated=authenticated,
            params=params,
            idempotent=idempotent,
            _allow_decimal_response=True,
        )

    async def post_decimal_response(
        self,
        endpoint: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any:
        """Decode bounded decimal fields on an authenticated Gate order POST."""

        return await self.request(
            "POST",
            endpoint,
            authenticated=True,
            params=params,
            json_body=json_body,
            _allow_decimal_response=True,
            _before_send=before_send,
        )

    async def delete_decimal_response(
        self,
        endpoint: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any:
        """Decode bounded decimal fields on an authenticated Gate order DELETE."""

        return await self.request(
            "DELETE",
            endpoint,
            authenticated=True,
            params=params,
            json_body=json_body,
            _allow_decimal_response=True,
            _before_send=before_send,
        )

    async def post(
        self,
        endpoint: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any:
        return await self.request(
            "POST",
            endpoint,
            authenticated=True,
            params=params,
            json_body=json_body,
            _before_send=before_send,
        )

    async def put(
        self,
        endpoint: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
    ) -> Any:
        return await self.request(
            "PUT", endpoint, authenticated=True, params=params, json_body=json_body
        )

    async def delete(
        self,
        endpoint: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
        before_send: Callable[[], None] | None = None,
    ) -> Any:
        return await self.request(
            "DELETE",
            endpoint,
            authenticated=True,
            params=params,
            json_body=json_body,
            _before_send=before_send,
        )

    async def request(
        self,
        method: str,
        endpoint: str,
        *,
        authenticated: bool,
        params: Mapping[str, str | int] | None = None,
        json_body: object | None = None,
        idempotent: bool = False,
        _allow_decimal_response: bool = False,
        _before_send: Callable[[], None] | None = None,
    ) -> Any:
        canonical_method = method.upper()
        if canonical_method not in _ALLOWED_METHODS:
            raise ValueError("unsupported HTTP method")
        if canonical_method in _WRITE_METHODS and self._environment == "live":
            from app.services.execution_authority import ExecutionAuthorityDenied

            try:
                if self._execution_authority is None:
                    raise ExecutionAuthorityDenied("live authority is absent")
                self._execution_authority.assert_transport_write(environment="live")
            except ExecutionAuthorityDenied:
                raise LiveTradingDisabled("Gate live writes are disabled") from None
        if canonical_method in _WRITE_METHODS and not authenticated:
            raise ValueError("write requests must be authenticated")
        if idempotent and canonical_method != "GET":
            raise ValueError("only GET can be declared idempotent")
        if _before_send is not None and (
            canonical_method not in _WRITE_METHODS or not callable(_before_send)
        ):
            raise ValueError("before_send is restricted to write requests")
        endpoint = self._validated_endpoint(endpoint)
        if _allow_decimal_response and (
            not self._decimal_response_allowed(
                endpoint,
                authenticated=authenticated,
                method=canonical_method,
            )
        ):
            raise ValueError("decimal response decoding is not authorized")
        query = self._canonical_query(params)
        if canonical_method == "GET" and json_body is not None:
            raise ValueError("GET requests cannot have a JSON body")
        payload = b"" if json_body is None else _canonical_json_bytes(json_body)

        server_now_ms: int | None = None
        if canonical_method in _WRITE_METHODS:
            server_now_ms = await self._write_server_now_ms()
        attempts = 3 if canonical_method == "GET" and idempotent else 1
        for attempt in range(attempts):
            response: httpx.Response | None = None
            transport_failed = False
            protocol_error: GateApiError | None = None
            request = self._build_request(
                canonical_method,
                endpoint,
                query=query,
                payload=payload,
                authenticated=authenticated,
                server_now_ms=server_now_ms,
            )
            if _before_send is not None:
                callback_result = _before_send()
                if callback_result is not None:
                    raise TypeError("before_send callback must be synchronous")
            try:
                response = await self._send_once(request)
                if canonical_method in _WRITE_METHODS and (
                    response.status_code in {404, 408}
                    or response.status_code >= 500
                ):
                    status_code = response.status_code
                    await response.aclose()
                    raise GateOutcomeUnknown(
                        method=canonical_method,
                        status_code=status_code,
                        label=f"HTTP_{status_code}",
                    )
                if (
                    canonical_method == "GET"
                    and idempotent
                    and (response.status_code == 429 or response.status_code >= 500)
                    and attempt + 1 < attempts
                ):
                    await response.aclose()
                    await self._sleep(0.1 * (2**attempt))
                    continue
                return await self._consume_response(
                    response,
                    method=canonical_method,
                    allow_decimal_numbers=_allow_decimal_response,
                )
            except httpx.TransportError:
                transport_failed = True
            except GateApiError as caught:
                protocol_error = caught

            # Raise only after leaving the except suite. httpx transport errors
            # may retain the signed Request, including KEY and SIGN, in their
            # request attribute and therefore must not become __context__.
            if transport_failed:
                if canonical_method in _WRITE_METHODS:
                    raise GateOutcomeUnknown(method=canonical_method)
                if attempt + 1 < attempts:
                    await self._sleep(0.1 * (2**attempt))
                    continue
                raise GateApiError(502, "NETWORK_ERROR", "Gate request failed")
            if protocol_error is not None:
                if (
                    canonical_method in _WRITE_METHODS
                    and response is not None
                    and response.status_code < 400
                ):
                    raise GateOutcomeUnknown(method=canonical_method)
                if (
                    response is not None
                    and response.status_code >= 400
                    and protocol_error.status_code != response.status_code
                ):
                    raise GateApiError(
                        response.status_code,
                        f"HTTP_{response.status_code}",
                        "Gate request failed",
                    )
                raise protocol_error
        raise AssertionError("request retry loop exhausted")

    def _build_request(
        self,
        method: str,
        endpoint: str,
        *,
        query: str,
        payload: bytes,
        authenticated: bool,
        server_now_ms: int | None,
    ) -> httpx.Request:
        url = f"{_trusted_gate_base_url(self._environment)}{endpoint}"
        if query:
            url = f"{url}?{query}"
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Accept-Encoding": "identity",
        }
        if payload:
            headers["Content-Type"] = "application/json"
        if authenticated:
            timestamp = (
                server_now_ms // 1_000
                if server_now_ms is not None
                else int(self._wall_clock())
            )
            headers.update(
                self.build_auth_headers(
                    api_key=self._api_key,
                    api_secret=self._api_secret,
                    method=method,
                    path=f"/api/v4{endpoint}",
                    query=query,
                    payload=payload,
                    timestamp=timestamp,
                )
            )
        if server_now_ms is not None:
            headers["X-Gate-Exptime"] = str(server_now_ms + self._exptime_ms)
        return self._http_client.build_request(
            method,
            url,
            headers=headers,
            content=payload,
            timeout=self._timeout_seconds,
        )

    async def _send_once(self, request: httpx.Request) -> httpx.Response:
        return await self._http_client.send(
            request, stream=True, follow_redirects=False
        )

    async def _consume_response(
        self,
        response: httpx.Response,
        *,
        method: str,
        allow_decimal_numbers: bool = False,
    ) -> Any:
        status_code = response.status_code
        body_bytes: bytes | None = None
        try:
            content_encoding = response.headers.get("Content-Encoding")
            if content_encoding is not None and content_encoding.lower() != "identity":
                raise _invalid_response("Gate response encoding is unsupported")
            declared_length = response.headers.get("Content-Length")
            if declared_length is not None:
                if (
                    re.fullmatch(r"0|[1-9][0-9]{0,9}", declared_length) is None
                    or int(declared_length) > _MAX_RESPONSE_BYTES
                ):
                    raise _invalid_response("Gate response exceeds size bounds")
            if response.is_stream_consumed:
                cached = response.content
                if len(cached) > _MAX_RESPONSE_BYTES:
                    raise _invalid_response("Gate response exceeds size bounds")
                body_bytes = cached
            else:
                raw = bytearray()
                async for chunk in response.aiter_raw():
                    if len(chunk) > _MAX_RESPONSE_BYTES - len(raw):
                        raise _invalid_response("Gate response exceeds size bounds")
                    raw.extend(chunk)
                body_bytes = bytes(raw)
        finally:
            await response.aclose()
        if body_bytes is None:  # Defensive: every successful branch binds bytes.
            raise _invalid_response("Gate response body is unavailable")
        body = _decode_json(
            body_bytes, allow_decimal_numbers=allow_decimal_numbers
        )
        if not 200 <= status_code < 300:
            mapping = body if isinstance(body, dict) else {}
            request_signature = response.request.headers.get("SIGN", "")
            sensitive_values = (
                self._api_key,
                self._api_secret,
                request_signature,
            )
            label = _safe_label(
                mapping.get("label"), status_code, secrets=sensitive_values
            )
            if method in _WRITE_METHODS and label == "ORDER_NOT_FOUND":
                raise GateOutcomeUnknown(
                    method=method, status_code=status_code, label=label
                )
            message = _safe_message(
                mapping.get("message"), secrets=sensitive_values
            )
            raise GateApiError(status_code, label, message)
        return body

    async def _write_server_now_ms(self) -> int:
        async with self._clock_lock:
            wall_now = self._clock_sample(self._wall_clock(), name="wall clock")
            monotonic_now = self._clock_sample(
                self._monotonic_clock(), name="monotonic clock"
            )
            if self._calibration is not None:
                calibrated_wall, calibrated_monotonic, offset_ms = self._calibration
                elapsed = monotonic_now - calibrated_monotonic
                wall_elapsed = wall_now - calibrated_wall
                if elapsed < 0 or abs(wall_elapsed - elapsed) > self._max_clock_skew:
                    raise GateClockError("local clock changed after Gate calibration")
                if elapsed <= self._calibration_ttl:
                    computed = int(wall_now * 1_000 + offset_ms)
                    if not 1 <= computed <= _MAX_INT64 - self._exptime_ms:
                        raise GateClockError("calibrated Gate clock is outside bounds")
                    return computed

            try:
                payload = await self.get(
                    "/spot/time", authenticated=False, idempotent=True
                )
            except GateApiError as error:
                raise GateClockError("Gate server clock calibration failed") from error
            response_monotonic = self._clock_sample(
                self._monotonic_clock(), name="monotonic clock"
            )
            response_wall = self._clock_sample(self._wall_clock(), name="wall clock")
            monotonic_elapsed = response_monotonic - monotonic_now
            wall_elapsed = response_wall - wall_now
            if monotonic_elapsed < 0:
                raise GateClockError("local monotonic clock moved backwards")
            if (
                abs(wall_elapsed - monotonic_elapsed)
                > _MAX_CLOCK_DISCONTINUITY_SECONDS
            ):
                raise GateClockError("local wall clock changed during Gate calibration")
            if not isinstance(payload, dict) or set(payload) != {"server_time"}:
                raise GateClockError("Gate server clock response is invalid")
            server_time = payload.get("server_time")
            if type(server_time) is not int or not 1 <= server_time <= _MAX_INT64:
                raise GateClockError("Gate server clock response is invalid")
            midpoint_ms = ((wall_now + response_wall) / 2) * 1_000
            offset_ms = server_time - midpoint_ms
            if abs(offset_ms) > self._max_clock_skew * 1_000:
                raise GateClockError("Gate server clock skew exceeds bounds")
            self._calibration = (response_wall, response_monotonic, offset_ms)
            computed = int(response_wall * 1_000 + offset_ms)
            if computed >= _MAX_INT64 - self._exptime_ms:
                raise GateClockError("Gate server clock is outside bounds")
            return computed

    @staticmethod
    def _decimal_response_allowed(
        endpoint: object, *, authenticated: bool, method: str = "GET"
    ) -> bool:
        if not isinstance(endpoint, str):
            return False
        if re.fullmatch(r"/futures/(?:usdt|btc)/trades", endpoint):
            return method == "GET" and not authenticated
        if re.fullmatch(
            r"/futures/(?:usdt|btc)/(?:my_trades|my_trades_timerange)",
            endpoint,
        ):
            return method == "GET" and authenticated
        if re.fullmatch(
            r"/futures/(?:usdt|btc)/(?:orders|price_orders)(?:/[A-Za-z0-9_.:-]+)?",
            endpoint,
        ):
            return authenticated and method in {"GET", "POST", "DELETE"}
        return False

    @staticmethod
    def _clock_sample(value: object, *, name: str) -> float:
        if type(value) not in {int, float} or not math.isfinite(value):
            raise GateClockError(f"local {name} is invalid")
        return float(value)

    @staticmethod
    def _validated_endpoint(endpoint: str) -> str:
        if (
            not isinstance(endpoint, str)
            or _ENDPOINT_RE.fullmatch(endpoint) is None
            or ".." in endpoint
            or "//" in endpoint
            or endpoint.startswith("/api/v4")
            or any(segment in {"", ".", ".."} for segment in endpoint.split("/")[1:])
        ):
            raise ValueError("endpoint is invalid")
        return endpoint

    @staticmethod
    def _canonical_query(params: Mapping[str, str | int] | None) -> str:
        if params is None:
            return ""
        if not isinstance(params, Mapping) or len(params) > 50:
            raise ValueError("query parameters are invalid")
        normalized: list[tuple[str, str]] = []
        for key, value in params.items():
            if not isinstance(key, str) or _QUERY_KEY_RE.fullmatch(key) is None:
                raise ValueError("query parameter name is invalid")
            if type(value) is int:
                if not -_MAX_INT64 <= value <= _MAX_INT64:
                    raise ValueError("query parameter integer exceeds bounds")
                text = str(value)
            elif isinstance(value, str) and len(value) <= 256:
                text = value
            else:
                raise ValueError("query parameter value is invalid")
            normalized.append((key, text))
        return urlencode(sorted(normalized))


class GateReadOnlyClient:
    LIVE_BASE_URL = "https://api.gateio.ws/api/v4"
    TESTNET_BASE_URL = "https://api-testnet.gateapi.io/api/v4"

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        environment: GateEnvironment,
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        if environment not in {"live", "testnet"}:
            raise ValueError("environment must be live or testnet")
        self._api_key = api_key
        self._api_secret = api_secret
        self._transport = GateSignedTransport(
            api_key,
            api_secret,
            environment,
            http_client=http_client,
            timeout_seconds=timeout_seconds,
        )
        self._http_client = self._transport._http_client
        self.base_url = self._transport.base_url

    async def __aenter__(self) -> GateReadOnlyClient:
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._transport.aclose()

    @staticmethod
    def build_auth_headers(
        *,
        api_key: str,
        api_secret: str,
        method: str,
        path: str,
        query: str,
        payload: bytes,
        timestamp: int,
    ) -> dict[str, str]:
        return GateSignedTransport.build_auth_headers(
            api_key=api_key,
            api_secret=api_secret,
            method=method,
            path=path,
            query=query,
            payload=payload,
            timestamp=timestamp,
        )

    async def get_contracts(self, settle: str = "usdt") -> list[dict[str, Any]]:
        contracts: list[dict[str, Any]] = []
        seen: set[str] = set()
        page_size = 100  # Gate validates an explicit limit in (0, 100].
        for _ in range(500):
            result = await self._get(
                f"/futures/{settle}/contracts", authenticated=False,
                params={"limit": str(page_size), "offset": str(len(contracts))},
            )
            if not isinstance(result, list):
                raise _invalid_response("contracts response is not a list")
            for item in result:
                name = item.get("name") if isinstance(item, dict) else None
                if not isinstance(name, str) or not name or name in seen:
                    raise _invalid_response("contract pagination is incomplete or repeated")
                seen.add(name)
                contracts.append(item)
            if len(result) < page_size:
                return contracts
        raise _invalid_response("contract pagination exceeded bounds")

    async def get_account(self, settle: str = "usdt") -> dict[str, Any]:
        result = await self._get(f"/futures/{settle}/accounts", authenticated=True)
        if not isinstance(result, dict):
            raise GateApiError(502, "INVALID_RESPONSE", "account response is not an object")
        return result

    async def get_positions(self, settle: str = "usdt") -> list[dict[str, Any]]:
        result = await self._get(f"/futures/{settle}/positions", authenticated=True)
        if not isinstance(result, list):
            raise GateApiError(502, "INVALID_RESPONSE", "positions response is not a list")
        return result

    async def get_open_orders(self, contract: str, *, price_triggered: bool = False) -> list[dict[str, Any]]:
        # A non-empty first page is enough to reject configuration removal.
        # This is a read-only check, never a cancel/close operation.
        endpoint = "price_orders" if price_triggered else "orders"
        result = await self._get(
            f"/futures/usdt/{endpoint}", authenticated=True,
            params={"contract": contract, "status": "open", "limit": "100"},
        )
        if not isinstance(result, list):
            raise _invalid_response("open orders response is not a list")
        return result

    async def get_api_key_detail(self) -> dict[str, Any]:
        result = await self._get("/account/detail", authenticated=True)
        if not isinstance(result, dict):
            raise GateApiError(502, "INVALID_RESPONSE", "account detail is not an object")
        return result

    async def get_main_api_keys(self) -> list[dict[str, Any]]:
        result = await self._get("/account/main_keys", authenticated=True)
        if not isinstance(result, list):
            raise GateApiError(502, "INVALID_RESPONSE", "API key list is not an array")
        if any(not isinstance(item, dict) for item in result):
            raise GateApiError(502, "INVALID_RESPONSE", "API key list contains invalid entries")
        return result

    async def test_connection(
        self, purpose: ConnectionPurpose = "read_only"
    ) -> dict[str, Any]:
        if purpose not in {"read_only", "trading"}:
            raise GatePermissionError("不支持的连接用途")
        detail = await self.get_api_key_detail()
        key_details = await self.get_main_api_keys()
        current_key = self._find_current_key(key_details)
        if current_key is None:
            raise GatePermissionError(
                "无法唯一确认当前 API Key 权限"
            )
        account = await self.get_account()
        contracts = await self.get_contracts()
        user_id, mode, contract_scope = self._validated_account_scope(
            detail, current_key, contracts
        )
        permissions = self._normalized_permissions(current_key, purpose)
        if (
            type(account.get("margin_mode")) is not int
            or account["margin_mode"] != 0
            or type(account.get("enable_credit")) is not bool
            or account["enable_credit"]
            or account.get("position_mode") not in {"single", "dual"}
        ):
            raise GatePermissionError("Gate 账户或持仓模式不受支持")
        return {
            "key_enabled": current_key["state"] == 1,
            "withdrawal_enabled": any(
                grant["scope"] == "wallet" and grant["write"]
                for grant in permissions
            ),
            "main_key_mode": mode,
            "account_mode": "classic",
            "position_mode": account["position_mode"],
            "account": {"user_id": str(user_id)},
            "permissions": permissions,
            "contract_scope": list(contract_scope),
            "contracts_count": len(contract_scope),
        }

    @staticmethod
    def _normalized_permissions(
        detail: dict[str, Any], purpose: ConnectionPurpose
    ) -> list[dict[str, object]]:
        if type(detail.get("state")) is not int or detail["state"] != 1:
            raise GatePermissionError("Gate API Key 未启用")
        permissions = detail.get("perms")
        if type(permissions) is not list or not permissions:
            raise GatePermissionError("Gate API Key 权限证明缺失")
        normalized: list[dict[str, object]] = []
        seen: set[str] = set()
        for permission in permissions:
            if type(permission) is not dict or set(permission) != {
                "name",
                "read_only",
            }:
                raise GatePermissionError("Gate API Key 权限证明格式无效")
            name = permission["name"]
            read_only = permission["read_only"]
            if (
                not isinstance(name, str)
                or name not in _KNOWN_PERMISSION_SCOPES
                or name in seen
                or type(read_only) is not bool
            ):
                raise GatePermissionError("Gate API Key 权限证明不明确")
            seen.add(name)
            write = not read_only
            if name != "futures" and write:
                raise GatePermissionError("Gate API Key 包含非永续合约写权限")
            normalized.append({"scope": name, "read": True, "write": write})
        expected_futures_write = purpose == "trading"
        futures = [grant for grant in normalized if grant["scope"] == "futures"]
        if len(futures) != 1 or futures[0]["write"] is not expected_futures_write:
            raise GatePermissionError("Gate 永续合约权限与连接用途不匹配")
        return normalized

    @staticmethod
    def _validated_user_id(value: object) -> int:
        if type(value) is not int or not 1 <= value <= _MAX_INT64:
            raise GatePermissionError("Gate 稳定账户身份无效")
        return value

    @staticmethod
    def _currency_pairs(value: object) -> tuple[str, ...]:
        if type(value) is not list or not 1 <= len(value) <= 30:
            raise GatePermissionError("Gate 合约白名单缺失或过大")
        if any(
            not isinstance(item, str)
            or _CONTRACT_RE.fullmatch(item) is None
            for item in value
        ):
            raise GatePermissionError("Gate 合约白名单格式无效")
        canonical = tuple(sorted(set(value)))
        if len(canonical) != len(value):
            raise GatePermissionError("Gate 合约白名单存在重复项")
        return canonical

    @classmethod
    def _validated_account_scope(
        cls,
        detail: dict[str, Any],
        current_key: dict[str, Any],
        contracts: list[dict[str, Any]],
    ) -> tuple[int, int, tuple[str, ...]]:
        user_id = cls._validated_user_id(detail.get("user_id"))
        key_user_id = cls._validated_user_id(current_key.get("user_id"))
        detail_key = detail.get("key")
        if type(detail_key) is not dict or type(detail_key.get("mode")) is not int:
            raise GatePermissionError("Gate 账户模式证明缺失")
        mode = detail_key["mode"]
        if (
            user_id != key_user_id
            or type(current_key.get("mode")) is not int
            or current_key["mode"] != mode
            or mode != 1
        ):
            raise GatePermissionError("Gate 账户身份或模式证明不一致")
        detail_pairs = cls._currency_pairs(detail.get("currency_pairs"))
        key_pairs = cls._currency_pairs(current_key.get("currency_pairs"))
        if detail_pairs != key_pairs:
            raise GatePermissionError("Gate 合约白名单证明不一致")

        public: dict[str, str] = {}
        for contract in contracts:
            if type(contract) is not dict:
                raise GatePermissionError("Gate 公开合约证明格式无效")
            name = contract.get("name")
            status = contract.get("status")
            if (
                not isinstance(name, str)
                or _CONTRACT_RE.fullmatch(name) is None
                or not isinstance(status, str)
                or name in public
            ):
                raise GatePermissionError("Gate 公开合约证明不明确")
            public[name] = status

        resolved: list[str] = []
        for pair in detail_pairs:
            left, right = pair.split("_", 1)
            candidates = tuple(
                candidate
                for candidate in (pair, f"{right}_{left}")
                if candidate in public
            )
            if len(candidates) != 1 or public[candidates[0]] != "trading":
                raise GatePermissionError("Gate 白名单合约不存在或不可交易")
            resolved.append(candidates[0])
        canonical = tuple(sorted(set(resolved)))
        if len(canonical) != len(resolved):
            raise GatePermissionError("Gate 白名单合约映射不明确")
        return user_id, mode, canonical

    def _find_current_key(
        self, key_details: list[dict[str, Any]]
    ) -> dict[str, Any] | None:
        matches: list[dict[str, Any]] = []
        for detail in key_details:
            displayed_key = detail.get("key")
            if not isinstance(displayed_key, str):
                continue
            if "*" not in displayed_key:
                matched = hmac.compare_digest(displayed_key, self._api_key)
            else:
                if displayed_key.rstrip("*") + ("*" * displayed_key.count("*")) != displayed_key:
                    continue
                visible_prefix = displayed_key.rstrip("*")
                matched = len(visible_prefix) >= 8 and self._api_key.startswith(
                    visible_prefix
                )
            if matched:
                matches.append(detail)
        return matches[0] if len(matches) == 1 else None

    async def _get(
        self,
        endpoint: str,
        *,
        authenticated: bool,
        params: dict[str, str] | None = None,
    ) -> Any:
        return await self._transport.get(
            endpoint,
            authenticated=authenticated,
            params=params,
            idempotent=True,
        )
