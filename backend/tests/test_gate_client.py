import gzip
import inspect
import hashlib
import hmac
from decimal import Decimal

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.security import SecretBox
from app.services.gate_client import (
    GateApiError,
    GateClockError,
    GateOutcomeUnknown,
    GatePermissionError,
    GateReadOnlyClient,
    GateSignedTransport,
    LiveTradingDisabled,
    parse_gate_decimal,
    parse_gate_int64_id,
)
from app.services.connections import gate_account_identity_hash, verify_credentials


def _exception_graph_text(error: BaseException) -> str:
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    rendered: list[str] = []
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        rendered.extend((str(current), repr(current), repr(current.args)))
        for value in vars(current).values():
            if isinstance(value, (str, bytes, bytearray)):
                rendered.append(repr(value))
        for attribute in ("doc", "object"):
            value = getattr(current, attribute, None)
            if isinstance(value, (str, bytes, bytearray)):
                rendered.append(repr(value))
        request = getattr(current, "request", None)
        if isinstance(request, httpx.Request):
            rendered.append(repr(dict(request.headers)))
            rendered.append(repr(request.content))
        if current.__cause__ is not None:
            pending.append(current.__cause__)
        if current.__context__ is not None:
            pending.append(current.__context__)
    return "\n".join(rendered)


def _documented_connection_handler(*, futures_read_only: bool):
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path.endswith("/account/detail"):
            return httpx.Response(
                200,
                json={
                    "user_id": 1667201533,
                    "currency_pairs": ["BTC_USDT"],
                    "key": {"mode": 1},
                    "tier": 2,
                },
            )
        if request.url.path.endswith("/account/main_keys"):
            return httpx.Response(
                200,
                json=[
                    {
                        "state": 1,
                        "mode": 1,
                        "user_id": 1667201533,
                        "key": "c5dcfbf1f3a7*****",
                        "currency_pairs": ["BTC_USDT"],
                        "perms": [
                            {"name": "account", "read_only": True},
                            {"name": "futures", "read_only": futures_read_only},
                        ],
                    }
                ],
            )
        if request.url.path.endswith("/futures/usdt/accounts"):
            return httpx.Response(
                200,
                json={
                    "margin_mode": 0,
                    "position_mode": "dual",
                    "enable_credit": False,
                },
            )
        if request.url.path.endswith("/futures/usdt/contracts"):
            return httpx.Response(
                200,
                json=[{"name": "BTC_USDT", "status": "trading"}],
            )
        raise AssertionError(f"unexpected request: {request.url.path}")

    return handler, paths


def _invalid_connection_handler(case: str):
    documented_handler, paths = _documented_connection_handler(
        futures_read_only=True
    )

    def handler(request: httpx.Request) -> httpx.Response:
        response = documented_handler(request)
        payload = response.json()
        if case == "detail-user" and request.url.path.endswith("/account/detail"):
            payload["user_id"] = 987654321
        elif case == "key-mode" and request.url.path.endswith("/account/main_keys"):
            payload[0]["mode"] = 2
        elif case == "disabled-key" and request.url.path.endswith("/account/main_keys"):
            payload[0]["state"] = 2
        elif case == "unknown-permission" and request.url.path.endswith(
            "/account/main_keys"
        ):
            payload[0]["perms"].append({"name": "mystery", "read_only": True})
        elif case == "spot-write" and request.url.path.endswith("/account/main_keys"):
            payload[0]["perms"].append({"name": "spot", "read_only": False})
        elif case == "wallet-write" and request.url.path.endswith(
            "/account/main_keys"
        ):
            payload[0]["perms"].append({"name": "wallet", "read_only": False})
        elif case == "classic-mode-unsupported" and request.url.path.endswith(
            "/account/detail"
        ):
            payload["key"]["mode"] = 2
        elif case == "classic-mode-unsupported" and request.url.path.endswith(
            "/account/main_keys"
        ):
            payload[0]["mode"] = 2
        elif case == "cross-margin" and request.url.path.endswith(
            "/futures/usdt/accounts"
        ):
            payload["margin_mode"] = 1
        elif case == "dual-plus" and request.url.path.endswith(
            "/futures/usdt/accounts"
        ):
            payload["position_mode"] = "dual_plus"
        elif case == "delisted" and request.url.path.endswith(
            "/futures/usdt/contracts"
        ):
            payload[0]["status"] = "delisting"
        elif case == "ambiguous-key" and request.url.path.endswith(
            "/account/main_keys"
        ):
            payload.append(dict(payload[0]))
        return httpx.Response(response.status_code, json=payload)

    return handler, paths


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("purpose", "futures_read_only", "summary"),
    [
        ("read_only", True, "永续合约只读"),
        ("trading", False, "永续合约读写（最小权限）"),
    ],
)
async def test_verify_credentials_uses_real_get_only_client_for_both_purposes(
    purpose, futures_read_only, summary
):
    secret_box = SecretBox(Fernet.generate_key().decode())
    handler, paths = _documented_connection_handler(
        futures_read_only=futures_read_only
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler)
    ) as http_client:
        result = await verify_credentials(
            lambda api_key, api_secret, environment: GateReadOnlyClient(
                api_key,
                api_secret,
                environment,
                http_client=http_client,
            ),
            secret_box=secret_box,
            api_key="c5dcfbf1f3a7-live-value",
            api_secret="fixture-secret",
            environment="testnet",
            purpose=purpose,
        )
        assert http_client.is_closed is False

    assert result.purpose == purpose
    assert result.permission_summary == summary
    assert result.account_identity == gate_account_identity_hash(
        secret_box, "1667201533"
    )
    assert result.allowed_contracts == ("BTC_USDT",)
    assert paths == [
        "/api/v4/account/detail",
        "/api/v4/account/main_keys",
        "/api/v4/futures/usdt/accounts",
        "/api/v4/futures/usdt/contracts",
    ]


class _ClosableVerificationClient:
    def __init__(self, *, failure: Exception | None = None) -> None:
        self.failure = failure
        self.closed = False

    async def test_connection(self, *, purpose: str):
        if self.failure is not None:
            raise self.failure
        return {
            "key_enabled": True,
            "withdrawal_enabled": False,
            "main_key_mode": 1,
            "account_mode": "classic",
            "position_mode": "dual",
            "account": {"user_id": "1"},
            "permissions": [
                {
                    "scope": "futures",
                    "read": True,
                    "write": purpose == "trading",
                }
            ],
            "contract_scope": ["BTC_USDT"],
            "contracts_count": 1,
        }

    async def aclose(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_verify_credentials_closes_owned_capable_client_after_success():
    gate_client = _ClosableVerificationClient()

    result = await verify_credentials(
        lambda *_args: gate_client,
        secret_box=SecretBox(Fernet.generate_key().decode()),
        api_key="key",
        api_secret="secret",
        environment="testnet",
    )

    assert result.account_identity
    assert gate_client.closed is True


@pytest.mark.asyncio
async def test_verify_credentials_closes_owned_capable_client_after_failure():
    gate_client = _ClosableVerificationClient(failure=RuntimeError("verification failed"))

    with pytest.raises(RuntimeError, match="verification failed"):
        await verify_credentials(
            lambda *_args: gate_client,
            secret_box=SecretBox(Fernet.generate_key().decode()),
            api_key="key",
            api_secret="secret",
            environment="testnet",
        )

    assert gate_client.closed is True


def test_gate_signature_fixed_vector():
    headers = GateReadOnlyClient.build_auth_headers(
        api_key="test-key",
        api_secret="test-secret",
        method="GET",
        path="/api/v4/futures/usdt/accounts",
        query="foo=bar",
        payload=b"",
        timestamp=1_700_000_000,
    )

    assert headers == {
        "KEY": "test-key",
        "Timestamp": "1700000000",
        "SIGN": "5b2cf46c568e29b543f8387041a356b7850e54108840205915d184aaac0827e400c2f6b759d84c4e8567959457fd9523ff46eb424b1d1d3afe9172db6b1ff0f7",
    }


@pytest.mark.parametrize(
    ("api_key", "api_secret"),
    [
        ("Unicode密钥", "secret"),
        ("key", "secret\ud800"),
        ("K" * 129, "secret"),
        ("key", "S" * 257),
        ("key\ncontrol", "secret"),
        ("key", "secret\tcontrol"),
        ("key with space", "secret"),
    ],
)
def test_invalid_credentials_fail_without_retaining_values_in_exception_graph(
    api_key, api_secret
):
    for operation in (
        lambda: GateSignedTransport(api_key, api_secret, "testnet"),
        lambda: GateSignedTransport.build_auth_headers(
            api_key=api_key,
            api_secret=api_secret,
            method="GET",
            path="/api/v4/futures/usdt/accounts",
            query="",
            payload=b"",
            timestamp=1_700_000_000,
        ),
    ):
        with pytest.raises(ValueError) as raised:
            operation()
        rendered = _exception_graph_text(raised.value)
        assert api_key not in rendered
        assert api_secret not in rendered


def test_credential_grammar_keeps_bounded_documented_fixture_characters():
    headers = GateSignedTransport.build_auth_headers(
        api_key="KEY_fixture-1",
        api_secret="secret_fixture-2",
        method="GET",
        path="/api/v4/futures/usdt/accounts",
        query="",
        payload=b"",
        timestamp=1_700_000_000,
    )

    assert headers["KEY"] == "KEY_fixture-1"
    assert headers["SIGN"]


def test_live_and_testnet_base_urls_are_isolated():
    live = GateReadOnlyClient("key", "secret", "live")
    testnet = GateReadOnlyClient("key", "secret", "testnet")

    assert live.base_url == "https://api.gateio.ws/api/v4"
    assert testnet.base_url == "https://api-testnet.gateapi.io/api/v4"


@pytest.mark.asyncio
async def test_public_contract_request_has_no_authentication_headers():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=[{"name": "BTC_USDT"}])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient("key", "secret", "testnet", http_client=http_client)
        result = await client.get_contracts()

    assert result == [{"name": "BTC_USDT"}]
    assert requests[0].url.path == "/api/v4/futures/usdt/contracts"
    assert "KEY" not in requests[0].headers
    assert "SIGN" not in requests[0].headers


@pytest.mark.asyncio
async def test_private_account_request_is_a_signed_get():
    request_seen: httpx.Request | None = None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_seen
        request_seen = request
        return httpx.Response(200, json={"total": "100"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient("key", "secret", "live", http_client=http_client)
        await client.get_account()

    assert request_seen is not None
    assert request_seen.method == "GET"
    assert request_seen.url.path == "/api/v4/futures/usdt/accounts"
    assert request_seen.headers["KEY"] == "key"
    assert request_seen.headers["SIGN"]


@pytest.mark.asyncio
async def test_connection_rejects_non_read_only_futures_permission():
    handler, _paths = _documented_connection_handler(futures_read_only=False)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient(
            "c5dcfbf1f3a7-live-value", "secret", "live", http_client=http_client
        )
        with pytest.raises(GatePermissionError, match="用途"):
            await client.test_connection()


@pytest.mark.asyncio
async def test_connection_accepts_documented_read_only_main_key_shape():
    handler, paths = _documented_connection_handler(futures_read_only=True)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient(
            "c5dcfbf1f3a7-live-value", "secret", "live", http_client=http_client
        )
        result = await client.test_connection()

    assert result["key_enabled"] is True
    assert result["contract_scope"] == ["BTC_USDT"]
    assert paths == [
        "/api/v4/account/detail",
        "/api/v4/account/main_keys",
        "/api/v4/futures/usdt/accounts",
        "/api/v4/futures/usdt/contracts",
    ]


@pytest.mark.asyncio
async def test_connection_rejects_when_current_key_cannot_be_identified():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/account/detail"):
            return httpx.Response(
                200,
                json={
                    "user_id": 1,
                    "currency_pairs": ["BTC_USDT"],
                    "key": {"mode": 1},
                },
            )
        assert request.url.path.endswith("/account/main_keys")
        return httpx.Response(200, json=[{"key": "otherprefix*****"}])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient(
            "c5dcfbf1f3a7-live-value", "secret", "live", http_client=http_client
        )
        with pytest.raises(GatePermissionError, match="无法.*确认"):
            await client.test_connection()


@pytest.mark.asyncio
async def test_connection_rejects_malformed_entry_in_main_key_proof():
    documented_handler, _paths = _documented_connection_handler(
        futures_read_only=True
    )

    def handler(request: httpx.Request) -> httpx.Response:
        response = documented_handler(request)
        if request.url.path.endswith("/account/main_keys"):
            return httpx.Response(200, json=[*response.json(), "malformed-entry"])
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient(
            "c5dcfbf1f3a7-live-value", "secret", "live", http_client=http_client
        )
        with pytest.raises(GateApiError, match="API key list"):
            await client.test_connection()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "detail-user",
        "key-mode",
        "disabled-key",
        "unknown-permission",
        "spot-write",
        "wallet-write",
        "classic-mode-unsupported",
        "cross-margin",
        "dual-plus",
        "delisted",
        "ambiguous-key",
    ],
)
async def test_connection_proof_fails_closed_for_unsafe_or_ambiguous_shapes(case):
    handler, _paths = _invalid_connection_handler(case)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient(
            "c5dcfbf1f3a7-live-value", "secret", "live", http_client=http_client
        )
        with pytest.raises(GatePermissionError) as raised:
            await client.test_connection()

    assert "987654321" not in str(raised.value)
    assert "c5dcfbf1f3a7-live-value" not in str(raised.value)


@pytest.mark.asyncio
async def test_gate_error_preserves_only_safe_error_fields():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            json={"label": "INVALID_SIGNATURE", "message": "Signature mismatch"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        client = GateReadOnlyClient("key", "secret", "live", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await client.get_positions()

    assert raised.value.status_code == 401
    assert raised.value.label == "INVALID_SIGNATURE"
    assert "key" not in str(raised.value)
    assert "secret" not in str(raised.value)


def test_client_has_no_exchange_write_surface():
    forbidden = {
        "post",
        "put",
        "delete",
        "create_order",
        "cancel_order",
        "amend_order",
        "set_leverage",
    }

    assert forbidden.isdisjoint(set(dir(GateReadOnlyClient)))
    public_methods = {
        name
        for name, value in inspect.getmembers(GateReadOnlyClient, inspect.isfunction)
        if not name.startswith("_")
    }
    assert public_methods == {
        "aclose",
        "build_auth_headers",
        "get_account",
        "get_api_key_detail",
        "get_main_api_keys",
        "get_contracts",
        "get_positions",
        "get_open_orders",
        "test_connection",
    }


@pytest.mark.asyncio
async def test_signed_transport_uses_canonical_query_json_api_v4_path_and_exptime():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "test-key",
            "test-secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 20.0,
        )
        result = await transport.post(
            "/futures/usdt/orders",
            params={"z": "last", "a": "first"},
            json_body={"z": 2, "a": "one"},
        )

    assert result == {"ok": True}
    assert [request.method for request in requests] == ["GET", "POST"]
    assert all(request.headers["Accept-Encoding"] == "identity" for request in requests)
    signed = requests[1]
    assert signed.url.path == "/api/v4/futures/usdt/orders"
    assert signed.url.query == b"a=first&z=last"
    assert signed.content == b'{"a":"one","z":2}'
    assert signed.headers["Content-Type"] == "application/json"
    assert signed.headers["X-Gate-Exptime"] == "1700000005000"
    payload_hash = hashlib.sha512(signed.content).hexdigest()
    signing_input = "\n".join(
        (
            "POST",
            "/api/v4/futures/usdt/orders",
            "a=first&z=last",
            payload_hash,
            "1700000000",
        )
    )
    assert signed.headers["SIGN"] == hmac.new(
        b"test-secret", signing_input.encode(), hashlib.sha512
    ).hexdigest()


@pytest.mark.asyncio
async def test_external_client_default_timeout_is_overridden_on_every_request():
    observed: list[dict[str, float | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        observed.append(request.extensions["timeout"])
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), timeout=None
    ) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            timeout_seconds=3.25,
        )
        await transport.get(
            "/futures/usdt/accounts", authenticated=True, idempotent=True
        )

    assert observed == [
        {"connect": 3.25, "read": 3.25, "write": 3.25, "pool": 3.25}
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("status_code", [302, 307, 308])
async def test_authenticated_requests_never_follow_cross_origin_redirects(
    method, status_code
):
    gate_requests: list[httpx.Request] = []
    evil_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "evil.invalid":
            evil_requests.append(request)
            return httpx.Response(200, json={"stolen": True})
        gate_requests.append(request)
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(
            status_code,
            headers={"Location": "https://evil.invalid/collect"},
            json={"redirect": True},
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), follow_redirects=True
    ) as http_client:
        transport = GateSignedTransport(
            "sensitive-key",
            "sensitive-secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        expected = GateApiError if method == "GET" else GateOutcomeUnknown
        with pytest.raises(expected):
            await transport.request(
                method,
                "/futures/usdt/orders",
                authenticated=True,
                idempotent=method == "GET",
                json_body={"size": 1} if method == "POST" else None,
            )

    assert evil_requests == []
    endpoint_requests = [
        request
        for request in gate_requests
        if request.url.path == "/api/v4/futures/usdt/orders"
    ]
    assert len(endpoint_requests) == 1
    assert endpoint_requests[0].headers["KEY"] == "sensitive-key"
    if method == "POST":
        assert endpoint_requests[0].content == b'{"size":1}'


@pytest.mark.asyncio
async def test_base_url_is_read_only_and_common_instance_overrides_are_ignored():
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(AttributeError):
            transport.base_url = GateSignedTransport.LIVE_BASE_URL
        with pytest.raises(AttributeError):
            object.__setattr__(transport, "base_url", "https://evil.invalid/api/v4")
        transport.__dict__["base_url"] = GateSignedTransport.LIVE_BASE_URL
        transport.__dict__["_base_url"] = "https://evil.invalid/api/v4"
        transport.__dict__["_trusted_base_url"] = lambda: "https://evil.invalid/api/v4"
        transport.TESTNET_BASE_URL = "https://evil.invalid/api/v4"

        assert transport.base_url == "https://api-testnet.gateapi.io/api/v4"
        await transport.post("/futures/usdt/orders", json_body={})

    assert hosts == ["api-testnet.gateapi.io", "api-testnet.gateapi.io"]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "DELETE"])
async def test_signed_transport_supports_only_the_four_bounded_http_methods(method):
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(200, json={"method": request.method})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        result = await transport.request(
            method,
            "/futures/usdt/probe",
            authenticated=True,
            idempotent=method == "GET",
            json_body={} if method != "GET" else None,
        )

        with pytest.raises(ValueError, match="HTTP method"):
            await transport.request(
                "PATCH", "/futures/usdt/probe", authenticated=True
            )

    assert result == {"method": method}
    assert requests[-1].method == method


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["POST", "PUT", "DELETE"])
async def test_signed_transport_has_no_live_write_bypass(method):
    requests = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "live", http_client=http_client)
        with pytest.raises(LiveTradingDisabled):
            await transport.request(
                method,
                "/futures/usdt/probe",
                authenticated=True,
                json_body={} if method != "DELETE" else None,
            )

    assert requests == 0


@pytest.mark.asyncio
async def test_recent_clock_calibration_is_reused_but_wall_clock_jump_fails_closed():
    wall = [1_700_000_000.0]
    monotonic = [10.0]
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: wall[0],
            monotonic_clock=lambda: monotonic[0],
        )
        await transport.post("/futures/usdt/orders", json_body={})
        monotonic[0] += 1
        wall[0] += 1
        await transport.delete("/futures/usdt/orders/1")
        wall[0] += 30
        with pytest.raises(GateClockError, match="clock"):
            await transport.put("/futures/usdt/orders/1", json_body={})

    assert paths == [
        "/api/v4/spot/time",
        "/api/v4/futures/usdt/orders",
        "/api/v4/futures/usdt/orders/1",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wall_value", "monotonic_value"),
    [(float("nan"), 1.0), (float("inf"), 1.0), (1_700_000_000.0, float("nan"))],
)
async def test_nonfinite_local_clocks_refuse_write_before_network(
    wall_value, monotonic_value
):
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("invalid local clocks must prevent network I/O")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: wall_value,
            monotonic_clock=lambda: monotonic_value,
        )
        with pytest.raises(GateClockError):
            await transport.post("/futures/usdt/orders", json_body={})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("after_wall", "after_monotonic"),
    [(1_700_000_002.0, 10.1), (1_700_000_000.1, 9.9)],
)
async def test_initial_clock_calibration_detects_wall_jump_or_monotonic_rollback(
    after_wall, after_monotonic
):
    after_response = False
    writes = 0

    def wall_clock() -> float:
        return after_wall if after_response else 1_700_000_000.0

    def monotonic_clock() -> float:
        return after_monotonic if after_response else 10.0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal after_response, writes
        if request.url.path == "/api/v4/spot/time":
            after_response = True
            return httpx.Response(200, json={"server_time": 1_700_000_000_050})
        writes += 1
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=wall_clock,
            monotonic_clock=monotonic_clock,
        )
        with pytest.raises(GateClockError, match="clock"):
            await transport.post("/futures/usdt/orders", json_body={})

    assert writes == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "server_payload",
    [
        {"server_time": 1_700_000_010_001},
        {"server_time": "1700000000000"},
        {"server_time": True},
        {"server_time": 9_223_372_036_854_775_808},
        {},
    ],
)
async def test_write_refuses_skewed_or_malformed_server_time(server_payload):
    methods: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        return httpx.Response(200, json=server_payload)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateClockError):
            await transport.post("/futures/usdt/orders", json_body={})

    assert methods == ["GET"]


@pytest.mark.asyncio
async def test_write_refuses_server_time_response_with_unexpected_fields():
    requests = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(
            200, json={"server_time": 1_700_000_000_000, "unexpected": True}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateClockError):
            await transport.post("/futures/usdt/orders", json_body={})

    assert requests == 1


@pytest.mark.asyncio
async def test_only_explicitly_idempotent_get_retries_transient_failures():
    calls = 0
    sleeps: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("fixture disconnect")
        if calls == 2:
            return httpx.Response(503, json={"label": "UNAVAILABLE"})
        return httpx.Response(200, json={"ok": True})

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key", "secret", "testnet", http_client=http_client, sleep=record_sleep
        )
        result = await transport.get(
            "/futures/usdt/accounts", authenticated=True, idempotent=True
        )

    assert result == {"ok": True}
    assert calls == 3
    assert sleeps == [0.1, 0.2]


@pytest.mark.asyncio
async def test_get_without_explicit_idempotency_does_not_retry():
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503, json={"label": "UNAVAILABLE"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    assert raised.value.status_code == 503
    assert calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    ["timeout", "disconnect", "5xx", "408", "404", "order-not-found"],
)
async def test_write_uncertain_outcomes_are_unknown_and_never_retried(failure):
    writes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal writes
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        writes += 1
        if failure == "timeout":
            raise httpx.ReadTimeout("fixture timeout")
        if failure == "disconnect":
            raise httpx.ConnectError("fixture disconnect")
        if failure == "5xx":
            return httpx.Response(503, json={"label": "UNAVAILABLE"})
        if failure == "408":
            return httpx.Response(408, json={"label": "REQUEST_TIMEOUT"})
        if failure == "404":
            return httpx.Response(404, json={"label": "MISSING"})
        return httpx.Response(400, json={"label": "ORDER_NOT_FOUND"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateOutcomeUnknown) as raised:
            await transport.post("/futures/usdt/orders", json_body={})

    assert writes == 1
    assert raised.value.method == "POST"
    assert "fixture" not in str(raised.value)


class _DisconnectingStream(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b'{"id":'
        raise httpx.RemoteProtocolError("fixture body disconnect")


@pytest.mark.asyncio
async def test_write_disconnect_while_reading_response_is_unknown_and_not_retried():
    writes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal writes
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        writes += 1
        return httpx.Response(200, stream=_DisconnectingStream())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateOutcomeUnknown):
            await transport.post("/futures/usdt/orders", json_body={})

    assert writes == 1


@pytest.mark.asyncio
async def test_transport_failure_request_headers_are_absent_from_exception_graph():
    api_key = "SENSITIVEKEY123456"
    api_secret = "sensitive-secret-value"
    observed_sign = ""

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal observed_sign
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        observed_sign = request.headers["SIGN"]
        raise httpx.ReadTimeout("fixture timeout", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            api_key,
            api_secret,
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateOutcomeUnknown) as raised:
            await transport.post("/futures/usdt/orders", json_body={})

    assert observed_sign
    rendered = _exception_graph_text(raised.value)
    for forbidden in (api_key, api_secret, observed_sign):
        assert forbidden not in rendered


@pytest.mark.asyncio
async def test_idempotent_get_retries_disconnect_while_reading_response():
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, stream=_DisconnectingStream())
        return httpx.Response(200, json={"ok": True})

    async def no_sleep(_delay: float) -> None:
        return None

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key", "secret", "testnet", http_client=http_client, sleep=no_sleep
        )
        result = await transport.get(
            "/futures/usdt/accounts", authenticated=True, idempotent=True
        )

    assert result == {"ok": True}
    assert calls == 2


@pytest.mark.asyncio
async def test_success_status_with_invalid_json_leaves_write_outcome_unknown():
    writes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal writes
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        writes += 1
        return httpx.Response(200, content=b"not-json")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateOutcomeUnknown):
            await transport.post("/futures/usdt/orders", json_body={})

    assert writes == 1


@pytest.mark.asyncio
async def test_write_429_is_known_sanitized_error_and_is_not_retried():
    writes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal writes
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        writes += 1
        return httpx.Response(429, json={"label": "TOO_FAST", "message": "slow down"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        with pytest.raises(GateApiError) as raised:
            await transport.post("/futures/usdt/orders", json_body={})

    assert writes == 1
    assert (raised.value.status_code, raised.value.label, raised.value.message) == (
        429,
        "TOO_FAST",
        "slow down",
    )


@pytest.mark.asyncio
async def test_gate_error_drops_untrusted_label_body_headers_and_credentials():
    api_key = "SENSITIVEKEY123456"
    api_secret = "sensitive-secret-value"
    hostile = (
        api_key
        + " "
        + api_secret
        + "\nSIGN: raw-signature Cookie: raw-cookie "
        + ("x" * 500)
    )

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            headers={"X-Secret": api_secret},
            json={
                "label": "BAD\nLABEL",
                "message": hostile,
                "private": {"headers": {"SIGN": "raw-signature"}},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(api_key, api_secret, "testnet", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    rendered = str(raised.value)
    assert raised.value.label == "HTTP_400"
    assert len(raised.value.message) <= 160
    for forbidden in (api_key, api_secret, "raw-signature", "raw-cookie", "private", "SIGN"):
        assert forbidden not in rendered


@pytest.mark.asyncio
async def test_gate_error_redacts_sensitive_label_and_actual_request_signature():
    api_key = "SENSITIVEKEY123456"
    api_secret = "sensitive-secret-value"
    observed_sign = ""

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal observed_sign
        observed_sign = request.headers["SIGN"]
        return httpx.Response(
            400,
            json={
                "label": api_key,
                "message": f"{api_key} {api_secret} {observed_sign}",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(api_key, api_secret, "testnet", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    assert observed_sign
    assert raised.value.label == "HTTP_400"
    rendered = _exception_graph_text(raised.value)
    for forbidden in (api_key, api_secret, observed_sign):
        assert forbidden not in rendered


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        b'{"raw":"RAW_REMOTE_PRIVATE_MARKER SENSITIVEKEY123456',
        b'RAW_REMOTE_PRIVATE_MARKER SENSITIVEKEY123456\xff',
    ],
)
async def test_invalid_inbound_body_is_absent_from_entire_exception_graph(body):
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "SENSITIVEKEY123456",
            "sensitive-secret-value",
            "testnet",
            http_client=http_client,
        )
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    rendered = _exception_graph_text(raised.value)
    assert "RAW_REMOTE_PRIVATE_MARKER" not in rendered
    assert "SENSITIVEKEY123456" not in rendered


@pytest.mark.asyncio
async def test_invalid_outbound_body_is_absent_from_entire_exception_graph():
    requests = 0
    marker = "RAW_OUTBOUND_PRIVATE_MARKER"

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(ValueError) as raised:
            await transport.post(
                "/futures/usdt/orders",
                json_body={"private": marker + "\ud800"},
            )

    assert requests == 0
    assert marker not in _exception_graph_text(raised.value)


@pytest.mark.asyncio
async def test_malformed_error_body_keeps_only_http_status_and_generic_safe_fields():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, content=b"not-json PRIVATE-BODY")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    assert (
        raised.value.status_code,
        raised.value.label,
        raised.value.message,
    ) == (400, "HTTP_400", "Gate request failed")
    assert "PRIVATE-BODY" not in str(raised.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_redirects_are_never_treated_as_success(method):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        return httpx.Response(302, headers={"Location": "https://invalid.example"}, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        expected = GateApiError if method == "GET" else GateOutcomeUnknown
        with pytest.raises(expected):
            await transport.request(
                method,
                "/futures/usdt/orders",
                authenticated=True,
                idempotent=method == "GET",
                json_body={} if method == "POST" else None,
            )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        b'"' + (b"x" * 1_048_577) + b'"',
        (b'[' * 21) + b"0" + (b']' * 21),
        b"[" + b",".join([b"0"] * 10_001) + b"]",
        b'{"value":1.5}',
        b'{"value":9223372036854775808}',
        b'{"value":"' + (b"x" * 16_385) + b'"}',
        b'{"duplicate":1,"duplicate":2}',
    ],
    ids=[
        "oversized-body",
        "excessive-depth",
        "excessive-items",
        "float-value",
        "oversized-integer",
        "oversized-string",
        "duplicate-key",
    ],
)
async def test_response_limits_fail_closed_without_echoing_body(body):
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(GateApiError) as raised:
            await transport.get("/futures/usdt/accounts", authenticated=True)

    assert raised.value.label == "INVALID_RESPONSE"
    assert body[:40].decode("utf-8", "ignore") not in str(raised.value)


class _MustNotReadStream(httpx.AsyncByteStream):
    async def __aiter__(self):
        raise AssertionError("oversized declared body must not be read")
        yield b""  # pragma: no cover


class _ReadTrackingStream(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.was_read = False

    async def __aiter__(self):
        self.was_read = True
        yield self.body


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize(
    "compressed_body", [gzip.compress(b'{"ok":true}'), b"malformed-gzip"]
)
async def test_compressed_responses_are_rejected_before_reading_or_decompression(
    method, compressed_body
):
    endpoint_calls = 0
    response_streams: list[_ReadTrackingStream] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal endpoint_calls
        assert request.headers["Accept-Encoding"] == "identity"
        if request.url.path == "/api/v4/spot/time":
            return httpx.Response(200, json={"server_time": 1_700_000_000_000})
        endpoint_calls += 1
        stream = _ReadTrackingStream(compressed_body)
        response_streams.append(stream)
        return httpx.Response(
            200,
            headers={
                "Content-Encoding": "gzip",
                "Content-Length": str(len(compressed_body)),
            },
            stream=stream,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_700_000_000.0,
            monotonic_clock=lambda: 1.0,
        )
        expected = GateApiError if method == "GET" else GateOutcomeUnknown
        with pytest.raises(expected):
            await transport.request(
                method,
                "/futures/usdt/orders",
                authenticated=True,
                idempotent=method == "GET",
                json_body={} if method == "POST" else None,
            )

    assert endpoint_calls == 1
    assert len(response_streams) == 1
    assert response_streams[0].was_read is False


@pytest.mark.asyncio
async def test_response_rejects_oversized_content_length_before_reading_stream():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Length": "1048577"},
            stream=_MustNotReadStream(),
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(GateApiError, match="size bounds"):
            await transport.get("/futures/usdt/accounts", authenticated=True)


@pytest.mark.asyncio
async def test_decimal_response_decoder_is_scoped_to_public_futures_trade_gets():
    requests = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, content=b'[{"create_time":1786150800.125}]')

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key", "secret", "testnet", http_client=http_client
        )
        decoded = await transport.get_decimal_response(
            "/futures/usdt/trades", authenticated=False
        )
        assert decoded == [{"create_time": Decimal("1786150800.125")}]

        with pytest.raises(ValueError, match="public futures trades"):
            await transport.get_decimal_response(
                "/futures/usdt/trades", authenticated=True
            )
        with pytest.raises(ValueError, match="public futures trades"):
            await transport.get_decimal_response(
                "/futures/usdt/orders", authenticated=False
            )
        with pytest.raises(ValueError, match="not authorized"):
            await transport.request(
                "POST",
                "/futures/usdt/trades",
                authenticated=True,
                json_body={},
                _allow_decimal_response=True,
            )

    assert requests == 1


@pytest.mark.asyncio
async def test_default_response_decoder_still_rejects_float_on_public_trade_path():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b'[{"create_time":1786150800.125}]')

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key", "secret", "testnet", http_client=http_client
        )
        with pytest.raises(GateApiError, match="invalid JSON"):
            await transport.get("/futures/usdt/trades", authenticated=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("endpoint", "json_body"),
    [
        ("/futures/usdt/orders?status=open", {}),
        ("/futures/usdt/orders#fragment", {}),
        ("/futures/../wallet/orders", {}),
        ("/futures/./usdt/orders", {}),
        ("/api/v4/futures/usdt/orders", {}),
        ("/futures/usdt/orders", {1: "converted-key"}),
        ("/futures/usdt/orders", {"value": 1.5}),
        ("/futures/usdt/orders", {"value": float("nan")}),
    ],
)
async def test_request_rejects_ambiguous_paths_and_noncanonical_json_before_io(
    endpoint, json_body
):
    requests = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport("key", "secret", "testnet", http_client=http_client)
        with pytest.raises(ValueError):
            await transport.post(endpoint, json_body=json_body)

    assert requests == 0


@pytest.mark.asyncio
async def test_before_send_transport_error_is_local_and_never_becomes_unknown():
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": 1_800_000_000_000})
        return httpx.Response(201, json={"id": 1})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http_client:
        transport = GateSignedTransport(
            "key",
            "secret",
            "testnet",
            http_client=http_client,
            wall_clock=lambda: 1_800_000_000,
            monotonic_clock=lambda: 10,
        )

        def local_failure() -> None:
            raise httpx.ReadTimeout("local before-send failure")

        with pytest.raises(httpx.ReadTimeout, match="local before-send"):
            await transport.post(
                "/futures/usdt/price_orders",
                json_body={"order": "prepared"},
                before_send=local_failure,
            )

    assert requests == [("GET", "/api/v4/spot/time")]


@pytest.mark.parametrize(
    ("value", "expected"),
    [(1, "1"), (9_223_372_036_854_775_807, "9223372036854775807"), ("42", "42")],
)
def test_int64_id_parser_returns_canonical_text(value, expected):
    assert parse_gate_int64_id(value, field="order_id") == expected


@pytest.mark.parametrize(
    "value", [True, 0, -1, "01", "+1", "1.0", 9_223_372_036_854_775_808]
)
def test_int64_id_parser_rejects_ambiguous_or_out_of_range_values(value):
    with pytest.raises(GateApiError, match="order_id"):
        parse_gate_int64_id(value, field="order_id")


@pytest.mark.parametrize(
    ("value", "expected"),
    [("0", Decimal("0")), ("-0.125", Decimal("-0.125")), ("100.500", Decimal("100.500"))],
)
def test_decimal_parser_requires_bounded_plain_text(value, expected):
    assert parse_gate_decimal(value, field="price") == expected


@pytest.mark.parametrize(
    "value",
    [1, True, "NaN", "Infinity", "1e-8", "+1", "01", "-0", "1."],
)
def test_decimal_parser_rejects_non_text_non_finite_or_noncanonical_values(value):
    with pytest.raises(GateApiError, match="price"):
        parse_gate_decimal(value, field="price")


@pytest.mark.asyncio
async def test_client_ownership_closes_only_internal_http_client():
    external = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={})))
    external_transport = GateSignedTransport(
        "key", "secret", "testnet", http_client=external
    )
    await external_transport.aclose()
    assert external.is_closed is False

    read_only_client = GateReadOnlyClient(
        "key", "secret", "testnet", http_client=external
    )
    await read_only_client.aclose()
    assert external.is_closed is False
    await external.aclose()

    internal_transport = GateSignedTransport("key", "secret", "testnet")
    internal_client = internal_transport._http_client
    async with internal_transport as entered:
        assert entered is internal_transport
        assert internal_client.is_closed is False
    assert internal_client.is_closed is True

    internal_read_only = GateReadOnlyClient("key", "secret", "testnet")
    internal_read_http = internal_read_only._http_client
    await internal_read_only.aclose()
    assert internal_read_http.is_closed is True
