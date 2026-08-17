import json

import httpx
import pytest

from app.services.pushplus_client import PushPlusClient


TOKEN = "fixture_pushplus_token_1234567890"


@pytest.mark.asyncio
async def test_pushplus_client_posts_exact_app_plaintext_body_and_maps_acceptance():
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"code": 200, "msg": "请求成功", "data": "fixture-message-id"},
        )

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = PushPlusClient(http_client=http_client)
    try:
        result = await client.send(TOKEN, "风险告警", "纯文本安全摘要")
    finally:
        await http_client.aclose()

    assert result.accepted is True
    assert result.retryable is False
    assert result.message_id == "fixture-message-id"
    assert result.error_code is None
    assert len(requests) == 1
    assert requests[0].url == httpx.URL("https://www.pushplus.plus/send")
    assert json.loads(requests[0].content) == {
        "channel": "app",
        "content": "纯文本安全摘要",
        "template": "txt",
        "title": "风险告警",
        "token": TOKEN,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "error_code", "retryable"),
    [
        (httpx.Response(429, text="rate limit with upstream details"), "http_429", True),
        (httpx.Response(503, text="secret upstream response"), "http_5xx", True),
        (httpx.Response(400, text="bad request details"), "http_4xx", False),
        (httpx.Response(200, json={"code": 500, "msg": "private rejection"}), "business_rejected", False),
        (httpx.Response(200, text="not-json"), "invalid_response", True),
    ],
)
async def test_pushplus_client_returns_only_safe_failure_codes(
    response, error_code, retryable
):
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: response)
    )
    client = PushPlusClient(http_client=http_client)
    try:
        result = await client.send(TOKEN, "标题", "正文")
    finally:
        await http_client.aclose()

    assert result.accepted is False
    assert result.retryable is retryable
    assert result.error_code == error_code
    assert result.message_id is None
    rendered = repr(result)
    assert TOKEN not in rendered
    assert "upstream" not in rendered
    assert "private rejection" not in rendered


@pytest.mark.asyncio
async def test_pushplus_client_timeout_is_retryable_and_never_raises_secret():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(f"timeout containing {TOKEN}", request=request)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = PushPlusClient(http_client=http_client)
    try:
        result = await client.send(TOKEN, "标题", "正文")
    finally:
        await http_client.aclose()

    assert result.accepted is False
    assert result.retryable is True
    assert result.error_code == "transport_error"
    assert TOKEN not in repr(result)


@pytest.mark.asyncio
async def test_pushplus_client_rejects_invalid_input_without_network_call():
    called = False

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, json={})

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = PushPlusClient(http_client=http_client)
    try:
        with pytest.raises(ValueError):
            await client.send("short", "标题", "正文")
        with pytest.raises(ValueError):
            await client.send(TOKEN, "", "正文")
    finally:
        await http_client.aclose()
    assert called is False
