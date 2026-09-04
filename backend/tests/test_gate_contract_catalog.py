import httpx
import pytest
from app.services.gate_client import GateReadOnlyClient


@pytest.mark.asyncio
async def test_contract_catalog_reads_beyond_first_page_without_auth_headers():
    pages = []
    def handler(request):
        assert request.method == 'GET'
        assert 'KEY' not in request.headers
        assert int(request.url.params['limit']) <= 100
        offset = int(request.url.params.get('offset', '0'))
        pages.append(offset)
        return httpx.Response(200, json=[{'name': f'TEST{i}_USDT'} for i in range(offset, min(offset + 100, 1001))])
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GateReadOnlyClient('key', 'secret', 'testnet', http_client=http)
        result = await client.get_contracts()
    assert len(result) == 1001
    assert result[-1]['name'] == 'TEST1000_USDT'
    assert pages == list(range(0, 1001, 100))


@pytest.mark.asyncio
@pytest.mark.parametrize('conditional', [False, True])
async def test_removal_order_checks_are_read_only_and_contract_filtered(conditional):
    def handler(request):
        assert request.method == 'GET'
        assert request.url.path.endswith('/price_orders' if conditional else '/orders')
        assert request.url.params['contract'] == 'BTC_USDT'
        assert request.url.params['status'] == 'open'
        return httpx.Response(200, json=[])
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GateReadOnlyClient('key', 'secret', 'testnet', http_client=http)
        assert await client.get_open_orders('BTC_USDT', price_triggered=conditional) == []
