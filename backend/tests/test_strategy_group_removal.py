from decimal import Decimal

import pytest
from sqlalchemy import select

from app.models import AccountActionJournal, ApiConnection, AuditLog, ExecutionIntent, ManagedOrder, SideCycle, StrategyConfig, StrategyGroupSymbol, StrategyRun, VirtualBatch
from app.services.gate_client import GateApiError
from tests.test_gate_api import FullGateClient
from tests.test_strategy_groups_api import create_group, setup_group_context


class EmptyAccountClient(FullGateClient):
    async def get_positions(self):
        return []

    async def get_open_orders(self, contract, *, price_triggered=False):
        return []


def removal_context(test_context):
    client, database, headers, connection = setup_group_context(test_context)
    group = create_group(client, headers, connection['id']).json()
    client.app.state.gate_client_factory = EmptyAccountClient
    symbol = group['symbols'][0]
    path = f"/api/strategy-groups/{group['id']}/symbols/{symbol['id']}"
    return client, database, headers, group, symbol, path


def test_remove_stopped_symbol_keeps_history_and_can_be_added_again(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    with database.session() as session:
        run = StrategyRun(strategy_id=symbol['strategy_id'], api_connection_id=group['api_connection_id'],
                          environment='testnet', source_namespace='history', settle='usdt', contract='BTC_USDT',
                          status='stopped', desired_state='stopped', config_snapshot_json='{}')
        session.add(run)
        session.commit()
        run_id = run.id
    response = client.delete(path, headers=headers)
    assert response.status_code == 204
    detail = client.get(f"/api/strategy-groups/{group['id']}").json()
    removed = next(item for item in detail['symbols'] if item['id'] == symbol['id'])
    assert removed['removed_at'] is not None
    with database.session() as session:
        assert session.get(StrategyRun, run_id).strategy_id == symbol['strategy_id']
        assert session.get(StrategyConfig, symbol['strategy_id']) is not None
        assert session.get(StrategyGroupSymbol, symbol['id']).lifecycle_state == 'stopped'
        assert session.scalar(select(AuditLog).where(AuditLog.event_type == 'strategy_group.symbol.remove'))
    assert client.post(path + '/start', headers=headers).status_code == 409
    restored = client.post(f"/api/strategy-groups/{group['id']}/symbols", headers=headers,
                           json={'contract': 'BTC_USDT', 'leverage': '12', 'base_margin_usdt': '4'})
    assert restored.status_code == 201
    assert restored.json()['id'] == symbol['id']
    assert restored.json()['removed_at'] is None
    assert restored.json()['lifecycle_state'] == 'stopped'


@pytest.mark.parametrize('state', ['running', 'start_requested', 'exit_only', 'close_requested', 'isolated', 'error'])
def test_remove_rejects_symbol_that_is_not_stopped(test_context, state):
    client, database, headers, group, symbol, path = removal_context(test_context)
    with database.session() as session:
        session.get(StrategyGroupSymbol, symbol['id']).lifecycle_state = state
        session.commit()
    assert client.delete(path, headers=headers).status_code == 409
    assert client.get(f"/api/strategy-groups/{group['id']}").json()['symbols'][0]['removed_at'] is None


@pytest.mark.parametrize('exposure', ['position', 'order', 'price_order', 'unavailable', 'malformed'])
def test_remove_fails_closed_on_exchange_exposure_or_failed_check(test_context, exposure):
    client, database, headers, group, symbol, path = removal_context(test_context)

    class ExposureClient(EmptyAccountClient):
        async def get_positions(self):
            if exposure == 'unavailable':
                raise GateApiError(503, 'SENSITIVE', 'private key details')
            if exposure == 'malformed':
                return [{'contract': 'BTC_USDT'}]
            return [{'contract': 'BTC_USDT', 'size': '-1'}] if exposure == 'position' else []

        async def get_open_orders(self, contract, *, price_triggered=False):
            if exposure == ('price_order' if price_triggered else 'order'):
                return [{'id': '123'}]
            return []

    client.app.state.gate_client_factory = ExposureClient
    response = client.delete(path, headers=headers)
    assert response.status_code in {409, 502}
    assert 'private key' not in response.text
    with database.session() as session:
        assert session.get(StrategyGroupSymbol, symbol['id']).removed_at is None


def test_remove_requires_csrf(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    assert client.delete(path).status_code == 403


@pytest.mark.parametrize('kind', ['run', 'intent', 'order', 'batch'])
def test_empty_exchange_does_not_override_unfinished_local_ledger(test_context, kind):
    client, database, headers, group, symbol, path = removal_context(test_context)
    with database.session() as session:
        run = StrategyRun(strategy_id=symbol['strategy_id'], api_connection_id=group['api_connection_id'],
                          environment='testnet', source_namespace='history', settle='usdt', contract='BTC_USDT',
                          status='running' if kind == 'run' else 'stopped', desired_state='stopped', config_snapshot_json='{}')
        session.add(run); session.flush()
        if kind == 'intent':
            session.add(ExecutionIntent(run_id=run.id, side='long', kind='set_leverage',
                                        idempotency_key='pending', payload_json='{}', status='unknown'))
        if kind in {'order', 'batch'}:
            cycle = SideCycle(run_id=run.id, side='long', cycle_no=1, status='complete')
            session.add(cycle); session.flush()
            order = ManagedOrder(run_id=run.id, side_cycle_id=cycle.id, side='long', source_namespace='history',
                                 purpose='initial', client_tag='t-pending', status='unknown' if kind == 'order' else 'filled',
                                 requested_quantity=Decimal('1'), filled_quantity=Decimal('0' if kind == 'order' else '1'),
                                 terminal_fill_quantity=None if kind == 'order' else Decimal('1'),
                                 average_fill_price=None if kind == 'order' else Decimal('100'))
            session.add(order); session.flush()
            if kind == 'batch':
                session.add(VirtualBatch(side_cycle_id=cycle.id, sequence_no=1, layer_no=0, source_order_id=order.id,
                                          original_quantity=Decimal('1'), remaining_quantity=Decimal('1'), average_price=Decimal('100')))
        session.commit()
    response = client.delete(path, headers=headers)
    assert response.status_code == 409
    with database.session() as session:
        assert session.get(StrategyGroupSymbol, symbol['id']).removed_at is None


def test_remove_rechecks_state_after_exchange_read(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    class RacingClient(EmptyAccountClient):
        async def get_positions(self):
            with database.session() as session:
                item = session.get(StrategyGroupSymbol, symbol['id'])
                item.lifecycle_state = 'start_requested'
                item.version += 1
                session.commit()
            return []
    client.app.state.gate_client_factory = RacingClient
    assert client.delete(path, headers=headers).status_code == 409
    with database.session() as session:
        assert session.get(StrategyGroupSymbol, symbol['id']).removed_at is None


def test_group_members_cannot_be_started_through_legacy_endpoint(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    response = client.post(f"/api/strategies/{symbol['strategy_id']}/start", headers=headers)
    assert response.status_code == 409
    assert '策略组' in response.json()['detail']


def test_remove_rejects_a_pending_legacy_start_even_without_a_run(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    with database.session() as session:
        session.get(StrategyConfig, symbol['strategy_id']).status = 'start_requested'
        session.commit()
    assert client.delete(path, headers=headers).status_code == 409


def test_remove_rejects_unknown_account_action_without_a_run(test_context):
    client, database, headers, group, symbol, path = removal_context(test_context)
    with database.session() as session:
        account = session.get(ApiConnection, group['api_connection_id'])
        account.account_identity = 'a' * 64
        session.add(AccountActionJournal(api_connection_id=account.id, environment=account.environment,
            account_identity=account.account_identity, settle='usdt', contract='BTC_USDT', kind='set_leverage',
            idempotency_key='unknown-leverage', payload_json='{}', status='unknown'))
        session.commit()
    assert client.delete(path, headers=headers).status_code == 409
