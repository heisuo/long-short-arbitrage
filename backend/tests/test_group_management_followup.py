from decimal import Decimal

import pytest
from sqlalchemy import select

from app.models import AuditLog, ContractCache, PositionAuditSnapshot, StrategyConfig, StrategyGroup, StrategyGroupSymbol, StrategyRun
from tests.test_gate_api import FullGateClient, setup_connection
from tests.test_position_audit_api import _seed, PASSWORD
from tests.test_strategy_group_removal import EmptyAccountClient, removal_context


def test_catalog_refresh_survives_worker_commit_during_gate_request(test_context):
    client, database, _ = test_context
    headers, connection = setup_connection(client)

    class ConcurrentClient(FullGateClient):
        async def get_contracts(self):
            with database.immediate_session() as writer:
                writer.add(AuditLog(event_type='test.worker.write', result='success', redacted_detail='{}'))
            return await super().get_contracts()

    client.app.state.gate_client_factory = ConcurrentClient
    response = client.post('/api/gate/contracts/refresh', params={'connection_id': connection['id']}, headers=headers)
    assert response.status_code == 200
    listed = client.get('/api/gate/contracts', params={'connection_id': connection['id']}).json()
    assert listed['is_stale'] is False
    assert listed['items'][0]['symbol'] == 'BTC_USDT'
    with database.session() as session:
        assert session.scalar(select(AuditLog).where(AuditLog.event_type == 'contracts.refresh'))


def test_failed_catalog_refresh_keeps_previous_directory(test_context):
    client, database, _ = test_context
    headers, connection = setup_connection(client)
    path = f"/api/gate/contracts/refresh?connection_id={connection['id']}"
    assert client.post(path, headers=headers).status_code == 200

    class InvalidClient(FullGateClient):
        async def get_contracts(self):
            return [{'name': 'INVALID_USDT', 'quanto_multiplier': 'broken'}]

    client.app.state.gate_client_factory = InvalidClient
    assert client.post(path, headers=headers).status_code == 502
    with database.session() as session:
        assert [item.symbol for item in session.scalars(select(ContractCache))] == ['BTC_USDT']


def test_remove_whole_group_archives_all_members_and_blocks_mutations(test_context):
    client, database, headers, group, symbol, _ = removal_context(test_context)
    path = f"/api/strategy-groups/{group['id']}"
    assert client.delete(path, headers=headers).status_code == 204
    assert client.get('/api/strategy-groups').json() == []
    history = client.get('/api/strategy-groups?include_removed=true').json()
    assert history[0]['removed_at'] is not None
    assert all(item['removed_at'] for item in history[0]['symbols'])
    assert client.get(path).status_code == 200
    assert client.patch(path, headers=headers, json={'name': 'revive'}).status_code == 409
    assert client.post(path + '/symbols', headers=headers, json={'contract': 'BTC_USDT'}).status_code in {409, 422}
    assert client.post(path + f"/symbols/{symbol['id']}/start", headers=headers).status_code == 409
    with database.session() as session:
        assert session.get(StrategyConfig, symbol['strategy_id']) is not None


@pytest.mark.parametrize('blocker', ['running', 'gate_position', 'race', 'csrf'])
def test_group_delete_rejects_unsafe_state_without_partial_removal(test_context, blocker):
    client, database, headers, group, symbol, _ = removal_context(test_context)
    if blocker == 'running':
        with database.immediate_session() as session:
            session.get(StrategyGroupSymbol, group['symbols'][-1]['id']).lifecycle_state = 'running'

    class BlockedClient(EmptyAccountClient):
        async def get_positions(self):
            if blocker == 'race':
                with database.immediate_session() as session:
                    row = session.get(StrategyGroupSymbol, symbol['id'])
                    row.lifecycle_state = 'start_requested'
                    row.version += 1
            return [{'contract': 'ETH_USDT', 'size': '1'}] if blocker == 'gate_position' else []

    client.app.state.gate_client_factory = BlockedClient
    response = client.delete(f"/api/strategy-groups/{group['id']}", headers={} if blocker == 'csrf' else headers)
    assert response.status_code == (403 if blocker == 'csrf' else 409)
    with database.session() as session:
        assert all(item.removed_at is None for item in session.scalars(select(StrategyGroupSymbol)))


def test_audit_group_filter_is_applied_to_layers_latest_and_history(test_context):
    client, database, _ = test_context
    client.post('/api/auth/initialize', json={'password': PASSWORD})
    active_id, stopped_id = _seed(database)
    assert len(client.get('/api/position-audit/history?ungrouped=true').json()['items']) == 4
    with database.immediate_session() as session:
        first = session.get(StrategyRun, active_id)
        groups = [StrategyGroup(name=name, api_connection_id=first.api_connection_id) for name in ['one', 'two']]
        session.add_all(groups); session.flush()
        second_strategy = StrategyConfig(name='other group', api_connection_id=first.api_connection_id, symbol='SOXL_USDT')
        session.add(second_strategy); session.flush()
        second = StrategyRun(strategy_id=second_strategy.id, api_connection_id=first.api_connection_id, environment='live', source_namespace='other', settle='usdt', contract='SOXL_USDT', config_snapshot_json='{}', status='running', desired_state='running')
        session.add(second); session.flush()
        for group, run in zip(groups, [first, second]):
            session.add(StrategyGroupSymbol(group_id=group.id, strategy_id=run.strategy_id, contract=run.contract, leverage=Decimal('20'), base_margin_usdt=Decimal('2.5')))
        original = session.scalar(select(PositionAuditSnapshot).where(PositionAuditSnapshot.run_id == first.id))
        data = {column.name: getattr(original, column.name) for column in PositionAuditSnapshot.__table__.columns if column.name != 'id'}
        data.update(run_id=second.id, strategy_id=second.strategy_id, event_fingerprint='f' * 64)
        session.add(PositionAuditSnapshot(**data))
        group_id, other_group_id = [g.id for g in groups]
    for endpoint in ['layers', 'latest', 'history']:
        response = client.get(f'/api/position-audit/{endpoint}', params={'group_id': group_id})
        assert response.status_code == 200
        rows = response.json()['items'] if endpoint == 'history' else response.json()
        assert rows
        assert {row['run_id'] for row in rows} <= {active_id, stopped_id}
        assert client.get(f'/api/position-audit/{endpoint}?group_id=99999').status_code == 404
        assert client.get(f'/api/position-audit/{endpoint}?group_id=0').status_code == 422
        legacy = client.get(f'/api/position-audit/{endpoint}?ungrouped=true').json()
        assert (legacy['items'] if endpoint == 'history' else legacy) == []
        assert client.get(f'/api/position-audit/{endpoint}?group_id={group_id}&ungrouped=true').status_code == 422
    # Deleting configuration must not destroy or hide the group's historical audit.
    with database.immediate_session() as session:
        from datetime import datetime, timezone
        session.get(StrategyGroup, group_id).removed_at = datetime.now(timezone.utc)
    assert len(client.get(f'/api/position-audit/history?group_id={group_id}').json()['items']) == 4
