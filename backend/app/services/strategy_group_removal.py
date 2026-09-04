"""Fail-closed, configuration-only removal; no trading writes or ledger deletion."""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.models import (
    AccountActionJournal, ApiConnection, CrossAggregateGroup, CrossSymbolAggregateGroup, ExecutionIntent,
    ExecutionQuantityLock, ManagedOrder, MarketEngineRecoveryOutcomeRecord, SideCycle, StrategyConfig,
    StrategyGroupSymbol, StrategyRun, VirtualBatch,
)
from app.services.strategy_groups import StrategyGroupConflict, load_strategy_group


def removable_group(session: Session, group_id: int):
    group = load_strategy_group(session, group_id)
    if group.status in {'running', 'start_requested', 'paused'}:
        raise StrategyGroupConflict('策略组必须完全停止后才能删除；删除不会自动平仓')
    for item in group.symbols:
        removable_symbol(session, group_id, item.id)
    signature = (group.version, group.config_version, tuple((s.id, s.version) for s in group.symbols))
    return group, signature


def remove_group(session: Session, group_id: int, *, expected_signature):
    group, signature = removable_group(session, group_id)
    if signature != expected_signature:
        raise StrategyGroupConflict('检查期间策略组发生变化，请重试')
    removed_at = datetime.now(timezone.utc)
    for symbol in group.symbols:
        symbol.removed_at = symbol.removed_at or removed_at
        symbol.replenishment_enabled = symbol.source_enabled = symbol.target_enabled = False
        symbol.version += 1
    group.removed_at = removed_at
    group.status = 'disabled'
    group.version += 1
    group.config_version += 1
    return group


def removable_symbol(session: Session, group_id: int, symbol_id: int):
    group = load_strategy_group(session, group_id)
    symbol = next((item for item in group.symbols if item.id == symbol_id), None)
    if symbol is None:
        raise StrategyGroupConflict('策略组币种不存在')
    if symbol.lifecycle_state != 'stopped':
        raise StrategyGroupConflict('币种必须完全停止后才能移除；移除不会自动平仓')
    legacy = session.get(StrategyConfig, symbol.strategy_id)
    if legacy is None or legacy.status not in {'draft', 'validated', 'disabled', 'stopped'}:
        raise StrategyGroupConflict('币种仍有待执行或未结束的旧版操作，不能移除')
    account = session.get(ApiConnection, group.api_connection_id)
    connection_ids = [group.api_connection_id]
    if account.account_identity:
        connection_ids = list(session.scalars(select(ApiConnection.id).where(
            ApiConnection.environment == account.environment,
            ApiConnection.account_identity == account.account_identity,
        )))
    # Check all historical runs and any other same-account owner of this contract.
    runs = select(StrategyRun.id).where(
        StrategyRun.api_connection_id.in_(connection_ids),
        StrategyRun.contract == symbol.contract,
    )
    cycles = select(SideCycle.id).where(SideCycle.run_id.in_(runs))
    checks = (
        (select(AccountActionJournal.id).where(AccountActionJournal.environment == account.environment, AccountActionJournal.settle == 'usdt', AccountActionJournal.contract == symbol.contract, or_(AccountActionJournal.api_connection_id.in_(connection_ids), AccountActionJournal.account_identity == account.account_identity if account.account_identity else False), AccountActionJournal.status.notin_(('confirmed', 'failed'))), '仍有待确认的账户操作'),
        (select(StrategyRun.id).where(StrategyRun.id.in_(runs), or_(StrategyRun.status != 'stopped', StrategyRun.desired_state != 'stopped')), '仍有未结束的执行器'),
        (select(VirtualBatch.id).where(VirtualBatch.side_cycle_id.in_(cycles), VirtualBatch.remaining_quantity > Decimal('0')), '仍有未平仓位'),
        (select(ManagedOrder.id).where(ManagedOrder.run_id.in_(runs), ManagedOrder.status.notin_(('filled', 'canceled', 'rejected', 'expired'))), '仍有挂单或待确认订单'),
        (select(ExecutionIntent.id).where(ExecutionIntent.run_id.in_(runs), ExecutionIntent.status.notin_(('confirmed', 'failed'))), '仍有待确认交易'),
        (select(MarketEngineRecoveryOutcomeRecord.id).where(MarketEngineRecoveryOutcomeRecord.run_id.in_(runs), MarketEngineRecoveryOutcomeRecord.status.notin_(('incremental_applied', 'snapshot_absorbed'))), '仍有待确认成交恢复'),
        (select(ExecutionQuantityLock.id).where(ExecutionQuantityLock.cycle_id.in_(cycles), ExecutionQuantityLock.status.in_(('active', 'error'))), '仍有聚合仓位锁'),
        (select(CrossSymbolAggregateGroup.id).where(or_(CrossSymbolAggregateGroup.source_cycle_id.in_(cycles), CrossSymbolAggregateGroup.target_cycle_id.in_(cycles)), CrossSymbolAggregateGroup.status.notin_(('completed', 'canceled'))), '仍有未完成跨币种聚合'),
        (select(CrossAggregateGroup.id).where(or_(CrossAggregateGroup.initiator_cycle_id.in_(cycles), CrossAggregateGroup.opposite_cycle_id.in_(cycles)), CrossAggregateGroup.status.notin_(('completed', 'canceled'))), '仍有未完成聚合'),
        (select(StrategyConfig.id).where(StrategyConfig.api_connection_id.in_(connection_ids), StrategyConfig.symbol == symbol.contract, StrategyConfig.status.notin_(('draft', 'validated', 'disabled', 'stopped'))), '该合约仍有待执行操作'),
        (select(StrategyGroupSymbol.id).join(StrategyConfig, StrategyConfig.id == StrategyGroupSymbol.strategy_id).where(StrategyConfig.api_connection_id.in_(connection_ids), StrategyGroupSymbol.contract == symbol.contract, StrategyGroupSymbol.lifecycle_state != 'stopped'), '该合约仍有活动币种配置'),
    )
    for statement, message in checks:
        if session.scalar(statement.limit(1)) is not None:
            raise StrategyGroupConflict(message)
    return group, symbol


async def check_exchange_empty(client, contract: str) -> None:
    positions = await client.get_positions()
    if not isinstance(positions, list):
        raise StrategyGroupConflict('无法确认 Gate 仓位，未移除')
    for position in positions:
        if not isinstance(position, dict) or not isinstance(position.get('contract'), str):
            raise StrategyGroupConflict('无法确认 Gate 仓位，未移除')
        if position['contract'] != contract:
            continue
        try:
            size = Decimal(str(position['size']))
        except (KeyError, InvalidOperation, ValueError):
            raise StrategyGroupConflict('无法确认 Gate 仓位，未移除') from None
        if not size.is_finite() or size != 0:
            raise StrategyGroupConflict('Gate 仍有该币种仓位，不能移除')
    for price_triggered in (False, True):
        orders = await client.get_open_orders(contract, price_triggered=price_triggered)
        if not isinstance(orders, list) or orders:
            raise StrategyGroupConflict('Gate 仍有挂单或条件单，或查询结果不完整，不能移除')


def remove_symbol(session: Session, group_id: int, symbol_id: int, *, expected_version: int):
    group, symbol = removable_symbol(session, group_id, symbol_id)
    if symbol.version != expected_version:
        raise StrategyGroupConflict('检查期间币种状态已变化，请重试')
    if symbol.removed_at is None:
        symbol.removed_at = datetime.now(timezone.utc)
        symbol.replenishment_enabled = symbol.source_enabled = symbol.target_enabled = False
        symbol.version += 1
        group.config_version += 1
        group.version += 1
    return symbol
