from __future__ import annotations

import json

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.domain.strategy import default_replenishment_rules, default_take_profit_tiers
from app.models import (
    ApiConnection,
    ContractCache,
    ReplenishmentRuleModel,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupReplenishmentRule,
    StrategyGroupSymbol,
    StrategyGroupTakeProfitTier,
    TakeProfitTierModel,
)
from app.schemas.strategy_groups import (
    StrategyGroupCreate,
    StrategyGroupSymbolCreate,
    StrategyGroupSymbolUpdate,
    StrategyGroupUpdate,
)
from app.schemas.strategies import ReplenishmentRuleSchema, TakeProfitTierSchema


ACTIVE_GROUP_STATUSES = ("start_requested", "running", "paused")
ACTIVE_GROUP_SYMBOL_STATES = frozenset(
    {
        "start_requested",
        "running",
        "exit_only_requested",
        "exit_only",
        "close_requested",
    }
)


class StrategyGroupError(ValueError):
    pass


class StrategyGroupConflict(StrategyGroupError):
    pass


def load_strategy_group(session: Session, group_id: int, *, include_removed: bool = False) -> StrategyGroup:
    group = session.scalar(
        select(StrategyGroup)
        .options(
            selectinload(StrategyGroup.symbols),
            selectinload(StrategyGroup.replenishment_rules),
            selectinload(StrategyGroup.take_profit_tiers),
        )
        .where(StrategyGroup.id == group_id)
    )
    if group is None:
        raise StrategyGroupError("策略组不存在")
    if group.removed_at is not None and not include_removed:
        raise StrategyGroupConflict("策略组已删除，历史记录仍可查看")
    return group


def strategy_group_state_signature(
    group: StrategyGroup, symbols: list[StrategyGroupSymbol] | tuple[StrategyGroupSymbol, ...]
) -> tuple[tuple[object, ...], ...]:
    """Return the complete monotonic identity watched by group runtimes."""

    return (
        (-group.id, group.status, group.config_version, group.version),
        *(
            (item.id, item.lifecycle_state, item.version)
            for item in sorted(symbols, key=lambda row: row.id)
        ),
    )


def _default_rule_schemas() -> list[ReplenishmentRuleSchema]:
    return [
        ReplenishmentRuleSchema(
            layer_no=item.layer,
            quantity_multiple=item.multiple,
            price_gap_rate=item.gap_rate,
            callback_rate=item.callback_rate,
        )
        for item in default_replenishment_rules()
    ]


def _default_tier_schemas() -> list[TakeProfitTierSchema]:
    return [
        TakeProfitTierSchema(
            tier_no=item.tier,
            activation_profit_rate=item.activation_rate,
            peak_drawdown_rate=item.drawdown_rate,
        )
        for item in default_take_profit_tiers()
    ]


def _validate_shared_rules(
    rules: list[ReplenishmentRuleSchema], tiers: list[TakeProfitTierSchema]
) -> None:
    if not rules or [item.layer_no for item in rules] != list(range(1, len(rules) + 1)):
        raise StrategyGroupError("补仓层号必须从 1 连续排列")
    if len(rules) > 30:
        raise StrategyGroupError("补仓层数不能超过 30")
    if any(item.quantity_multiple != 1 for item in rules):
        raise StrategyGroupError("补仓仓位倍数必须固定为 1B")
    if len(tiers) != 4 or [item.tier_no for item in tiers] != [1, 2, 3, 4]:
        raise StrategyGroupError("移动止盈必须配置连续四档")
    activations = [item.activation_profit_rate for item in tiers]
    if any(left >= right for left, right in zip(activations, activations[1:])):
        raise StrategyGroupError("止盈激活阈值必须严格递增")


def _group_rule(rule: ReplenishmentRuleSchema) -> StrategyGroupReplenishmentRule:
    return StrategyGroupReplenishmentRule(
        layer_no=rule.layer_no,
        quantity_multiple=rule.quantity_multiple,
        price_gap_rate=rule.price_gap_rate,
        callback_rate=rule.callback_rate,
    )


def _legacy_rule(rule: ReplenishmentRuleSchema) -> ReplenishmentRuleModel:
    return ReplenishmentRuleModel(
        layer_no=rule.layer_no,
        quantity_multiple=rule.quantity_multiple,
        price_gap_rate=rule.price_gap_rate,
        callback_rate=rule.callback_rate,
    )


def _group_tier(tier: TakeProfitTierSchema) -> StrategyGroupTakeProfitTier:
    return StrategyGroupTakeProfitTier(
        tier_no=tier.tier_no,
        activation_profit_rate=tier.activation_profit_rate,
        peak_drawdown_rate=tier.peak_drawdown_rate,
    )


def _legacy_tier(tier: TakeProfitTierSchema) -> TakeProfitTierModel:
    return TakeProfitTierModel(
        tier_no=tier.tier_no,
        activation_profit_rate=tier.activation_profit_rate,
        peak_drawdown_rate=tier.peak_drawdown_rate,
    )


def _connection(session: Session, connection_id: int) -> ApiConnection:
    connection = session.get(ApiConnection, connection_id)
    if connection is None:
        raise StrategyGroupError("API 连接不存在")
    if connection.status != "valid":
        raise StrategyGroupError("API 连接尚未通过校验")
    return connection


def _validate_symbol(
    session: Session,
    connection: ApiConnection,
    payload: StrategyGroupSymbolCreate,
) -> ContractCache:
    allowed = set(json.loads(connection.allowed_contracts_json or "[]"))
    if allowed and payload.contract not in allowed:
        raise StrategyGroupError("合约不在连接授权范围内")
    contract = session.scalar(
        select(ContractCache).where(
            ContractCache.environment == connection.environment,
            ContractCache.settle == "usdt",
            ContractCache.symbol == payload.contract,
        )
    )
    if contract is None or contract.status != "trading":
        raise StrategyGroupError("合约规则不存在或当前不可交易")
    if payload.leverage > contract.leverage_max:
        raise StrategyGroupError("杠杆超过合约上限")
    return contract


def _add_symbol(
    session: Session,
    group: StrategyGroup,
    connection: ApiConnection,
    payload: StrategyGroupSymbolCreate,
    rules: list[ReplenishmentRuleSchema],
    tiers: list[TakeProfitTierSchema],
) -> StrategyGroupSymbol:
    if sum(item.removed_at is None for item in group.symbols) >= 30:
        raise StrategyGroupConflict("一个策略组最多包含 30 个币种")
    existing = next((item for item in group.symbols if item.contract == payload.contract), None)
    if existing is not None and existing.removed_at is None:
        raise StrategyGroupConflict("策略组已包含该合约")
    _validate_symbol(session, connection, payload)
    if existing is not None:
        # Reuse ownership identity so old fills/audits remain attached to it.
        existing.removed_at = None
        existing.leverage = payload.leverage
        existing.base_margin_usdt = payload.base_margin_usdt
        existing.replenishment_enabled = payload.replenishment_enabled
        existing.source_enabled = payload.source_enabled
        existing.target_enabled = payload.target_enabled
        existing.version += 1
        existing.strategy.leverage = payload.leverage
        existing.strategy.base_margin_usdt = payload.base_margin_usdt
        session.flush()
        return existing
    legacy = StrategyConfig(
        name=f"{group.name} · {payload.contract}",
        api_connection_id=connection.id,
        symbol=payload.contract,
        cycle_mode="cycle",
        leverage=payload.leverage,
        base_margin_usdt=payload.base_margin_usdt,
        opening_double_enabled=False,
        # Group WebSocket mode owns cross-symbol aggregation.  The compatibility
        # strategy must not also create the legacy same-contract cross-direction
        # aggregate for the same source batch.
        cross_first_order_aggregate_enabled=False,
        max_layers=len(rules),
        risk_warning_layer=min(10, len(rules)),
        status="draft",
        replenishment_rules=[_legacy_rule(item) for item in rules],
        take_profit_tiers=[_legacy_tier(item) for item in tiers],
    )
    symbol = StrategyGroupSymbol(
        group=group,
        strategy=legacy,
        contract=payload.contract,
        leverage=payload.leverage,
        base_margin_usdt=payload.base_margin_usdt,
        lifecycle_state="stopped",
        replenishment_enabled=payload.replenishment_enabled,
        source_enabled=payload.source_enabled,
        target_enabled=payload.target_enabled,
    )
    session.add(symbol)
    session.flush()
    return symbol


def create_strategy_group(
    session: Session, payload: StrategyGroupCreate
) -> StrategyGroup:
    connection = _connection(session, payload.api_connection_id)
    contracts = [item.contract for item in payload.symbols]
    if len(set(contracts)) != len(contracts):
        raise StrategyGroupConflict("策略组币种不能重复")
    rules = payload.replenishment_rules or _default_rule_schemas()
    tiers = payload.take_profit_tiers or _default_tier_schemas()
    _validate_shared_rules(rules, tiers)
    group = StrategyGroup(
        name=payload.name,
        connection=connection,
        cross_symbol_aggregate_enabled=payload.cross_symbol_aggregate_enabled,
        status="draft",
        replenishment_rules=[_group_rule(item) for item in rules],
        take_profit_tiers=[_group_tier(item) for item in tiers],
    )
    session.add(group)
    session.flush()
    for item in payload.symbols:
        _add_symbol(session, group, connection, item, rules, tiers)
    return group


def add_strategy_group_symbol(
    session: Session, group_id: int, payload: StrategyGroupSymbolCreate
) -> StrategyGroupSymbol:
    group = load_strategy_group(session, group_id)
    connection = _connection(session, group.api_connection_id)
    rules = [
        ReplenishmentRuleSchema.model_validate(item)
        for item in group.replenishment_rules
    ]
    tiers = [TakeProfitTierSchema.model_validate(item) for item in group.take_profit_tiers]
    symbol = _add_symbol(session, group, connection, payload, rules, tiers)
    group.config_version += 1
    group.version += 1
    session.flush()
    return symbol


def update_strategy_group_symbol(
    session: Session,
    group_id: int,
    symbol_id: int,
    payload: StrategyGroupSymbolUpdate,
) -> StrategyGroupSymbol:
    if not payload.model_fields_set:
        raise StrategyGroupError("币种配置没有需要修改的字段")
    group = load_strategy_group(session, group_id)
    symbol = next((item for item in group.symbols if item.id == symbol_id), None)
    if symbol is None:
        raise StrategyGroupError("策略组币种不存在")
    if symbol.removed_at is not None:
        raise StrategyGroupConflict("币种已移除，请先通过搜索重新添加")
    connection = _connection(session, group.api_connection_id)
    leverage = payload.leverage if payload.leverage is not None else symbol.leverage
    margin = (
        payload.base_margin_usdt
        if payload.base_margin_usdt is not None
        else symbol.base_margin_usdt
    )
    _validate_symbol(
        session,
        connection,
        StrategyGroupSymbolCreate(
            contract=symbol.contract,
            leverage=leverage,
            base_margin_usdt=margin,
            replenishment_enabled=symbol.replenishment_enabled,
            source_enabled=symbol.source_enabled,
            target_enabled=symbol.target_enabled,
        ),
    )
    if (
        {"leverage", "base_margin_usdt"} & payload.model_fields_set
        and symbol.lifecycle_state not in {"stopped", "error"}
    ):
        raise StrategyGroupConflict("运行中的币种不能直接修改杠杆或首单")
    symbol.leverage = leverage
    symbol.base_margin_usdt = margin
    for field in ("replenishment_enabled", "source_enabled", "target_enabled"):
        if field in payload.model_fields_set:
            setattr(symbol, field, getattr(payload, field))
    legacy = session.get(StrategyConfig, symbol.strategy_id)
    if legacy is None:
        raise StrategyGroupConflict("币种兼容策略不存在")
    legacy.leverage = leverage
    legacy.base_margin_usdt = margin
    symbol.version += 1
    group.config_version += 1
    group.version += 1
    session.flush()
    return symbol


def update_strategy_group(
    session: Session, group_id: int, payload: StrategyGroupUpdate
) -> StrategyGroup:
    group = load_strategy_group(session, group_id)
    rules = (
        payload.replenishment_rules
        if payload.replenishment_rules is not None
        else [ReplenishmentRuleSchema.model_validate(item) for item in group.replenishment_rules]
    )
    tiers = (
        payload.take_profit_tiers
        if payload.take_profit_tiers is not None
        else [TakeProfitTierSchema.model_validate(item) for item in group.take_profit_tiers]
    )
    _validate_shared_rules(rules, tiers)
    changed = payload.model_fields_set
    if (
        {"replenishment_rules", "take_profit_tiers"} & changed
        and any(
            item.lifecycle_state not in {"stopped", "error"}
            for item in group.symbols
        )
    ):
        raise StrategyGroupConflict("运行中的策略组不能直接修改补仓或止盈参数")
    if "name" in changed:
        group.name = payload.name
    if "cross_symbol_aggregate_enabled" in changed:
        group.cross_symbol_aggregate_enabled = payload.cross_symbol_aggregate_enabled
    if "replenishment_rules" in changed:
        for item in list(group.replenishment_rules):
            session.delete(item)
        session.flush()
        group.replenishment_rules = [_group_rule(item) for item in rules]
    if "take_profit_tiers" in changed:
        for item in list(group.take_profit_tiers):
            session.delete(item)
        session.flush()
        group.take_profit_tiers = [_group_tier(item) for item in tiers]

    for group_symbol in group.symbols:
        legacy = session.get(StrategyConfig, group_symbol.strategy_id)
        if "name" in changed:
            legacy.name = f"{group.name} · {group_symbol.contract}"
        if "replenishment_rules" in changed:
            for item in list(legacy.replenishment_rules):
                session.delete(item)
            session.flush()
            legacy.replenishment_rules = [_legacy_rule(item) for item in rules]
            legacy.max_layers = len(rules)
            legacy.risk_warning_layer = min(legacy.risk_warning_layer, len(rules))
        if "take_profit_tiers" in changed:
            for item in list(legacy.take_profit_tiers):
                session.delete(item)
            session.flush()
            legacy.take_profit_tiers = [_legacy_tier(item) for item in tiers]
    if changed:
        group.config_version += 1
        group.version += 1
    session.flush()
    return group


def request_symbol_state(
    session: Session,
    group_id: int,
    symbol_id: int,
    requested_state: str,
) -> StrategyGroupSymbol:
    group = load_strategy_group(session, group_id)
    symbol = next((item for item in group.symbols if item.id == symbol_id), None)
    if symbol is None:
        raise StrategyGroupError("策略组币种不存在")
    if symbol.removed_at is not None:
        raise StrategyGroupConflict("币种已移除，请先通过搜索重新添加")
    if requested_state == "start_requested":
        conflict = session.scalar(
            select(StrategyGroup.id)
            .where(
                StrategyGroup.api_connection_id == group.api_connection_id,
                StrategyGroup.id != group.id,
                StrategyGroup.status.in_(ACTIVE_GROUP_STATUSES),
            )
            .limit(1)
        )
        if conflict is not None:
            raise StrategyGroupConflict("同一 Gate 账户已有活动策略组")
        if symbol.lifecycle_state not in {"stopped", "error"}:
            raise StrategyGroupConflict("该币种当前状态不能启动")
        if group.status not in ACTIVE_GROUP_STATUSES:
            group.status = "start_requested"
    elif requested_state == "exit_only_requested":
        if symbol.lifecycle_state not in {"running", "start_requested"}:
            raise StrategyGroupConflict("该币种当前状态不能停止补仓")
    elif requested_state == "close_requested":
        if symbol.lifecycle_state not in {
            "running",
            "start_requested",
            "exit_only",
            "exit_only_requested",
        }:
            raise StrategyGroupConflict("该币种当前状态不能一键平仓")
    else:
        raise StrategyGroupError("币种命令无效")
    symbol.lifecycle_state = requested_state
    legacy = session.get(StrategyConfig, symbol.strategy_id)
    if legacy is None:
        raise StrategyGroupConflict("币种兼容策略不存在")
    if requested_state == "start_requested":
        legacy.status = "start_requested"
    elif requested_state == "close_requested":
        legacy.status = "close_requested"
    symbol.version += 1
    group.version += 1
    session.flush()
    return symbol
