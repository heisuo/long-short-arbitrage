from __future__ import annotations

from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.domain.strategy import (
    ReplenishmentRule,
    build_position_preview,
    default_replenishment_rules,
    default_take_profit_tiers,
)
from app.models import (
    ApiConnection,
    ContractCache,
    ReplenishmentRuleModel,
    StrategyConfig,
    TakeProfitTierModel,
)
from app.schemas.strategies import ReplenishmentRuleSchema, TakeProfitTierSchema


def attach_default_rules(strategy: StrategyConfig) -> None:
    strategy.replenishment_rules = [
        ReplenishmentRuleModel(
            layer_no=rule.layer,
            quantity_multiple=rule.multiple,
            price_gap_rate=rule.gap_rate,
            callback_rate=rule.callback_rate,
        )
        for rule in default_replenishment_rules()
    ]
    strategy.take_profit_tiers = [
        TakeProfitTierModel(
            tier_no=tier.tier,
            activation_profit_rate=tier.activation_rate,
            peak_drawdown_rate=tier.drawdown_rate,
        )
        for tier in default_take_profit_tiers()
    ]


def replace_replenishment_rules(
    strategy: StrategyConfig, rules: list[ReplenishmentRuleSchema]
) -> None:
    strategy.replenishment_rules = [
        ReplenishmentRuleModel(
            layer_no=rule.layer_no,
            quantity_multiple=rule.quantity_multiple,
            price_gap_rate=rule.price_gap_rate,
            callback_rate=rule.callback_rate,
        )
        for rule in rules
    ]


def replace_take_profit_tiers(
    strategy: StrategyConfig, tiers: list[TakeProfitTierSchema]
) -> None:
    strategy.take_profit_tiers = [
        TakeProfitTierModel(
            tier_no=tier.tier_no,
            activation_profit_rate=tier.activation_profit_rate,
            peak_drawdown_rate=tier.peak_drawdown_rate,
        )
        for tier in tiers
    ]


def validate_strategy(session: Session, strategy: StrategyConfig) -> list[str]:
    errors: list[str] = []
    connection = session.get(ApiConnection, strategy.api_connection_id)
    if connection is None or connection.status != "valid":
        errors.append("API 连接未通过只读校验")
        return errors
    contract = session.scalar(
        select(ContractCache).where(
            ContractCache.environment == connection.environment,
            ContractCache.symbol == strategy.symbol,
        )
    )
    if contract is None:
        errors.append("合约规则尚未同步")
        return errors
    if contract.status != "trading":
        errors.append("该合约当前不可交易")
    if strategy.leverage > contract.leverage_max:
        errors.append(f"杠杆超过合约最大杠杆 {format(contract.leverage_max, 'f')}x")
    if strategy.first_order_share != Decimal("0.10"):
        errors.append("策略兼容字段 first_order_share 必须保持为 0.10")
    if not 1 <= strategy.max_layers <= 30:
        errors.append("最大补仓层数必须为 1–30")

    active_rules = strategy.replenishment_rules[: strategy.max_layers]
    if [rule.layer_no for rule in active_rules] != list(range(1, strategy.max_layers + 1)):
        errors.append("补仓层号必须从 1 连续排列")
    if any(
        min(rule.quantity_multiple, rule.price_gap_rate, rule.callback_rate) <= 0
        for rule in active_rules
    ):
        errors.append("补仓倍数、差价和回调必须大于 0")
    if any(rule.quantity_multiple != Decimal("1") for rule in active_rules):
        errors.append("补仓仓位倍数必须固定为 1B")
    tiers = strategy.take_profit_tiers
    if len(tiers) != 4 or [tier.tier_no for tier in tiers] != [1, 2, 3, 4]:
        errors.append("移动止盈必须配置连续四档")
    activations = [tier.activation_profit_rate for tier in tiers]
    if any(left >= right for left, right in zip(activations, activations[1:])):
        errors.append("止盈激活阈值必须严格递增")
    if any(not Decimal("0") < tier.peak_drawdown_rate < Decimal("100") for tier in tiers):
        errors.append("止盈回撤比例必须在 0% 到 100% 之间")

    if contract.mark_price and contract.quanto_multiplier:
        notional = strategy.base_margin_usdt * strategy.leverage
        estimated_contracts = notional / (contract.mark_price * contract.quanto_multiplier)
        if estimated_contracts < contract.order_size_min:
            minimum_margin = (
                contract.order_size_min
                * contract.mark_price
                * contract.quanto_multiplier
                / strategy.leverage
            )
            errors.append(
                f"首单低于最小下单量，保证金至少需要 {minimum_margin.quantize(Decimal('0.0001'))} USDT"
            )
    return errors


def preview_strategy(strategy: StrategyConfig):
    rules = tuple(
        ReplenishmentRule(
            layer=rule.layer_no,
            multiple=rule.quantity_multiple,
            gap_rate=rule.price_gap_rate,
            callback_rate=rule.callback_rate,
        )
        for rule in strategy.replenishment_rules[: strategy.max_layers]
    )
    return build_position_preview(
        strategy.base_margin_usdt, strategy.leverage, rules=rules
    )
