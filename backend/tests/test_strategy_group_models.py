from decimal import Decimal

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.models import (
    ApiConnection,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupReplenishmentRule,
    StrategyGroupSymbol,
    StrategyGroupTakeProfitTier,
)


def D(value: str) -> Decimal:
    return Decimal(value)


def connection() -> ApiConnection:
    return ApiConnection(
        name="group-model-connection",
        environment="testnet",
        api_key_masked="MASK",
        api_key_encrypted="cipher-key",
        api_secret_encrypted="cipher-secret",
    )


def strategy(account: ApiConnection, symbol: str) -> StrategyConfig:
    return StrategyConfig(
        name=f"group-{symbol}",
        connection=account,
        symbol=symbol,
    )


def test_one_account_cannot_have_two_active_groups(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'active-groups.db'}")
    database.migrate()
    with database.session() as session:
        account = connection()
        session.add_all(
            (
                StrategyGroup(name="first", connection=account, status="running"),
                StrategyGroup(name="second", connection=account, status="paused"),
            )
        )
        with pytest.raises(IntegrityError):
            session.commit()


def test_one_account_can_store_multiple_inactive_groups(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'inactive-groups.db'}")
    database.migrate()
    with database.session() as session:
        account = connection()
        session.add_all(
            (
                StrategyGroup(name="first", connection=account, status="validated"),
                StrategyGroup(name="second", connection=account, status="draft"),
            )
        )
        session.commit()
        assert session.scalar(select(StrategyGroup).where(StrategyGroup.name == "first"))


def test_group_symbol_maps_one_legacy_strategy_and_owns_shared_rules(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'group-relations.db'}")
    database.migrate()
    with database.session() as session:
        account = connection()
        legacy = strategy(account, "BTC_USDT")
        group = StrategyGroup(name="main", connection=account, status="validated")
        symbol = StrategyGroupSymbol(
            group=group,
            strategy=legacy,
            contract="BTC_USDT",
            leverage=D("10"),
            base_margin_usdt=D("5"),
            lifecycle_state="stopped",
        )
        group.replenishment_rules.append(
            StrategyGroupReplenishmentRule(
                layer_no=1,
                quantity_multiple=D("1"),
                price_gap_rate=D("0.01"),
                callback_rate=D("0.001"),
            )
        )
        group.take_profit_tiers.append(
            StrategyGroupTakeProfitTier(
                tier_no=1,
                activation_profit_rate=D("0.01"),
                peak_drawdown_rate=D("0.001"),
            )
        )
        session.add(symbol)
        session.commit()

        stored = session.scalar(
            select(StrategyGroupSymbol).where(StrategyGroupSymbol.strategy_id == legacy.id)
        )
        assert stored.contract == "BTC_USDT"
        assert stored.group.replenishment_rules[0].layer_no == 1
        assert stored.group.take_profit_tiers[0].tier_no == 1

        duplicate = StrategyGroupSymbol(
            group=group,
            strategy=legacy,
            contract="ETH_USDT",
            leverage=D("20"),
            base_margin_usdt=D("3"),
            lifecycle_state="stopped",
        )
        session.add(duplicate)
        with pytest.raises(IntegrityError):
            session.commit()
