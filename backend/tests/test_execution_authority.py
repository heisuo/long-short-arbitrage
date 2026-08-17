from decimal import Decimal

import pytest
from cryptography.fernet import Fernet

from app.core.config import Settings
from app.services.execution_authority import (
    ExecutionAuthority,
    ExecutionAuthorityDenied,
    build_execution_authority,
)


def _settings(**overrides: object) -> Settings:
    values = {
        "app_master_key": Fernet.generate_key().decode(),
        "database_url": "sqlite://",
        "execution_mode": "live",
        "live_trading_ack": "GATE_LIVE_REAL_FUNDS",
        "live_allowed_contracts": "SOXL_USDT",
        "live_max_leverage": Decimal("20"),
        "live_max_base_margin_usdt": Decimal("0.5"),
        "live_max_order_contracts": 100,
        "live_max_strategy_margin_usdt": Decimal("210"),
    }
    values.update(overrides)
    return Settings(**values)


def test_live_authority_requires_every_gate_and_exact_contract() -> None:
    authority = build_execution_authority(_settings())

    authority.assert_strategy(
        environment="live",
        contract="SOXL_USDT",
        leverage=Decimal("20"),
        base_margin_usdt=Decimal("0.5"),
    )
    authority.assert_order(
        environment="live",
        contract="SOXL_USDT",
        order_contracts=Decimal("7"),
        projected_margin_usdt=Decimal("0.5"),
    )

    for changed in (
        {"environment": "testnet"},
        {"contract": "BTC_USDT"},
        {"leverage": Decimal("21")},
        {"base_margin_usdt": Decimal("0.50000001")},
    ):
        request = {
            "environment": "live",
            "contract": "SOXL_USDT",
            "leverage": Decimal("20"),
            "base_margin_usdt": Decimal("0.5"),
        }
        request.update(changed)
        with pytest.raises(ExecutionAuthorityDenied):
            authority.assert_strategy(**request)


def test_live_poll_defaults_to_two_seconds() -> None:
    assert _settings().live_poll_interval_seconds == 2


def test_live_authority_rejects_order_and_projected_margin_caps() -> None:
    authority = build_execution_authority(_settings())

    with pytest.raises(ExecutionAuthorityDenied, match="order contract"):
        authority.assert_order(
            environment="live",
            contract="SOXL_USDT",
            order_contracts=Decimal("101"),
            projected_margin_usdt=Decimal("0.5"),
        )
    with pytest.raises(ExecutionAuthorityDenied, match="strategy margin"):
        authority.assert_order(
            environment="live",
            contract="SOXL_USDT",
            order_contracts=Decimal("7"),
            projected_margin_usdt=Decimal("210.00000001"),
        )


@pytest.mark.parametrize(
    ("overrides", "message"),
    (
        ({"live_trading_ack": ""}, "acknowledgement"),
        ({"live_allowed_contracts": ""}, "allowed contracts"),
        ({"live_allowed_contracts": "soxl_usdt"}, "allowed contracts"),
        ({"live_max_leverage": Decimal("0")}, "leverage"),
        ({"live_max_base_margin_usdt": Decimal("0")}, "base margin"),
        ({"live_max_order_contracts": 0}, "order contracts"),
        ({"live_max_strategy_margin_usdt": Decimal("0")}, "strategy margin"),
    ),
)
def test_live_settings_fail_closed_when_any_gate_is_invalid(
    overrides: dict[str, object], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _settings(**overrides)


def test_observer_mode_cannot_mint_write_authority() -> None:
    settings = _settings(
        execution_mode="observer",
        live_trading_ack="",
        live_allowed_contracts="",
        live_max_leverage=Decimal("0"),
        live_max_base_margin_usdt=Decimal("0"),
        live_max_order_contracts=0,
        live_max_strategy_margin_usdt=Decimal("0"),
    )
    with pytest.raises(ExecutionAuthorityDenied, match="observer"):
        build_execution_authority(settings)


def test_authority_cannot_be_forged_by_direct_construction() -> None:
    with pytest.raises(TypeError, match="controlled factory"):
        ExecutionAuthority(
            mode="live",
            allowed_contracts=frozenset({"SOXL_USDT"}),
            max_leverage=Decimal("20"),
            max_base_margin_usdt=Decimal("0.5"),
            max_order_contracts=100,
            max_strategy_margin_usdt=Decimal("210"),
        )
