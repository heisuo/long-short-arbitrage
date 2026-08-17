"""Default-off, settings-derived authority for Gate trading writes."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from app.core.config import Settings


class ExecutionAuthorityDenied(RuntimeError):
    """The configured execution release boundary does not authorize a write."""


def _positive_decimal(name: str, value: object) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
        raise ExecutionAuthorityDenied(f"{name} is invalid")
    return value


_AUTHORITY_CONSTRUCTION_SECRET = object()


@dataclass(frozen=True, slots=True, init=False)
class ExecutionAuthority:
    mode: str
    allowed_contracts: frozenset[str]
    max_leverage: Decimal
    max_base_margin_usdt: Decimal
    max_order_contracts: int
    max_strategy_margin_usdt: Decimal

    def __init__(
        self,
        *,
        mode: str,
        allowed_contracts: frozenset[str],
        max_leverage: Decimal,
        max_base_margin_usdt: Decimal,
        max_order_contracts: int,
        max_strategy_margin_usdt: Decimal,
        _construction_secret: object | None = None,
    ) -> None:
        if _construction_secret is not _AUTHORITY_CONSTRUCTION_SECRET:
            raise TypeError("ExecutionAuthority must be created by a controlled factory")
        object.__setattr__(self, "mode", mode)
        object.__setattr__(self, "allowed_contracts", allowed_contracts)
        object.__setattr__(self, "max_leverage", max_leverage)
        object.__setattr__(self, "max_base_margin_usdt", max_base_margin_usdt)
        object.__setattr__(self, "max_order_contracts", max_order_contracts)
        object.__setattr__(
            self, "max_strategy_margin_usdt", max_strategy_margin_usdt
        )

    def assert_transport_write(self, *, environment: str) -> None:
        if self.mode == "observer":
            raise ExecutionAuthorityDenied("observer mode has no write authority")
        if environment != self.mode:
            raise ExecutionAuthorityDenied("execution environment is not authorized")

    def _assert_contract(self, *, environment: str, contract: str) -> None:
        self.assert_transport_write(environment=environment)
        if self.mode == "live" and contract not in self.allowed_contracts:
            raise ExecutionAuthorityDenied("contract is outside live authority")

    def assert_repository_scope(self, *, environment: str, contract: str) -> None:
        """Authorize one durable execution route for the exact environment/contract."""

        self._assert_contract(environment=environment, contract=contract)

    def assert_strategy(
        self,
        *,
        environment: str,
        contract: str,
        leverage: Decimal,
        base_margin_usdt: Decimal,
    ) -> None:
        self._assert_contract(environment=environment, contract=contract)
        leverage_value = _positive_decimal("leverage", leverage)
        base_margin = _positive_decimal("base margin", base_margin_usdt)
        if leverage_value > self.max_leverage:
            raise ExecutionAuthorityDenied("leverage exceeds live authority")
        if base_margin > self.max_base_margin_usdt:
            raise ExecutionAuthorityDenied("base margin exceeds live authority")

    def assert_order(
        self,
        *,
        environment: str,
        contract: str,
        order_contracts: Decimal,
        projected_margin_usdt: Decimal,
    ) -> None:
        self._assert_contract(environment=environment, contract=contract)
        quantity = _positive_decimal("order contracts", order_contracts)
        projected = _positive_decimal("projected strategy margin", projected_margin_usdt)
        if quantity != quantity.to_integral_value() or quantity > self.max_order_contracts:
            raise ExecutionAuthorityDenied("order contract cap is exceeded")
        if projected > self.max_strategy_margin_usdt:
            raise ExecutionAuthorityDenied("strategy margin cap is exceeded")


def build_execution_authority(settings: Settings) -> ExecutionAuthority:
    if not isinstance(settings, Settings):
        raise TypeError("settings must be Settings")
    if settings.execution_mode == "observer":
        raise ExecutionAuthorityDenied("observer mode has no write authority")
    if settings.execution_mode == "testnet":
        return ExecutionAuthority(
            mode="testnet",
            allowed_contracts=frozenset(),
            max_leverage=Decimal("100"),
            max_base_margin_usdt=Decimal("1E+18"),
            max_order_contracts=9_223_372_036_854_775_807,
            max_strategy_margin_usdt=Decimal("1E+18"),
            _construction_secret=_AUTHORITY_CONSTRUCTION_SECRET,
        )
    return ExecutionAuthority(
        mode="live",
        allowed_contracts=frozenset(settings.live_allowed_contracts.split(",")),
        max_leverage=settings.live_max_leverage,
        max_base_margin_usdt=settings.live_max_base_margin_usdt,
        max_order_contracts=settings.live_max_order_contracts,
        max_strategy_margin_usdt=settings.live_max_strategy_margin_usdt,
        _construction_secret=_AUTHORITY_CONSTRUCTION_SECRET,
    )
