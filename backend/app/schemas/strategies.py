from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator


class ReplenishmentRuleSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    layer_no: int = Field(ge=1, le=30)
    quantity_multiple: Decimal = Field(gt=0)
    price_gap_rate: Decimal = Field(gt=0)
    callback_rate: Decimal = Field(gt=0)

    @field_serializer("quantity_multiple", "price_gap_rate", "callback_rate")
    def serialize_rates(self, value: Decimal) -> str:
        return f"{value:.8f}"


class TakeProfitTierSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    tier_no: int = Field(ge=1, le=4)
    activation_profit_rate: Decimal = Field(gt=0)
    peak_drawdown_rate: Decimal = Field(gt=0, lt=100)

    @field_serializer("activation_profit_rate", "peak_drawdown_rate")
    def serialize_rates(self, value: Decimal) -> str:
        return f"{value:.8f}"


class StrategyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    api_connection_id: int
    symbol: str = Field(min_length=3, max_length=80)
    cycle_mode: Literal["single", "cycle"] = "single"
    leverage: Decimal = Field(default=Decimal("20"), gt=0)
    base_margin_usdt: Decimal = Field(default=Decimal("2.5"), gt=0)
    opening_double_enabled: bool = True
    cross_first_order_aggregate_enabled: bool = False
    max_layers: int = Field(default=30, ge=1, le=30)
    risk_warning_layer: int = Field(default=10, ge=1, le=30)
    replenishment_rules: list[ReplenishmentRuleSchema] | None = None
    take_profit_tiers: list[TakeProfitTierSchema] | None = None

    @field_validator("name", "symbol")
    @classmethod
    def strip_text(cls, value: str) -> str:
        return value.strip()


class StrategyUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    api_connection_id: int | None = None
    symbol: str | None = Field(default=None, min_length=3, max_length=80)
    settle: Literal["usdt"] | None = None
    cycle_mode: Literal["single", "cycle"] | None = None
    leverage: Decimal | None = Field(default=None, gt=0)
    base_margin_usdt: Decimal | None = Field(default=None, gt=0)
    opening_double_enabled: bool | None = None
    cross_first_order_aggregate_enabled: bool | None = None
    max_layers: int | None = Field(default=None, ge=1, le=30)
    risk_warning_layer: int | None = Field(default=None, ge=1, le=30)
    replenishment_rules: list[ReplenishmentRuleSchema] | None = None
    take_profit_tiers: list[TakeProfitTierSchema] | None = None


class LiveBaseMarginUpdate(BaseModel):
    base_margin_usdt: Decimal = Field(gt=0)


class CrossFirstOrderAggregateUpdate(BaseModel):
    enabled: bool


class CrossFirstOrderAggregateUpdateResponse(BaseModel):
    strategy_id: int
    enabled: bool
    run_id: int
    run_version: int
    runtime_status: Literal[
        "disabled", "enabled_waiting_cycle", "enabled", "draining"
    ]


class StrategyResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    api_connection_id: int
    symbol: str
    settle: str
    direction: str
    cycle_mode: str
    leverage: Decimal
    base_margin_usdt: Decimal
    opening_double_enabled: bool
    cross_first_order_aggregate_enabled: bool
    first_order_share: Decimal
    max_layers: int
    risk_warning_layer: int
    status: str
    replenishment_rules: list[ReplenishmentRuleSchema]
    take_profit_tiers: list[TakeProfitTierSchema]

    @field_serializer("leverage", "base_margin_usdt")
    def serialize_money_rates(self, value: Decimal) -> str:
        return f"{value:.8f}"

    @field_serializer("first_order_share")
    def serialize_first_order_share(self, value: Decimal) -> str:
        return f"{value:.6f}"


class PreviewRow(BaseModel):
    layer: int
    replenishment_units: str
    normal_units: str
    opening_double_units: str
    normal_margin: str
    opening_double_margin: str
    normal_notional: str
    opening_double_notional: str


class StrategyPreviewResponse(BaseModel):
    combination_mode: Literal["tail_plus_layer_decaying_base_share"]
    first_order_share: str
    checkpoints: list[PreviewRow]
    warnings: list[str]


class StrategyCommandResponse(BaseModel):
    strategy_id: int
    strategy_status: str
    run_id: int | None = None
    run_status: str | None = None
    accepted: bool = True
