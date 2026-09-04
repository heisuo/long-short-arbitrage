from datetime import datetime
from decimal import Decimal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_serializer,
    field_validator,
    model_validator,
)

from app.schemas.strategies import ReplenishmentRuleSchema, TakeProfitTierSchema


class StrategyGroupSymbolCreate(BaseModel):
    contract: str = Field(min_length=5, max_length=48)
    leverage: Decimal = Field(gt=0)
    base_margin_usdt: Decimal = Field(gt=0)
    replenishment_enabled: bool = True
    source_enabled: bool = True
    target_enabled: bool = True

    @field_validator("contract")
    @classmethod
    def normalize_contract(cls, value: str) -> str:
        return value.strip().upper()


class StrategyGroupSymbolUpdate(BaseModel):
    leverage: Decimal | None = Field(default=None, gt=0)
    base_margin_usdt: Decimal | None = Field(default=None, gt=0)
    replenishment_enabled: bool | None = None
    source_enabled: bool | None = None
    target_enabled: bool | None = None

    @model_validator(mode="after")
    def reject_explicit_nulls(self):
        if any(getattr(self, field) is None for field in self.model_fields_set):
            raise ValueError("币种配置字段不能为 null")
        return self


class StrategyGroupCreate(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    api_connection_id: int = Field(gt=0)
    cross_symbol_aggregate_enabled: bool = False
    symbols: list[StrategyGroupSymbolCreate] = Field(min_length=1, max_length=30)
    replenishment_rules: list[ReplenishmentRuleSchema] | None = None
    take_profit_tiers: list[TakeProfitTierSchema] | None = None

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        return value.strip()


class StrategyGroupUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    cross_symbol_aggregate_enabled: bool | None = None
    replenishment_rules: list[ReplenishmentRuleSchema] | None = None
    take_profit_tiers: list[TakeProfitTierSchema] | None = None

    @model_validator(mode="after")
    def reject_explicit_nulls(self):
        if any(getattr(self, field) is None for field in self.model_fields_set):
            raise ValueError("策略组配置字段不能为 null")
        return self


class StrategyGroupSymbolResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    strategy_id: int
    contract: str
    leverage: Decimal
    base_margin_usdt: Decimal
    lifecycle_state: str
    replenishment_enabled: bool
    source_enabled: bool
    target_enabled: bool
    version: int
    removed_at: datetime | None = None

    @field_serializer("leverage", "base_margin_usdt")
    def serialize_decimal(self, value: Decimal) -> str:
        return f"{value:.8f}"


class StrategyGroupResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    removed_at: datetime | None = None
    api_connection_id: int
    cross_symbol_aggregate_enabled: bool
    config_version: int
    status: str
    version: int
    symbols: list[StrategyGroupSymbolResponse]
    replenishment_rules: list[ReplenishmentRuleSchema]
    take_profit_tiers: list[TakeProfitTierSchema]
