from pydantic import BaseModel


class AccountSummaryResponse(BaseModel):
    total: str
    available: str
    unrealized_pnl: str
    position_margin: str
    order_margin: str
    in_dual_mode: bool


class PositionResponse(BaseModel):
    symbol: str
    side: str
    size: str
    entry_price: str
    mark_price: str
    leverage: str
    margin: str
    unrealized_pnl: str
    liquidation_price: str | None


class ContractResponse(BaseModel):
    symbol: str
    status: str
    mark_price: str | None
    funding_rate: str | None
    quanto_multiplier: str
    order_size_min: str
    order_size_max: str | None
    order_size_step: str
    price_precision: int
    leverage_max: str
    synced_at: str


class ContractListResponse(BaseModel):
    items: list[ContractResponse]
    is_stale: bool
    synced_at: str | None


class ContractRefreshResponse(BaseModel):
    count: int
    synced_at: str
