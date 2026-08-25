from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class GateAuditSideResponse(BaseModel):
    size: str
    entry_price: str | None
    mark_price: str | None
    margin: str | None
    unrealized_pnl: str | None
    liquidation_price: str | None
    leverage: str | None


class GateAuditPairResponse(BaseModel):
    long: GateAuditSideResponse
    short: GateAuditSideResponse


class LocalAuditSideResponse(BaseModel):
    size: str
    average_price: str | None


class LocalAuditPairResponse(BaseModel):
    long: LocalAuditSideResponse
    short: LocalAuditSideResponse


class PositionAuditSnapshotResponse(BaseModel):
    id: int
    run_id: int
    strategy_id: int
    environment: Literal["testnet", "live"]
    settle: str
    contract: str
    observed_at: datetime
    reason: str
    consistency_status: Literal["matched", "mismatch", "unavailable"]
    safe_error_code: str | None
    gate: GateAuditPairResponse | None
    local: LocalAuditPairResponse
    open_ordinary_orders: int
    open_condition_orders: int


class PositionAuditHistoryResponse(BaseModel):
    items: list[PositionAuditSnapshotResponse]
    next_cursor: str | None


class PositionLayerResponse(BaseModel):
    batch_id: int
    sequence_no: int
    layer_no: int
    role: Literal["base", "tail", "base_tail", "middle"]
    original_quantity: str
    remaining_quantity: str
    average_price: str
    virtual_aggregate_average_price: str | None
    virtual_aggregate_base_quantity: str | None
    cross_first_order_aggregate: "CrossFirstOrderAggregateAuditResponse | None"
    opened_at: datetime


class CrossFirstOrderAggregateAuditResponse(BaseModel):
    display_status: Literal[
        "disabled", "waiting", "not_applicable", "active", "draining", "unavailable"
    ]
    configured_enabled: bool
    runtime_status: Literal[
        "disabled", "enabled_waiting_cycle", "enabled", "draining"
    ]
    opposite_side: Literal["long", "short"]
    opposite_layer_count: int | None
    long_layer_count: int | None = None
    short_layer_count: int | None = None
    total_layer_count: int | None = None
    selection_share: str | None
    reference_quantity: str | None
    aggregate_quantity: str | None
    net_quantity: str | None
    virtual_price: str | None
    group_id: int | None
    group_version: int | None
    group_status: str | None


class PositionLayerSideResponse(BaseModel):
    side: Literal["long", "short"]
    total_remaining: str
    layers: list[PositionLayerResponse]


class CrossSymbolAggregateAuditResponse(BaseModel):
    group_id: int
    owner_contract: str
    source_contract: str
    source_side: Literal["long", "short"]
    target_contract: str
    target_side: Literal["long", "short"]
    target_loss_layers: int
    target_layer_count: int
    selection_share: str
    target_quantity: str
    projected_source_pnl_usdt: str
    projected_target_pnl_usdt: str
    projected_combined_pnl_usdt: str
    current_profit_rate: str
    peak_profit_rate: str
    trigger_profit_rate: str | None
    active_tier: int | None
    realized_combined_pnl_usdt: str | None
    realized_profit_rate: str | None
    status: str
    version: int


class PositionLayerRunResponse(BaseModel):
    strategy_id: int
    strategy_name: str
    run_id: int
    contract: str
    run_status: str
    updated_at: datetime
    sides: list[PositionLayerSideResponse]
    strategy_group_id: int | None = None
    strategy_group_name: str | None = None
    cross_symbol_aggregates: list[CrossSymbolAggregateAuditResponse] = Field(
        default_factory=list
    )
