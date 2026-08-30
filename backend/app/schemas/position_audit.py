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
    aggregation_mode: Literal[
        "same_direction", "same_contract_cross_side", "cross_contract"
    ] | None = None


class GroupTargetAuditResponse(BaseModel):
    contract: str
    side: Literal["long", "short"]
    current_price_depth: int = Field(ge=1, le=31)
    target_reference_quantity: str | None
    target_remaining_quantity: str | None
    refill_deficit: str | None
    refill_limit_price: str | None
    refill_order_status: str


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


class MarketEngineCandidateAuditResponse(BaseModel):
    candidate_id: str
    trigger_identity: str
    purpose: str
    side: Literal["buy", "sell"]
    quantity: str
    reduce_only: bool
    layer_no: int
    quote_sequence: int
    quote_received_at: datetime
    trigger_price: str
    bid: str
    ask: str
    interval_peak: str | None
    callback_price: str | None
    actual_layer: int | None
    share: str | None
    source_value: str | None
    target_reference_price: str | None
    quantity_before_rounding: str | None
    quantity_after_rounding: str | None
    batch_ids: list[str] = Field(default_factory=list)
    aggregate_kind: Literal["same_symbol", "cross_symbol"] | None
    aggregate_role: Literal["initiator", "opposite", "source", "target"] | None


class MarketEngineSideAuditResponse(BaseModel):
    side: Literal["long", "short"]
    dynamic_layer: int | None
    replenishment_armed: bool
    replenishment_peak: str | None
    replenishment_callback_price: str | None
    take_profit_tier: int | None
    take_profit_peak_rate: str
    take_profit_callback_price: str | None


class MarketEngineAggregateAuditResponse(BaseModel):
    kind: Literal["same_symbol", "cross_symbol"]
    aggregate_group_id: int
    source_contract: str
    source_side: Literal["long", "short"]
    target_contract: str
    target_side: Literal["long", "short"]
    current_rate: str | None
    dynamic_layer: int
    selection_share: str
    active_tier: int | None
    peak_rate: str
    trigger_rate: str | None
    callback_price: str | None


class MarketEngineAuditResponse(BaseModel):
    mode: Literal["shadow", "rust"]
    status: Literal["healthy", "shadow_mismatch", "failed", "stale", "not_ready"]
    healthy: bool
    promotion_eligible: bool | None
    engine_generation: str
    observed_at: datetime
    ws_generation: int
    subscriptions: list[str] = Field(default_factory=list)
    evaluation_mode: Literal["micro_batch", "event_driven"]
    market_event_count: int
    evaluation_count: int
    market_queue_depth: int
    market_queue_high_water: int
    market_queue_capacity: int
    queue_latency_us_p50: int
    queue_latency_us_p99: int
    queue_latency_us_max: int
    evaluation_duration_us_p50: int
    evaluation_duration_us_p99: int
    evaluation_duration_us_max: int
    last_evaluation_at: datetime | None
    last_evaluated_sequence: int | None
    execution_fence_open: bool
    last_batch_at: datetime | None
    last_batch_events: int
    last_batch_duration_us: int
    batch_events: int
    batch_duration_us_p50: int
    batch_duration_us_p99: int
    batch_duration_us_max: int
    buffer_depth: int
    buffer_high_water: int
    bid: str | None
    ask: str | None
    quote_received_at: datetime | None
    dynamic_layer: int | None
    trigger_zone: str | None
    peak: str | None
    pullback_price: str | None
    side_audits: list[MarketEngineSideAuditResponse] = Field(default_factory=list)
    aggregate_audits: list[MarketEngineAggregateAuditResponse] = Field(
        default_factory=list
    )
    cross_target_contract: str | None
    cross_selection_share: str | None
    cross_current_pnl_rate: str | None
    faults: list[str] = Field(default_factory=list)
    latest_candidate: MarketEngineCandidateAuditResponse | None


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
    engine: MarketEngineAuditResponse | None = None
    engine_mode: Literal["python", "shadow", "rust"] = "python"
    group_target: GroupTargetAuditResponse | None = None
