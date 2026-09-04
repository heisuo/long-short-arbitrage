from __future__ import annotations

import base64
from datetime import datetime, timezone
from decimal import Decimal
import json

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from app.api.dependencies import get_app_settings, get_current_session, get_db_session
from app.core.config import Settings
from app.domain.execution.ledger import plan_rounded_aggregate_exit
from app.domain.execution.cross_aggregate import plan_cross_aggregate
from app.domain.execution.types import Side, VirtualBatchView
from app.models import (
    CrossAggregateAllocation,
    CrossAggregateGroup,
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
    CrossSymbolBatchAllocation,
    ExecutionCycleRuntime,
    ExecutionRunRuntime,
    GroupTargetSelection,
    ManagedOrder,
    PositionAuditSnapshot,
    AuditLog,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
    UserSession,
    VirtualBatch,
)
from app.schemas.position_audit import (
    GateAuditPairResponse,
    GateAuditSideResponse,
    GroupTargetAuditResponse,
    LocalAuditPairResponse,
    LocalAuditSideResponse,
    PositionAuditHistoryResponse,
    PositionLayerResponse,
    CrossFirstOrderAggregateAuditResponse,
    CrossSymbolAggregateAuditResponse,
    MarketEngineAuditResponse,
    MarketEngineAggregateAuditResponse,
    MarketEngineCandidateAuditResponse,
    MarketEngineSideAuditResponse,
    PositionLayerRunResponse,
    PositionLayerSideResponse,
    PositionAuditSnapshotResponse,
)


router = APIRouter(prefix="/position-audit", tags=["position audit"])
_ACTIVE_RUN_STATUSES = ("starting", "running", "paused", "reconciling", "error")
_ENGINE_FUTURE_TOLERANCE_SECONDS = 1.0


def _aggregation_mode(
    source_contract: str,
    source_side: str,
    target: GroupTargetAuditResponse | None,
) -> str | None:
    if target is None:
        return None
    if source_contract != target.contract:
        return "cross_contract"
    return (
        "same_direction"
        if source_side == target.side
        else "same_contract_cross_side"
    )


def _group_target_audit(
    db: Session, group_id: int | None
) -> GroupTargetAuditResponse | None:
    if group_id is None:
        return None
    selection = db.scalar(
        select(GroupTargetSelection).where(
            GroupTargetSelection.strategy_group_id == group_id
        )
    )
    if selection is None:
        return None
    symbol = db.get(StrategyGroupSymbol, selection.selected_symbol_id)
    if symbol is None or symbol.group_id != group_id:
        return GroupTargetAuditResponse(
            contract=selection.selected_contract,
            side=selection.selected_side,
            current_price_depth=selection.max_loss_layers,
            target_reference_quantity=None,
            target_remaining_quantity=None,
            refill_deficit=None,
            refill_limit_price=None,
            refill_order_status="target_unavailable",
        )
    run = db.scalar(
        select(StrategyRun)
        .where(
            StrategyRun.strategy_id == symbol.strategy_id,
            StrategyRun.contract == selection.selected_contract,
            StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
            StrategyRun.desired_state == "running",
        )
        .order_by(StrategyRun.id.desc())
        .limit(1)
    )
    cycle = (
        None
        if run is None
        else db.scalar(
            select(SideCycle)
            .where(
                SideCycle.run_id == run.id,
                SideCycle.side == selection.selected_side,
                SideCycle.status != "complete",
            )
            .order_by(SideCycle.cycle_no.desc(), SideCycle.id.desc())
            .limit(1)
        )
    )
    runtime = (
        None
        if cycle is None
        else db.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle.id
            )
        )
    )
    if (
        runtime is None
        or runtime.rolling_base_reference_version
        != selection.target_reference_version
        or runtime.rolling_base_batch_id is None
        or runtime.rolling_base_reference_quantity is None
        or runtime.rolling_base_reference_average_price is None
    ):
        return GroupTargetAuditResponse(
            contract=selection.selected_contract,
            side=selection.selected_side,
            current_price_depth=selection.max_loss_layers,
            target_reference_quantity=None,
            target_remaining_quantity=None,
            refill_deficit=None,
            refill_limit_price=None,
            refill_order_status="stale_reference",
        )
    base = db.get(VirtualBatch, runtime.rolling_base_batch_id)
    if base is None or base.side_cycle_id != cycle.id:
        return GroupTargetAuditResponse(
            contract=selection.selected_contract,
            side=selection.selected_side,
            current_price_depth=selection.max_loss_layers,
            target_reference_quantity=_plain(
                runtime.rolling_base_reference_quantity
            ),
            target_remaining_quantity=None,
            refill_deficit=None,
            refill_limit_price=_plain(
                runtime.rolling_base_reference_average_price
            ),
            refill_order_status="base_unavailable",
        )
    deficit = max(
        runtime.rolling_base_reference_quantity - base.remaining_quantity,
        Decimal("0"),
    )
    refill = (
        None
        if runtime.rolling_base_refill_order_id is None
        else db.get(ManagedOrder, runtime.rolling_base_refill_order_id)
    )
    if runtime.rolling_base_refill_order_id is not None and refill is None:
        refill_status = "order_unavailable"
    elif refill is not None:
        refill_status = refill.status
    elif base.remaining_quantity == 0:
        refill_status = "promoting"
    elif deficit > 0:
        refill_status = "pending_create"
    else:
        refill_status = "not_required"
    return GroupTargetAuditResponse(
        contract=selection.selected_contract,
        side=selection.selected_side,
        current_price_depth=selection.max_loss_layers,
        target_reference_quantity=_plain(
            runtime.rolling_base_reference_quantity
        ),
        target_remaining_quantity=_plain(base.remaining_quantity),
        refill_deficit=_plain(deficit),
        refill_limit_price=(
            _plain(runtime.rolling_base_reference_average_price)
            if deficit > 0
            else None
        ),
        refill_order_status=refill_status,
    )


def _plain(value: Decimal | None) -> str | None:
    if value is None:
        return None
    rendered = format(value, "f")
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


def _utc_datetime(value: object) -> datetime | None:
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        try:
            return datetime.fromtimestamp(value / 1_000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _audit_candidate(value: object) -> MarketEngineCandidateAuditResponse | None:
    if not isinstance(value, dict):
        return None
    evidence = value.get("calculation_evidence")
    aggregate = value.get("aggregate_plan")
    if not isinstance(evidence, dict) or aggregate is not None and not isinstance(
        aggregate, dict
    ):
        return None
    quote_received_at = _utc_datetime(value.get("quote_received_at"))
    if quote_received_at is None:
        return None
    required_strings = (
        "candidate_id",
        "trigger_identity",
        "purpose",
        "quantity",
    )
    required_evidence = ("trigger_price", "bid", "ask")
    if any(not isinstance(value.get(field), str) for field in required_strings) or any(
        not isinstance(evidence.get(field), str) for field in required_evidence
    ):
        return None
    batch_ids = evidence.get("batch_ids", [])
    if not isinstance(batch_ids, list) or any(
        not isinstance(item, str) for item in batch_ids
    ):
        return None
    try:
        return MarketEngineCandidateAuditResponse(
            candidate_id=value["candidate_id"],
            trigger_identity=value["trigger_identity"],
            purpose=value["purpose"],
            side=value.get("side"),
            quantity=value["quantity"],
            reduce_only=value.get("reduce_only"),
            layer_no=value.get("layer_no"),
            quote_sequence=value.get("quote_sequence"),
            quote_received_at=quote_received_at,
            trigger_price=evidence["trigger_price"],
            bid=evidence["bid"],
            ask=evidence["ask"],
            interval_peak=evidence.get("interval_peak"),
            callback_price=evidence.get("callback_price"),
            actual_layer=evidence.get("actual_layer"),
            share=evidence.get("share"),
            source_value=evidence.get("source_value"),
            target_reference_price=evidence.get("target_reference_price"),
            quantity_before_rounding=evidence.get("quantity_before_rounding"),
            quantity_after_rounding=evidence.get("quantity_after_rounding"),
            batch_ids=batch_ids,
            aggregate_kind=(None if aggregate is None else aggregate.get("kind")),
            aggregate_role=(None if aggregate is None else aggregate.get("role")),
        )
    except (TypeError, ValueError):
        return None


def _market_engine_audit(
    db: Session,
    *,
    group_id: int | None,
    contract: str,
    configured_mode: str,
    timeout_seconds: float,
    cross_aggregates: list[CrossSymbolAggregateAuditResponse],
) -> MarketEngineAuditResponse | None:
    if group_id is None or configured_mode not in {"shadow", "rust"}:
        return None
    checkpoint = db.scalar(
        select(AuditLog)
        .where(
            AuditLog.event_type == "market_engine.health_checkpoint",
            AuditLog.resource_type == "strategy_group",
            AuditLog.resource_id == str(group_id),
        )
        .order_by(AuditLog.id.desc())
        .limit(1)
    )
    if checkpoint is None:
        return None
    try:
        detail = json.loads(checkpoint.redacted_detail or "")
    except (TypeError, ValueError):
        return None
    if not isinstance(detail, dict) or detail.get("schema_version") != 1:
        return None
    mode = detail.get("mode")
    generation = detail.get("engine_generation")
    health = detail.get("health")
    observed_at = _utc_datetime(detail.get("health_observed_at"))
    if (
        mode != configured_mode
        or not isinstance(generation, str)
        or not generation
        or not isinstance(health, dict)
        or observed_at is None
    ):
        return None
    subscriptions = health.get("subscriptions")
    faults = health.get("faults")
    quotes = health.get("symbol_quotes")
    strategy_audits = health.get("strategy_audits")
    aggregate_audits = health.get("aggregate_audits")
    if (
        not isinstance(subscriptions, list)
        or any(not isinstance(item, str) for item in subscriptions)
        or not isinstance(faults, list)
        or any(not isinstance(item, str) for item in faults)
        or not isinstance(quotes, list)
        or not isinstance(strategy_audits, list)
        or not isinstance(aggregate_audits, list)
    ):
        return None
    quote = next(
        (
            item
            for item in quotes
            if isinstance(item, dict) and item.get("contract") == contract
        ),
        None,
    )
    bid = quote.get("bid") if isinstance(quote, dict) else None
    ask = quote.get("ask") if isinstance(quote, dict) else None
    quote_received_at = (
        _utc_datetime(quote.get("received_at")) if isinstance(quote, dict) else None
    )
    candidates = detail.get("candidates")
    candidate = _audit_candidate(
        candidates.get(contract) if isinstance(candidates, dict) else None
    )
    side_audits: list[MarketEngineSideAuditResponse] = []
    try:
        side_audits = [
            MarketEngineSideAuditResponse(
                side=item.get("side"),
                dynamic_layer=item.get("dynamic_layer"),
                replenishment_armed=item.get("replenishment_armed"),
                replenishment_peak=item.get("replenishment_peak"),
                replenishment_callback_price=item.get(
                    "replenishment_callback_price"
                ),
                take_profit_tier=item.get("take_profit_tier"),
                take_profit_peak_rate=item.get("take_profit_peak_rate"),
                take_profit_callback_price=item.get(
                    "take_profit_callback_price"
                ),
            )
            for item in strategy_audits
            if isinstance(item, dict) and item.get("contract") == contract
        ]
    except (TypeError, ValueError):
        return None
    current_aggregate_audits: list[MarketEngineAggregateAuditResponse] = []
    try:
        current_aggregate_audits = [
            MarketEngineAggregateAuditResponse(**item)
            for item in aggregate_audits
            if isinstance(item, dict)
            and contract in {item.get("source_contract"), item.get("target_contract")}
        ]
    except (TypeError, ValueError):
        return None
    promotion_eligible = None
    shadow_mismatch = False
    if mode == "shadow":
        summaries = db.scalars(
            select(AuditLog)
            .where(
                AuditLog.event_type == "market_engine.shadow_summary",
                AuditLog.resource_type == "strategy_group",
                AuditLog.resource_id == str(group_id),
            )
            .order_by(AuditLog.id.desc())
            .limit(100)
        ).all()
        for summary in summaries:
            try:
                summary_detail = json.loads(summary.redacted_detail or "")
            except (TypeError, ValueError):
                continue
            if (
                not isinstance(summary_detail, dict)
                or summary_detail.get("engine_generation") != generation
            ):
                continue
            eligible = summary_detail.get("promotion_eligible")
            if type(eligible) is bool:
                promotion_eligible = eligible
            shadow_mismatch = (
                isinstance(summary_detail.get("mismatched"), int)
                and summary_detail["mismatched"] > 0
            ) or promotion_eligible is False
            break
    health_age = (datetime.now(timezone.utc) - observed_at).total_seconds()
    stale = (
        health_age > timeout_seconds
        or health_age < -_ENGINE_FUTURE_TOLERANCE_SECONDS
    )
    ready = health.get("ready") is True
    if stale:
        status = "stale"
    elif faults and not ready:
        status = "failed"
    elif shadow_mismatch:
        status = "shadow_mismatch"
    elif not ready:
        status = "not_ready"
    else:
        status = "healthy"
    healthy = status == "healthy"
    if status != "healthy" and mode == "shadow" and status != "not_ready":
        promotion_eligible = False
    active_cross_ids = {
        item.group_id
        for item in cross_aggregates
        if item.status in {"tracking", "prepared", "submitting", "draining"}
    }
    active_cross = next(
        (
            item
            for item in current_aggregate_audits
            if item.kind == "cross_symbol"
            and item.aggregate_group_id in active_cross_ids
        ),
        None,
    )
    current_cross_pnl = (
        None if active_cross is None else active_cross.current_rate
    )
    cross_target_contract = (
        None if active_cross is None else active_cross.target_contract
    )
    cross_selection_share = (
        None if active_cross is None else active_cross.selection_share
    )
    primary_side = next(
        (item for item in side_audits if item.replenishment_armed),
        next(
            (item for item in side_audits if item.take_profit_tier is not None),
            max(
                side_audits,
                key=lambda item: (
                    -1 if item.dynamic_layer is None else item.dynamic_layer
                ),
                default=None,
            ),
        ),
    )
    if primary_side is None:
        trigger_zone = None
        peak = None
        pullback_price = None
        dynamic_layer = None
    elif primary_side.replenishment_armed:
        trigger_zone = "replenishment"
        peak = primary_side.replenishment_peak
        pullback_price = primary_side.replenishment_callback_price
        dynamic_layer = primary_side.dynamic_layer
    elif primary_side.take_profit_tier is not None:
        trigger_zone = "take_profit"
        peak = primary_side.take_profit_peak_rate
        pullback_price = primary_side.take_profit_callback_price
        dynamic_layer = primary_side.dynamic_layer
    else:
        trigger_zone = "waiting"
        peak = None
        pullback_price = None
        dynamic_layer = primary_side.dynamic_layer
    try:
        return MarketEngineAuditResponse(
            mode=mode,
            status=status,
            healthy=healthy,
            promotion_eligible=promotion_eligible,
            engine_generation=generation,
            observed_at=observed_at,
            ws_generation=health.get("ws_generation"),
            subscriptions=subscriptions,
            evaluation_mode=health.get("evaluation_mode"),
            market_event_count=health.get("market_event_count"),
            evaluation_count=health.get("evaluation_count"),
            market_queue_depth=health.get("market_queue_depth"),
            market_queue_high_water=health.get("market_queue_high_water"),
            market_queue_capacity=health.get("market_queue_capacity"),
            queue_latency_us_p50=health.get("queue_latency_us_p50"),
            queue_latency_us_p99=health.get("queue_latency_us_p99"),
            queue_latency_us_max=health.get("queue_latency_us_max"),
            evaluation_duration_us_p50=health.get(
                "evaluation_duration_us_p50"
            ),
            evaluation_duration_us_p99=health.get(
                "evaluation_duration_us_p99"
            ),
            evaluation_duration_us_max=health.get(
                "evaluation_duration_us_max"
            ),
            last_evaluation_at=_utc_datetime(
                health.get("last_evaluation_at")
            ),
            last_evaluated_sequence=health.get("last_evaluated_sequence"),
            execution_fence_open=health.get("execution_fence_open"),
            last_batch_at=(
                _utc_datetime(health.get("last_batch_at"))
            ),
            last_batch_events=health.get("last_batch_events"),
            last_batch_duration_us=health.get("last_batch_duration_us"),
            batch_events=health.get("batch_events"),
            batch_duration_us_p50=health.get("batch_duration_us_p50"),
            batch_duration_us_p99=health.get("batch_duration_us_p99"),
            batch_duration_us_max=health.get("batch_duration_us_max"),
            buffer_depth=health.get("buffer_depth"),
            buffer_high_water=health.get("buffer_high_water"),
            bid=bid if isinstance(bid, str) else None,
            ask=ask if isinstance(ask, str) else None,
            quote_received_at=quote_received_at,
            dynamic_layer=dynamic_layer,
            trigger_zone=trigger_zone,
            peak=peak,
            pullback_price=pullback_price,
            side_audits=side_audits,
            aggregate_audits=current_aggregate_audits,
            cross_target_contract=cross_target_contract,
            cross_selection_share=cross_selection_share,
            cross_current_pnl_rate=current_cross_pnl,
            faults=faults,
            latest_candidate=candidate,
        )
    except (TypeError, ValueError):
        return None


def _cross_symbol_aggregate_audit(
    db: Session,
    *,
    run: StrategyRun,
    group_symbol: StrategyGroupSymbol | None,
) -> list[CrossSymbolAggregateAuditResponse]:
    if group_symbol is None:
        return []
    cycle_ids = tuple(
        db.scalars(select(SideCycle.id).where(SideCycle.run_id == run.id)).all()
    )
    involved = or_(
        CrossSymbolAggregateGroup.source_run_id == run.id,
        CrossSymbolAggregateGroup.target_cycle_id.in_(cycle_ids or (-1,)),
    )
    active_statuses = ("tracking", "prepared", "submitting", "draining")
    aggregates = list(
        db.scalars(
            select(CrossSymbolAggregateGroup)
            .where(
                CrossSymbolAggregateGroup.strategy_group_id == group_symbol.group_id,
                involved,
                CrossSymbolAggregateGroup.status.in_(active_statuses),
            )
            .order_by(CrossSymbolAggregateGroup.id.desc())
        ).all()
    )
    if not aggregates:
        latest = db.scalar(
            select(CrossSymbolAggregateGroup)
            .where(
                CrossSymbolAggregateGroup.strategy_group_id == group_symbol.group_id,
                involved,
            )
            .order_by(CrossSymbolAggregateGroup.id.desc())
            .limit(1)
        )
        aggregates = [] if latest is None else [latest]
    return [
        _cross_symbol_aggregate_response(db, aggregate=aggregate)
        for aggregate in aggregates
    ]


def _cross_symbol_aggregate_response(
    db: Session,
    *,
    aggregate: CrossSymbolAggregateGroup,
) -> CrossSymbolAggregateAuditResponse:
    legs = {
        item.role: item
        for item in db.scalars(
            select(CrossSymbolAggregateLeg).where(
                CrossSymbolAggregateLeg.aggregate_group_id == aggregate.id
            )
        )
    }
    allocations = list(
        db.scalars(
            select(CrossSymbolBatchAllocation).where(
                CrossSymbolBatchAllocation.aggregate_group_id == aggregate.id
            )
        )
    )
    batches = {
        item.id: item
        for item in db.scalars(
            select(VirtualBatch).where(
                VirtualBatch.id.in_([item.batch_id for item in allocations])
            )
        )
    } if allocations else {}
    realized: Decimal | None = Decimal("0") if allocations else None
    for allocation in allocations:
        leg = next(
            (item for item in legs.values() if item.id == allocation.leg_id), None
        )
        batch = batches.get(allocation.batch_id)
        if leg is None or leg.average_fill_price is None or batch is None:
            realized = None
            break
        direction = Decimal("1") if leg.side == "long" else Decimal("-1")
        multiplier = (
            aggregate.source_contract_multiplier
            if leg.role == "source"
            else aggregate.target_contract_multiplier
        )
        realized += (
            direction
            * allocation.applied_quantity
            * multiplier
            * (leg.average_fill_price - batch.average_price)
        )
    realized_rate = (
        None
        if realized is None
        else realized / aggregate.source_notional_usdt * Decimal("100")
    )
    return CrossSymbolAggregateAuditResponse(
        group_id=aggregate.id,
        owner_contract=aggregate.source_contract,
        source_contract=aggregate.source_contract,
        source_side=aggregate.source_side,
        target_contract=aggregate.target_contract,
        target_side=aggregate.target_side,
        target_loss_layers=aggregate.target_loss_layers,
        target_layer_count=aggregate.target_loss_layers,
        selection_share=_plain(aggregate.selection_share),
        target_quantity=_plain(aggregate.target_quantity),
        projected_source_pnl_usdt=_plain(aggregate.source_projected_pnl_usdt),
        projected_target_pnl_usdt=_plain(aggregate.target_projected_pnl_usdt),
        projected_combined_pnl_usdt=_plain(aggregate.combined_projected_pnl_usdt),
        current_profit_rate=_plain(aggregate.current_profit_rate),
        peak_profit_rate=_plain(aggregate.peak_profit_rate),
        trigger_profit_rate=_plain(aggregate.trigger_profit_rate),
        active_tier=aggregate.active_tier,
        realized_combined_pnl_usdt=_plain(realized),
        realized_profit_rate=_plain(realized_rate),
        status=aggregate.status,
        version=aggregate.version,
    )


def _cross_aggregate_audit(
    db: Session,
    *,
    strategy: StrategyConfig,
    run_runtime: ExecutionRunRuntime | None,
    cycle: SideCycle,
    runtime: ExecutionCycleRuntime | None,
    cycles: list[SideCycle],
    batches: list[VirtualBatch],
    active_group: CrossAggregateGroup | None,
) -> CrossFirstOrderAggregateAuditResponse:
    opposite_side = "short" if cycle.side == "long" else "long"
    runtime_status = (
        "disabled"
        if run_runtime is None
        else run_runtime.cross_first_order_aggregate_status
    )
    common = {
        "configured_enabled": strategy.cross_first_order_aggregate_enabled,
        "runtime_status": runtime_status,
        "opposite_side": opposite_side,
    }
    if (
        not strategy.cross_first_order_aggregate_enabled
        and runtime_status != "draining"
        and active_group is None
    ):
        return CrossFirstOrderAggregateAuditResponse(
            display_status="disabled",
            opposite_layer_count=None,
            selection_share=None,
            reference_quantity=None,
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **common,
        )
    if run_runtime is None or runtime is None:
        return CrossFirstOrderAggregateAuditResponse(
            display_status="unavailable",
            opposite_layer_count=None,
            selection_share=None,
            reference_quantity=None,
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **common,
        )
    opposite_cycle = next(
        (item for item in cycles if item.side == opposite_side), None
    )
    opposite_runtime = (
        None
        if opposite_cycle is None
        else db.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == opposite_cycle.id
            )
        )
    )
    opposite_batches = (
        []
        if opposite_cycle is None
        else list(
            db.scalars(
                select(VirtualBatch)
                .where(
                    VirtualBatch.side_cycle_id == opposite_cycle.id,
                    VirtualBatch.remaining_quantity > Decimal("0"),
                )
                .order_by(VirtualBatch.sequence_no)
            )
        )
    )
    current_layer_count = max(len(batches) - 1, 0)
    opposite_layer_count = max(len(opposite_batches) - 1, 0)
    long_layer_count = (
        current_layer_count if cycle.side == "long" else opposite_layer_count
    )
    short_layer_count = (
        current_layer_count if cycle.side == "short" else opposite_layer_count
    )
    current_batch_count = len(batches)
    opposite_batch_count = len(opposite_batches)
    target_side = (
        cycle.side
        if current_batch_count > opposite_batch_count
        else opposite_side
        if opposite_batch_count > current_batch_count
        else None
    )
    target_batch_count = max(current_batch_count, opposite_batch_count)
    dynamic_counts = {
        "long_layer_count": long_layer_count,
        "short_layer_count": short_layer_count,
        "total_layer_count": (
            target_batch_count if target_side is not None else None
        ),
    }
    if active_group is not None:
        allocations = list(
            db.scalars(
                select(CrossAggregateAllocation).where(
                    CrossAggregateAllocation.group_id == active_group.id
                )
            )
        )
        allocated_batches = {
            item.id: item.side_cycle_id
            for item in db.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.id.in_(
                        [allocation.batch_id for allocation in allocations]
                    )
                )
            )
        } if allocations else {}
        initiator_total = sum(
            (
                item.planned_quantity
                for item in allocations
                if item.leg == "initiator"
            ),
            Decimal("0"),
        )
        opposite_total = sum(
            (
                item.planned_quantity
                for item in allocations
                if item.leg == "opposite"
            ),
            Decimal("0"),
        )
        allocations_valid = (
            initiator_total == active_group.initiator_quantity
            and opposite_total == active_group.aggregate_quantity
            and all(
                allocated_batches.get(item.batch_id)
                == (
                    active_group.initiator_cycle_id
                    if item.leg == "initiator"
                    else active_group.opposite_cycle_id
                )
                for item in allocations
            )
        )
        if not allocations_valid:
            return CrossFirstOrderAggregateAuditResponse(
                display_status="unavailable",
                opposite_layer_count=active_group.opposite_layer_count,
                selection_share=None,
                reference_quantity=None,
                aggregate_quantity=None,
                net_quantity=None,
                virtual_price=None,
                group_id=active_group.id,
                group_version=active_group.version,
                group_status=active_group.status,
                **dynamic_counts,
                **common,
            )
        return CrossFirstOrderAggregateAuditResponse(
            display_status=(
                "draining"
                if runtime_status == "draining"
                or active_group.status == "draining"
                else "active"
            ),
            opposite_layer_count=active_group.opposite_layer_count,
            selection_share=_plain(active_group.selection_share),
            reference_quantity=_plain(active_group.initiator_quantity),
            aggregate_quantity=_plain(active_group.aggregate_quantity),
            net_quantity=_plain(active_group.net_quantity),
            virtual_price=_plain(active_group.virtual_price),
            group_id=active_group.id,
            group_version=active_group.version,
            group_status=active_group.status,
            **{
                **dynamic_counts,
                "total_layer_count": active_group.total_layer_count,
            },
            **common,
        )
    if runtime_status == "draining":
        return CrossFirstOrderAggregateAuditResponse(
            display_status="draining",
            opposite_layer_count=None,
            selection_share=None,
            reference_quantity=_plain(
                runtime.rolling_base_reference_quantity
            ),
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **dynamic_counts,
            **common,
        )
    if target_side is None or target_batch_count < 2:
        return CrossFirstOrderAggregateAuditResponse(
            display_status="not_applicable",
            opposite_layer_count=(
                target_batch_count - 1 if target_side is not None else None
            ),
            selection_share=None,
            reference_quantity=_plain(
                runtime.rolling_base_reference_quantity
            ),
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **dynamic_counts,
            **common,
        )
    target_cycle = cycle if target_side == cycle.side else opposite_cycle
    target_runtime = runtime if target_side == cycle.side else opposite_runtime
    source_batches = batches if target_side != cycle.side else opposite_batches
    if cycle.side == target_side:
        return CrossFirstOrderAggregateAuditResponse(
            display_status="not_applicable",
            opposite_layer_count=target_batch_count - 1,
            selection_share=None,
            reference_quantity=_plain(
                runtime.rolling_base_reference_quantity
            ),
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **dynamic_counts,
            **common,
        )
    try:
        if (
            target_cycle is None
            or target_runtime is None
            or target_runtime.rolling_base_reference_quantity is None
            or target_runtime.rolling_base_reference_average_price is None
            or not source_batches
        ):
            raise ValueError("cross aggregate reference is incomplete")
        source_tail = source_batches[-1]
        plan = plan_cross_aggregate(
            initiator_side=Side(cycle.side),
            initiator_reference_quantity=source_tail.remaining_quantity,
            initiator_reference_price=source_tail.average_price,
            opposite_reference_quantity=(
                target_runtime.rolling_base_reference_quantity
            ),
            opposite_reference_price=(
                target_runtime.rolling_base_reference_average_price
            ),
            target_layer_count=target_batch_count,
            size_step=Decimal("1"),
        )
    except (TypeError, ValueError):
        return CrossFirstOrderAggregateAuditResponse(
            display_status="unavailable",
            opposite_layer_count=opposite_layer_count,
            selection_share=None,
            reference_quantity=_plain(
                runtime.rolling_base_reference_quantity
            ),
            aggregate_quantity=None,
            net_quantity=None,
            virtual_price=None,
            group_id=None,
            group_version=None,
            group_status=None,
            **dynamic_counts,
            **common,
        )
    return CrossFirstOrderAggregateAuditResponse(
        display_status="waiting",
        opposite_layer_count=opposite_layer_count,
        selection_share=_plain(plan.selection_share),
        reference_quantity=_plain(plan.initiator_quantity),
        aggregate_quantity=_plain(plan.aggregate_quantity),
        net_quantity=_plain(plan.net_quantity),
        virtual_price=_plain(plan.virtual_price),
        group_id=None,
        group_version=None,
        group_status=None,
        **dynamic_counts,
        **common,
    )


def _side(row: PositionAuditSnapshot, side: str) -> GateAuditSideResponse:
    return GateAuditSideResponse(
        size=_plain(getattr(row, f"gate_{side}_size")),
        entry_price=_plain(getattr(row, f"gate_{side}_entry_price")),
        mark_price=_plain(getattr(row, f"gate_{side}_mark_price")),
        margin=_plain(getattr(row, f"gate_{side}_margin")),
        unrealized_pnl=_plain(getattr(row, f"gate_{side}_unrealized_pnl")),
        liquidation_price=_plain(
            getattr(row, f"gate_{side}_liquidation_price")
        ),
        leverage=_plain(getattr(row, f"gate_{side}_leverage")),
    )


def _response(row: PositionAuditSnapshot) -> PositionAuditSnapshotResponse:
    gate = None
    if row.consistency_status != "unavailable":
        gate = GateAuditPairResponse(
            long=_side(row, "long"),
            short=_side(row, "short"),
        )
    return PositionAuditSnapshotResponse(
        id=row.id,
        run_id=row.run_id,
        strategy_id=row.strategy_id,
        environment=row.environment,
        settle=row.settle,
        contract=row.contract,
        observed_at=row.observed_at,
        reason=row.reason,
        consistency_status=row.consistency_status,
        safe_error_code=row.safe_error_code,
        gate=gate,
        local=LocalAuditPairResponse(
            long=LocalAuditSideResponse(
                size=_plain(row.local_long_size),
                average_price=_plain(row.local_long_average_price),
            ),
            short=LocalAuditSideResponse(
                size=_plain(row.local_short_size),
                average_price=_plain(row.local_short_average_price),
            ),
        ),
        open_ordinary_orders=row.open_ordinary_orders,
        open_condition_orders=row.open_condition_orders,
    )


def _encode_cursor(observed_at: datetime, row_id: int) -> str:
    normalized = observed_at.astimezone(timezone.utc).isoformat(timespec="microseconds")
    payload = f"{normalized}|{row_id}".encode("ascii")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, int]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(
            padded.encode("ascii"), altchars=b"-_", validate=True
        ).decode("ascii")
        timestamp, raw_id = raw.rsplit("|", 1)
        observed_at = datetime.fromisoformat(timestamp)
        row_id = int(raw_id)
        if observed_at.tzinfo is None or row_id < 1:
            raise ValueError
        observed_at = observed_at.astimezone(timezone.utc)
        if _encode_cursor(observed_at, row_id) != cursor:
            raise ValueError
        return observed_at, row_id
    except (UnicodeError, ValueError) as error:
        raise HTTPException(status_code=422, detail="仓位审计游标无效") from error


def _group_strategy_scope(db: Session, group_id: int | None, ungrouped: bool):
    if ungrouped:
        if group_id is not None:
            raise HTTPException(status_code=422, detail="策略组和未分组筛选不能同时使用")
        return select(StrategyConfig.id).where(StrategyConfig.id.notin_(select(StrategyGroupSymbol.strategy_id)))
    if group_id is None:
        return None
    if db.get(StrategyGroup, group_id) is None:
        raise HTTPException(status_code=404, detail="策略组不存在")
    # Keep archived membership: historical fills must remain in their original group.
    return select(StrategyGroupSymbol.strategy_id).where(StrategyGroupSymbol.group_id == group_id)


@router.get("/latest", response_model=list[PositionAuditSnapshotResponse])
def latest_position_audits(
    group_id: int | None = Query(default=None, ge=1),
    ungrouped: bool = False,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[PositionAuditSnapshotResponse]:
    scope = _group_strategy_scope(db, group_id, ungrouped)
    ranked = (
        select(
            PositionAuditSnapshot.id.label("snapshot_id"),
            func.row_number()
            .over(
                partition_by=(
                    PositionAuditSnapshot.run_id,
                    PositionAuditSnapshot.contract,
                ),
                order_by=(
                    PositionAuditSnapshot.observed_at.desc(),
                    PositionAuditSnapshot.id.desc(),
                ),
            )
            .label("rank_no"),
        )
        .join(StrategyRun, StrategyRun.id == PositionAuditSnapshot.run_id)
        .where(
            StrategyRun.desired_state == "running",
            StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
            True if scope is None else StrategyRun.strategy_id.in_(scope),
        )
        .subquery()
    )
    rows = db.scalars(
        select(PositionAuditSnapshot)
        .join(ranked, ranked.c.snapshot_id == PositionAuditSnapshot.id)
        .where(ranked.c.rank_no == 1)
        .order_by(PositionAuditSnapshot.contract, PositionAuditSnapshot.run_id)
        .limit(1000)
    ).all()
    return [_response(row) for row in rows]


@router.get("/layers", response_model=list[PositionLayerRunResponse])
def current_position_layers(
    group_id: int | None = Query(default=None, ge=1),
    ungrouped: bool = False,
    _current: UserSession = Depends(get_current_session),
    settings: Settings = Depends(get_app_settings),
    db: Session = Depends(get_db_session),
) -> list[PositionLayerRunResponse]:
    scope = _group_strategy_scope(db, group_id, ungrouped)
    runs = list(
        db.execute(
            select(StrategyRun, StrategyConfig)
            .join(StrategyConfig, StrategyConfig.id == StrategyRun.strategy_id)
            .where(
                StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
                StrategyRun.desired_state == "running",
                True if scope is None else StrategyRun.strategy_id.in_(scope),
            )
            .order_by(StrategyConfig.id, StrategyRun.id)
        ).all()
    )
    result: list[PositionLayerRunResponse] = []
    group_targets: dict[int, GroupTargetAuditResponse | None] = {}
    for run, strategy in runs:
        group_row = db.execute(
            select(StrategyGroupSymbol, StrategyGroup)
            .join(StrategyGroup, StrategyGroup.id == StrategyGroupSymbol.group_id)
            .where(StrategyGroupSymbol.strategy_id == strategy.id)
        ).one_or_none()
        group_symbol = None if group_row is None else group_row[0]
        strategy_group = None if group_row is None else group_row[1]
        group_target = None
        if strategy_group is not None:
            if strategy_group.id not in group_targets:
                group_targets[strategy_group.id] = _group_target_audit(
                    db, strategy_group.id
                )
            group_target = group_targets[strategy_group.id]
        cycles = list(
            db.scalars(
                select(SideCycle)
                .where(SideCycle.run_id == run.id)
                .order_by(SideCycle.side)
            ).all()
        )
        run_runtime = db.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run.id
            )
        )
        active_groups = {}
        for item in db.scalars(
            select(CrossAggregateGroup).where(
                CrossAggregateGroup.run_id == run.id,
                CrossAggregateGroup.status.in_(
                    ("planned", "prepared", "active", "draining")
                ),
            )
        ):
            active_groups[item.initiator_cycle_id] = item
            active_groups[item.opposite_cycle_id] = item
        sides: list[PositionLayerSideResponse] = []
        for cycle in cycles:
            batches = list(
                db.scalars(
                    select(VirtualBatch)
                    .where(
                        VirtualBatch.side_cycle_id == cycle.id,
                        VirtualBatch.remaining_quantity > Decimal("0"),
                    )
                    .order_by(VirtualBatch.sequence_no)
                ).all()
            )
            runtime = db.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == cycle.id
                )
            )
            cross_audit = _cross_aggregate_audit(
                db,
                strategy=strategy,
                run_runtime=run_runtime,
                cycle=cycle,
                runtime=runtime,
                cycles=cycles,
                batches=batches,
                active_group=active_groups.get(cycle.id),
            )
            views = tuple(
                VirtualBatchView(
                    id=item.id,
                    sequence_no=item.sequence_no,
                    original_quantity=item.original_quantity,
                    remaining_quantity=item.remaining_quantity,
                    average_price=item.average_price,
                )
                for item in batches
            )
            virtual_aggregates: dict[int, tuple[str | None, str | None]] = {}
            if (
                runtime is not None
                and runtime.rolling_base_batch_id is not None
                and runtime.rolling_base_reference_quantity is not None
            ):
                for index in range(1, len(views)):
                    try:
                        aggregate = plan_rounded_aggregate_exit(
                            views[: index + 1],
                            tail_layer=index,
                            rolling_base_batch_id=runtime.rolling_base_batch_id,
                            base_reference_quantity=(
                                runtime.rolling_base_reference_quantity
                            ),
                            size_step=Decimal("1"),
                        )
                    except (TypeError, ValueError):
                        continue
                    virtual_aggregates[views[index].id] = (
                        _plain(aggregate.virtual_average_price),
                        _plain(aggregate.planned_base_quantity),
                    )
            base_id = batches[0].id if batches else None
            tail_id = batches[-1].id if batches else None
            if (
                active_groups.get(cycle.id) is not None
                and active_groups[cycle.id].initiator_cycle_id == cycle.id
            ):
                cross_audit_batch_id = tail_id
            elif cross_audit.display_status == "waiting":
                cross_audit_batch_id = tail_id
            else:
                cross_audit_batch_id = base_id
            layers = []
            for item in batches:
                if item.id == base_id == tail_id:
                    role = "base_tail"
                elif item.id == base_id:
                    role = "base"
                elif item.id == tail_id:
                    role = "tail"
                else:
                    role = "middle"
                virtual_average, virtual_base = virtual_aggregates.get(
                    item.id, (None, None)
                )
                layers.append(
                    PositionLayerResponse(
                        batch_id=item.id,
                        sequence_no=item.sequence_no,
                        layer_no=item.layer_no,
                        role=role,
                        original_quantity=_plain(item.original_quantity),
                        remaining_quantity=_plain(item.remaining_quantity),
                        average_price=_plain(item.average_price),
                        virtual_aggregate_average_price=virtual_average,
                        virtual_aggregate_base_quantity=virtual_base,
                        cross_first_order_aggregate=(
                            cross_audit
                            if item.id == cross_audit_batch_id
                            else None
                        ),
                        opened_at=item.opened_at,
                    )
                )
            sides.append(
                PositionLayerSideResponse(
                    side=cycle.side,
                    total_remaining=_plain(
                        sum(
                            (item.remaining_quantity for item in batches),
                            Decimal("0"),
                        )
                    ),
                    layers=layers,
                    aggregation_mode=_aggregation_mode(
                        run.contract, cycle.side, group_target
                    ),
                )
            )
        cross_symbol_aggregates = _cross_symbol_aggregate_audit(
            db, run=run, group_symbol=group_symbol
        )
        result.append(
            PositionLayerRunResponse(
                strategy_id=strategy.id,
                strategy_name=strategy.name,
                run_id=run.id,
                contract=run.contract,
                run_status=run.status,
                updated_at=max(
                    [run.updated_at, *(item.updated_at for item in cycles)]
                ),
                sides=sides,
                strategy_group_id=(
                    None if strategy_group is None else strategy_group.id
                ),
                strategy_group_name=(
                    None if strategy_group is None else strategy_group.name
                ),
                cross_symbol_aggregates=cross_symbol_aggregates,
                engine=_market_engine_audit(
                    db,
                    group_id=(None if strategy_group is None else strategy_group.id),
                    contract=run.contract,
                    configured_mode=settings.market_engine_mode,
                    timeout_seconds=settings.market_engine_health_timeout_seconds,
                    cross_aggregates=cross_symbol_aggregates,
                ),
                engine_mode=settings.market_engine_mode,
                group_target=group_target,
            )
        )
    return result


@router.get("/history", response_model=PositionAuditHistoryResponse)
def position_audit_history(
    group_id: int | None = Query(default=None, ge=1),
    ungrouped: bool = False,
    contract: str | None = Query(default=None, pattern=r"^[A-Z0-9]{2,21}_[A-Z0-9]{2,20}$"),
    run_id: int | None = Query(default=None, ge=1),
    consistency_status: str | None = Query(
        default=None, pattern="^(matched|mismatch|unavailable)$"
    ),
    cursor: str | None = Query(default=None, min_length=8, max_length=160),
    limit: int = Query(default=50, ge=1, le=100),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> PositionAuditHistoryResponse:
    scope = _group_strategy_scope(db, group_id, ungrouped)
    query = select(PositionAuditSnapshot)
    if scope is not None:
        query = query.where(PositionAuditSnapshot.strategy_id.in_(scope))
    if contract is not None:
        query = query.where(PositionAuditSnapshot.contract == contract)
    if run_id is not None:
        query = query.where(PositionAuditSnapshot.run_id == run_id)
    if consistency_status is not None:
        query = query.where(
            PositionAuditSnapshot.consistency_status == consistency_status
        )
    if cursor is not None:
        observed_at, row_id = _decode_cursor(cursor)
        query = query.where(
            or_(
                PositionAuditSnapshot.observed_at < observed_at,
                and_(
                    PositionAuditSnapshot.observed_at == observed_at,
                    PositionAuditSnapshot.id < row_id,
                ),
            )
        )
    rows = list(
        db.scalars(
            query.order_by(
                PositionAuditSnapshot.observed_at.desc(),
                PositionAuditSnapshot.id.desc(),
            ).limit(limit + 1)
        ).all()
    )
    has_more = len(rows) > limit
    page = rows[:limit]
    next_cursor = (
        _encode_cursor(page[-1].observed_at, page[-1].id)
        if has_more and page
        else None
    )
    return PositionAuditHistoryResponse(
        items=[_response(row) for row in page],
        next_cursor=next_cursor,
    )
