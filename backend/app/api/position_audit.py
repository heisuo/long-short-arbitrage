from __future__ import annotations

import base64
from datetime import datetime, timezone
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session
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
    PositionAuditSnapshot,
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
    LocalAuditPairResponse,
    LocalAuditSideResponse,
    PositionAuditHistoryResponse,
    PositionLayerResponse,
    CrossFirstOrderAggregateAuditResponse,
    CrossSymbolAggregateAuditResponse,
    PositionLayerRunResponse,
    PositionLayerSideResponse,
    PositionAuditSnapshotResponse,
)


router = APIRouter(prefix="/position-audit", tags=["position audit"])
_ACTIVE_RUN_STATUSES = ("starting", "running", "paused", "reconciling", "error")


def _plain(value: Decimal | None) -> str | None:
    if value is None:
        return None
    rendered = format(value, "f")
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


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
        target_layer_count=aggregate.target_active_layers,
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


@router.get("/latest", response_model=list[PositionAuditSnapshotResponse])
def latest_position_audits(
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[PositionAuditSnapshotResponse]:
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
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[PositionLayerRunResponse]:
    runs = list(
        db.execute(
            select(StrategyRun, StrategyConfig)
            .join(StrategyConfig, StrategyConfig.id == StrategyRun.strategy_id)
            .where(
                StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
                StrategyRun.desired_state == "running",
            )
            .order_by(StrategyConfig.id, StrategyRun.id)
        ).all()
    )
    result: list[PositionLayerRunResponse] = []
    for run, strategy in runs:
        group_row = db.execute(
            select(StrategyGroupSymbol, StrategyGroup)
            .join(StrategyGroup, StrategyGroup.id == StrategyGroupSymbol.group_id)
            .where(StrategyGroupSymbol.strategy_id == strategy.id)
        ).one_or_none()
        group_symbol = None if group_row is None else group_row[0]
        strategy_group = None if group_row is None else group_row[1]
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
                )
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
                cross_symbol_aggregates=_cross_symbol_aggregate_audit(
                    db, run=run, group_symbol=group_symbol
                ),
            )
        )
    return result


@router.get("/history", response_model=PositionAuditHistoryResponse)
def position_audit_history(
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
    query = select(PositionAuditSnapshot)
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
