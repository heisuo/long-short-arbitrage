from __future__ import annotations

import base64
from datetime import datetime, timezone
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session
from app.domain.execution.ledger import plan_rounded_aggregate_exit
from app.domain.execution.types import VirtualBatchView
from app.models import (
    ExecutionCycleRuntime,
    PositionAuditSnapshot,
    SideCycle,
    StrategyConfig,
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
        cycles = list(
            db.scalars(
                select(SideCycle)
                .where(SideCycle.run_id == run.id)
                .order_by(SideCycle.side)
            ).all()
        )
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
