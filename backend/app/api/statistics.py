from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.dependencies import get_current_session, get_db_session
from app.models import (
    ApiConnection,
    ContractCache,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
    CrossSymbolBatchAllocation,
    CrossSymbolLegFill,
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyRun,
    UserSession,
    VirtualBatch,
)
from app.services.arbitrage_statistics import (
    calculate_cross_aggregate_exit,
    calculate_cross_symbol_aggregate_legs,
    calculate_realized_exit,
    calculate_realized_exit_lots,
)


router = APIRouter(prefix="/statistics", tags=["strategy statistics"])

BEIJING = ZoneInfo("Asia/Shanghai")
ARBITRAGE_RANGES = {"7d": 7, "1m": 30, "6m": 180, "1y": 365}


@dataclass(frozen=True)
class _ArbitrageEvent:
    completed_at: datetime
    gross_pnl: Decimal
    fees: Decimal

    @property
    def net_pnl(self) -> Decimal:
        return self.gross_pnl + self.fees


@dataclass(frozen=True)
class _CrossSymbolEvidence:
    event: _ArbitrageEvent
    source_event: _ArbitrageEvent
    target_event: _ArbitrageEvent
    managed_order_ids: frozenset[int]


def _plain(value: Decimal) -> str:
    rendered = format(value, "f")
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


def _cutoff(period: str) -> datetime | None:
    if period != "today":
        return None
    local_now = datetime.now(BEIJING)
    return local_now.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(
        timezone.utc
    )


def _strategies(db: Session, connection_id: int | None) -> list[StrategyConfig]:
    query = select(StrategyConfig)
    if connection_id is not None:
        if db.get(ApiConnection, connection_id) is None:
            raise HTTPException(status_code=404, detail="API 连接不存在")
        query = query.where(StrategyConfig.api_connection_id == connection_id)
    return list(db.scalars(query.order_by(StrategyConfig.id)).all())


def _batch_price(
    db: Session,
    *,
    order: ManagedOrder,
    batch_id: object,
) -> Decimal:
    if type(batch_id) is not int:
        raise ValueError("aggregate receipt batch id is invalid")
    batch = db.get(VirtualBatch, batch_id)
    if batch is None or batch.side_cycle_id != order.side_cycle_id:
        raise ValueError("aggregate receipt batch is unavailable")
    return batch.average_price


def _receipt_price(
    db: Session,
    *,
    order: ManagedOrder,
    payload: dict,
    price_key: str,
    batch_id: object,
) -> Decimal:
    embedded = payload.get(price_key)
    if embedded is not None:
        return Decimal(embedded)
    return _batch_price(db, order=order, batch_id=batch_id)


def _executable_receipt_basis(
    db: Session,
    *,
    order: ManagedOrder,
    payload: dict,
) -> tuple[Decimal, Decimal, tuple[tuple[Decimal, Decimal], ...]]:
    mode = payload.get("mode", "aggregate")
    if mode == "single_batch":
        quantity = Decimal(payload["quantity"])
        average_price = Decimal(payload["average_price"])
        if quantity <= 0 or average_price <= 0:
            raise ValueError("single-batch receipt basis is invalid")
        return quantity, average_price, ()
    if mode not in {"aggregate", "tail_only"}:
        raise ValueError("aggregate receipt mode is invalid")

    tail_quantity = Decimal(payload["tail_quantity"])
    tail_average_price = _receipt_price(
        db,
        order=order,
        payload=payload,
        price_key="tail_average_price",
        batch_id=payload.get("tail_batch_id"),
    )
    allocations = payload["base_allocations"]
    if not isinstance(allocations, list):
        raise ValueError("aggregate receipt allocations are invalid")
    base_lots = []
    for allocation in allocations:
        if not isinstance(allocation, dict):
            raise ValueError("aggregate receipt allocation is invalid")
        quantity = Decimal(allocation["quantity"])
        price = _receipt_price(
            db,
            order=order,
            payload=allocation,
            price_key="average_price",
            batch_id=allocation.get("batch_id"),
        )
        if quantity <= 0 or price <= 0:
            raise ValueError("aggregate receipt allocation basis is invalid")
        base_lots.append((quantity, price))
    if mode == "tail_only" and base_lots:
        raise ValueError("tail-only receipt cannot contain base allocations")
    actual_base_quantity = Decimal(payload["actual_base_quantity"])
    if (
        tail_quantity <= 0
        or tail_average_price <= 0
        or actual_base_quantity < 0
        or sum((quantity for quantity, _price in base_lots), Decimal("0"))
        != actual_base_quantity
    ):
        raise ValueError("aggregate receipt quantities are inconsistent")
    return tail_quantity, tail_average_price, tuple(base_lots)


def _today_in_beijing() -> date:
    return datetime.now(BEIJING).date()


def _aware_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _realized_order_event(
    db: Session,
    *,
    order: ManagedOrder,
    receipt: ExecutionIntent,
    fills: tuple[ExecutionFill, ...],
    multiplier: Decimal,
) -> _ArbitrageEvent:
    payload = json.loads(receipt.payload_json)
    if (
        receipt.kind == "allocate_executable_batch_exit"
        and (payload.get("version") == 3 or payload.get("mode") == "single_batch")
    ):
        tail_quantity, tail_average_price, base_lots = _executable_receipt_basis(
            db,
            order=order,
            payload=payload,
        )
        realized = calculate_realized_exit_lots(
            side=order.side,
            multiplier=multiplier,
            fills=tuple((item.quantity, item.price, item.fee) for item in fills),
            tail_quantity=tail_quantity,
            tail_average_price=tail_average_price,
            base_lots=base_lots,
        )
    else:
        if receipt.kind == "allocate_executable_batch_exit":
            tail_quantity = Decimal(payload["tail_quantity"])
            base_quantity = Decimal(payload["base_quantity"])
        else:
            tail_quantity = Decimal(payload["tail_authorized_quantity"])
            base_quantity = Decimal(payload["base_authorized_quantity"])
        realized = calculate_realized_exit(
            side=order.side,
            multiplier=multiplier,
            fills=tuple((item.quantity, item.price, item.fee) for item in fills),
            tail_quantity=tail_quantity,
            tail_average_price=Decimal(payload["tail_average_price"]),
            base_quantity=base_quantity,
            base_average_price=Decimal(payload["base_average_price"]),
        )
    return _ArbitrageEvent(
        completed_at=max(_aware_utc(item.occurred_at) for item in fills),
        gross_pnl=realized.gross_pnl,
        fees=realized.fees,
    )


def _realized_cross_event(
    *,
    group: CrossAggregateGroup,
    multiplier: Decimal,
    group_orders: tuple[ManagedOrder, ...],
    fills_by_order: dict[int, tuple[ExecutionFill, ...]],
    allocations: tuple[CrossAggregateAllocation, ...],
    batch_by_id: dict[int, VirtualBatch],
) -> _ArbitrageEvent:
    orders_by_leg = {item.cross_aggregate_leg: item for item in group_orders}
    if set(orders_by_leg) != {"initiator", "opposite"} or len(group_orders) != 2:
        raise ValueError("cross aggregate orders are incomplete")
    all_fills: dict[str, tuple[ExecutionFill, ...]] = {}
    for leg, order in orders_by_leg.items():
        leg_fills = fills_by_order.get(order.id, ())
        if not leg_fills:
            raise ValueError("cross aggregate fills are incomplete")
        all_fills[leg] = leg_fills
    lots: dict[str, list[tuple[Decimal, Decimal]]] = {
        "initiator": [],
        "opposite": [],
    }
    for allocation in allocations:
        batch = batch_by_id.get(allocation.batch_id)
        if batch is None or allocation.leg not in lots:
            raise ValueError("cross aggregate allocation is unavailable")
        lots[allocation.leg].append((allocation.planned_quantity, batch.average_price))
    realized = calculate_cross_aggregate_exit(
        initiator_side=group.initiator_side,
        multiplier=multiplier,
        initiator_fills=tuple(
            (item.quantity, item.price, item.fee)
            for item in all_fills["initiator"]
        ),
        opposite_fills=tuple(
            (item.quantity, item.price, item.fee)
            for item in all_fills["opposite"]
        ),
        initiator_lots=tuple(lots["initiator"]),
        opposite_lots=tuple(lots["opposite"]),
    )
    return _ArbitrageEvent(
        completed_at=max(
            _aware_utc(item.occurred_at)
            for leg_fills in all_fills.values()
            for item in leg_fills
        ),
        gross_pnl=realized.gross_pnl,
        fees=realized.fees,
    )


def _realized_cross_symbol_event(
    db: Session,
    *,
    group: CrossSymbolAggregateGroup,
) -> _CrossSymbolEvidence:
    """Prove both unlike-contract legs from durable leg and Gate fill evidence."""

    legs = list(
        db.scalars(
            select(CrossSymbolAggregateLeg)
            .where(CrossSymbolAggregateLeg.aggregate_group_id == group.id)
            .order_by(CrossSymbolAggregateLeg.id)
        ).all()
    )
    legs_by_role = {item.role: item for item in legs}
    if set(legs_by_role) != {"source", "target"} or len(legs) != 2:
        raise ValueError("cross-symbol aggregate legs are incomplete")
    source_run = db.get(StrategyRun, group.source_run_id)
    if source_run is None:
        raise ValueError("cross-symbol source run is unavailable")

    fills_by_role: dict[str, tuple[tuple[Decimal, Decimal, Decimal], ...]] = {}
    lots_by_role: dict[str, tuple[tuple[Decimal, Decimal], ...]] = {}
    completed_at: datetime | None = None
    managed_order_ids: set[int] = set()
    for role, leg in legs_by_role.items():
        if leg.status != "filled" or leg.filled_quantity != leg.planned_quantity:
            raise ValueError("cross-symbol aggregate leg is not complete")
        leg_fills = list(
            db.scalars(
                select(CrossSymbolLegFill)
                .where(CrossSymbolLegFill.leg_id == leg.id)
                .order_by(CrossSymbolLegFill.id)
            ).all()
        )
        if not leg_fills:
            raise ValueError("cross-symbol aggregate fills are missing")
        resolved: list[tuple[Decimal, Decimal, Decimal]] = []
        for leg_fill in leg_fills:
            matches = list(
                db.execute(
                    select(ExecutionFill, ManagedOrder)
                    .join(
                        ManagedOrder,
                        ManagedOrder.id == ExecutionFill.managed_order_id,
                    )
                    .where(
                        ExecutionFill.gate_trade_id == leg_fill.fill_id,
                        ManagedOrder.source_namespace == source_run.source_namespace,
                    )
                ).all()
            )
            if len(matches) != 1:
                raise ValueError("cross-symbol Gate fill evidence is ambiguous")
            execution_fill, managed_order = matches[0]
            if (
                execution_fill.quantity != leg_fill.quantity
                or execution_fill.price != leg_fill.price
                or not managed_order.reduce_only
                or managed_order.client_tag[: len(leg.client_tag)] != leg.client_tag
            ):
                raise ValueError("cross-symbol Gate fill evidence conflicts")
            resolved.append(
                (execution_fill.quantity, execution_fill.price, execution_fill.fee)
            )
            managed_order_ids.add(managed_order.id)
            occurred_at = _aware_utc(execution_fill.occurred_at)
            completed_at = (
                occurred_at if completed_at is None else max(completed_at, occurred_at)
            )
        fills_by_role[role] = tuple(resolved)
        allocation_rows = list(
            db.execute(
                select(CrossSymbolBatchAllocation, VirtualBatch)
                .join(
                    VirtualBatch,
                    VirtualBatch.id == CrossSymbolBatchAllocation.batch_id,
                )
                .where(CrossSymbolBatchAllocation.leg_id == leg.id)
                .order_by(VirtualBatch.sequence_no, VirtualBatch.id)
            ).all()
        )
        lots = tuple(
            (allocation.applied_quantity, batch.average_price)
            for allocation, batch in allocation_rows
        )
        if (
            not lots
            or sum((quantity for quantity, _price in lots), Decimal("0"))
            != leg.planned_quantity
        ):
            raise ValueError("cross-symbol allocation evidence is incomplete")
        lots_by_role[role] = lots

    realized = calculate_cross_symbol_aggregate_legs(
        source_side=group.source_side,
        target_side=group.target_side,
        source_multiplier=group.source_contract_multiplier,
        target_multiplier=group.target_contract_multiplier,
        source_fills=fills_by_role["source"],
        target_fills=fills_by_role["target"],
        source_lots=lots_by_role["source"],
        target_lots=lots_by_role["target"],
    )
    if completed_at is None:
        raise ValueError("cross-symbol completion time is unavailable")
    return _CrossSymbolEvidence(
        event=_ArbitrageEvent(
            completed_at=completed_at,
            gross_pnl=realized.combined.gross_pnl,
            fees=realized.combined.fees,
        ),
        source_event=_ArbitrageEvent(
            completed_at=completed_at,
            gross_pnl=realized.source.gross_pnl,
            fees=realized.source.fees,
        ),
        target_event=_ArbitrageEvent(
            completed_at=completed_at,
            gross_pnl=realized.target.gross_pnl,
            fees=realized.target.fees,
        ),
        managed_order_ids=frozenset(managed_order_ids),
    )


def _all_realized_arbitrage_events(
    db: Session,
    *,
    run_by_id: dict[int, StrategyRun],
) -> tuple[list[_ArbitrageEvent], bool]:
    if not run_by_id:
        return [], True
    calculation_complete = True
    orders = list(
        db.scalars(
            select(ManagedOrder).where(
                ManagedOrder.run_id.in_(tuple(run_by_id)),
                ManagedOrder.purpose == "take_profit",
                ManagedOrder.status == "filled",
            )
        ).all()
    )
    order_by_id = {item.id: item for item in orders}
    cross_groups = list(
        db.scalars(
            select(CrossAggregateGroup).where(
                CrossAggregateGroup.run_id.in_(tuple(run_by_id)),
                CrossAggregateGroup.status == "completed",
            )
        ).all()
    )
    cross_orders_by_group: dict[int, list[ManagedOrder]] = defaultdict(list)
    cross_fills_by_order: dict[int, list[ExecutionFill]] = defaultdict(list)
    cross_allocations_by_group: dict[int, list[CrossAggregateAllocation]] = defaultdict(list)
    cross_batch_by_id: dict[int, VirtualBatch] = {}
    if cross_groups:
        group_ids = tuple(item.id for item in cross_groups)
        cross_orders = list(
            db.scalars(
                select(ManagedOrder)
                .where(
                    ManagedOrder.cross_aggregate_group_id.in_(group_ids),
                    ManagedOrder.purpose == "cross_take_profit",
                    ManagedOrder.status == "filled",
                )
                .order_by(ManagedOrder.id)
            ).all()
        )
        for order in cross_orders:
            cross_orders_by_group[order.cross_aggregate_group_id].append(order)
        if cross_orders:
            for fill in db.scalars(
                select(ExecutionFill)
                .where(
                    ExecutionFill.managed_order_id.in_(
                        tuple(item.id for item in cross_orders)
                    )
                )
                .order_by(ExecutionFill.occurred_at, ExecutionFill.id)
            ).all():
                cross_fills_by_order[fill.managed_order_id].append(fill)
        allocations = list(
            db.scalars(
                select(CrossAggregateAllocation).where(
                    CrossAggregateAllocation.group_id.in_(group_ids)
                )
            ).all()
        )
        for allocation in allocations:
            cross_allocations_by_group[allocation.group_id].append(allocation)
        batch_ids = {item.batch_id for item in allocations}
        if batch_ids:
            cross_batch_by_id = {
                item.id: item
                for item in db.scalars(
                    select(VirtualBatch).where(VirtualBatch.id.in_(tuple(batch_ids)))
                ).all()
            }
    cross_fill_tuples = {
        order_id: tuple(items) for order_id, items in cross_fills_by_order.items()
    }
    cross_symbol_groups = list(
        db.scalars(
            select(CrossSymbolAggregateGroup).where(
                CrossSymbolAggregateGroup.source_run_id.in_(tuple(run_by_id)),
                CrossSymbolAggregateGroup.status == "completed",
            )
        ).all()
    )
    cross_symbol_evidence: list[_CrossSymbolEvidence] = []
    cross_symbol_order_ids: set[int] = set()
    for group in cross_symbol_groups:
        try:
            evidence = _realized_cross_symbol_event(db, group=group)
            cross_symbol_evidence.append(evidence)
            cross_symbol_order_ids.update(evidence.managed_order_ids)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            calculation_complete = False
    if cross_symbol_order_ids:
        orders = [item for item in orders if item.id not in cross_symbol_order_ids]
        order_by_id = {item.id: item for item in orders}
    relevant_run_ids = {item.run_id for item in orders}
    relevant_run_ids.update(item.run_id for item in cross_groups)
    multipliers: dict[int, Decimal] = {}
    multiplier_by_contract: dict[tuple[str, str], Decimal | None] = {}
    for run_id in relevant_run_ids:
        run = run_by_id[run_id]
        key = (run.environment, run.contract)
        if key not in multiplier_by_contract:
            rule = db.scalar(
                select(ContractCache)
                .where(
                    ContractCache.environment == run.environment,
                    ContractCache.symbol == run.contract,
                )
                .order_by(ContractCache.synced_at.desc())
            )
            multiplier_by_contract[key] = (
                None if rule is None else rule.quanto_multiplier
            )
        multiplier = multiplier_by_contract[key]
        if multiplier is None:
            calculation_complete = False
        else:
            multipliers[run_id] = multiplier
    fills_by_order: dict[int, list[ExecutionFill]] = defaultdict(list)
    if order_by_id:
        for fill in db.scalars(
            select(ExecutionFill)
            .where(ExecutionFill.managed_order_id.in_(tuple(order_by_id)))
            .order_by(ExecutionFill.occurred_at, ExecutionFill.id)
        ).all():
            fills_by_order[fill.managed_order_id].append(fill)

    receipts = list(
        db.scalars(
            select(ExecutionIntent).where(
                ExecutionIntent.run_id.in_(tuple(run_by_id)),
                ExecutionIntent.kind.in_(
                    ("allocate_batch_exit", "allocate_executable_batch_exit")
                ),
                ExecutionIntent.status == "confirmed",
            )
        ).all()
    )
    events: list[_ArbitrageEvent] = []
    seen_orders: set[int] = set()
    for receipt in receipts:
        try:
            payload = json.loads(receipt.payload_json)
            order_id = int(payload["managed_order_id"])
            order = order_by_id.get(order_id)
            if order is None:
                calculation_complete = False
                continue
            fills = tuple(fills_by_order.get(order_id, ()))
            if not fills:
                calculation_complete = False
                continue
            if order_id in seen_orders or order.run_id not in multipliers:
                raise ValueError("ordinary aggregate evidence is incomplete")
            events.append(
                _realized_order_event(
                    db,
                    order=order,
                    receipt=receipt,
                    fills=fills,
                    multiplier=multipliers[order.run_id],
                )
            )
            seen_orders.add(order_id)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            calculation_complete = False
    if seen_orders != set(order_by_id):
        calculation_complete = False

    for group in cross_groups:
        try:
            if group.run_id not in multipliers:
                raise ValueError("contract multiplier is unavailable")
            events.append(
                _realized_cross_event(
                    group=group,
                    multiplier=multipliers[group.run_id],
                    group_orders=tuple(cross_orders_by_group.get(group.id, ())),
                    fills_by_order=cross_fill_tuples,
                    allocations=tuple(cross_allocations_by_group.get(group.id, ())),
                    batch_by_id=cross_batch_by_id,
                )
            )
        except (KeyError, TypeError, ValueError, ArithmeticError):
            calculation_complete = False
    events.extend(item.event for item in cross_symbol_evidence)
    return events, calculation_complete


def _daily_series(
    *,
    events: list[_ArbitrageEvent],
    range_key: str,
    today: date,
    calculation_complete: bool,
) -> tuple[list[dict], bool]:
    start = today - timedelta(days=ARBITRAGE_RANGES[range_key] - 1)
    daily_pnl: dict[date, Decimal] = defaultdict(lambda: Decimal("0"))
    daily_count: dict[date, int] = defaultdict(int)
    cumulative = Decimal("0")
    for event in sorted(events, key=lambda item: item.completed_at):
        event_date = event.completed_at.astimezone(BEIJING).date()
        if event_date > today:
            event_date = today
            calculation_complete = False
        if event_date < start:
            cumulative += event.net_pnl
        else:
            daily_pnl[event_date] += event.net_pnl
            daily_count[event_date] += 1

    points = []
    for offset in range(ARBITRAGE_RANGES[range_key]):
        current = start + timedelta(days=offset)
        cumulative += daily_pnl[current]
        points.append(
            {
                "date": current.isoformat(),
                "daily_net_arbitrage_pnl": _plain(daily_pnl[current]),
                "cumulative_net_arbitrage_pnl": _plain(cumulative),
                "aggregate_exit_count": daily_count[current],
            }
        )
    return points, calculation_complete


@router.get("/arbitrage/daily")
def daily_arbitrage_statistics(
    range_key: str = Query(
        default="7d",
        alias="range",
        pattern="^(7d|1m|6m|1y)$",
    ),
    connection_id: int | None = Query(default=None, ge=1),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> dict:
    strategies = _strategies(db, connection_id)
    strategy_ids = tuple(item.id for item in strategies)
    runs = (
        list(
            db.scalars(
                select(StrategyRun).where(StrategyRun.strategy_id.in_(strategy_ids))
            ).all()
        )
        if strategy_ids
        else []
    )
    events, calculation_complete = _all_realized_arbitrage_events(
        db,
        run_by_id={item.id: item for item in runs},
    )
    today = _today_in_beijing()
    points, calculation_complete = _daily_series(
        events=events,
        range_key=range_key,
        today=today,
        calculation_complete=calculation_complete,
    )
    return {
        "range": range_key,
        "timezone": "Asia/Shanghai",
        "calculation_complete": calculation_complete,
        "points": points,
    }


@router.get("/arbitrage")
def arbitrage_statistics(
    connection_id: int | None = Query(default=None, ge=1),
    period: str = Query(default="all_time", pattern="^(current_cycle|today|all_time)$"),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> dict:
    strategies = _strategies(db, connection_id)
    strategy_ids = tuple(item.id for item in strategies)
    memberships = {
        symbol.strategy_id: (group.id, group.name)
        for symbol, group in db.execute(
            select(StrategyGroupSymbol, StrategyGroup)
            .join(StrategyGroup, StrategyGroup.id == StrategyGroupSymbol.group_id)
            .where(StrategyGroupSymbol.strategy_id.in_(strategy_ids or (-1,)))
        ).all()
    }
    rows = {
        item.id: {
            "strategy_id": item.id,
            "strategy_name": item.name,
            "symbol": item.symbol,
            "gross_realized_pnl": Decimal("0"),
            "fees": Decimal("0"),
            "aggregate_exit_count": 0,
            "cross_symbol_source_exit_count": 0,
            "cross_symbol_target_exit_count": 0,
            "calculation_complete": True,
            "strategy_group_id": (
                None if item.id not in memberships else memberships[item.id][0]
            ),
            "strategy_group_name": (
                None if item.id not in memberships else memberships[item.id][1]
            ),
        }
        for item in strategies
    }
    if not rows:
        return {"period": period, "rows": [], "cross_symbol_rows": []}

    runs = list(
        db.scalars(
            select(StrategyRun).where(StrategyRun.strategy_id.in_(tuple(rows)))
        ).all()
    )
    run_by_id = {item.id: item for item in runs}
    if not run_by_id:
        return {
            "period": period,
            "rows": [_stat_response(value) for value in rows.values()],
            "cross_symbol_rows": [],
        }

    cycle_ids: set[int] | None = None
    if period == "current_cycle":
        cycle_ids = set(
            db.scalars(
                select(SideCycle.id).where(
                    SideCycle.run_id.in_(tuple(run_by_id)),
                    SideCycle.status.in_(("opening", "running", "paused")),
                )
            ).all()
        )

    order_query = select(ManagedOrder).where(
        ManagedOrder.run_id.in_(tuple(run_by_id)),
        ManagedOrder.purpose == "take_profit",
        ManagedOrder.status == "filled",
    )
    if cycle_ids is not None:
        order_query = order_query.where(ManagedOrder.side_cycle_id.in_(cycle_ids or {-1}))
    orders = list(db.scalars(order_query).all())
    cutoff = _cutoff(period)
    cross_symbol_groups = list(
        db.scalars(
            select(CrossSymbolAggregateGroup).where(
                CrossSymbolAggregateGroup.source_run_id.in_(tuple(run_by_id)),
                CrossSymbolAggregateGroup.status == "completed",
            )
        ).all()
    )
    cross_symbol_evidence: list[tuple[CrossSymbolAggregateGroup, _CrossSymbolEvidence]] = []
    cross_symbol_rows: list[dict] = []
    cross_symbol_order_ids: set[int] = set()
    for group in cross_symbol_groups:
        run = run_by_id[group.source_run_id]
        target = rows[run.strategy_id]
        try:
            if cycle_ids is not None and group.source_cycle_id not in cycle_ids:
                continue
            evidence = _realized_cross_symbol_event(db, group=group)
            cross_symbol_order_ids.update(evidence.managed_order_ids)
            if cutoff is None or evidence.event.completed_at >= cutoff:
                cross_symbol_evidence.append((group, evidence))
        except (KeyError, TypeError, ValueError, ArithmeticError):
            target["calculation_complete"] = False
    if cross_symbol_order_ids:
        orders = [item for item in orders if item.id not in cross_symbol_order_ids]
    order_by_id = {item.id: item for item in orders}
    fills_by_order: dict[int, list[ExecutionFill]] = defaultdict(list)
    if order_by_id:
        fills_query = select(ExecutionFill).where(
            ExecutionFill.managed_order_id.in_(tuple(order_by_id))
        )
        if cutoff is not None:
            fills_query = fills_query.where(ExecutionFill.occurred_at >= cutoff)
        for fill in db.scalars(
            fills_query.order_by(ExecutionFill.occurred_at, ExecutionFill.id)
        ).all():
            fills_by_order[fill.managed_order_id].append(fill)

    receipts = (
        list(
            db.scalars(
                select(ExecutionIntent).where(
                    ExecutionIntent.run_id.in_(tuple(run_by_id)),
                    ExecutionIntent.kind.in_(
                        ("allocate_batch_exit", "allocate_executable_batch_exit")
                    ),
                    ExecutionIntent.status == "confirmed",
                )
            ).all()
        )
        if order_by_id
        else []
    )
    seen_orders: set[int] = set()
    for receipt in receipts:
        try:
            payload = json.loads(receipt.payload_json)
            order_id = int(payload["managed_order_id"])
            order = order_by_id[order_id]
            order_fills = fills_by_order.get(order_id, [])
            if not order_fills:
                continue
            run = run_by_id[order.run_id]
            rule = db.scalar(
                select(ContractCache)
                .where(
                    ContractCache.environment == run.environment,
                    ContractCache.symbol == run.contract,
                )
                .order_by(ContractCache.synced_at.desc())
            )
            if rule is None or order_id in seen_orders:
                raise ValueError
            if (
                receipt.kind == "allocate_executable_batch_exit"
                and (
                    payload.get("version") == 3
                    or payload.get("mode") == "single_batch"
                )
            ):
                tail_quantity, tail_average_price, base_lots = (
                    _executable_receipt_basis(db, order=order, payload=payload)
                )
                realized = calculate_realized_exit_lots(
                    side=order.side,
                    multiplier=rule.quanto_multiplier,
                    fills=tuple(
                        (item.quantity, item.price, item.fee) for item in order_fills
                    ),
                    tail_quantity=tail_quantity,
                    tail_average_price=tail_average_price,
                    base_lots=base_lots,
                )
            else:
                if receipt.kind == "allocate_executable_batch_exit":
                    tail_quantity = Decimal(payload["tail_quantity"])
                    base_quantity = Decimal(payload["base_quantity"])
                else:
                    tail_quantity = Decimal(payload["tail_authorized_quantity"])
                    base_quantity = Decimal(payload["base_authorized_quantity"])
                realized = calculate_realized_exit(
                    side=order.side,
                    multiplier=rule.quanto_multiplier,
                    fills=tuple(
                        (item.quantity, item.price, item.fee) for item in order_fills
                    ),
                    tail_quantity=tail_quantity,
                    tail_average_price=Decimal(payload["tail_average_price"]),
                    base_quantity=base_quantity,
                    base_average_price=Decimal(payload["base_average_price"]),
                )
            target = rows[run.strategy_id]
            target["gross_realized_pnl"] += realized.gross_pnl
            target["fees"] += realized.fees
            target["aggregate_exit_count"] += 1
            seen_orders.add(order_id)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            strategy_id = run_by_id.get(receipt.run_id).strategy_id
            rows[strategy_id]["calculation_complete"] = False

    for group, evidence in cross_symbol_evidence:
        source_run = run_by_id[group.source_run_id]
        target_cycle = db.get(SideCycle, group.target_cycle_id)
        target_run = (
            None if target_cycle is None else run_by_id.get(target_cycle.run_id)
        )
        if target_run is None:
            rows[source_run.strategy_id]["calculation_complete"] = False
            continue
        source_row = rows[source_run.strategy_id]
        target_row = rows[target_run.strategy_id]
        source_row["gross_realized_pnl"] += evidence.source_event.gross_pnl
        source_row["fees"] += evidence.source_event.fees
        source_row["aggregate_exit_count"] += 1
        source_row["cross_symbol_source_exit_count"] += 1
        target_row["gross_realized_pnl"] += evidence.target_event.gross_pnl
        target_row["fees"] += evidence.target_event.fees
        target_row["aggregate_exit_count"] += 1
        target_row["cross_symbol_target_exit_count"] += 1
        cross_symbol_rows.append(
            {
                "aggregate_group_id": group.id,
                "strategy_group_id": group.strategy_group_id,
                "source_strategy_id": source_run.strategy_id,
                "source_contract": group.source_contract,
                "source_side": group.source_side,
                "target_strategy_id": target_run.strategy_id,
                "target_contract": group.target_contract,
                "target_side": group.target_side,
                "gross_realized_pnl": _plain(evidence.event.gross_pnl),
                "fees": _plain(evidence.event.fees),
                "net_arbitrage_pnl": _plain(evidence.event.net_pnl),
                "completed_at": evidence.event.completed_at,
            }
        )

    cross_groups = list(
        db.scalars(
            select(CrossAggregateGroup).where(
                CrossAggregateGroup.run_id.in_(tuple(run_by_id)),
                CrossAggregateGroup.status == "completed",
            )
        ).all()
    )
    for group in cross_groups:
        run = run_by_id[group.run_id]
        target = rows[run.strategy_id]
        try:
            if cycle_ids is not None and group.initiator_cycle_id not in cycle_ids:
                continue
            group_orders = list(
                db.scalars(
                    select(ManagedOrder)
                    .where(
                        ManagedOrder.cross_aggregate_group_id == group.id,
                        ManagedOrder.purpose == "cross_take_profit",
                        ManagedOrder.status == "filled",
                    )
                    .order_by(ManagedOrder.id)
                ).all()
            )
            orders_by_leg = {item.cross_aggregate_leg: item for item in group_orders}
            if set(orders_by_leg) != {"initiator", "opposite"} or len(group_orders) != 2:
                raise ValueError("cross aggregate orders are incomplete")
            all_fills: dict[str, tuple[ExecutionFill, ...]] = {}
            completed_at = None
            for leg, order in orders_by_leg.items():
                leg_fills = tuple(
                    db.scalars(
                        select(ExecutionFill)
                        .where(ExecutionFill.managed_order_id == order.id)
                        .order_by(ExecutionFill.occurred_at, ExecutionFill.id)
                    ).all()
                )
                if not leg_fills:
                    raise ValueError("cross aggregate fills are incomplete")
                all_fills[leg] = leg_fills
                leg_completed = max(item.occurred_at for item in leg_fills)
                completed_at = (
                    leg_completed
                    if completed_at is None
                    else max(completed_at, leg_completed)
                )
            if cutoff is not None and completed_at < cutoff:
                continue
            allocations = list(
                db.scalars(
                    select(CrossAggregateAllocation).where(
                        CrossAggregateAllocation.group_id == group.id
                    )
                ).all()
            )
            lots: dict[str, list[tuple[Decimal, Decimal]]] = {
                "initiator": [],
                "opposite": [],
            }
            for allocation in allocations:
                batch = db.get(VirtualBatch, allocation.batch_id)
                if batch is None or allocation.leg not in lots:
                    raise ValueError("cross aggregate allocation is unavailable")
                lots[allocation.leg].append(
                    (allocation.planned_quantity, batch.average_price)
                )
            rule = db.scalar(
                select(ContractCache)
                .where(
                    ContractCache.environment == run.environment,
                    ContractCache.symbol == run.contract,
                )
                .order_by(ContractCache.synced_at.desc())
            )
            if rule is None:
                raise ValueError("contract multiplier is unavailable")
            realized = calculate_cross_aggregate_exit(
                initiator_side=group.initiator_side,
                multiplier=rule.quanto_multiplier,
                initiator_fills=tuple(
                    (item.quantity, item.price, item.fee)
                    for item in all_fills["initiator"]
                ),
                opposite_fills=tuple(
                    (item.quantity, item.price, item.fee)
                    for item in all_fills["opposite"]
                ),
                initiator_lots=tuple(lots["initiator"]),
                opposite_lots=tuple(lots["opposite"]),
            )
            target["gross_realized_pnl"] += realized.gross_pnl
            target["fees"] += realized.fees
            target["aggregate_exit_count"] += 1
        except (KeyError, TypeError, ValueError, ArithmeticError):
            target["calculation_complete"] = False

    return {
        "period": period,
        "rows": [_stat_response(value) for value in rows.values()],
        "cross_symbol_rows": cross_symbol_rows,
    }


def _stat_response(value: dict) -> dict:
    gross = value["gross_realized_pnl"]
    fees = value["fees"]
    return {
        "strategy_id": value["strategy_id"],
        "strategy_name": value["strategy_name"],
        "symbol": value["symbol"],
        "strategy_group_id": value["strategy_group_id"],
        "strategy_group_name": value["strategy_group_name"],
        "gross_realized_pnl": _plain(gross),
        "fees": _plain(fees),
        "net_arbitrage_pnl": _plain(gross + fees),
        "aggregate_exit_count": value["aggregate_exit_count"],
        "cross_symbol_source_exit_count": value["cross_symbol_source_exit_count"],
        "cross_symbol_target_exit_count": value["cross_symbol_target_exit_count"],
        "calculation_complete": value["calculation_complete"],
    }


@router.get("/position-records")
def position_records(
    strategy_id: int | None = Query(default=None, ge=1),
    limit: int = Query(default=200, ge=1, le=1000),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> dict:
    query = (
        select(ExecutionFill, ManagedOrder, StrategyRun, StrategyConfig)
        .join(ManagedOrder, ManagedOrder.id == ExecutionFill.managed_order_id)
        .join(StrategyRun, StrategyRun.id == ManagedOrder.run_id)
        .join(StrategyConfig, StrategyConfig.id == StrategyRun.strategy_id)
    )
    if strategy_id is not None:
        query = query.where(StrategyConfig.id == strategy_id)
    rows = list(db.execute(
        query.order_by(ExecutionFill.occurred_at.desc(), ExecutionFill.id.desc()).limit(limit)
    ).all())
    strategy_ids = {strategy.id for _fill, _order, _run, strategy in rows}
    memberships = {
        symbol.strategy_id: (group.id, group.name)
        for symbol, group in db.execute(
            select(StrategyGroupSymbol, StrategyGroup)
            .join(StrategyGroup, StrategyGroup.id == StrategyGroupSymbol.group_id)
            .where(StrategyGroupSymbol.strategy_id.in_(strategy_ids or {-1}))
        ).all()
    }
    cross_legs = list(
        db.execute(
            select(CrossSymbolAggregateLeg, CrossSymbolAggregateGroup).join(
                CrossSymbolAggregateGroup,
                CrossSymbolAggregateGroup.id
                == CrossSymbolAggregateLeg.aggregate_group_id,
            )
        ).all()
    )
    records = []
    for fill, order, run, strategy in rows:
        closing = order.purpose in {
            "take_profit", "cross_take_profit", "emergency_close"
        }
        membership = memberships.get(strategy.id)
        cross = next(
            (
                (leg, group)
                for leg, group in cross_legs
                if order.client_tag.startswith(leg.client_tag)
            ),
            None,
        )
        peer_contract = None
        if cross is not None:
            leg, aggregate_group = cross
            peer_contract = (
                aggregate_group.target_contract
                if leg.role == "source"
                else aggregate_group.source_contract
            )
        records.append(
            {
                "id": fill.id,
                "strategy_id": strategy.id,
                "strategy_name": strategy.name,
                "strategy_group_id": None if membership is None else membership[0],
                "strategy_group_name": None if membership is None else membership[1],
                "run_id": run.id,
                "symbol": run.contract,
                "side": order.side,
                "action": "close" if closing else "open",
                "purpose": order.purpose,
                "quantity": _plain(fill.quantity),
                "price": _plain(fill.price),
                "fee": _plain(-abs(fill.fee)),
                "occurred_at": fill.occurred_at,
                "cross_symbol_aggregate_group_id": (
                    None if cross is None else cross[1].id
                ),
                "cross_symbol_role": None if cross is None else cross[0].role,
                "cross_symbol_peer_contract": peer_contract,
            }
        )
    return {"items": records}
