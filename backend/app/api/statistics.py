from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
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
    ExecutionFill,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    UserSession,
    VirtualBatch,
)
from app.services.arbitrage_statistics import (
    calculate_realized_exit,
    calculate_realized_exit_lots,
)


router = APIRouter(prefix="/statistics", tags=["strategy statistics"])


def _plain(value: Decimal) -> str:
    rendered = format(value, "f")
    return rendered.rstrip("0").rstrip(".") if "." in rendered else rendered


def _cutoff(period: str) -> datetime | None:
    if period != "today":
        return None
    local_now = datetime.now(ZoneInfo("Asia/Shanghai"))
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
    if mode != "aggregate":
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


@router.get("/arbitrage")
def arbitrage_statistics(
    connection_id: int | None = Query(default=None, ge=1),
    period: str = Query(default="all_time", pattern="^(current_cycle|today|all_time)$"),
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> dict:
    strategies = _strategies(db, connection_id)
    rows = {
        item.id: {
            "strategy_id": item.id,
            "strategy_name": item.name,
            "symbol": item.symbol,
            "gross_realized_pnl": Decimal("0"),
            "fees": Decimal("0"),
            "aggregate_exit_count": 0,
            "calculation_complete": True,
        }
        for item in strategies
    }
    if not rows:
        return {"period": period, "rows": []}

    runs = list(
        db.scalars(
            select(StrategyRun).where(StrategyRun.strategy_id.in_(tuple(rows)))
        ).all()
    )
    run_by_id = {item.id: item for item in runs}
    if not run_by_id:
        return {"period": period, "rows": [_stat_response(value) for value in rows.values()]}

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
    order_by_id = {item.id: item for item in orders}
    if not order_by_id:
        return {"period": period, "rows": [_stat_response(value) for value in rows.values()]}

    fills_query = select(ExecutionFill).where(
        ExecutionFill.managed_order_id.in_(tuple(order_by_id))
    )
    cutoff = _cutoff(period)
    if cutoff is not None:
        fills_query = fills_query.where(ExecutionFill.occurred_at >= cutoff)
    fills_by_order: dict[int, list[ExecutionFill]] = defaultdict(list)
    for fill in db.scalars(
        fills_query.order_by(ExecutionFill.occurred_at, ExecutionFill.id)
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

    return {"period": period, "rows": [_stat_response(value) for value in rows.values()]}


def _stat_response(value: dict) -> dict:
    gross = value["gross_realized_pnl"]
    fees = value["fees"]
    return {
        "strategy_id": value["strategy_id"],
        "strategy_name": value["strategy_name"],
        "symbol": value["symbol"],
        "gross_realized_pnl": _plain(gross),
        "fees": _plain(fees),
        "net_arbitrage_pnl": _plain(gross + fees),
        "aggregate_exit_count": value["aggregate_exit_count"],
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
    records = []
    for fill, order, run, strategy in db.execute(
        query.order_by(ExecutionFill.occurred_at.desc(), ExecutionFill.id.desc()).limit(limit)
    ).all():
        closing = order.purpose in {"take_profit", "emergency_close"}
        records.append(
            {
                "id": fill.id,
                "strategy_id": strategy.id,
                "strategy_name": strategy.name,
                "run_id": run.id,
                "symbol": run.contract,
                "side": order.side,
                "action": "close" if closing else "open",
                "purpose": order.purpose,
                "quantity": _plain(fill.quantity),
                "price": _plain(fill.price),
                "fee": _plain(-abs(fill.fee)),
                "occurred_at": fill.occurred_at,
            }
        )
    return {"items": records}
