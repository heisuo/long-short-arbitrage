"""Load one durable strategy run into the pure execution decision model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json

from sqlalchemy import select

from app.core.database import Database
from app.domain.execution.take_profit import restore_take_profit_tracker, tiers_from_snapshot
from app.domain.execution.types import Side, VirtualBatchView
from app.models import (
    ExecutionCycleRuntime,
    ManagedOrder,
    SideCycle,
    StrategyRun,
    VirtualBatch,
)
from app.services.execution_state import (
    ActivePriceOrder,
    ContractRules,
    ExecutionState,
    MarketState,
    ReplenishmentRule,
    SideExecutionState,
)
from app.services.gate_trading_client import GateFuturesContract, GateLatestTrade


class ExecutionProjectionError(RuntimeError):
    """Persisted or exchange state cannot be projected without guessing."""


@dataclass(frozen=True)
class LoadedExecutionProjection:
    state: ExecutionState
    environment: str
    maximum_strategy_margin_usdt: Decimal
    cycle_ids: dict[str, int]
    cycle_versions: dict[str, int]
    runtime_versions: dict[str, int]
    run_version: int


def _decimal(name: str, value: object) -> Decimal:
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as error:
        raise ExecutionProjectionError(f"{name} is invalid") from error
    if not result.is_finite() or result <= 0:
        raise ExecutionProjectionError(f"{name} is invalid")
    return result


class ExecutionProjectionLoader:
    def __init__(self, database: Database) -> None:
        if not isinstance(database, Database):
            raise ValueError("database is required")
        self._database = database

    def load(
        self,
        run_id: int,
        *,
        latest: GateLatestTrade,
        contract: GateFuturesContract,
        now: datetime,
    ) -> LoadedExecutionProjection:
        if type(run_id) is not int or run_id <= 0:
            raise ValueError("run_id must be positive")
        if not isinstance(latest, GateLatestTrade) or not isinstance(
            contract, GateFuturesContract
        ):
            raise ValueError("validated Gate market and contract are required")
        if now.tzinfo is None:
            raise ValueError("now must be timezone-aware")
        now = now.astimezone(timezone.utc)
        if latest.contract != contract.name:
            raise ExecutionProjectionError("Gate market and contract identities differ")
        observed_at = latest.observed_at or latest.occurred_at
        if observed_at.tzinfo is None:
            raise ExecutionProjectionError("Gate market observation time is invalid")
        observed_at = observed_at.astimezone(timezone.utc)
        if (
            contract.status != "trading"
            or contract.enable_decimal
            or contract.quanto_multiplier is None
            or contract.order_size_min is None
            or contract.order_price_round is None
        ):
            raise ExecutionProjectionError("Gate contract execution rules are incomplete")

        with self._database.session() as session:
            run = session.get(StrategyRun, run_id)
            if (
                run is None
                or run.status != "running"
                or run.desired_state != "running"
                or run.contract != contract.name
                or run.settle != "usdt"
            ):
                raise ExecutionProjectionError("strategy run is not active")
            try:
                snapshot = json.loads(run.config_snapshot_json)
            except (TypeError, ValueError):
                raise ExecutionProjectionError("strategy snapshot is invalid") from None
            if not isinstance(snapshot, dict):
                raise ExecutionProjectionError("strategy snapshot is invalid")
            rules = self._rules(snapshot)
            leverage = _decimal("snapshot leverage", snapshot.get("leverage"))
            base_margin = _decimal(
                "snapshot base margin", snapshot.get("base_margin_usdt")
            )
            opening_double = snapshot.get("opening_double_enabled")
            cycle_mode = snapshot.get("cycle_mode")
            if type(opening_double) is not bool or cycle_mode not in {
                "single",
                "cycle",
            }:
                raise ExecutionProjectionError("strategy snapshot mode is invalid")

            cycles = list(
                session.scalars(
                    select(SideCycle)
                    .where(SideCycle.run_id == run.id)
                    .order_by(SideCycle.side)
                ).all()
            )
            if len(cycles) != 2 or {item.side for item in cycles} != {
                "long",
                "short",
            }:
                raise ExecutionProjectionError("run does not have an exact dual cycle")
            side_states: list[SideExecutionState] = []
            cycle_ids: dict[str, int] = {}
            cycle_versions: dict[str, int] = {}
            runtime_versions: dict[str, int] = {}
            for cycle in cycles:
                runtime = session.scalar(
                    select(ExecutionCycleRuntime).where(
                        ExecutionCycleRuntime.side_cycle_id == cycle.id
                    )
                )
                if runtime is None:
                    raise ExecutionProjectionError("side runtime is missing")
                batches = list(
                    session.scalars(
                        select(VirtualBatch)
                        .where(VirtualBatch.side_cycle_id == cycle.id)
                        .order_by(VirtualBatch.sequence_no)
                    ).all()
                )
                price_orders = list(
                    session.scalars(
                        select(ManagedOrder)
                        .where(
                            ManagedOrder.side_cycle_id == cycle.id,
                            ManagedOrder.kind == "price_triggered",
                            ManagedOrder.status.in_(
                                ("prepared", "submitted", "open", "unknown")
                            ),
                            ManagedOrder.gate_order_id.is_(None),
                        )
                        .order_by(ManagedOrder.id)
                    ).all()
                )
                if len({item.purpose for item in price_orders}) != len(price_orders):
                    raise ExecutionProjectionError("price-order stream is ambiguous")
                opening_pending = session.scalar(
                    select(ManagedOrder.id)
                    .where(
                        ManagedOrder.side_cycle_id == cycle.id,
                        ManagedOrder.purpose == "initial",
                        ManagedOrder.status.in_(
                            ("prepared", "submitted", "open", "unknown")
                        ),
                    )
                    .limit(1)
                ) is not None
                side = Side(cycle.side)
                tracker = restore_take_profit_tracker(
                    side,
                    cycle.active_tier,
                    cycle.peak_profit_rate,
                    snapshot,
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
                active_views = tuple(
                    item for item in views if item.remaining_quantity > 0
                )
                if runtime.base_exit_entitlement_carry != 0:
                    raise ExecutionProjectionError(
                        "retired base exit carry is not zero"
                    )
                if active_views:
                    if (
                        runtime.rolling_base_batch_id != active_views[0].id
                        or runtime.rolling_base_reference_quantity is None
                        or runtime.rolling_base_reference_quantity <= 0
                    ):
                        raise ExecutionProjectionError(
                            "rolling base binding conflicts with active batches"
                        )
                elif (
                    runtime.rolling_base_batch_id is not None
                    or runtime.rolling_base_reference_quantity is not None
                ):
                    raise ExecutionProjectionError(
                        "flat side cannot retain a rolling base binding"
                    )
                side_states.append(
                    SideExecutionState(
                        side=side,
                        cycle_no=cycle.cycle_no,
                        status=cycle.status,
                        next_layer=cycle.next_layer,
                        last_fill_price=cycle.last_fill_price,
                        base_contract_quantity=(
                            None if not batches else batches[0].original_quantity
                        ),
                        replenishment_armed=cycle.armed,
                        replenishment_extremum=cycle.extremum_price,
                        take_profit_tracker=tracker,
                        base_exit_entitlement_carry=(
                            runtime.base_exit_entitlement_carry
                        ),
                        rolling_base_batch_id=runtime.rolling_base_batch_id,
                        rolling_base_reference_quantity=(
                            runtime.rolling_base_reference_quantity
                        ),
                        batches=views,
                        active_price_orders=tuple(
                            ActivePriceOrder(
                                managed_order_id=item.id,
                                purpose=item.purpose,
                                trigger_price=item.trigger_price,
                                quantity=item.requested_quantity,
                            )
                            for item in price_orders
                            if item.trigger_price is not None
                        ),
                        opening_pending=opening_pending,
                    )
                )
                cycle_ids[cycle.side] = cycle.id
                cycle_versions[cycle.side] = cycle.version
                runtime_versions[cycle.side] = runtime.version

            state = ExecutionState(
                run_id=run.id,
                contract=run.contract,
                leverage=leverage,
                base_margin_usdt=base_margin,
                opening_double_enabled=opening_double,
                cycle_mode=cycle_mode,
                market=MarketState(
                    latest.price,
                    latest.price,
                    observed_at,
                ),
                now=now,
                contract_rules=ContractRules(
                    quanto_multiplier=contract.quanto_multiplier,
                    size_step=Decimal("1"),
                    size_min=contract.order_size_min,
                    size_max=None,
                    price_tick=contract.order_price_round,
                ),
                replenishment_rules=rules,
                sides=tuple(side_states),
                take_profit_tiers=tiers_from_snapshot(snapshot),
            )
            return LoadedExecutionProjection(
                state=state,
                environment=run.environment,
                maximum_strategy_margin_usdt=(
                    base_margin
                    * Decimal("2")
                    * (
                        (Decimal("2") if opening_double else Decimal("1"))
                        + sum(
                            (item.quantity_multiple for item in rules),
                            Decimal("0"),
                        )
                    )
                ),
                cycle_ids=cycle_ids,
                cycle_versions=cycle_versions,
                runtime_versions=runtime_versions,
                run_version=run.version,
            )

    @staticmethod
    def _rules(snapshot: dict[str, object]) -> tuple[ReplenishmentRule, ...]:
        raw = snapshot.get("replenishment_rules")
        if not isinstance(raw, list) or len(raw) > 30:
            raise ExecutionProjectionError("snapshot replenishment rules are invalid")
        rules: list[ReplenishmentRule] = []
        for expected_layer, item in enumerate(raw, 1):
            if not isinstance(item, dict) or item.get("layer_no") != expected_layer:
                raise ExecutionProjectionError(
                    "snapshot replenishment rules are invalid"
                )
            rules.append(
                ReplenishmentRule(
                    layer_no=expected_layer,
                    quantity_multiple=_decimal(
                        "replenishment multiple", item.get("quantity_multiple")
                    ),
                    gap_rate=_decimal(
                        "replenishment gap", item.get("price_gap_rate")
                    ),
                    callback_rate=_decimal(
                        "replenishment callback", item.get("callback_rate")
                    ),
                )
            )
        return tuple(rules)


__all__ = [
    "ExecutionProjectionError",
    "ExecutionProjectionLoader",
    "LoadedExecutionProjection",
]
