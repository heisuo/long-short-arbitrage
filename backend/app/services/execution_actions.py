"""Execute pure strategy decisions through the durable order facade."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from decimal import Decimal

from sqlalchemy import select

from app.core.database import Database
from app.models import ExecutionIntent, ManagedOrder
from app.services.execution_engine import (
    CancelPriceOrderAction,
    CreateOrdinaryAction,
    CreatePriceOrderAction,
    ExecutionDecision,
)
from app.services.execution_projection import LoadedExecutionProjection
from app.services.execution_repository import (
    ExecutionRepository,
    PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR,
)
from app.services.order_reconciler import (
    CancelRequest,
    FillRecoveryRequest,
    OrdinaryCreateRequest,
    PriceCreateRequest,
)


class ExecutionActionError(RuntimeError):
    """One external action could not be durably confirmed."""


class ExecutionActionExecutor:
    def __init__(
        self,
        database: Database,
        repository: ExecutionRepository,
        reconciler,
        *,
        execution_authority=None,
        audit_event: Callable[[int, str, str], Awaitable[None]] | None = None,
        entry_fill_recovery: Callable[[int], Awaitable[None]] | None = None,
    ) -> None:
        if not isinstance(database, Database) or not isinstance(
            repository, ExecutionRepository
        ):
            raise ValueError("execution action dependencies are invalid")
        self._database = database
        self._repository = repository
        self._reconciler = reconciler
        self._execution_authority = execution_authority
        if audit_event is not None and not callable(audit_event):
            raise ValueError("audit_event must be callable")
        if entry_fill_recovery is not None and not callable(entry_fill_recovery):
            raise ValueError("entry_fill_recovery must be callable")
        self._audit_event = audit_event
        self._entry_fill_recovery = entry_fill_recovery

    async def execute(
        self,
        loaded: LoadedExecutionProjection,
        decision: ExecutionDecision,
        *,
        holder_id: str,
    ) -> None:
        if not isinstance(loaded, LoadedExecutionProjection) or not isinstance(
            decision, ExecutionDecision
        ):
            raise ValueError("loaded projection and decision are required")
        if not isinstance(holder_id, str) or not holder_id:
            raise ValueError("holder_id is required")
        if decision.pause_reason is not None:
            raise ExecutionActionError(decision.pause_reason)
        for action in decision.actions:
            if isinstance(action, CreateOrdinaryAction):
                if action.purpose != "initial" or action.reduce_only:
                    raise ExecutionActionError("independent side entry action is invalid")
                if self._execution_authority is not None:
                    self._execution_authority.assert_order(
                        environment=loaded.environment,
                        contract=loaded.state.contract,
                        order_contracts=action.quantity,
                        projected_margin_usdt=loaded.maximum_strategy_margin_usdt,
                    )
                elif loaded.environment == "live":
                    raise ExecutionActionError(
                        "live execution authority is unavailable"
                    )
                cycle_id = loaded.cycle_ids[action.side.value]
                attempt = self._next_ordinary_attempt(
                    loaded.state.run_id, cycle_id
                )
                side_code = "l" if action.side.value == "long" else "s"
                result = await self._reconciler.submit_ordinary_create(
                    OrdinaryCreateRequest(
                        run_id=loaded.state.run_id,
                        side_cycle_id=cycle_id,
                        expected_run_version=loaded.run_version,
                        operation=f"{action.side.value}_open",
                        purpose="initial",
                        client_tag=(
                            f"t-r{loaded.state.run_id}-{side_code}-i-{attempt}"
                        ),
                        requested_quantity=action.quantity,
                        reduce_only=False,
                        idempotency_key=(
                            f"run:{loaded.state.run_id}:{action.side.value}:"
                            f"cycle-entry:{attempt}"
                        ),
                        holder_id=holder_id,
                        layer_no=0,
                        attempt_no=attempt,
                        market_order_slip_ratio=Decimal("0.01"),
                    )
                )
                if result.status == "completed":
                    if self._entry_fill_recovery is not None:
                        if result.managed_order_id is None:
                            raise ExecutionActionError(
                                "completed entry order identity is missing"
                            )
                        await self._entry_fill_recovery(result.managed_order_id)
                    else:
                        recovered = await self._reconciler.recover_fills(
                            FillRecoveryRequest("usdt", loaded.state.contract)
                        )
                        if recovered.status != "completed":
                            raise ExecutionActionError(
                                f"{recovered.operation}:{recovered.code}"
                            )
            if isinstance(action, CancelPriceOrderAction):
                result = await self._reconciler.submit_cancel(
                    CancelRequest(
                        run_id=loaded.state.run_id,
                        managed_order_id=action.managed_order_id,
                        order_kind="price_triggered",
                        idempotency_key=(
                            f"run:{loaded.state.run_id}:cancel-price:"
                            f"{action.managed_order_id}"
                        ),
                        holder_id=holder_id,
                    )
                )
            elif isinstance(action, CreatePriceOrderAction):
                if self._execution_authority is None:
                    if loaded.environment == "live":
                        raise ExecutionActionError(
                            "live execution authority is unavailable"
                        )
                else:
                    self._execution_authority.assert_order(
                        environment=loaded.environment,
                        contract=loaded.state.contract,
                        order_contracts=action.quantity,
                        projected_margin_usdt=(
                            loaded.maximum_strategy_margin_usdt
                        ),
                    )
                cycle_id = loaded.cycle_ids[action.side.value]
                attempt = self._next_attempt(
                    loaded.state.run_id,
                    cycle_id,
                    action.purpose,
                    action.layer_no,
                )
                compact_purpose = "r" if action.purpose == "replenishment" else "t"
                side_code = "l" if action.side.value == "long" else "s"
                tag = (
                    f"t-r{loaded.state.run_id}-{side_code}-{compact_purpose}-"
                    f"{action.layer_no}-{attempt}"
                )
                result = await self._reconciler.submit_price_create(
                    PriceCreateRequest(
                        run_id=loaded.state.run_id,
                        side_cycle_id=cycle_id,
                        expected_run_version=loaded.run_version,
                        operation=f"{action.side.value}_{action.purpose}",
                        purpose=action.purpose,
                        client_tag=tag,
                        requested_quantity=action.quantity,
                        trigger_price=action.trigger_price,
                        expiration=86400,
                        max_trade_age_seconds=300,
                        full_close=False,
                        idempotency_key=(
                            f"run:{loaded.state.run_id}:{action.side.value}:"
                            f"{action.purpose}:{action.layer_no}:{attempt}:create"
                        ),
                        holder_id=holder_id,
                        layer_no=action.layer_no,
                        attempt_no=attempt,
                    )
                )
                if (
                    result.status == "completed"
                    and result.code == PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
                ):
                    crossed_layer, crossed_attempt = self._load_crossed_price_order(
                        loaded,
                        action,
                        cycle_id=cycle_id,
                        expected_attempt=attempt,
                        intent_id=result.intent_id,
                        managed_order_id=result.managed_order_id,
                    )
                    if self._audit_event is not None:
                        await self._audit_event(
                            loaded.state.run_id,
                            "order_reconciled",
                            (
                                f"intent:{result.intent_id}:"
                                f"{result.operation}:{result.code}"
                            ),
                        )
                    result = await self._reconciler.submit_ordinary_create(
                        OrdinaryCreateRequest(
                            run_id=loaded.state.run_id,
                            side_cycle_id=cycle_id,
                            expected_run_version=loaded.run_version,
                            operation=(
                                f"{action.side.value}_close"
                                if action.reduce_only
                                else f"{action.side.value}_open"
                            ),
                            purpose=action.purpose,
                            client_tag=(
                                f"t-r{loaded.state.run_id}-{side_code}-x-"
                                f"{crossed_layer}-{crossed_attempt}"
                            ),
                            requested_quantity=action.quantity,
                            reduce_only=action.reduce_only,
                            idempotency_key=(
                                f"run:{loaded.state.run_id}:crossed-price:"
                                f"{result.managed_order_id}:ordinary"
                            ),
                            holder_id=holder_id,
                            layer_no=crossed_layer,
                            attempt_no=crossed_attempt,
                            market_order_slip_ratio=Decimal("0.01"),
                        )
                    )
                    if result.status == "completed":
                        recovered = await self._reconciler.recover_fills(
                            FillRecoveryRequest("usdt", loaded.state.contract)
                        )
                        if recovered.status != "completed":
                            raise ExecutionActionError(
                                f"{recovered.operation}:{recovered.code}"
                            )
            elif not isinstance(action, CreateOrdinaryAction):
                raise ExecutionActionError("execution decision action is unsupported")
            if result.status != "completed":
                raise ExecutionActionError(f"{result.operation}:{result.code}")
            if self._audit_event is not None:
                if result.intent_id is None:
                    raise ExecutionActionError("completed action has no durable intent")
                await self._audit_event(
                    loaded.state.run_id,
                    "order_reconciled",
                    f"intent:{result.intent_id}:{result.operation}:{result.code}",
                )

        for projection in decision.projections:
            side = projection.side_state.side.value
            tracker = projection.take_profit_tracker
            peak = tracker.peak_rate if tracker is not None else projection.side_state.take_profit_tracker.peak_rate
            active_tier = tracker.active_tier if tracker is not None else None
            self._repository.update_cycle_trackers(
                loaded.cycle_ids[side],
                expected_cycle_version=loaded.cycle_versions[side],
                expected_runtime_version=loaded.runtime_versions[side],
                next_layer=projection.side_state.next_layer,
                armed=projection.replenishment_tracker.armed,
                extremum_price=projection.replenishment_tracker.extremum_price,
                replenishment_target_price=(
                    projection.desired_replenishment_trigger
                    if projection.replenishment_tracker.armed
                    else None
                ),
                peak_profit_rate=peak,
                active_tier=active_tier,
                take_profit_target_price=(
                    projection.desired_take_profit_trigger
                    if active_tier is not None
                    else None
                ),
                base_exit_entitlement_carry=(
                    projection.side_state.base_exit_entitlement_carry
                ),
                last_market_at=loaded.state.market.occurred_at,
            )

    def _next_attempt(
        self,
        run_id: int,
        cycle_id: int,
        purpose: str,
        layer_no: int,
    ) -> int:
        with self._database.session() as session:
            previous = session.scalar(
                select(ManagedOrder)
                .where(
                    ManagedOrder.run_id == run_id,
                    ManagedOrder.side_cycle_id == cycle_id,
                    ManagedOrder.kind == "price_triggered",
                    ManagedOrder.purpose == purpose,
                    ManagedOrder.layer_no == layer_no,
                )
                .order_by(ManagedOrder.attempt_no.desc(), ManagedOrder.id.desc())
                .limit(1)
            )
            return 1 if previous is None else previous.attempt_no + 1

    def _load_crossed_price_order(
        self,
        loaded: LoadedExecutionProjection,
        action: CreatePriceOrderAction,
        *,
        cycle_id: int,
        expected_attempt: int,
        intent_id: int | None,
        managed_order_id: int | None,
    ) -> tuple[int, int]:
        if intent_id is None or managed_order_id is None:
            raise ExecutionActionError("crossed price order identity is missing")
        with self._database.session() as session:
            order = session.get(ManagedOrder, managed_order_id)
            intent = session.get(ExecutionIntent, intent_id)
            if order is None or intent is None:
                raise ExecutionActionError("crossed price order state is missing")
            if (
                intent.managed_order_id != order.id
                or intent.run_id != loaded.state.run_id
                or intent.side != action.side.value
                or intent.kind != "create_price_triggered"
                or intent.status != "failed"
                or intent.error_code != PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
                or intent.gate_order_id is not None
                or order.run_id != loaded.state.run_id
                or order.side_cycle_id != cycle_id
                or order.side != action.side.value
                or order.kind != "price_triggered"
                or order.purpose != action.purpose
                or order.status != "canceled"
                or order.gate_order_id is not None
                or order.gate_price_order_id is not None
                or order.requested_quantity != action.quantity
                or order.filled_quantity != Decimal("0")
                or order.terminal_fill_quantity != Decimal("0")
                or order.reduce_only != action.reduce_only
                or order.trigger_price != action.trigger_price
                or order.layer_no != action.layer_no
                or order.attempt_no != expected_attempt
            ):
                raise ExecutionActionError("crossed price order state conflicts")
            if order.layer_no is None:
                raise ExecutionActionError("crossed price order layer is missing")
            return order.layer_no, order.attempt_no

    def _next_ordinary_attempt(self, run_id: int, cycle_id: int) -> int:
        with self._database.session() as session:
            previous = session.scalar(
                select(ManagedOrder)
                .where(
                    ManagedOrder.run_id == run_id,
                    ManagedOrder.side_cycle_id == cycle_id,
                    ManagedOrder.kind == "ordinary",
                    ManagedOrder.purpose == "initial",
                )
                .order_by(ManagedOrder.attempt_no.desc(), ManagedOrder.id.desc())
                .limit(1)
            )
            return 1 if previous is None else previous.attempt_no + 1


__all__ = ["ExecutionActionError", "ExecutionActionExecutor"]
