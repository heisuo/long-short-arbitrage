"""Execute pure strategy decisions through the durable order facade."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import replace
from decimal import Decimal

from sqlalchemy import select

from app.core.database import Database
from app.models import ExecutionIntent, ManagedOrder
from app.services.execution_engine import (
    ApplyCrossAggregateReplanAction,
    CancelPriceOrderAction,
    CreateCrossAggregateGroupAction,
    CreateOrdinaryAction,
    CreatePriceOrderAction,
    ExecutionDecision,
    RequestCrossAggregateReplanAction,
)
from app.services.execution_projection import LoadedExecutionProjection
from app.services.execution_repository import (
    CrossAggregateReplanUnsafeStateConflict,
    CrossPriceOrderPreparation,
    ExecutionRepository,
    PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR,
)
from app.services.order_reconciler import (
    CancelRequest,
    OrdinaryCreateRequest,
    PriceCreateRequest,
)


_CROSS_LIFECYCLE_AUDIT_REASON = "order_reconciled"


def take_profit_peak_price_after_projection(
    *,
    prior_peak_rate: Decimal,
    prior_peak_price: Decimal | None,
    projected_peak_rate: Decimal,
    market_price: Decimal,
) -> Decimal | None:
    if projected_peak_rate == Decimal("0"):
        return None
    if projected_peak_rate > prior_peak_rate or prior_peak_price is None:
        return market_price
    return prior_peak_price


class ExecutionActionError(RuntimeError):
    """One external action could not be durably confirmed."""


def _base36(value: int) -> str:
    if type(value) is not int or value <= 0:
        raise ExecutionActionError("compact identifier must be positive")
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
    digits = ""
    while value:
        value, remainder = divmod(value, 36)
        digits = alphabet[remainder] + digits
    return digits


class ExecutionActionExecutor:
    def __init__(
        self,
        database: Database,
        repository: ExecutionRepository,
        reconciler,
        *,
        execution_authority=None,
        audit_event: Callable[[int, str, str], Awaitable[None]] | None = None,
        completed_fill_recovery: Callable[[int], Awaitable[None]] | None = None,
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
        if completed_fill_recovery is not None and not callable(
            completed_fill_recovery
        ):
            raise ValueError("completed_fill_recovery must be callable")
        self._audit_event = audit_event
        self._completed_fill_recovery = completed_fill_recovery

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
        runtime_versions = dict(loaded.runtime_versions)
        cross_group_versions: dict[int, int] = {}
        cross_group_statuses: dict[int, str] = {}
        for projection in decision.projections:
            group = projection.side_state.cross_aggregate_group
            tracker = projection.cross_group_tracker
            if group is None or tracker is None:
                continue
            cross_group_statuses[group.id] = group.status
            updated_group = self._repository.update_cross_aggregate_tracker(
                group.id,
                expected_version=group.version,
                peak_profit_rate=tracker.peak_rate,
                active_tier=tracker.active_tier,
                trigger_price=(
                    projection.desired_cross_take_profit_trigger
                    if tracker.active_tier is not None
                    else None
                ),
            )
            cross_group_versions[group.id] = updated_group.version
        cross_requests: dict[int, PriceCreateRequest] = {}
        cross_actions_by_group: dict[int, list[CreatePriceOrderAction]] = {}
        for action in decision.actions:
            if not (
                isinstance(action, CreatePriceOrderAction)
                and action.purpose == "cross_take_profit"
            ):
                continue
            if action.cross_aggregate_group_id is None:
                raise ExecutionActionError(
                    "cross take-profit group identity is missing"
                )
            request = self._price_create_request(
                loaded,
                action,
                holder_id=holder_id,
                cross_group_versions=cross_group_versions,
            )
            cross_requests[id(action)] = request
            cross_actions_by_group.setdefault(
                action.cross_aggregate_group_id, []
            ).append(action)
        for group_id, actions in cross_actions_by_group.items():
            if len(actions) == 1 and cross_group_statuses.get(group_id) in {
                "prepared", "active", "draining"
            }:
                continue
            if len(actions) != 2 or {
                item.cross_aggregate_leg for item in actions
            } != {"initiator", "opposite"}:
                raise ExecutionActionError(
                    "cross take-profit pair is incomplete"
                )
            requests = tuple(cross_requests[id(item)] for item in actions)
            pair = self._repository.prepare_cross_price_order_pair(
                tuple(
                    CrossPriceOrderPreparation(
                        run_id=item.run_id,
                        side_cycle_id=item.side_cycle_id,
                        expected_run_version=item.expected_run_version,
                        operation=item.operation,
                        purpose=item.purpose,
                        client_tag=item.client_tag,
                        requested_quantity=item.requested_quantity,
                        trigger_price=item.trigger_price,
                        expiration=item.expiration,
                        max_trade_age_seconds=item.max_trade_age_seconds,
                        full_close=item.full_close,
                        idempotency_key=item.idempotency_key,
                        layer_no=item.layer_no,
                        attempt_no=item.attempt_no,
                        cross_aggregate_group_id=group_id,
                        cross_aggregate_leg=item.cross_aggregate_leg or "",
                        cross_aggregate_group_version=(
                            item.cross_aggregate_group_version or 0
                        ),
                    )
                    for item in requests
                )
            )
            cross_group_versions[group_id] = pair.group.version
            for action in actions:
                cross_requests[id(action)] = replace(
                    cross_requests[id(action)],
                    cross_aggregate_group_version=pair.group.version,
                )
        for action in decision.actions:
            if isinstance(action, RequestCrossAggregateReplanAction):
                group = self._repository.request_cross_aggregate_replan(
                    action.group_id,
                    expected_version=action.expected_version,
                )
                if self._audit_event is not None:
                    await self._audit_event(
                        loaded.state.run_id,
                        _CROSS_LIFECYCLE_AUDIT_REASON,
                        f"cross-group:{group.id}:replan:{group.version}",
                    )
                return
            if isinstance(action, ApplyCrossAggregateReplanAction):
                try:
                    group = self._repository.apply_cross_aggregate_replan(
                        action.group_id,
                        expected_version=action.expected_version,
                        size_step=loaded.state.contract_rules.size_step,
                    )
                except CrossAggregateReplanUnsafeStateConflict:
                    return
                if self._audit_event is not None:
                    outcome = (
                        "canceled" if group.status == "canceled" else "replanned"
                    )
                    await self._audit_event(
                        loaded.state.run_id,
                        _CROSS_LIFECYCLE_AUDIT_REASON,
                        f"cross-group:{group.id}:{outcome}:{group.version}",
                    )
                return
            if isinstance(action, CreateCrossAggregateGroupAction):
                group = self._repository.create_cross_aggregate_group(
                    loaded.state.run_id,
                    loaded.cycle_ids[action.initiator_side.value],
                    loaded.cycle_ids[action.opposite_side.value],
                    expected_run_version=loaded.run_version,
                    expected_cycle_versions={
                        loaded.cycle_ids[side]: version
                        for side, version in loaded.cycle_versions.items()
                    },
                    expected_runtime_versions={
                        loaded.cycle_ids[side]: version
                        for side, version in loaded.runtime_versions.items()
                    },
                    size_step=loaded.state.contract_rules.size_step,
                    target_layer_count=action.target_depth,
                )
                if self._audit_event is not None:
                    await self._audit_event(
                        loaded.state.run_id,
                        _CROSS_LIFECYCLE_AUDIT_REASON,
                        f"cross-group:{group.id}:planned",
                    )
                return
            if isinstance(action, CreateOrdinaryAction):
                if action.purpose not in {
                    "initial",
                    "replenishment",
                    "base_refill",
                    "take_profit",
                    "cross_take_profit",
                    "emergency_close",
                }:
                    raise ExecutionActionError("ordinary action purpose is invalid")
                if action.purpose == "initial" and action.reduce_only:
                    raise ExecutionActionError("initial entry action is invalid")
                if action.purpose in {
                    "take_profit",
                    "cross_take_profit",
                    "emergency_close",
                } and not action.reduce_only:
                    raise ExecutionActionError("ordinary close action is invalid")
                if action.purpose in {
                    "initial",
                    "replenishment",
                    "base_refill",
                } and action.reduce_only:
                    raise ExecutionActionError("ordinary open action is invalid")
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
                    loaded.state.run_id, cycle_id, purpose=action.purpose
                )
                side_code = "l" if action.side.value == "long" else "s"
                if action.purpose == "initial":
                    client_tag = (
                        f"t-r{loaded.state.run_id}-{side_code}-i-{attempt}"
                    )
                    idempotency_key = (
                        f"run:{loaded.state.run_id}:{action.side.value}:"
                        f"cycle-entry:{attempt}"
                    )
                else:
                    purpose_code = {
                        "replenishment": "r",
                        "base_refill": "b",
                        "take_profit": "t",
                        "cross_take_profit": "c",
                        "emergency_close": "e",
                    }[action.purpose]
                    client_tag = (
                        f"t-r{_base36(loaded.state.run_id)}-{side_code}-"
                        f"m{purpose_code}{_base36(action.layer_no + 1)}-"
                        f"{_base36(attempt)}"
                    )
                    idempotency_key = (
                        f"run:{loaded.state.run_id}:{action.side.value}:"
                        f"local-market:{action.purpose}:{action.layer_no}:"
                        f"{attempt}"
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
                        client_tag=client_tag,
                        requested_quantity=action.quantity,
                        reduce_only=action.reduce_only,
                        idempotency_key=idempotency_key,
                        holder_id=holder_id,
                        layer_no=action.layer_no,
                        attempt_no=attempt,
                        market_order_slip_ratio=(
                            None
                            if action.time_in_force == "gtc"
                            else Decimal("0.01")
                        ),
                        limit_price=action.limit_price,
                        time_in_force=action.time_in_force,
                        cross_aggregate_group_id=(
                            action.cross_aggregate_group_id
                        ),
                        cross_aggregate_leg=action.cross_aggregate_leg,
                        cross_aggregate_group_version=(
                            action.cross_aggregate_group_version
                        ),
                        allocation_mode=action.allocation_mode,
                        base_allocation_quantity=(
                            action.base_allocation_quantity
                        ),
                    )
                )
                if result.status == "completed":
                    if action.purpose == "base_refill":
                        if (
                            action.reference_version is None
                            or result.managed_order_id is None
                        ):
                            raise ExecutionActionError(
                                "base refill binding identity is missing"
                            )
                        bound = self._repository.bind_base_refill_order(
                            cycle_id,
                            action.reference_version,
                            result.managed_order_id,
                        )
                        runtime_versions[action.side.value] = bound.version
                    if self._completed_fill_recovery is None:
                        raise ExecutionActionError(
                            "completed fill recovery is unavailable"
                        )
                    if result.managed_order_id is None:
                        raise ExecutionActionError(
                            "completed entry order identity is missing"
                        )
                    await self._completed_fill_recovery(result.managed_order_id)
            if isinstance(action, CancelPriceOrderAction):
                result = await self._reconciler.submit_cancel(
                    CancelRequest(
                        run_id=loaded.state.run_id,
                        managed_order_id=action.managed_order_id,
                        order_kind=(
                            "ordinary"
                            if action.purpose == "base_refill"
                            else "price_triggered"
                        ),
                        idempotency_key=(
                            f"run:{loaded.state.run_id}:cancel-price:"
                            f"{action.managed_order_id}"
                        ),
                        holder_id=holder_id,
                    )
                )
                if result.status == "completed" and action.purpose == "base_refill":
                    released = self._repository.clear_terminal_base_refill_binding(
                        action.managed_order_id
                    )
                    runtime_versions[action.side.value] = released.version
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
                request = cross_requests.get(id(action))
                if request is None:
                    request = self._price_create_request(
                        loaded,
                        action,
                        holder_id=holder_id,
                        cross_group_versions=cross_group_versions,
                    )
                elif request.cross_aggregate_group_id is not None:
                    request = replace(
                        request,
                        cross_aggregate_group_version=(
                            cross_group_versions[
                                request.cross_aggregate_group_id
                            ]
                        ),
                    )
                cycle_id = request.side_cycle_id
                attempt = request.attempt_no
                side_code = "l" if action.side.value == "long" else "s"
                group_version = request.cross_aggregate_group_version
                result = await self._reconciler.submit_price_create(request)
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
                            cross_aggregate_group_id=(
                                action.cross_aggregate_group_id
                            ),
                            cross_aggregate_leg=action.cross_aggregate_leg,
                            cross_aggregate_group_version=group_version,
                            allocation_mode=action.allocation_mode,
                            base_allocation_quantity=(
                                action.base_allocation_quantity
                            ),
                        )
                    )
                    if result.status == "completed":
                        if action.purpose == "base_refill":
                            if (
                                action.reference_version is None
                                or result.managed_order_id is None
                            ):
                                raise ExecutionActionError(
                                    "base refill binding identity is missing"
                                )
                            bound = self._repository.bind_base_refill_order(
                                cycle_id,
                                action.reference_version,
                                result.managed_order_id,
                            )
                            runtime_versions[action.side.value] = bound.version
                        if self._completed_fill_recovery is None:
                            raise ExecutionActionError(
                                "completed fill recovery is unavailable"
                            )
                        if result.managed_order_id is None:
                            raise ExecutionActionError(
                                "completed fallback order identity is missing"
                            )
                        await self._completed_fill_recovery(
                            result.managed_order_id
                        )
                elif (
                    action.purpose == "base_refill"
                    and result.status == "completed"
                ):
                    if (
                        action.reference_version is None
                        or result.managed_order_id is None
                    ):
                        raise ExecutionActionError(
                            "base refill binding identity is missing"
                        )
                    bound = self._repository.bind_base_refill_order(
                        cycle_id,
                        action.reference_version,
                        result.managed_order_id,
                    )
                    runtime_versions[action.side.value] = bound.version
            elif not isinstance(action, CreateOrdinaryAction):
                raise ExecutionActionError("execution decision action is unsupported")
            if result.status != "completed":
                if (
                    isinstance(action, CreatePriceOrderAction)
                    and action.purpose == "cross_take_profit"
                    and result.code == "gate_create_rejected"
                    and result.managed_order_id is not None
                ):
                    self._repository.release_rejected_cross_price_order(
                        result.managed_order_id
                    )
                raise ExecutionActionError(f"{result.operation}:{result.code}")
            if (
                isinstance(action, CreatePriceOrderAction)
                and action.purpose == "cross_take_profit"
                and action.cross_aggregate_group_id is not None
            ):
                activated = (
                    self._repository.activate_cross_aggregate_group_if_dispatched(
                        action.cross_aggregate_group_id
                    )
                )
                cross_group_versions[action.cross_aggregate_group_id] = (
                    activated.version
                )
            if self._audit_event is not None:
                if result.intent_id is None:
                    raise ExecutionActionError("completed action has no durable intent")
                await self._audit_event(
                    loaded.state.run_id,
                    "order_reconciled",
                    f"intent:{result.intent_id}:{result.operation}:{result.code}",
                )

        prior_sides = {item.side: item for item in loaded.state.sides}
        for projection in decision.projections:
            prior_side = prior_sides[projection.side_state.side]
            side = projection.side_state.side.value
            tracker = projection.take_profit_tracker
            peak = (
                tracker.peak_rate
                if tracker is not None
                else Decimal("0")
            )
            active_tier = tracker.active_tier if tracker is not None else None
            self._repository.update_cycle_trackers(
                loaded.cycle_ids[side],
                expected_cycle_version=loaded.cycle_versions[side],
                expected_runtime_version=runtime_versions[side],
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
                take_profit_peak_price=take_profit_peak_price_after_projection(
                    prior_peak_rate=(
                        prior_side.take_profit_tracker.peak_rate
                        if prior_side.take_profit_tracker is not None
                        else Decimal("0")
                    ),
                    prior_peak_price=prior_side.take_profit_peak_price,
                    projected_peak_rate=peak,
                    market_price=loaded.state.market.last_price,
                ),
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

    def _price_create_request(
        self,
        loaded: LoadedExecutionProjection,
        action: CreatePriceOrderAction,
        *,
        holder_id: str,
        cross_group_versions: dict[int, int],
    ) -> PriceCreateRequest:
        cycle_id = loaded.cycle_ids[action.side.value]
        attempt = self._next_attempt(
            loaded.state.run_id,
            cycle_id,
            action.purpose,
            action.layer_no,
        )
        compact_purpose = {
            "replenishment": "r",
            "base_refill": "b",
            "take_profit": "t",
            "cross_take_profit": "c",
        }.get(action.purpose)
        if compact_purpose is None:
            raise ExecutionActionError("price-order purpose is unsupported")
        side_code = "l" if action.side.value == "long" else "s"
        reference_suffix = (
            f"-v{action.reference_version}"
            if action.purpose == "base_refill"
            and action.reference_version is not None
            else ""
        )
        cross_suffix = (
            f"-g{action.cross_aggregate_group_id}"
            f"{action.cross_aggregate_leg[0]}"
            if action.purpose == "cross_take_profit"
            and action.cross_aggregate_group_id is not None
            and action.cross_aggregate_leg is not None
            else ""
        )
        tag = (
            f"t-g{_base36(action.cross_aggregate_group_id)}"
            f"{action.cross_aggregate_leg[0]}{_base36(attempt)}"
            if action.purpose == "cross_take_profit"
            and action.cross_aggregate_group_id is not None
            and action.cross_aggregate_leg is not None
            else (
                f"t-r{loaded.state.run_id}-{side_code}-{compact_purpose}-"
                f"{action.layer_no}-{attempt}{reference_suffix}"
            )
        )
        operation = (
            f"{action.side.value}_cross_take_profit_{action.trigger_rule}"
            if action.purpose == "cross_take_profit"
            else f"{action.side.value}_{action.purpose}"
        )
        group_version = (
            cross_group_versions.get(
                action.cross_aggregate_group_id,
                action.cross_aggregate_group_version,
            )
            if action.cross_aggregate_group_id is not None
            else None
        )
        return PriceCreateRequest(
            run_id=loaded.state.run_id,
            side_cycle_id=cycle_id,
            expected_run_version=loaded.run_version,
            operation=operation,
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
                f"{reference_suffix}{cross_suffix}"
            ),
            holder_id=holder_id,
            layer_no=action.layer_no,
            attempt_no=attempt,
            cross_aggregate_group_id=action.cross_aggregate_group_id,
            cross_aggregate_leg=action.cross_aggregate_leg,
            cross_aggregate_group_version=group_version,
            allocation_mode=action.allocation_mode,
            base_allocation_quantity=action.base_allocation_quantity,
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
                or order.cross_aggregate_group_id
                != action.cross_aggregate_group_id
                or order.cross_aggregate_leg != action.cross_aggregate_leg
            ):
                raise ExecutionActionError("crossed price order state conflicts")
            if order.layer_no is None:
                raise ExecutionActionError("crossed price order layer is missing")
            return order.layer_no, order.attempt_no

    def _next_ordinary_attempt(
        self, run_id: int, cycle_id: int, *, purpose: str = "initial"
    ) -> int:
        with self._database.session() as session:
            previous = session.scalar(
                select(ManagedOrder)
                .where(
                    ManagedOrder.run_id == run_id,
                    ManagedOrder.side_cycle_id == cycle_id,
                    ManagedOrder.kind == "ordinary",
                    ManagedOrder.purpose == purpose,
                )
                .order_by(ManagedOrder.attempt_no.desc(), ManagedOrder.id.desc())
                .limit(1)
            )
            return 1 if previous is None else previous.attempt_no + 1


__all__ = ["ExecutionActionError", "ExecutionActionExecutor"]
