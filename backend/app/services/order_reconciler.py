"""Non-looping coordination for durable Gate order execution and recovery.

This facade deliberately owns repository preparation and dispatch authorization.
Callers never receive a write permit and unresolved writes are only observed by
the dedicated query-only recovery paths.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Callable, Literal

from app.services.execution_repository import (
    ExecutionRepositoryError,
    PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR,
    RepositoryValidationError,
    StateConflict,
)
from app.services.gate_client import GateApiError, GateOutcomeUnknown
from app.services.gate_trading_client import (
    GateClockError,
    GatePaginationTruncated,
    GatePreSendValidationError,
    GatePriceTriggerCrossed,
    GateTradingProtocolError,
)


CoordinationStatus = Literal["completed", "pause_required", "manual_recovery"]


@dataclass(frozen=True)
class CoordinationResult:
    status: CoordinationStatus
    operation: str
    code: str
    intent_id: int | None = None
    managed_order_id: int | None = None
    gate_order_id: str | None = None
    gate_price_order_id: str | None = None
    replacement_allowed: bool = False
    accepted_fills: int = 0

    def __post_init__(self) -> None:
        if self.status not in {"completed", "pause_required", "manual_recovery"}:
            raise ValueError("coordination status is unsupported")


@dataclass(frozen=True)
class OrdinaryCreateRequest:
    run_id: int
    side_cycle_id: int
    expected_run_version: int
    operation: str
    purpose: str
    client_tag: str
    requested_quantity: Decimal
    reduce_only: bool
    idempotency_key: str
    holder_id: str
    layer_no: int | None = None
    attempt_no: int = 1
    market_order_slip_ratio: Decimal | None = None
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    cross_aggregate_group_version: int | None = None
    allocation_mode: str | None = None
    base_allocation_quantity: Decimal | None = None
    limit_price: Decimal | None = None
    time_in_force: Literal["ioc", "gtc"] = "ioc"


@dataclass(frozen=True)
class PriceCreateRequest:
    run_id: int
    side_cycle_id: int
    expected_run_version: int
    operation: str
    purpose: str
    client_tag: str
    requested_quantity: Decimal
    trigger_price: Decimal
    expiration: int
    max_trade_age_seconds: int
    full_close: bool
    idempotency_key: str
    holder_id: str
    layer_no: int | None = None
    attempt_no: int = 1
    cross_aggregate_group_id: int | None = None
    cross_aggregate_leg: str | None = None
    cross_aggregate_group_version: int | None = None
    allocation_mode: str | None = None
    base_allocation_quantity: Decimal | None = None


@dataclass(frozen=True)
class CancelRequest:
    run_id: int
    managed_order_id: int
    order_kind: Literal["ordinary", "price_triggered"]
    idempotency_key: str
    holder_id: str

    def __post_init__(self) -> None:
        if self.order_kind not in {"ordinary", "price_triggered"}:
            raise ValueError("order_kind is unsupported")


@dataclass(frozen=True)
class FillRecoveryRequest:
    settle: str
    contract: str
    overlap_seconds: int = 60
    bootstrap_window_seconds: int = 3_600
    max_lookback_seconds: int = 86_400
    max_recovery_requests: int = 1_536
    max_recovery_items: int = 20_000


@dataclass(frozen=True)
class _OrderIdentity:
    id: int


@dataclass(frozen=True)
class _PreparedPair:
    intent: object
    order: _OrderIdentity


class OrderReconciler:
    """Single-operation facade; it contains no strategy or retry loop."""

    def __init__(
        self,
        *,
        repository,
        ordinary,
        price,
        preflight,
        fill_recovery,
        execution_guard: Callable[[], None] | None = None,
    ) -> None:
        if execution_guard is not None and not callable(execution_guard):
            raise ValueError("execution guard must be callable")
        self._repository = repository
        self._ordinary = ordinary
        self._price = price
        self._preflight = preflight
        self._fill_recovery = fill_recovery
        self._execution_guard = execution_guard

    def _assert_execution_open(self) -> None:
        if self._execution_guard is not None:
            result = self._execution_guard()
            if result is not None:
                raise TypeError("execution guard must be synchronous")

    async def submit_ordinary_create(
        self, request: OrdinaryCreateRequest
    ) -> CoordinationResult:
        try:
            self._assert_execution_open()
            prepared = self._repository.prepare_ordinary_order_create(
                request.run_id,
                request.side_cycle_id,
                expected_run_version=request.expected_run_version,
                operation=request.operation,
                purpose=request.purpose,
                client_tag=request.client_tag,
                requested_quantity=request.requested_quantity,
                reduce_only=request.reduce_only,
                market_order_slip_ratio=request.market_order_slip_ratio,
                idempotency_key=request.idempotency_key,
                layer_no=request.layer_no,
                attempt_no=request.attempt_no,
                cross_aggregate_group_id=request.cross_aggregate_group_id,
                cross_aggregate_leg=request.cross_aggregate_leg,
                cross_aggregate_group_version=(
                    request.cross_aggregate_group_version
                ),
                allocation_mode=request.allocation_mode,
                base_allocation_quantity=request.base_allocation_quantity,
                limit_price=request.limit_price,
                time_in_force=request.time_in_force,
            )
            if prepared.intent.status != "prepared" or prepared.order.status != "prepared":
                return await self.reconcile_order(prepared.intent.id, prepared.order.id)
            self._assert_execution_open()
            permit = self._repository.begin_intent_dispatch(
                prepared.intent.id,
                prepared.order.id,
                request.holder_id,
                expected_intent_version=prepared.intent.version,
                expected_order_version=prepared.order.version,
            )
            self._assert_execution_open()
            observed = await self._ordinary.create_ordinary_order(permit)
            route = self._repository.inspect_order_reconcile_route(
                prepared.intent.id, prepared.order.id
            )
            return self._project_durable_route(route)
        except StateConflict:
            return await self._resume_prepared_race(
                locals().get("prepared"), "create_ordinary"
            )
        except GateClockError:
            return self._result_from_prepared(
                "pause_required", "create_ordinary", "gate_clock_unavailable", locals()
            )
        except GateOutcomeUnknown:
            return self._result_from_prepared(
                "pause_required", "create_ordinary", "gate_outcome_unknown", locals()
            )
        except GateApiError:
            return self._result_from_prepared(
                "manual_recovery", "create_ordinary", "gate_create_rejected", locals()
            )
        except (ExecutionRepositoryError, GateTradingProtocolError, ValueError):
            return self._result_from_prepared(
                "manual_recovery", "create_ordinary", "local_validation_failed", locals()
            )

    async def submit_price_create(
        self, request: PriceCreateRequest
    ) -> CoordinationResult:
        try:
            self._assert_execution_open()
            prepared = self._repository.prepare_price_order_create(
                request.run_id,
                request.side_cycle_id,
                expected_run_version=request.expected_run_version,
                operation=request.operation,
                purpose=request.purpose,
                client_tag=request.client_tag,
                requested_quantity=request.requested_quantity,
                trigger_price=request.trigger_price,
                expiration=request.expiration,
                max_trade_age_seconds=request.max_trade_age_seconds,
                full_close=request.full_close,
                idempotency_key=request.idempotency_key,
                layer_no=request.layer_no,
                attempt_no=request.attempt_no,
                cross_aggregate_group_id=request.cross_aggregate_group_id,
                cross_aggregate_leg=request.cross_aggregate_leg,
                cross_aggregate_group_version=(
                    request.cross_aggregate_group_version
                ),
                allocation_mode=request.allocation_mode,
                base_allocation_quantity=request.base_allocation_quantity,
            )
            if prepared.intent.status != "prepared" or prepared.order.status != "prepared":
                return await self.reconcile_order(prepared.intent.id, prepared.order.id)
            self._assert_execution_open()
            permit = self._repository.begin_intent_dispatch(
                prepared.intent.id,
                prepared.order.id,
                request.holder_id,
                expected_intent_version=prepared.intent.version,
                expected_order_version=prepared.order.version,
            )
            self._assert_execution_open()
            ack = await self._price.create_price_order(permit)
            route = self._repository.inspect_order_reconcile_route(
                prepared.intent.id, prepared.order.id
            )
            return self._project_durable_route(route)
        except GateOutcomeUnknown:
            result = self._price_unknown_result(locals())
            return result
        except GateApiError:
            return self._result_from_prepared(
                "manual_recovery",
                "create_price_triggered",
                "gate_create_rejected",
                locals(),
            )
        except GatePriceTriggerCrossed:
            prepared = locals().get("prepared")
            if prepared is None:
                return self._result_from_prepared(
                    "manual_recovery",
                    "create_price_triggered",
                    "local_validation_failed",
                    locals(),
                )
            try:
                route = self._repository.inspect_order_reconcile_route(
                    prepared.intent.id,
                    prepared.order.id,
                )
            except (ExecutionRepositoryError, ValueError, AttributeError):
                return self._result_from_prepared(
                    "manual_recovery",
                    "create_price_triggered",
                    "reconcile_conflict",
                    locals(),
                )
            return self._project_durable_route(route)
        except (GateClockError, GatePreSendValidationError):
            return self._result_from_prepared(
                "pause_required",
                "create_price_triggered",
                "price_preflight_blocked",
                locals(),
            )
        except StateConflict:
            return await self._resume_prepared_race(
                locals().get("prepared"), "create_price_triggered"
            )
        except (ExecutionRepositoryError, GateTradingProtocolError, ValueError):
            return self._result_from_prepared(
                "manual_recovery",
                "create_price_triggered",
                "local_validation_failed",
                locals(),
            )

    async def submit_cancel(self, request: CancelRequest) -> CoordinationResult:
        """Persist the cancel intent, then mint exactly one DELETE authority."""

        if request.order_kind not in {"ordinary", "price_triggered"}:
            return CoordinationResult(
                "manual_recovery",
                "cancel",
                "invalid_order_kind",
                managed_order_id=request.managed_order_id,
            )
        operation = f"cancel_{request.order_kind}"
        try:
            self._assert_execution_open()
            if request.order_kind == "ordinary":
                prepare = self._repository.prepare_ordinary_order_cancel
            elif request.order_kind == "price_triggered":
                prepare = self._repository.prepare_price_order_cancel
            else:
                return CoordinationResult(
                    "manual_recovery",
                    "cancel",
                    "invalid_order_kind",
                    managed_order_id=request.managed_order_id,
                )
            intent = prepare(
                request.run_id,
                request.managed_order_id,
                idempotency_key=request.idempotency_key,
            )
            route = self._repository.inspect_order_reconcile_route(
                intent.id, request.managed_order_id
            )
            if intent.status != "prepared" or route.order_status not in {
                "submitted",
                "open",
                "partially_filled",
            }:
                return await self.reconcile_order(intent.id, request.managed_order_id)
            self._assert_execution_open()
            permit = self._repository.begin_intent_dispatch(
                intent.id,
                request.managed_order_id,
                request.holder_id,
                expected_intent_version=intent.version,
                expected_order_version=route.managed_order_version,
            )
            self._assert_execution_open()
            if request.order_kind == "ordinary":
                observed = await self._ordinary.cancel_ordinary_order(permit)
                gate_order_id = observed.gate_id
                gate_price_order_id = None
            elif request.order_kind == "price_triggered":
                observed = await self._price.cancel_price_order(permit)
                gate_order_id = observed.trade_id
                gate_price_order_id = route.gate_price_order_id
            else:
                return CoordinationResult(
                    "manual_recovery",
                    "cancel",
                    "invalid_order_kind",
                    intent.id,
                    request.managed_order_id,
                )
            route = self._repository.inspect_order_reconcile_route(
                intent.id, request.managed_order_id
            )
            return self._project_durable_route(route)
        except GateClockError:
            return CoordinationResult(
                "pause_required",
                operation,
                "gate_clock_unavailable",
                locals().get("intent").id if locals().get("intent") is not None else None,
                request.managed_order_id,
            )
        except StateConflict:
            prepared_cancel = None
            if locals().get("intent") is not None:
                prepared_cancel = _PreparedPair(
                    intent=locals()["intent"],
                    order=_OrderIdentity(request.managed_order_id),
                )
            return await self._resume_prepared_race(prepared_cancel, operation)
        except GateOutcomeUnknown:
            return CoordinationResult(
                "pause_required",
                operation,
                "gate_cancel_unknown",
                locals().get("intent").id if locals().get("intent") is not None else None,
                request.managed_order_id,
            )
        except (GateApiError, GateTradingProtocolError):
            return CoordinationResult(
                "pause_required",
                operation,
                "gate_cancel_unconfirmed",
                locals().get("intent").id if locals().get("intent") is not None else None,
                request.managed_order_id,
            )
        except (ExecutionRepositoryError, ValueError, AttributeError):
            return CoordinationResult(
                "manual_recovery",
                operation,
                "local_validation_failed",
                locals().get("intent").id if locals().get("intent") is not None else None,
                request.managed_order_id,
            )

    async def reconcile_order(
        self, intent_id: int, managed_order_id: int
    ) -> CoordinationResult:
        try:
            route = self._repository.inspect_order_reconcile_route(
                intent_id, managed_order_id
            )
        except (ExecutionRepositoryError, ValueError):
            return CoordinationResult(
                "manual_recovery",
                "reconcile_order",
                "durable_route_invalid",
                intent_id,
                managed_order_id,
            )
        operation = route.kind
        if route.intent_status == "failed" or route.order_status == "failed":
            return self._route_result(
                route, "manual_recovery", "durable_execution_failed"
            )
        if route.kind == "create_price_triggered" and route.gate_price_order_id is None:
            if route.intent_status in {"dispatching", "unknown"}:
                return self._route_result(
                    route, "manual_recovery", "price_parent_id_unavailable"
                )
        refreshable_price_parent = (
            route.kind == "create_price_triggered"
            and route.gate_price_order_id is not None
            and route.gate_order_id is None
            and route.order_status in {"open", "unknown"}
        )
        if self._route_is_completed(route) and not refreshable_price_parent:
            return self._route_result(route, "completed", "already_completed")
        try:
            if route.kind == "create_ordinary":
                observed = await self._ordinary.recover_ordinary_create(
                    intent_id, managed_order_id
                )
                if observed is None:
                    return self._route_result(
                        route, "pause_required", "ordinary_absence_ambiguous"
                    )
                return self._reload_and_project_route(route)
            if route.kind == "create_price_triggered":
                await self._price.reconcile_price_order(
                    intent_id, managed_order_id
                )
                return self._reload_and_project_route(route)
            if route.kind == "cancel_ordinary":
                await self._ordinary.recover_ordinary_cancel(
                    intent_id, managed_order_id
                )
                return self._reload_and_project_route(route)
            if route.kind == "cancel_price_triggered":
                await self._price.recover_price_cancel(
                    intent_id, managed_order_id
                )
                return self._reload_and_project_route(route)
            return self._route_result(
                route, "manual_recovery", "durable_route_invalid"
            )
        except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError, GateClockError):
            return self._route_result(
                route, "pause_required", "gate_query_unconfirmed"
            )
        except StateConflict:
            return self._route_result(
                route, "pause_required", "reconcile_conflict"
            )
        except (ExecutionRepositoryError, ValueError, AttributeError):
            return self._route_result(
                route, "manual_recovery", "reconcile_conflict"
            )

    async def reconcile_account_action(
        self,
        action_id: int,
        *,
        kind: Literal["set_position_mode", "set_leverage"],
        target_leverage: Decimal | None = None,
        managed_position_contracts: frozenset[str] = frozenset(),
    ) -> CoordinationResult:
        if kind not in {"set_position_mode", "set_leverage"}:
            return CoordinationResult(
                "manual_recovery",
                "reconcile_account_action",
                "invalid_account_action_kind",
            )
        try:
            durable_status = self._preflight.inspect_account_action_reconcile_status(
                action_id,
                kind=kind,
                target_leverage=target_leverage,
                managed_position_contracts=managed_position_contracts,
            )
            if durable_status == "confirmed":
                return CoordinationResult(
                    "completed", kind, "account_state_confirmed"
                )
            if kind == "set_position_mode":
                candidate = await self._preflight.reconcile_position_mode(action_id)
            elif kind == "set_leverage" and target_leverage is not None:
                candidate = await self._preflight.reconcile_dual_cross_leverage(
                    action_id,
                    target_leverage=target_leverage,
                    managed_position_contracts=managed_position_contracts,
                )
            else:
                raise ValueError("account action request is incomplete")
            if candidate.status == "confirmed":
                return CoordinationResult(
                    "completed", kind, "account_state_confirmed"
                )
            return CoordinationResult(
                "pause_required", kind, "account_state_unconfirmed"
            )
        except (GateOutcomeUnknown, GateApiError, GateTradingProtocolError, GateClockError):
            return CoordinationResult(
                "pause_required", kind, "gate_query_unconfirmed"
            )
        except StateConflict:
            try:
                durable_status = self._preflight.inspect_account_action_reconcile_status(
                    action_id,
                    kind=kind,
                    target_leverage=target_leverage,
                    managed_position_contracts=managed_position_contracts,
                )
                if durable_status == "confirmed":
                    return CoordinationResult(
                        "completed", kind, "account_state_confirmed"
                    )
                if durable_status in {"dispatching", "submitted", "unknown"}:
                    return CoordinationResult(
                        "pause_required", kind, "account_state_unconfirmed"
                    )
            except (ExecutionRepositoryError, ValueError):
                pass
            return CoordinationResult(
                "manual_recovery", kind, "account_action_invalid"
            )
        except (ExecutionRepositoryError, ValueError):
            return CoordinationResult(
                "manual_recovery", kind, "account_action_invalid"
            )

    async def recover_fills(
        self, request: FillRecoveryRequest
    ) -> CoordinationResult:
        try:
            snapshot = await self._fill_recovery.snapshot(
                request.settle,
                request.contract,
                overlap_seconds=request.overlap_seconds,
                bootstrap_window_seconds=request.bootstrap_window_seconds,
                max_lookback_seconds=request.max_lookback_seconds,
                max_recovery_requests=request.max_recovery_requests,
                max_recovery_items=request.max_recovery_items,
            )
            if snapshot.discrepancies:
                return CoordinationResult(
                    "pause_required", "recover_fills", "fill_snapshot_discrepancy"
                )
            accepted_fills, _watermark = self._fill_recovery.ingest(snapshot)
            count = len(accepted_fills)
            return CoordinationResult(
                "completed", "recover_fills", "fills_ingested", accepted_fills=count
            )
        except (GatePaginationTruncated, GateOutcomeUnknown, GateApiError, GateClockError):
            return CoordinationResult(
                "pause_required", "recover_fills", "fill_snapshot_incomplete"
            )
        except (GateTradingProtocolError, StateConflict):
            return CoordinationResult(
                "pause_required", "recover_fills", "fill_recovery_conflict"
            )
        except (ExecutionRepositoryError, ValueError):
            return CoordinationResult(
                "manual_recovery", "recover_fills", "fill_recovery_invalid"
            )

    def _price_unknown_result(self, scope: dict[str, object]) -> CoordinationResult:
        prepared = scope.get("prepared")
        if prepared is not None:
            try:
                route = self._repository.inspect_order_reconcile_route(
                    prepared.intent.id, prepared.order.id
                )
                if route.gate_price_order_id is None:
                    return self._route_result(
                        route,
                        "manual_recovery",
                        "price_parent_id_unavailable",
                    )
                return self._route_result(
                    route, "pause_required", "gate_outcome_unknown"
                )
            except (ExecutionRepositoryError, ValueError, AttributeError):
                pass
        return self._result_from_prepared(
            "manual_recovery",
            "create_price_triggered",
            "price_parent_id_unavailable",
            scope,
        )

    @staticmethod
    def _route_is_completed(route) -> bool:
        if route.kind == "create_ordinary":
            return route.intent_status in {"submitted", "confirmed"} and route.order_status in {
                "open",
                "partially_filled",
                "cancel_pending",
                "unknown",
                "filled",
                "canceled",
            }
        if route.kind == "create_price_triggered":
            return (
                route.gate_price_order_id is not None
                and route.intent_status in {"submitted", "confirmed"}
                and (
                    (
                        route.order_status
                        in {"open", "cancel_pending", "unknown", "canceled"}
                        and route.gate_order_id is None
                    )
                    or (
                        route.gate_order_id is not None
                        and route.order_status
                        in {"submitted", "open", "partially_filled", "filled", "canceled"}
                    )
                )
            )
        if route.kind == "cancel_ordinary":
            return (
                route.intent_status == "confirmed"
                and route.gate_order_id is not None
                and route.order_status in {"filled", "canceled"}
            )
        if route.kind == "cancel_price_triggered":
            return (
                route.intent_status == "confirmed"
                and route.gate_price_order_id is not None
                and (
                    (route.order_status == "canceled" and route.gate_order_id is None)
                    or (
                        route.gate_order_id is not None
                        and route.order_status
                        in {"submitted", "open", "partially_filled", "filled", "canceled"}
                    )
                )
            )
        return False

    @staticmethod
    def _completed_route_code(route) -> str:
        if route.kind == "cancel_ordinary":
            return f"cancel_{route.order_status}"
        if route.kind == "cancel_price_triggered":
            return "price_triggered" if route.gate_order_id is not None else "cancel_canceled"
        if route.kind == "create_price_triggered" and route.gate_order_id is not None:
            return "price_triggered"
        return f"order_{route.order_status}"

    def _project_durable_route(self, route) -> CoordinationResult:
        if (
            route.kind == "create_price_triggered"
            and route.intent_status == "failed"
            and getattr(route, "intent_error_code", None)
            == PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
            and route.order_status == "canceled"
            and route.gate_order_id is None
            and route.gate_price_order_id is None
        ):
            return self._route_result(
                route,
                "completed",
                PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR,
            )
        if route.intent_status == "failed" or route.order_status == "failed":
            return self._route_result(
                route, "manual_recovery", "durable_execution_failed"
            )
        if self._route_is_completed(route):
            return self._route_result(
                route, "completed", self._completed_route_code(route)
            )
        return self._route_result(
            route, "pause_required", "durable_state_unconfirmed"
        )

    async def _resume_prepared_race(self, prepared, operation: str) -> CoordinationResult:
        if prepared is None:
            return CoordinationResult(
                "manual_recovery", operation, "local_validation_failed"
            )
        try:
            route = self._repository.inspect_order_reconcile_route(
                prepared.intent.id, prepared.order.id
            )
        except (ExecutionRepositoryError, ValueError, AttributeError):
            return CoordinationResult(
                "manual_recovery",
                operation,
                "reconcile_conflict",
                getattr(prepared.intent, "id", None),
                getattr(prepared.order, "id", None),
            )
        if route.intent_status == "prepared":
            return self._route_result(
                route, "pause_required", "dispatch_race_pending"
            )
        if (
            route.kind == "create_price_triggered"
            and route.intent_status == "dispatching"
            and route.gate_price_order_id is None
        ):
            return self._route_result(
                route, "pause_required", "dispatch_race_pending"
            )
        return await self.reconcile_order(route.intent_id, route.managed_order_id)

    def _reload_and_project_route(self, previous_route) -> CoordinationResult:
        try:
            current_route = self._repository.inspect_order_reconcile_route(
                previous_route.intent_id, previous_route.managed_order_id
            )
        except (ExecutionRepositoryError, ValueError, AttributeError):
            return self._route_result(
                previous_route, "manual_recovery", "reconcile_conflict"
            )
        return self._project_durable_route(current_route)

    @staticmethod
    def _route_result(
        route,
        status: CoordinationStatus,
        code: str,
        *,
        gate_order_id: str | None = None,
        gate_price_order_id: str | None = None,
        replacement_allowed: bool | None = None,
    ) -> CoordinationResult:
        return CoordinationResult(
            status,
            route.kind,
            code,
            route.intent_id,
            route.managed_order_id,
            gate_order_id=(gate_order_id if gate_order_id is not None else route.gate_order_id),
            gate_price_order_id=(
                gate_price_order_id
                if gate_price_order_id is not None
                else route.gate_price_order_id
            ),
            replacement_allowed=(
                route.replacement_allowed
                if replacement_allowed is None
                else replacement_allowed
            ),
        )

    @staticmethod
    def _result_from_prepared(
        status: CoordinationStatus,
        operation: str,
        code: str,
        scope: dict[str, object],
    ) -> CoordinationResult:
        prepared = scope.get("prepared")
        return CoordinationResult(
            status,
            operation,
            code,
            getattr(getattr(prepared, "intent", None), "id", None),
            getattr(getattr(prepared, "order", None), "id", None),
        )


__all__ = [
    "CancelRequest",
    "CoordinationResult",
    "FillRecoveryRequest",
    "OrdinaryCreateRequest",
    "OrderReconciler",
    "PriceCreateRequest",
]
