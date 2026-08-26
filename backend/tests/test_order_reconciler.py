from __future__ import annotations

from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest

from app.services.gate_client import GateClockError
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.gate_trading_client import (
    GatePreSendValidationError,
    GatePriceTriggerCrossed,
)
from app.services.order_reconciler import (
    CancelRequest,
    CoordinationResult,
    FillRecoveryRequest,
    OrdinaryCreateRequest,
    OrderReconciler,
    PriceCreateRequest,
)


class _Record:
    def __init__(self, **values):
        self.__dict__.update(values)


class _Repository:
    def __init__(self, prepared, route=None):
        self.prepared = prepared
        self.route = route
        self.calls = []

    def prepare_ordinary_order_create(self, *args, **kwargs):
        self.calls.append(("prepare_ordinary", args, kwargs))
        return self.prepared

    def prepare_price_order_create(self, *args, **kwargs):
        self.calls.append(("prepare_price", args, kwargs))
        return self.prepared

    def prepare_ordinary_order_cancel(self, *args, **kwargs):
        self.calls.append(("prepare_cancel", args, kwargs))
        return self.prepared.intent

    def inspect_order_reconcile_route(self, intent_id, managed_order_id):
        self.calls.append(("route", intent_id, managed_order_id))
        return self.route

    def begin_intent_dispatch(self, *args, **kwargs):
        self.calls.append(("begin", args, kwargs))
        return "permit"


class _Ordinary:
    def __init__(self):
        self.created = []
        self.recovered_cancel = []

    async def create_ordinary_order(self, permit):
        self.created.append(permit)
        return _Record(gate_id="9007199254740993", lifecycle_state="open")

    async def recover_ordinary_create(self, intent_id, managed_order_id):
        raise AssertionError("ordinary recovery was not expected")

    async def recover_ordinary_cancel(self, intent_id, managed_order_id):
        self.recovered_cancel.append((intent_id, managed_order_id))
        return _Record(gate_id="9007199254740993", lifecycle_state="canceled")


class _Price:
    def __init__(self):
        self.created = []
        self.reconciled = []

    async def create_price_order(self, permit):
        self.created.append(permit)
        return _Record(parent_id="7000000000000001")

    async def reconcile_price_order(self, intent_id, managed_order_id):
        self.reconciled.append((intent_id, managed_order_id))
        return _Record(
            parent_id="7000000000000001", lifecycle_state="open", trade_id=None
        )


class _CrossedPrice(_Price):
    def __init__(self, repository, crossed_route):
        super().__init__()
        self.repository = repository
        self.crossed_route = crossed_route

    async def create_price_order(self, permit):
        self.created.append(permit)
        self.repository.route = self.crossed_route
        raise GatePriceTriggerCrossed(
            "price trigger is not strictly beyond the latest trade"
        )


class _StalePrice(_Price):
    async def create_price_order(self, permit):
        self.created.append(permit)
        raise GatePreSendValidationError("Gate latest trade is stale")


class _UpdatingPrice(_Price):
    def __init__(self, repository, updated_route):
        super().__init__()
        self.repository = repository
        self.updated_route = updated_route

    async def reconcile_price_order(self, intent_id, managed_order_id):
        observed = await super().reconcile_price_order(intent_id, managed_order_id)
        self.repository.route = self.updated_route
        return observed


class _ConflictingPrice(_Price):
    async def reconcile_price_order(self, intent_id, managed_order_id):
        from app.services.execution_repository import StateConflict

        raise StateConflict("Gate returned a conflicting child")


class _FillRecovery:
    def __init__(self, fills):
        self.fills = tuple(fills)

    async def snapshot(self, *args, **kwargs):
        return _Record(discrepancies=())

    def ingest(self, snapshot):
        return self.fills, _Record(last_gate_fill_id="99")


class _ClockOrdinary(_Ordinary):
    async def create_ordinary_order(self, permit):
        raise GateClockError("clock unavailable")

    async def cancel_ordinary_order(self, permit):
        raise GateClockError("clock unavailable")

    async def recover_ordinary_create(self, intent_id, managed_order_id):
        raise GateClockError("clock unavailable")


class _ClockPreflight:
    def inspect_account_action_reconcile_status(self, *args, **kwargs):
        raise GateClockError("clock unavailable")


class _ClockFillRecovery:
    async def snapshot(self, *args, **kwargs):
        raise GateClockError("clock unavailable")


class _RaceOrdinary(_Ordinary):
    async def create_ordinary_order(self, permit):
        raise AssertionError("dispatch race loser must not POST")

    async def recover_ordinary_create(self, intent_id, managed_order_id):
        return _Record(gate_id="9007199254740993", lifecycle_state="open")


class _UpdatingOrdinary(_Ordinary):
    def __init__(self, repository, updated_route):
        super().__init__()
        self.repository = repository
        self.updated_route = updated_route

    async def recover_ordinary_create(self, intent_id, managed_order_id):
        self.repository.route = self.updated_route
        return _Record(gate_id="9007199254740993", lifecycle_state="open")

    async def recover_ordinary_cancel(self, intent_id, managed_order_id):
        observed = await super().recover_ordinary_cancel(intent_id, managed_order_id)
        self.repository.route = self.updated_route
        return observed


class _AccountConfirmRace:
    def __init__(self):
        self.statuses = ["unknown", "confirmed"]
        self.gate_queries = 0

    def inspect_account_action_reconcile_status(self, *args, **kwargs):
        return self.statuses.pop(0)

    async def reconcile_position_mode(self, action_id):
        self.gate_queries += 1
        from app.services.execution_repository import StateConflict

        raise StateConflict("concurrent confirmation won")


class _AccountUnknownRace:
    def __init__(self):
        self.statuses = ["submitted", "unknown"]
        self.gate_queries = 0

    def inspect_account_action_reconcile_status(self, *args, **kwargs):
        return self.statuses.pop(0)

    async def reconcile_position_mode(self, action_id):
        self.gate_queries += 1
        from app.services.execution_repository import StateConflict

        raise StateConflict("concurrent mismatch won")


class _ConfirmedPreflight:
    def __init__(self):
        self.gate_queries = 0
        self.route_queries = 0

    def inspect_account_action_reconcile_status(self, *args, **kwargs):
        self.route_queries += 1
        return "confirmed"


class _ManagedLeveragePreflight:
    def __init__(self):
        self.calls = []

    def inspect_account_action_reconcile_status(self, action_id, **kwargs):
        self.calls.append(("inspect", action_id, kwargs))
        return "unknown"

    async def reconcile_dual_cross_leverage(self, action_id, **kwargs):
        self.calls.append(("reconcile", action_id, kwargs))
        return _Record(status="confirmed")

    async def reconcile_position_mode(self, action_id):
        self.gate_queries += 1
        raise AssertionError("confirmed account action must not query Gate")


def _prepared(*, kind="ordinary", intent_status="prepared", order_status="prepared"):
    return _Record(
        intent=_Record(id=11, version=2, status=intent_status),
        order=_Record(id=22, version=4, status=order_status, kind=kind),
    )


def _service(repository, ordinary=None, price=None, execution_guard=None):
    return OrderReconciler(
        repository=repository,
        ordinary=ordinary or _Ordinary(),
        price=price or _Price(),
        preflight=_Record(),
        fill_recovery=_Record(),
        execution_guard=execution_guard,
    )


def test_request_and_result_contracts_are_frozen_and_sanitized():
    request = OrdinaryCreateRequest(
        run_id=1,
        side_cycle_id=2,
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-create-1",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="create-1",
        holder_id="worker-1",
    )
    with pytest.raises(FrozenInstanceError):
        request.run_id = 9  # type: ignore[misc]

    result = CoordinationResult(
        status="pause_required",
        operation="create_ordinary",
        code="gate_outcome_unknown",
        intent_id=11,
        managed_order_id=22,
    )
    assert result.status == "pause_required"
    assert "secret" not in repr(result).lower()


def test_cancel_request_rejects_unsupported_order_kind_at_runtime():
    with pytest.raises(ValueError, match="order_kind"):
        CancelRequest(
            run_id=1,
            managed_order_id=22,
            order_kind="bogus",  # type: ignore[arg-type]
            idempotency_key="cancel-bogus",
            holder_id="worker-1",
        )


@pytest.mark.asyncio
async def test_submit_cancel_fails_closed_before_repository_if_kind_is_tampered():
    request = CancelRequest(
        run_id=1,
        managed_order_id=22,
        order_kind="ordinary",
        idempotency_key="cancel-tampered",
        holder_id="worker-1",
    )
    object.__setattr__(request, "order_kind", "bogus")
    repository = _Repository(_prepared())
    service = _service(repository)

    result = await service.submit_cancel(request)

    assert result.status == "manual_recovery"
    assert result.code == "invalid_order_kind"
    assert repository.calls == []


@pytest.mark.asyncio
async def test_submit_ordinary_create_owns_prepare_begin_and_dispatch():
    repository = _Repository(
        _prepared(),
        route=_Record(
            intent_id=11,
            managed_order_id=22,
            kind="create_ordinary",
            intent_status="submitted",
            order_status="open",
            gate_order_id="9007199254740993",
            gate_price_order_id=None,
            replacement_allowed=False,
        ),
    )
    ordinary = _Ordinary()
    service = _service(repository, ordinary=ordinary)
    result = await service.submit_ordinary_create(
        OrdinaryCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-create-1",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="create-1",
            holder_id="worker-1",
        )
    )

    assert result.status == "completed"
    assert [call[0] for call in repository.calls] == ["prepare_ordinary", "begin", "route"]
    assert ordinary.created == ["permit"]
    assert result.intent_id == 11
    assert result.managed_order_id == 22


@pytest.mark.asyncio
async def test_closed_execution_fence_blocks_before_order_prepare():
    repository = _Repository(_prepared())
    fence = ExecutionFence()
    fence.poison("PRIVATE_STREAM_FAILED")
    service = _service(repository, execution_guard=fence.assert_open)

    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        await service.submit_ordinary_create(
            OrdinaryCreateRequest(
                run_id=1,
                side_cycle_id=2,
                expected_run_version=1,
                operation="long_open",
                purpose="initial",
                client_tag="t-fenced-before-prepare",
                requested_quantity=Decimal("2"),
                reduce_only=False,
                idempotency_key="fenced-before-prepare",
                holder_id="worker-1",
            )
        )

    assert repository.calls == []


@pytest.mark.asyncio
async def test_execution_fence_rechecks_before_begin_intent_dispatch():
    fence = ExecutionFence()

    class PoisoningRepository(_Repository):
        def prepare_ordinary_order_create(self, *args, **kwargs):
            prepared = super().prepare_ordinary_order_create(*args, **kwargs)
            fence.poison("PRIVATE_STREAM_FAILED")
            return prepared

    repository = PoisoningRepository(_prepared())
    service = _service(repository, execution_guard=fence.assert_open)

    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        await service.submit_ordinary_create(
            OrdinaryCreateRequest(
                run_id=1,
                side_cycle_id=2,
                expected_run_version=1,
                operation="long_open",
                purpose="initial",
                client_tag="t-fenced-before-dispatch",
                requested_quantity=Decimal("2"),
                reduce_only=False,
                idempotency_key="fenced-before-dispatch",
                holder_id="worker-1",
            )
        )

    assert [call[0] for call in repository.calls] == ["prepare_ordinary"]


@pytest.mark.asyncio
async def test_submit_ordinary_projects_terminal_result_from_durable_route():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_ordinary",
        intent_status="confirmed",
        order_status="filled",
        gate_order_id="9007199254740993",
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)
    service = _service(repository)

    result = await service.submit_ordinary_create(
        OrdinaryCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-terminal-create",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="terminal-create",
            holder_id="worker-1",
        )
    )

    assert result.status == "completed"
    assert result.code == "order_filled"
    assert result.gate_order_id == "9007199254740993"
    assert [call[0] for call in repository.calls][-1] == "route"


@pytest.mark.asyncio
async def test_submit_price_projects_crossed_before_send_as_completed():
    crossed_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="failed",
        intent_error_code="price_trigger_crossed_before_send",
        order_status="canceled",
        gate_order_id=None,
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(
        _prepared(kind="price_triggered"),
        route=crossed_route,
    )
    price = _CrossedPrice(repository, crossed_route)
    service = _service(repository, price=price)

    result = await service.submit_price_create(
        PriceCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="short_take_profit",
            purpose="take_profit",
            client_tag="t-crossed-before-send",
            requested_quantity=Decimal("30"),
            trigger_price=Decimal("123.3"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="crossed-before-send",
            holder_id="worker-1",
            layer_no=1,
            attempt_no=32,
        )
    )

    assert result.status == "completed"
    assert result.code == "price_trigger_crossed_before_send"
    assert result.intent_id == 11
    assert result.managed_order_id == 22
    assert price.created == ["permit"]


@pytest.mark.asyncio
async def test_submit_price_keeps_stale_preflight_as_pause_required():
    repository = _Repository(_prepared(kind="price_triggered"))
    service = _service(repository, price=_StalePrice())

    result = await service.submit_price_create(
        PriceCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-stale-before-send",
            requested_quantity=Decimal("2"),
            trigger_price=Decimal("101"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="stale-before-send",
            holder_id="worker-1",
            layer_no=1,
        )
    )

    assert result.status == "pause_required"
    assert result.code == "price_preflight_blocked"


@pytest.mark.asyncio
async def test_submit_price_projects_immediate_child_from_durable_route():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="confirmed",
        order_status="submitted",
        gate_order_id="8000000000000001",
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(kind="price_triggered"), route=route)
    service = _service(repository)
    result = await service.submit_price_create(
        PriceCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-immediate-child",
            requested_quantity=Decimal("2"),
            trigger_price=Decimal("101"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="immediate-child",
            holder_id="worker-1",
        )
    )

    assert result.status == "completed"
    assert result.code == "price_triggered"
    assert result.gate_order_id == "8000000000000001"
    assert result.gate_price_order_id == "7000000000000001"


@pytest.mark.asyncio
async def test_submit_price_projects_durable_failed_as_manual_recovery():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="failed",
        order_status="failed",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(kind="price_triggered"), route=route)
    service = _service(repository)
    result = await service.submit_price_create(
        PriceCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-failed-parent",
            requested_quantity=Decimal("2"),
            trigger_price=Decimal("101"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="failed-parent",
            holder_id="worker-1",
        )
    )

    assert result.status == "manual_recovery"
    assert result.code == "durable_execution_failed"


@pytest.mark.parametrize("child_status", ["submitted", "open", "partially_filled", "filled", "canceled"])
def test_completed_price_cancel_stays_complete_after_child_lifecycle_advances(
    child_status,
):
    route = _Record(
        kind="cancel_price_triggered",
        intent_status="confirmed",
        order_status=child_status,
        gate_order_id="8001",
        gate_price_order_id="7001",
    )
    assert OrderReconciler._route_is_completed(route) is True


def test_parent_only_submitted_price_create_requires_exact_parent_query():
    route = _Record(
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="submitted",
        gate_order_id=None,
        gate_price_order_id="7001",
    )
    assert OrderReconciler._route_is_completed(route) is False


@pytest.mark.asyncio
async def test_price_create_without_durable_parent_is_manual_and_never_posts_again():
    prepared = _prepared(
        kind="price_triggered", intent_status="unknown", order_status="unknown"
    )
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="unknown",
        order_status="unknown",
        gate_order_id=None,
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(prepared, route=route)
    price = _Price()
    service = _service(repository, price=price)
    request = PriceCreateRequest(
        run_id=1,
        side_cycle_id=2,
        expected_run_version=1,
        operation="long_replenishment",
        purpose="replenishment",
        client_tag="t-price-1",
        requested_quantity=Decimal("2"),
        trigger_price=Decimal("101"),
        expiration=3600,
        max_trade_age_seconds=5,
        full_close=False,
        idempotency_key="price-1",
        holder_id="worker-1",
    )

    first = await service.submit_price_create(request)
    second = await service.submit_price_create(request)

    assert first.status == second.status == "manual_recovery"
    assert first.code == "price_parent_id_unavailable"
    assert price.created == []
    assert price.reconciled == []
    assert "begin" not in [call[0] for call in repository.calls]


@pytest.mark.asyncio
async def test_parent_only_price_submission_is_queried_and_projects_fresh_route():
    stale_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="submitted",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    fresh_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="open",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=stale_route)
    price = _UpdatingPrice(repository, fresh_route)
    service = _service(repository, price=price)

    result = await service.reconcile_order(11, 22)

    assert result.status == "completed"
    assert result.code == "order_open"
    assert price.reconciled == [(11, 22)]
    assert [call[0] for call in repository.calls] == ["route", "route"]


@pytest.mark.asyncio
async def test_reconcile_order_refreshes_open_price_parent_and_binds_triggered_child():
    open_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="open",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    triggered_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="confirmed",
        order_status="submitted",
        gate_order_id="8000000000000001",
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=open_route)
    price = _UpdatingPrice(repository, triggered_route)
    service = _service(repository, price=price)

    result = await service.reconcile_order(11, 22)

    assert result.status == "completed"
    assert result.code == "price_triggered"
    assert result.gate_order_id == "8000000000000001"
    assert price.reconciled == [(11, 22)]
    assert [call[0] for call in repository.calls] == ["route", "route"]


@pytest.mark.asyncio
async def test_price_recovery_projects_durable_failed_instead_of_stale_success():
    stale_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="submitted",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    failed_route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="failed",
        order_status="failed",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=stale_route)
    service = _service(
        repository, price=_UpdatingPrice(repository, failed_route)
    )

    result = await service.reconcile_order(11, 22)

    assert result.status == "manual_recovery"
    assert result.code == "durable_execution_failed"


@pytest.mark.asyncio
async def test_price_recovery_conflict_pauses_instead_of_projecting_stale_open():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="submitted",
        order_status="submitted",
        gate_order_id=None,
        gate_price_order_id="7000000000000001",
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)
    service = _service(repository, price=_ConflictingPrice())

    result = await service.reconcile_order(11, 22)

    assert result.status == "pause_required"
    assert result.code == "reconcile_conflict"


@pytest.mark.asyncio
async def test_cancel_unknown_reconcile_is_query_only_and_disables_replacement():
    route = _Record(
        intent_id=31,
        managed_order_id=22,
        kind="cancel_ordinary",
        intent_status="unknown",
        order_status="unknown",
        gate_order_id="9007199254740993",
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)
    completed_route = _Record(
        **{
            **route.__dict__,
            "intent_status": "confirmed",
            "order_status": "canceled",
        }
    )
    ordinary = _UpdatingOrdinary(repository, completed_route)
    service = _service(repository, ordinary=ordinary)

    result = await service.reconcile_order(31, 22)

    assert result.status == "completed"
    assert result.replacement_allowed is False
    assert ordinary.recovered_cancel == [(31, 22)]
    assert "begin" not in [call[0] for call in repository.calls]


def test_fill_recovery_request_has_bounded_defaults():
    request = FillRecoveryRequest(settle="usdt", contract="BTC_USDT")
    assert request.overlap_seconds == 60
    assert request.max_recovery_requests > 0
    assert request.max_recovery_items > 0


@pytest.mark.asyncio
@pytest.mark.parametrize("fills", [(), (_Record(id=1), _Record(id=2), _Record(id=3))])
async def test_fill_recovery_counts_accepted_fills_not_return_tuple(fills):
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=_Record(),
        fill_recovery=_FillRecovery(fills),
    )

    result = await service.recover_fills(
        FillRecoveryRequest(settle="usdt", contract="BTC_USDT")
    )

    assert result.status == "completed"
    assert result.accepted_fills == len(fills)


@pytest.mark.asyncio
async def test_confirmed_account_reconcile_is_idempotent_without_gate_query():
    preflight = _ConfirmedPreflight()
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=preflight,
        fill_recovery=_Record(),
    )

    first = await service.reconcile_account_action(
        41, kind="set_position_mode"
    )
    repeated = await service.reconcile_account_action(
        41, kind="set_position_mode"
    )

    assert first.status == repeated.status == "completed"
    assert preflight.gate_queries == 0


@pytest.mark.asyncio
async def test_account_reconciler_carries_managed_scope_for_leverage_recovery():
    preflight = _ManagedLeveragePreflight()
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=preflight,
        fill_recovery=_Record(),
    )
    managed = frozenset({"SOXL_USDT"})

    result = await service.reconcile_account_action(
        41,
        kind="set_leverage",
        target_leverage=Decimal("20"),
        managed_position_contracts=managed,
    )

    expected = {
        "kind": "set_leverage",
        "target_leverage": Decimal("20"),
        "managed_position_contracts": managed,
    }
    assert result.status == "completed"
    assert preflight.calls == [
        ("inspect", 41, expected),
        (
            "reconcile",
            41,
            {
                "target_leverage": Decimal("20"),
                "managed_position_contracts": managed,
            },
        ),
    ]


@pytest.mark.asyncio
async def test_account_reconcile_rejects_invalid_kind_before_route_or_gate_query():
    preflight = _ConfirmedPreflight()
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=preflight,
        fill_recovery=_Record(),
    )

    result = await service.reconcile_account_action(
        41, kind="bogus"  # type: ignore[arg-type]
    )

    assert result.status == "manual_recovery"
    assert result.code == "invalid_account_action_kind"
    assert preflight.gate_queries == 0
    assert preflight.route_queries == 0


@pytest.mark.asyncio
async def test_gate_clock_error_is_sanitized_at_ordinary_submit_boundary():
    repository = _Repository(_prepared())
    service = _service(repository, ordinary=_ClockOrdinary())
    result = await service.submit_ordinary_create(
        OrdinaryCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-clock-create",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="clock-create",
            holder_id="worker-1",
        )
    )
    assert result.status == "pause_required"
    assert result.code == "gate_clock_unavailable"


@pytest.mark.asyncio
async def test_gate_clock_error_is_sanitized_at_cancel_boundary():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        managed_order_version=4,
        kind="cancel_ordinary",
        intent_status="prepared",
        order_status="open",
        gate_order_id="9007199254740993",
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)
    service = _service(repository, ordinary=_ClockOrdinary())
    result = await service.submit_cancel(
        CancelRequest(
            run_id=1,
            managed_order_id=22,
            order_kind="ordinary",
            idempotency_key="clock-cancel",
            holder_id="worker-1",
        )
    )
    assert result.status == "pause_required"
    assert result.code == "gate_clock_unavailable"


@pytest.mark.asyncio
async def test_gate_clock_error_is_sanitized_at_reconcile_account_and_fill_boundaries():
    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_ordinary",
        intent_status="unknown",
        order_status="unknown",
        gate_order_id=None,
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)
    reconcile = OrderReconciler(
        repository=repository,
        ordinary=_ClockOrdinary(),
        price=_Price(),
        preflight=_ClockPreflight(),
        fill_recovery=_ClockFillRecovery(),
    )

    order_result = await reconcile.reconcile_order(11, 22)
    account_result = await reconcile.reconcile_account_action(
        41, kind="set_position_mode"
    )
    fill_result = await reconcile.recover_fills(
        FillRecoveryRequest(settle="usdt", contract="BTC_USDT")
    )

    assert order_result.status == "pause_required"
    assert account_result.status == "pause_required"
    assert fill_result.status == "pause_required"
    assert order_result.code == account_result.code == "gate_query_unconfirmed"
    assert fill_result.code == "fill_snapshot_incomplete"


@pytest.mark.asyncio
async def test_begin_race_loser_reconciles_without_repeating_create_post():
    from app.services.execution_repository import StateConflict

    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_ordinary",
        intent_status="dispatching",
        order_status="prepared",
        gate_order_id=None,
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(), route=route)

    def lose_begin(*args, **kwargs):
        repository.calls.append(("begin_lost", args, kwargs))
        raise StateConflict("concurrent dispatch won")

    repository.begin_intent_dispatch = lose_begin
    completed_route = _Record(
        **{
            **route.__dict__,
            "intent_status": "submitted",
            "order_status": "open",
            "gate_order_id": "9007199254740993",
        }
    )
    ordinary = _UpdatingOrdinary(repository, completed_route)
    service = _service(repository, ordinary=ordinary)

    result = await service.submit_ordinary_create(
        OrdinaryCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-race-create",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="race-create",
            holder_id="worker-1",
        )
    )

    assert result.status == "completed"
    assert ordinary.created == []


@pytest.mark.asyncio
async def test_price_begin_race_without_parent_pauses_instead_of_claiming_manual_loss():
    from app.services.execution_repository import StateConflict

    route = _Record(
        intent_id=11,
        managed_order_id=22,
        kind="create_price_triggered",
        intent_status="dispatching",
        order_status="prepared",
        gate_order_id=None,
        gate_price_order_id=None,
        replacement_allowed=False,
    )
    repository = _Repository(_prepared(kind="price_triggered"), route=route)

    def lose_begin(*args, **kwargs):
        raise StateConflict("concurrent price dispatch won")

    repository.begin_intent_dispatch = lose_begin
    price = _Price()
    service = _service(repository, price=price)

    result = await service.submit_price_create(
        PriceCreateRequest(
            run_id=1,
            side_cycle_id=2,
            expected_run_version=1,
            operation="long_replenishment",
            purpose="replenishment",
            client_tag="t-price-race",
            requested_quantity=Decimal("2"),
            trigger_price=Decimal("101"),
            expiration=3600,
            max_trade_age_seconds=5,
            full_close=False,
            idempotency_key="price-race",
            holder_id="worker-1",
        )
    )

    assert result.status == "pause_required"
    assert result.code == "dispatch_race_pending"
    assert price.created == []


@pytest.mark.asyncio
async def test_account_confirm_race_loser_projects_durable_confirmed():
    preflight = _AccountConfirmRace()
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=preflight,
        fill_recovery=_Record(),
    )

    result = await service.reconcile_account_action(
        41, kind="set_position_mode"
    )

    assert result.status == "completed"
    assert result.code == "account_state_confirmed"
    assert preflight.gate_queries == 1


@pytest.mark.asyncio
async def test_account_unknown_race_loser_projects_durable_pause():
    preflight = _AccountUnknownRace()
    service = OrderReconciler(
        repository=_Record(),
        ordinary=_Record(),
        price=_Record(),
        preflight=preflight,
        fill_recovery=_Record(),
    )

    result = await service.reconcile_account_action(
        42, kind="set_position_mode"
    )

    assert result.status == "pause_required"
    assert result.code == "account_state_unconfirmed"
    assert preflight.gate_queries == 1
