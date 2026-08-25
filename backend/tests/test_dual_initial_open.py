from __future__ import annotations

from decimal import Decimal as D

import pytest

from app.domain.execution.types import Side
from app.services.dual_initial_open import DualInitialOpenCoordinator
from app.services.order_reconciler import (
    CoordinationResult,
    FillRecoveryRequest,
    OrdinaryCreateRequest,
)


def request(side: Side) -> OrdinaryCreateRequest:
    return OrdinaryCreateRequest(
        run_id=1,
        side_cycle_id=1 if side is Side.LONG else 2,
        expected_run_version=1,
        operation=f"{side.value}_open",
        purpose="initial",
        client_tag=f"t-open-{side.value}",
        requested_quantity=D("7"),
        reduce_only=False,
        idempotency_key=f"open:{side.value}",
        holder_id="worker-1",
        layer_no=0,
    )


class FakeReconciler:
    def __init__(self, results):
        self.results = list(results)
        self.requests = []
        self.recovery_requests = []

    async def submit_ordinary_create(self, request):
        self.requests.append(request)
        return self.results.pop(0)

    async def recover_fills(self, request):
        self.recovery_requests.append(request)
        return CoordinationResult("completed", "recover_fills", "fills_ingested")


@pytest.mark.asyncio
async def test_both_initial_sides_observed_equal_runs() -> None:
    reconciler = FakeReconciler(
        [
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=10),
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=11),
        ]
    )

    async def positions():
        return {Side.LONG: D("7"), Side.SHORT: D("7")}

    result = await DualInitialOpenCoordinator(reconciler, positions).open(
        request(Side.LONG),
        request(Side.SHORT),
        FillRecoveryRequest("usdt", "SOXL_USDT"),
    )

    assert result.status == "running"
    assert result.long_quantity == D("7")
    assert result.short_quantity == D("7")
    assert len(reconciler.requests) == 2
    assert len(reconciler.recovery_requests) == 2


@pytest.mark.asyncio
async def test_initial_pair_refuses_to_submit_when_prefill_recovery_is_unconfirmed() -> None:
    class StaleRecovery(FakeReconciler):
        async def recover_fills(self, fill_request):
            self.recovery_requests.append(fill_request)
            return CoordinationResult(
                "pause_required",
                "recover_fills",
                "fill_snapshot_incomplete",
            )

    reconciler = StaleRecovery([])

    async def positions():
        raise AssertionError("positions must not be observed before safe recovery")

    fill_request = FillRecoveryRequest(
        "usdt", "SOXL_USDT", max_lookback_seconds=2_592_000
    )
    result = await DualInitialOpenCoordinator(reconciler, positions).open(
        request(Side.LONG),
        request(Side.SHORT),
        fill_request,
    )

    assert result.status == "manual_recovery"
    assert result.code == "initial_pair_prefill_recovery_unconfirmed"
    assert reconciler.requests == []
    assert reconciler.recovery_requests == [fill_request]


@pytest.mark.asyncio
async def test_one_sided_initial_fill_is_closed_reduce_only_and_paused() -> None:
    reconciler = FakeReconciler(
        [
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=10),
            CoordinationResult("manual_recovery", "create_ordinary", "gate_create_rejected", managed_order_id=11),
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=12),
        ]
    )
    snapshots = iter(
        [
            {Side.LONG: D("7"), Side.SHORT: D("0")},
            {Side.LONG: D("0"), Side.SHORT: D("0")},
        ]
    )

    async def positions():
        return next(snapshots)

    result = await DualInitialOpenCoordinator(reconciler, positions).open(
        request(Side.LONG),
        request(Side.SHORT),
        FillRecoveryRequest("usdt", "SOXL_USDT"),
    )

    assert result.status == "paused"
    assert result.code == "initial_pair_compensated"
    close = reconciler.requests[-1]
    assert close.operation == "long_close"
    assert close.requested_quantity == D("7")
    assert close.reduce_only is True
    assert close.purpose == "emergency_close"


@pytest.mark.asyncio
async def test_compensation_failure_requires_manual_recovery() -> None:
    reconciler = FakeReconciler(
        [
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=10),
            CoordinationResult("manual_recovery", "create_ordinary", "gate_create_rejected", managed_order_id=11),
            CoordinationResult("pause_required", "create_ordinary", "gate_outcome_unknown", managed_order_id=12),
        ]
    )

    async def positions():
        return {Side.LONG: D("7"), Side.SHORT: D("0")}

    result = await DualInitialOpenCoordinator(reconciler, positions).open(
        request(Side.LONG),
        request(Side.SHORT),
        FillRecoveryRequest("usdt", "SOXL_USDT"),
    )

    assert result.status == "manual_recovery"
    assert result.code == "initial_pair_compensation_unconfirmed"


@pytest.mark.asyncio
async def test_partial_or_unequal_pair_closes_both_observed_sides() -> None:
    reconciler = FakeReconciler(
        [
            CoordinationResult("completed", "create_ordinary", "order_partially_filled", managed_order_id=10),
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=11),
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=12),
            CoordinationResult("completed", "create_ordinary", "order_filled", managed_order_id=13),
        ]
    )
    snapshots = iter(
        [
            {Side.LONG: D("3"), Side.SHORT: D("7")},
            {Side.LONG: D("0"), Side.SHORT: D("0")},
        ]
    )

    async def positions():
        return next(snapshots)

    result = await DualInitialOpenCoordinator(reconciler, positions).open(
        request(Side.LONG), request(Side.SHORT), FillRecoveryRequest("usdt", "SOXL_USDT")
    )

    assert result.status == "paused"
    closes = reconciler.requests[2:]
    assert [(item.operation, item.requested_quantity) for item in closes] == [
        ("long_close", D("3")),
        ("short_close", D("7")),
    ]
