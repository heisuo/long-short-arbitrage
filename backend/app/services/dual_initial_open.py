"""Coordinate a two-sided initial open and flatten any asymmetric outcome."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from typing import Awaitable, Callable, Mapping, Literal

from app.domain.execution.types import Side
from app.services.order_reconciler import FillRecoveryRequest, OrdinaryCreateRequest


DualOpenStatus = Literal["running", "paused", "manual_recovery"]


@dataclass(frozen=True)
class DualOpenResult:
    status: DualOpenStatus
    code: str
    long_quantity: Decimal
    short_quantity: Decimal
    managed_order_ids: tuple[int, ...] = ()


class DualInitialOpenCoordinator:
    """Submit one bounded pair; compensate rather than retrying ambiguity."""

    def __init__(
        self,
        reconciler,
        observe_positions: Callable[[], Awaitable[Mapping[Side, Decimal]]],
    ) -> None:
        self._reconciler = reconciler
        self._observe_positions = observe_positions

    async def open(
        self,
        long_request: OrdinaryCreateRequest,
        short_request: OrdinaryCreateRequest,
        fill_recovery: FillRecoveryRequest,
    ) -> DualOpenResult:
        self._validate_pair(long_request, short_request)
        prefill_recovery = await self._reconciler.recover_fills(fill_recovery)
        if prefill_recovery.status != "completed":
            return DualOpenResult(
                "manual_recovery",
                "initial_pair_prefill_recovery_unconfirmed",
                Decimal("0"),
                Decimal("0"),
            )
        open_results = await asyncio.gather(
            self._reconciler.submit_ordinary_create(long_request),
            self._reconciler.submit_ordinary_create(short_request),
        )
        recovery = await self._reconciler.recover_fills(fill_recovery)
        if recovery.status != "completed":
            return DualOpenResult(
                "manual_recovery", "initial_pair_fill_recovery_unconfirmed", Decimal("0"), Decimal("0"),
                self._order_ids(open_results),
            )

        observed = self._validated_positions(await self._observe_positions())
        long_quantity = observed[Side.LONG]
        short_quantity = observed[Side.SHORT]
        expected = long_request.requested_quantity
        if (
            all(result.status == "completed" for result in open_results)
            and long_quantity == expected
            and short_quantity == expected
        ):
            return DualOpenResult(
                "running",
                "initial_pair_filled",
                long_quantity,
                short_quantity,
                self._order_ids(open_results),
            )

        if long_quantity == 0 and short_quantity == 0:
            return DualOpenResult(
                "paused",
                "initial_pair_not_opened",
                long_quantity,
                short_quantity,
                self._order_ids(open_results),
            )

        close_requests = []
        if long_quantity > 0:
            close_requests.append(self._compensation(long_request, long_quantity))
        if short_quantity > 0:
            close_requests.append(self._compensation(short_request, short_quantity))
        close_results = await asyncio.gather(
            *(self._reconciler.submit_ordinary_create(item) for item in close_requests)
        )
        if any(result.status != "completed" for result in close_results):
            return DualOpenResult(
                "manual_recovery",
                "initial_pair_compensation_unconfirmed",
                long_quantity,
                short_quantity,
                self._order_ids((*open_results, *close_results)),
            )

        recovered_close = await self._reconciler.recover_fills(fill_recovery)
        if recovered_close.status != "completed":
            return DualOpenResult(
                "manual_recovery",
                "initial_pair_compensation_fill_recovery_unconfirmed",
                long_quantity,
                short_quantity,
                self._order_ids((*open_results, *close_results)),
            )
        final = self._validated_positions(await self._observe_positions())
        if final[Side.LONG] != 0 or final[Side.SHORT] != 0:
            return DualOpenResult(
                "manual_recovery",
                "initial_pair_compensation_position_remains",
                final[Side.LONG],
                final[Side.SHORT],
                self._order_ids((*open_results, *close_results)),
            )
        return DualOpenResult(
            "paused",
            "initial_pair_compensated",
            Decimal("0"),
            Decimal("0"),
            self._order_ids((*open_results, *close_results)),
        )

    @staticmethod
    def _validate_pair(
        long_request: OrdinaryCreateRequest,
        short_request: OrdinaryCreateRequest,
    ) -> None:
        expected = (
            (long_request.operation, long_request.reduce_only),
            (short_request.operation, short_request.reduce_only),
        )
        if expected != (("long_open", False), ("short_open", False)):
            raise ValueError("initial pair must be long_open and short_open")
        if (
            long_request.run_id != short_request.run_id
            or long_request.requested_quantity != short_request.requested_quantity
            or long_request.purpose != "initial"
            or short_request.purpose != "initial"
        ):
            raise ValueError("initial pair identity or quantity differs")

    @staticmethod
    def _compensation(
        request: OrdinaryCreateRequest, quantity: Decimal
    ) -> OrdinaryCreateRequest:
        side = "long" if request.operation == "long_open" else "short"
        return OrdinaryCreateRequest(
            run_id=request.run_id,
            side_cycle_id=request.side_cycle_id,
            expected_run_version=request.expected_run_version,
            operation=f"{side}_close",
            purpose="emergency_close",
            client_tag=f"t-cmp-{request.run_id}-{side[0]}",
            requested_quantity=quantity,
            reduce_only=True,
            idempotency_key=f"{request.idempotency_key}:compensate:{format(quantity, 'f')}",
            holder_id=request.holder_id,
            layer_no=request.layer_no,
            attempt_no=1,
            market_order_slip_ratio=request.market_order_slip_ratio,
        )

    @staticmethod
    def _validated_positions(values: Mapping[Side, Decimal]) -> dict[Side, Decimal]:
        result: dict[Side, Decimal] = {}
        for side in (Side.LONG, Side.SHORT):
            quantity = values.get(side, Decimal("0"))
            if not isinstance(quantity, Decimal) or not quantity.is_finite() or quantity < 0:
                raise ValueError("observed dual position quantity is invalid")
            result[side] = quantity
        return result

    @staticmethod
    def _order_ids(results) -> tuple[int, ...]:
        return tuple(
            result.managed_order_id
            for result in results
            if result.managed_order_id is not None
        )
