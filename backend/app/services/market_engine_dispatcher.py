"""Fail-closed bridge from frozen Rust candidates to one-shot Gate writes."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import inspect
from typing import Callable, Literal, Mapping
from uuid import uuid4

from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.gate_client import GateApiError, GateOutcomeUnknown
from app.services.gate_trading_client import GatePriceTriggerCrossed
from app.services.market_engine_protocol import (
    CandidatePrepared,
    EngineFrame,
    OrderCandidate,
    PreparedAggregateAllocationBinding,
)


_APPROVED_PURPOSES = frozenset(
    {
        "initial",
        "replenishment",
        "base_refill",
        "base_refill_cancel",
        "take_profit",
        "cross_take_profit",
        "emergency_close",
    }
)
_CLOSE_PURPOSES = frozenset(
    {"take_profit", "cross_take_profit", "emergency_close"}
)
_MAX_QUOTE_AGE_MS = 200


class CandidateSafetyRejected(RuntimeError):
    """One candidate failed a hard safety check before exchange authority."""

    def __init__(self, code: str) -> None:
        if not isinstance(code, str) or not code:
            raise ValueError("candidate rejection code is invalid")
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class PreparedMarketEngineCandidate:
    """Committed intent plus exact authoritative allocation row bindings."""

    intent_id: int
    managed_order_id: int
    intent_version: int
    managed_order_version: int
    intent_status: str
    aggregate_allocations: tuple[PreparedAggregateAllocationBinding, ...]


@dataclass(frozen=True, slots=True)
class MarketEngineDispatchOutcome:
    status: Literal[
        "rejected", "submitted", "unknown", "definitive_failure"
    ]
    intent_id: str | None = None


@dataclass(frozen=True, slots=True)
class CommittedMarketEngineFill:
    """Fill payload built only from a transaction that has already committed."""

    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class CommittedMarketEngineNoFill:
    """Durable canceled-zero outcome for one submitted Rust candidate."""

    candidate_id: str
    intent_id: str
    aggregate_kind: str | None
    aggregate_group_id: int | None


def _decimal(value: object) -> Decimal:
    if not isinstance(value, str):
        raise CandidateSafetyRejected("invalid_decimal_evidence")
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError):
        raise CandidateSafetyRejected("invalid_decimal_evidence") from None
    if not parsed.is_finite():
        raise CandidateSafetyRejected("invalid_decimal_evidence")
    return parsed


class MarketEngineDispatcher:
    """Validate frozen candidates without repeating any strategy calculation."""

    def __init__(
        self,
        *,
        strategy_group_id: int,
        engine_generation: str,
        holder_id: str,
        repository,
        market_engine_client,
        ordinary_coordinator,
        execution_fence: ExecutionFence,
        private_execution_ready: Callable[[], bool],
        wall_clock_ms: Callable[[], int],
        resnapshot_coordinator: Callable[[object], object] | None = None,
        post_cancel_recovery: Callable[[int], object] | None = None,
        price_order_coordinator=None,
    ) -> None:
        if type(strategy_group_id) is not int or strategy_group_id <= 0:
            raise ValueError("strategy group id is invalid")
        if not isinstance(engine_generation, str) or not engine_generation:
            raise ValueError("engine generation is invalid")
        if not isinstance(holder_id, str) or not holder_id:
            raise ValueError("dispatch holder is invalid")
        if not isinstance(execution_fence, ExecutionFence):
            raise ValueError("execution fence is invalid")
        if not callable(private_execution_ready) or not callable(wall_clock_ms):
            raise ValueError("dispatcher readiness or clock is invalid")
        if resnapshot_coordinator is not None and not callable(
            resnapshot_coordinator
        ):
            raise ValueError("dispatcher resnapshot coordinator is invalid")
        if post_cancel_recovery is not None and not callable(post_cancel_recovery):
            raise ValueError("dispatcher cancel recovery is invalid")
        for owner, method in (
            (repository, "prepare_market_engine_candidate"),
            (repository, "begin_intent_dispatch"),
            (market_engine_client, "prepare_candidate"),
            (market_engine_client, "reject_candidate"),
            (market_engine_client, "report_dispatch_result"),
            (market_engine_client, "reconcile_candidate_no_fill"),
            (market_engine_client, "apply_fill"),
            (ordinary_coordinator, "create_ordinary_order"),
            (ordinary_coordinator, "cancel_ordinary_order"),
        ):
            if not callable(getattr(owner, method, None)):
                raise ValueError(f"dispatcher dependency {method} is unavailable")
        self._strategy_group_id = strategy_group_id
        self._engine_generation = engine_generation
        self._holder_id = holder_id
        self._repository = repository
        self._client = market_engine_client
        self._coordinator = ordinary_coordinator
        self._price_coordinator = (
            ordinary_coordinator
            if price_order_coordinator is None
            else price_order_coordinator
        )
        if price_order_coordinator is not None:
            for method in ("create_price_order", "cancel_price_order"):
                if not callable(
                    getattr(price_order_coordinator, method, None)
                ):
                    raise ValueError(
                        f"dispatcher dependency {method} is unavailable"
                    )
        self._fence = execution_fence
        self._private_ready = private_execution_ready
        self._wall_clock_ms = wall_clock_ms
        self._resnapshot_coordinator = resnapshot_coordinator
        self._post_cancel_recovery = post_cancel_recovery

    def _prevalidate(self, frame: EngineFrame) -> OrderCandidate:
        if (
            not isinstance(frame, EngineFrame)
            or frame.message_type != "order_candidate"
            or frame.order_candidate is None
            or frame.header.engine_generation != self._engine_generation
            or frame.header.strategy_group_id != self._strategy_group_id
        ):
            raise CandidateSafetyRejected("runtime_identity_conflict")
        self._fence.assert_open()
        if self._private_ready() is not True:
            raise CandidateSafetyRejected("private_stream_not_ready")
        now_ms = self._wall_clock_ms()
        if type(now_ms) is not int or now_ms <= 0:
            raise CandidateSafetyRejected("invalid_dispatch_clock")
        candidate = frame.order_candidate
        age = now_ms - candidate.quote_received_at
        if age < 0 or age > _MAX_QUOTE_AGE_MS:
            raise CandidateSafetyRejected("stale_quote")
        if candidate.purpose not in _APPROVED_PURPOSES:
            raise CandidateSafetyRejected("purpose_not_approved")
        if candidate.purpose == "base_refill_cancel":
            if candidate.reduce_only or candidate.cancel_managed_order_id is None:
                raise CandidateSafetyRejected("cancel_identity_conflict")
        elif candidate.cancel_managed_order_id is not None:
            raise CandidateSafetyRejected("cancel_identity_conflict")
        elif (candidate.purpose in _CLOSE_PURPOSES) is not candidate.reduce_only:
            raise CandidateSafetyRejected("purpose_reduce_only_conflict")
        quantity = _decimal(candidate.quantity)
        bid = _decimal(candidate.calculation_evidence.bid)
        ask = _decimal(candidate.calculation_evidence.ask)
        trigger = _decimal(candidate.calculation_evidence.trigger_price)
        if (
            quantity <= 0
            or quantity != quantity.to_integral_value()
            or bid <= 0
            or ask <= 0
            or trigger <= 0
            or bid > ask
            or type(candidate.quote_sequence) is not int
            or candidate.quote_sequence <= 0
        ):
            raise CandidateSafetyRejected("invalid_candidate_evidence")
        if candidate.aggregate_plan is not None and not {
            str(item.batch_id) for item in candidate.aggregate_plan.allocations
        }.issubset(set(candidate.calculation_evidence.batch_ids)):
            raise CandidateSafetyRejected("aggregate_evidence_conflict")
        return candidate

    async def _coordinate_direct_resnapshot(self) -> None:
        coordinator = self._resnapshot_coordinator
        if coordinator is None:
            raise RuntimeError("market engine direct resnapshot is unavailable")
        floor = self._client.snapshot_floor
        if (
            not isinstance(floor, tuple)
            or len(floor) != 2
            or any(type(item) is not int or item < 1 for item in floor)
        ):
            raise RuntimeError("market engine snapshot floor is invalid")
        request = await self._client.request_private_event_recovery(
            request_id=f"refill-{uuid4().hex}",
            expected_config_version=floor[0],
            expected_state_version=floor[1],
        )
        coordinated = coordinator(request)
        if inspect.isawaitable(coordinated):
            await coordinated

    async def _reject(
        self, candidate_id: str | None, intent_id: str | None = None
    ) -> MarketEngineDispatchOutcome:
        if candidate_id is not None:
            try:
                await self._client.reject_candidate(candidate_id, intent_id)
            except Exception:
                # A generation already unable to accept control messages has no
                # remaining exchange authority; preserve the original rejection.
                pass
        return MarketEngineDispatchOutcome("rejected", intent_id)

    async def handle(self, frame: EngineFrame) -> MarketEngineDispatchOutcome:
        candidate_id = (
            frame.order_candidate.candidate_id
            if isinstance(frame, EngineFrame) and frame.order_candidate is not None
            else None
        )
        try:
            candidate = self._prevalidate(frame)
        except (CandidateSafetyRejected, ExecutionFenceClosed):
            if (
                isinstance(frame, EngineFrame)
                and frame.order_candidate is not None
                and frame.header.engine_generation == self._engine_generation
                and frame.header.strategy_group_id == self._strategy_group_id
            ):
                return await self._reject(candidate_id)
            return MarketEngineDispatchOutcome("rejected")
        try:
            prepared = self._repository.prepare_market_engine_candidate(
                self._strategy_group_id,
                self._engine_generation,
                candidate,
                holder_id=self._holder_id,
            )
        except CandidateSafetyRejected:
            return await self._reject(candidate.candidate_id)
        if not isinstance(prepared, PreparedMarketEngineCandidate):
            self._fence.poison("MARKET_ENGINE_PREPARATION_INVALID")
            raise RuntimeError("market engine repository preparation is invalid")
        intent_identity = f"intent:{prepared.intent_id}"
        allocations = prepared.aggregate_allocations
        if (candidate.aggregate_plan is None) != (len(allocations) == 0):
            self._fence.poison("MARKET_ENGINE_ALLOCATION_BINDING_INVALID")
            raise RuntimeError("market engine aggregate allocation binding conflicts")
        frozen = CandidatePrepared(
            candidate_id=candidate.candidate_id,
            trigger_identity=candidate.trigger_identity,
            intent_id=intent_identity,
            aggregate_allocations=allocations,
        )
        # This call returns only for an exact Rust processing acknowledgement.
        await self._client.prepare_candidate(frozen)

        prior = {
            "dispatching": "unknown",
            "submitted": "submitted",
            "confirmed": "submitted",
            "unknown": "unknown",
            "failed": "definitive_failure",
        }.get(prepared.intent_status)
        if prior is not None:
            await self._client.report_dispatch_result(
                candidate.candidate_id, intent_identity, prior
            )
            return MarketEngineDispatchOutcome(prior, intent_identity)
        if prepared.intent_status != "prepared":
            self._fence.poison("MARKET_ENGINE_INTENT_STATE_INVALID")
            raise RuntimeError("market engine intent status is invalid")
        try:
            self._fence.assert_open()
            if self._private_ready() is not True:
                raise CandidateSafetyRejected("private_stream_not_ready_after_ack")
        except (CandidateSafetyRejected, ExecutionFenceClosed):
            await self._client.report_dispatch_result(
                candidate.candidate_id, intent_identity, "definitive_failure"
            )
            return MarketEngineDispatchOutcome(
                "definitive_failure", intent_identity
            )
        permit = self._repository.begin_intent_dispatch(
            prepared.intent_id,
            prepared.managed_order_id,
            self._holder_id,
            expected_intent_version=prepared.intent_version,
            expected_order_version=prepared.managed_order_version,
        )
        observed = None
        try:
            if candidate.purpose == "base_refill_cancel":
                observed = await self._price_coordinator.cancel_price_order(
                    permit
                )
            elif candidate.purpose == "base_refill":
                observed = await self._price_coordinator.create_price_order(
                    permit
                )
            else:
                observed = await self._coordinator.create_ordinary_order(permit)
        except GatePriceTriggerCrossed:
            await self._client.report_dispatch_result(
                candidate.candidate_id,
                intent_identity,
                "definitive_failure",
            )
            self._repository.clear_terminal_base_refill_binding(
                prepared.managed_order_id
            )
            await self._coordinate_direct_resnapshot()
            return MarketEngineDispatchOutcome(
                "definitive_failure", intent_identity
            )
        except GateOutcomeUnknown:
            await self._client.report_dispatch_result(
                candidate.candidate_id, intent_identity, "unknown"
            )
            return MarketEngineDispatchOutcome("unknown", intent_identity)
        except GateApiError:
            await self._client.report_dispatch_result(
                candidate.candidate_id,
                intent_identity,
                "definitive_failure",
            )
            if candidate.purpose == "base_refill":
                try:
                    self._repository.release_rejected_base_refill_price_order(
                        prepared.managed_order_id
                    )
                    await self._coordinate_direct_resnapshot()
                except Exception:
                    self._fence.poison("MARKET_ENGINE_REFILL_RESNAPSHOT_FAILED")
                    raise
            return MarketEngineDispatchOutcome(
                "definitive_failure", intent_identity
            )
        await self._client.report_dispatch_result(
            candidate.candidate_id, intent_identity, "submitted"
        )
        needs_resnapshot = False
        if candidate.purpose == "base_refill_cancel":
            if self._post_cancel_recovery is None:
                self._fence.poison("MARKET_ENGINE_REFILL_CANCEL_RECOVERY_MISSING")
                raise RuntimeError("market engine refill cancel recovery is unavailable")
            try:
                recovered = self._post_cancel_recovery(prepared.managed_order_id)
                if inspect.isawaitable(recovered):
                    await recovered
            except Exception:
                self._fence.poison(
                    "MARKET_ENGINE_REFILL_CANCEL_RECOVERY_FAILED"
                )
                raise
            needs_resnapshot = True
        elif candidate.purpose == "base_refill":
            needs_resnapshot = True
        if needs_resnapshot:
            try:
                await self._coordinate_direct_resnapshot()
            except Exception:
                self._fence.poison("MARKET_ENGINE_REFILL_RESNAPSHOT_FAILED")
                raise
        return MarketEngineDispatchOutcome("submitted", intent_identity)

    async def apply_committed_fill(self, fill: CommittedMarketEngineFill) -> None:
        if not isinstance(fill, CommittedMarketEngineFill):
            raise ValueError("committed market-engine fill is invalid")
        self._fence.assert_open()
        try:
            request = await self._client.apply_fill(fill.payload)
            aggregate_transition = fill.payload.get("aggregate_transition")
            if aggregate_transition is None:
                if request is not None:
                    raise RuntimeError(
                        "direct fill returned an aggregate resnapshot request"
                    )
                return
            coordinator = self._resnapshot_coordinator
            if coordinator is None or request is None:
                raise RuntimeError(
                    "aggregate fill resnapshot coordination is unavailable"
                )
            coordinated = coordinator(request)
            if inspect.isawaitable(coordinated):
                await coordinated
        except Exception:
            self._fence.poison("MARKET_ENGINE_FILL_DELIVERY_FAILED")
            raise

    async def reconcile_committed_no_fill(
        self, outcome: CommittedMarketEngineNoFill
    ) -> None:
        if not isinstance(outcome, CommittedMarketEngineNoFill):
            raise ValueError("committed market-engine no-fill is invalid")
        self._fence.assert_open()
        try:
            if outcome.aggregate_kind is None:
                if outcome.aggregate_group_id is not None:
                    raise ValueError(
                        "direct market-engine no-fill has aggregate identity"
                    )
                await self._client.report_dispatch_result(
                    outcome.candidate_id,
                    outcome.intent_id,
                    "definitive_failure",
                )
                return
            if (
                outcome.aggregate_kind not in {"same_symbol", "cross_symbol"}
                or type(outcome.aggregate_group_id) is not int
                or outcome.aggregate_group_id < 1
                or self._resnapshot_coordinator is None
            ):
                raise ValueError("aggregate market-engine no-fill is invalid")
            request = await self._client.reconcile_candidate_no_fill(
                outcome.candidate_id,
                outcome.intent_id,
                aggregate_kind=outcome.aggregate_kind,
                aggregate_group_id=outcome.aggregate_group_id,
            )
            coordinated = self._resnapshot_coordinator(request)
            if inspect.isawaitable(coordinated):
                await coordinated
        except Exception:
            self._fence.poison("MARKET_ENGINE_FILL_DELIVERY_FAILED")
            raise


__all__ = [
    "CandidateSafetyRejected",
    "CommittedMarketEngineFill",
    "CommittedMarketEngineNoFill",
    "MarketEngineDispatcher",
    "MarketEngineDispatchOutcome",
    "PreparedMarketEngineCandidate",
]
