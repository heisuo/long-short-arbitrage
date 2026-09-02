from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from app.models import (
    AccountContractExecutionLease,
    ContractCache,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    CrossSymbolBatchAllocation,
    ExecutionCycleRuntime,
    ExecutionIntent,
    MarketEngineRecoveryBatch,
    MarketEngineRecoveryItem,
    MarketEngineRecoveryOutcomeRecord,
    ManagedOrder,
    PositionAuditSnapshot,
    SideCycle,
    StrategyGroup,
    StrategyRun,
    VirtualBatch,
)
from app.services.execution_repository import (
    ExecutionRepository,
    FrozenSameSymbolAllocation,
    MarketEngineRecoveryOutcome,
    StateConflict,
)
from app.services.group_aggregation_repository import (
    CrossSymbolTrackingPlan,
    FrozenCrossSymbolAllocation,
    GroupAggregationRepository,
)
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.market_engine_dispatcher import (
    CandidateSafetyRejected,
    CommittedMarketEngineFill,
    MarketEngineDispatcher,
    PreparedMarketEngineCandidate,
)
from app.services.market_engine_protocol import (
    AggregateAllocationDemand,
    AggregatePreparationPlan,
    CalculationEvidence,
    EngineFrame,
    FrameHeader,
    OrderCandidate,
    PreparedAggregateAllocationBinding,
)
from app.services.gate_client import GateOutcomeUnknown
from app.services.gate_trading_client import GatePriceTriggerCrossed
from tests.cross_symbol_fixtures import NOW, cross_symbol_context


NOW_MS = 1_786_330_923_123


def candidate(**changes) -> OrderCandidate:
    value = OrderCandidate(
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        purpose="initial",
        contract="BTC_USDT",
        side="buy",
        quantity="2.000000000000000000",
        reduce_only=False,
        layer_no=1,
        quote_sequence=17,
        quote_received_at=NOW_MS,
        config_version=4,
        position_version=8,
        aggregate_group_version=3,
        calculation_evidence=CalculationEvidence(
            trigger_price="101.000000000000000000",
            bid="100.000000000000000000",
            ask="101.000000000000000000",
        ),
    )
    return replace(value, **changes)


def frame(value: OrderCandidate | None = None, **header_changes) -> EngineFrame:
    header = FrameHeader(
        protocol_version=1,
        engine_generation="gen-1",
        strategy_group_id=7,
        message_id="123e4567-e89b-12d3-a456-426614174000",
        sent_at=NOW_MS,
    )
    return EngineFrame(
        header=replace(header, **header_changes),
        message_type="order_candidate",
        order_candidate=value or candidate(),
    )


class Repository:
    def __init__(self, prepared: PreparedMarketEngineCandidate | Exception):
        self.prepared = prepared
        self.prepare_calls = 0
        self.begin_calls = 0
        self.cleared_refills = []

    def prepare_market_engine_candidate(self, *args, **kwargs):
        self.prepare_calls += 1
        if isinstance(self.prepared, Exception):
            raise self.prepared
        return self.prepared

    def begin_intent_dispatch(self, *args, **kwargs):
        self.begin_calls += 1
        return object()

    def clear_terminal_base_refill_binding(self, order_id):
        self.cleared_refills.append(order_id)


class Client:
    def __init__(self) -> None:
        self.prepared = []
        self.rejected = []
        self.results = []
        self.fills = []
        self.prepare_entered = asyncio.Event()
        self.release_ack = asyncio.Event()
        self.release_ack.set()
        self.fill_error: Exception | None = None
        self.fill_result = None
        self.snapshot_floor = (4, 3)
        self.resnapshot_requests = []

    async def prepare_candidate(self, prepared):
        self.prepared.append(prepared)
        self.prepare_entered.set()
        await self.release_ack.wait()

    async def reject_candidate(self, candidate_id, intent_id=None):
        self.rejected.append((candidate_id, intent_id))

    async def report_dispatch_result(self, candidate_id, intent_id, outcome):
        self.results.append((candidate_id, intent_id, outcome))

    async def apply_fill(self, payload):
        if self.fill_error is not None:
            raise self.fill_error
        self.fills.append(payload)
        return self.fill_result

    async def reconcile_candidate_no_fill(self, *args, **kwargs):
        self.results.append(("no_fill", args, kwargs))
        return self.fill_result

    async def request_private_event_recovery(self, **kwargs):
        self.resnapshot_requests.append(kwargs)
        return object()


class Coordinator:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = []
        self.create_calls = []
        self.cancel_calls = []
        self.price_create_calls = []
        self.price_cancel_calls = []

    async def create_ordinary_order(self, permit):
        self.calls.append(permit)
        self.create_calls.append(permit)
        if self.error is not None:
            raise self.error
        return object()

    async def cancel_ordinary_order(self, permit):
        self.calls.append(permit)
        self.cancel_calls.append(permit)
        if self.error is not None:
            raise self.error
        return object()

    async def create_price_order(self, permit):
        self.calls.append(permit)
        self.price_create_calls.append(permit)
        if self.error is not None:
            raise self.error
        return object()

    async def cancel_price_order(self, permit):
        self.calls.append(permit)
        self.price_cancel_calls.append(permit)
        if self.error is not None:
            raise self.error
        return object()


def prepared(*, status="prepared", allocations=()):
    return PreparedMarketEngineCandidate(
        intent_id=41,
        managed_order_id=51,
        intent_version=1,
        managed_order_version=1,
        intent_status=status,
        aggregate_allocations=allocations,
    )


def dispatcher(
    repository,
    client,
    coordinator,
    *,
    fence=None,
    private_ready=lambda: True,
    now_ms=lambda: NOW_MS + 100,
    resnapshot_coordinator=None,
    post_cancel_recovery=None,
    price_coordinator=None,
):
    return MarketEngineDispatcher(
        strategy_group_id=7,
        engine_generation="gen-1",
        holder_id="order-worker",
        repository=repository,
        market_engine_client=client,
        ordinary_coordinator=coordinator,
        price_order_coordinator=price_coordinator or coordinator,
        execution_fence=fence or ExecutionFence(),
        private_execution_ready=private_ready,
        wall_clock_ms=now_ms,
        resnapshot_coordinator=resnapshot_coordinator,
        post_cancel_recovery=post_cancel_recovery,
    )


@pytest.mark.asyncio
async def test_base_refill_arms_gate_price_parent_without_immediate_market_order() -> None:
    repository = Repository(prepared())
    client = Client()
    ordinary = Coordinator()
    price = Coordinator()
    resnapshots = []

    async def resnapshot(request):
        resnapshots.append(request)

    value = candidate(
        purpose="base_refill",
        calculation_evidence=replace(
            candidate().calculation_evidence,
            callback_price="100.000000000000000000",
            target_reference_price="101.000000000000000000",
            batch_ids=("401",),
        ),
    )

    outcome = await dispatcher(
        repository,
        client,
        ordinary,
        price_coordinator=price,
        resnapshot_coordinator=resnapshot,
    ).handle(frame(value))

    assert outcome.status == "submitted"
    assert ordinary.create_calls == []
    assert len(price.price_create_calls) == 1
    assert len(resnapshots) == 1


@pytest.mark.asyncio
async def test_crossed_base_refill_trigger_is_not_chased_at_market() -> None:
    repository = Repository(prepared())
    client = Client()
    ordinary = Coordinator()
    price = Coordinator(GatePriceTriggerCrossed("already crossed"))
    resnapshots = []

    async def resnapshot(request):
        resnapshots.append(request)

    value = candidate(
        purpose="base_refill",
        calculation_evidence=replace(
            candidate().calculation_evidence,
            callback_price="100.000000000000000000",
            target_reference_price="101.000000000000000000",
            batch_ids=("401",),
        ),
    )

    outcome = await dispatcher(
        repository,
        client,
        ordinary,
        price_coordinator=price,
        resnapshot_coordinator=resnapshot,
    ).handle(frame(value))

    assert outcome.status == "definitive_failure"
    assert ordinary.create_calls == []
    assert len(price.price_create_calls) == 1
    assert repository.cleared_refills == [51]
    assert len(resnapshots) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event", "private_ready", "now_ms"),
    [
        (frame(engine_generation="gen-stale"), lambda: True, lambda: NOW_MS + 100),
        (frame(strategy_group_id=8), lambda: True, lambda: NOW_MS + 100),
        (frame(candidate(purpose="unapproved")), lambda: True, lambda: NOW_MS + 100),
        (
            frame(candidate(purpose="take_profit", reduce_only=False)),
            lambda: True,
            lambda: NOW_MS + 100,
        ),
        (
            frame(
                candidate(
                    calculation_evidence=CalculationEvidence(
                        trigger_price="101.000000000000000000",
                        bid="102.000000000000000000",
                        ask="101.000000000000000000",
                    )
                )
            ),
            lambda: True,
            lambda: NOW_MS + 100,
        ),
        (frame(), lambda: False, lambda: NOW_MS + 100),
        (frame(), lambda: True, lambda: NOW_MS + 201),
    ],
)
async def test_pretransaction_rejections_have_zero_intent_and_zero_gate_calls(
    event, private_ready, now_ms
) -> None:
    repository = Repository(prepared())
    client = Client()
    coordinator = Coordinator()

    outcome = await dispatcher(
        repository,
        client,
        coordinator,
        private_ready=private_ready,
        now_ms=now_ms,
    ).handle(event)

    assert outcome.status == "rejected"
    assert repository.prepare_calls == 0
    assert repository.begin_calls == 0
    assert coordinator.calls == []


@pytest.mark.asyncio
async def test_trusted_pretransaction_reject_releases_rust_candidate_only_for_current_runtime() -> None:
    client = Client()
    current = await dispatcher(
        Repository(prepared()),
        client,
        Coordinator(),
        now_ms=lambda: NOW_MS + 201,
    ).handle(frame())
    stale = await dispatcher(
        Repository(prepared()), client, Coordinator()
    ).handle(frame(engine_generation="gen-stale"))

    assert current.status == stale.status == "rejected"
    assert client.rejected == [("cand-7", None)]


@pytest.mark.asyncio
async def test_repository_safety_rejection_rolls_back_and_reports_candidate() -> None:
    repository = Repository(CandidateSafetyRejected("stale_position"))
    client = Client()
    coordinator = Coordinator()

    outcome = await dispatcher(repository, client, coordinator).handle(frame())

    assert outcome.status == "rejected"
    assert repository.prepare_calls == 1
    assert repository.begin_calls == 0
    assert coordinator.calls == []
    assert client.rejected == [("cand-7", None)]


@pytest.mark.asyncio
async def test_gate_post_is_blocked_until_exact_candidate_prepared_ack() -> None:
    repository = Repository(prepared())
    client = Client()
    client.release_ack.clear()
    coordinator = Coordinator()
    task = asyncio.create_task(
        dispatcher(repository, client, coordinator).handle(frame())
    )

    await client.prepare_entered.wait()
    assert repository.begin_calls == 0
    assert coordinator.calls == []

    client.release_ack.set()
    outcome = await task

    assert outcome.status == "submitted"
    assert repository.begin_calls == 1
    assert len(coordinator.calls) == 1
    assert client.results == [("cand-7", "intent:41", "submitted")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        candidate(
            purpose="take_profit",
            side="sell",
            reduce_only=True,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=("401",),
            ),
        ),
        candidate(
            purpose="base_refill",
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=("401",),
            ),
        ),
    ],
)
async def test_direct_candidate_batch_evidence_does_not_require_aggregate_plan(
    value,
) -> None:
    repository = Repository(prepared())
    client = Client()
    coordinator = Coordinator()
    resnapshots = []

    async def resnapshot(request):
        resnapshots.append(request)

    outcome = await dispatcher(
        repository,
        client,
        coordinator,
        resnapshot_coordinator=resnapshot,
    ).handle(frame(value))

    assert outcome.status == "submitted"
    assert repository.prepare_calls == repository.begin_calls == 1
    assert len(coordinator.calls) == 1
    assert client.rejected == []


@pytest.mark.asyncio
async def test_refill_cancel_dispatches_delete_recovers_and_resnapshots() -> None:
    client = Client()
    coordinator = Coordinator()
    recovered = []
    resnapshots = []

    async def recover(order_id):
        recovered.append(order_id)

    async def resnapshot(request):
        resnapshots.append(request)

    value = candidate(
        purpose="base_refill_cancel",
        quantity="1.000000000000000000",
        cancel_managed_order_id=51,
        calculation_evidence=replace(
            candidate().calculation_evidence,
            target_reference_price="100.000000000000000000",
            batch_ids=("401",),
        ),
    )
    outcome = await dispatcher(
        Repository(prepared()),
        client,
        coordinator,
        resnapshot_coordinator=resnapshot,
        post_cancel_recovery=recover,
    ).handle(frame(value))

    assert outcome.status == "submitted"
    assert coordinator.create_calls == []
    assert coordinator.cancel_calls == []
    assert len(coordinator.price_cancel_calls) == 1
    assert recovered == [51]
    assert len(client.resnapshot_requests) == len(resnapshots) == 1
    assert client.results == [("cand-7", "intent:41", "submitted")]


@pytest.mark.asyncio
async def test_direct_and_aggregate_preparations_echo_exact_persisted_bindings() -> None:
    binding = PreparedAggregateAllocationBinding(
        allocation_id=61,
        kind="cross_symbol",
        aggregate_group_id=31,
        candidate_id="cand-7",
        trigger_identity="trigger-7",
        role="source",
        batch_id=401,
        intent_id="intent:41",
    )
    plan = AggregatePreparationPlan(
        kind="cross_symbol",
        aggregate_group_id=31,
        role="source",
        cycle_id=21,
        side="long",
        leg_id=22,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=None,
                installed_at_candidate=False,
                batch_id=401,
                planned_quantity="2.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
    )
    client = Client()

    await dispatcher(Repository(prepared()), client, Coordinator()).handle(frame())
    await dispatcher(
        Repository(prepared(allocations=(binding,))), client, Coordinator()
    ).handle(
        frame(
            candidate(
                purpose="cross_take_profit",
                side="sell",
                reduce_only=True,
                aggregate_plan=plan,
                calculation_evidence=replace(
                    candidate().calculation_evidence, batch_ids=("401",)
                ),
            )
        )
    )

    assert client.prepared[0].aggregate_allocations == ()
    assert client.prepared[1].aggregate_allocations == (binding,)


@pytest.mark.asyncio
async def test_unknown_result_is_reported_and_duplicate_never_remints_gate_authority() -> None:
    client = Client()
    first_repository = Repository(prepared())
    first_gate = Coordinator(GateOutcomeUnknown(method="POST"))

    first = await dispatcher(first_repository, client, first_gate).handle(frame())
    duplicate_repository = Repository(prepared(status="unknown"))
    duplicate_gate = Coordinator()
    duplicate = await dispatcher(
        duplicate_repository, client, duplicate_gate
    ).handle(frame())

    assert first.status == duplicate.status == "unknown"
    assert len(first_gate.calls) == 1
    assert duplicate_repository.begin_calls == 0
    assert duplicate_gate.calls == []
    assert client.results[-1] == ("cand-7", "intent:41", "unknown")


@pytest.mark.asyncio
async def test_apply_fill_delivery_failure_poisons_generation() -> None:
    fence = ExecutionFence()
    client = Client()
    client.fill_error = RuntimeError("socket lost")
    worker = dispatcher(Repository(prepared()), client, Coordinator(), fence=fence)
    fill = CommittedMarketEngineFill(
        payload={
            "candidate_id": "cand-7",
            "intent_id": "intent:41",
        }
    )

    with pytest.raises(RuntimeError, match="socket lost"):
        await worker.apply_committed_fill(fill)
    with pytest.raises(ExecutionFenceClosed, match="MARKET_ENGINE_FILL_DELIVERY_FAILED"):
        fence.assert_open()


@pytest.mark.asyncio
async def test_aggregate_fill_completes_authoritative_resnapshot_before_returning() -> None:
    events = []
    resnapshot_started = asyncio.Event()
    engine_ready = asyncio.Event()
    request = object()
    client = Client()
    client.fill_result = request

    async def coordinate(value):
        resnapshot_started.set()
        await engine_ready.wait()
        events.append(("resnapshot", value))

    worker = dispatcher(
        Repository(prepared()),
        client,
        Coordinator(),
        resnapshot_coordinator=coordinate,
    )
    payload = {
        "candidate_id": "cand-7",
        "intent_id": "intent:41",
        "aggregate_transition": {
            "kind": "cross_symbol",
            "aggregate_group_id": 31,
        },
    }

    task = asyncio.create_task(
        worker.apply_committed_fill(CommittedMarketEngineFill(payload=payload))
    )
    await resnapshot_started.wait()
    assert not task.done()
    engine_ready.set()
    await task

    assert client.fills == [payload]
    assert events == [("resnapshot", request)]


def repository_context(tmp_path, *, canonical_namespace=False):
    database, ids = cross_symbol_context(
        tmp_path, canonical_namespace=canonical_namespace
    )
    with database.session() as session:
        for contract in ("ETH_USDT", "BTC_USDT"):
            session.add(
                AccountContractExecutionLease(
                    environment="testnet",
                    account_identity="a" * 64,
                    settle="usdt",
                    contract=contract,
                    holder_id="order-worker",
                    heartbeat_at=NOW,
                    expires_at=NOW + timedelta(minutes=5),
                )
            )
            session.add(
                ContractCache(
                    environment="testnet",
                    settle="usdt",
                    symbol=contract,
                    status="trading",
                    mark_price=Decimal("100"),
                    quanto_multiplier=Decimal("0.01"),
                    order_size_min=Decimal("1"),
                    order_size_max=Decimal("100"),
                    order_size_step=Decimal("1"),
                    leverage_max=Decimal("100"),
                    synced_at=NOW,
                )
            )
            side = "short" if contract == "ETH_USDT" else "long"
            size = Decimal("4") if contract == "ETH_USDT" else Decimal("3")
            session.add(
                PositionAuditSnapshot(
                    run_id=ids[f"{contract}:run"],
                    strategy_id=ids[f"{contract}:strategy"],
                    api_connection_id=ids["connection"],
                    environment="testnet",
                    settle="usdt",
                    contract=contract,
                    observed_at=NOW,
                    reason="startup_reconcile",
                    consistency_status="matched",
                    event_fingerprint=format(uuid4().int, "064x"),
                    gate_long_size=size if side == "long" else Decimal("0"),
                    gate_long_entry_price=Decimal("101") if side == "long" else None,
                    gate_short_size=size if side == "short" else Decimal("0"),
                    gate_short_entry_price=Decimal("101") if side == "short" else None,
                    local_long_size=size if side == "long" else Decimal("0"),
                    local_long_average_price=(
                        Decimal("101") if side == "long" else None
                    ),
                    local_short_size=size if side == "short" else Decimal("0"),
                    local_short_average_price=(
                        Decimal("101") if side == "short" else None
                    ),
                    open_ordinary_orders=0,
                    open_condition_orders=0,
                    created_at=NOW,
                )
            )
        session.commit()
    return database, ids, ExecutionRepository(database, clock=lambda: NOW)


def tracking_plan(ids):
    return CrossSymbolTrackingPlan(
        strategy_group_id=ids["group"],
        owner_symbol_id=ids["ETH_USDT:symbol"],
        source_run_id=ids["ETH_USDT:run"],
        source_cycle_id=ids["ETH_USDT:cycle"],
        source_batch_id=ids["ETH_USDT:batch:2"],
        source_contract="ETH_USDT",
        source_side="short",
        source_quantity=Decimal("2"),
        source_entry_price=Decimal("102"),
        source_contract_multiplier=Decimal("0.01"),
        target_symbol_id=ids["BTC_USDT:symbol"],
        target_cycle_id=ids["BTC_USDT:cycle"],
        target_contract="BTC_USDT",
        target_side="long",
        target_loss_layers=2,
        target_active_layers=10,
        target_reference_version=1,
        target_reference_quantity=Decimal("20"),
        target_reference_price=Decimal("101"),
        target_contract_multiplier=Decimal("0.001"),
        selection_share=Decimal("0.25"),
        raw_target_quantity=Decimal("2"),
        target_quantity=Decimal("2"),
        config_version=1,
        selection_version=1,
    )


def cross_candidate(ids, group, leg, *, role="source", allocations=None):
    is_source = role == "source"
    contract = "ETH_USDT" if is_source else "BTC_USDT"
    cycle = ids[f"{contract}:cycle"]
    batch_ids = (
        (ids["ETH_USDT:batch:2"],)
        if is_source
        else (ids["BTC_USDT:batch:1"], ids["BTC_USDT:batch:2"])
    )
    allocations = allocations or tuple(
        AggregateAllocationDemand(
            allocation_id=None,
            installed_at_candidate=False,
            batch_id=batch_id,
            planned_quantity=(
                "2.000000000000000000" if len(batch_ids) == 1 else "1.000000000000000000"
            ),
            applied_quantity="0.000000000000000000",
        )
        for batch_id in batch_ids
    )
    plan = AggregatePreparationPlan(
        kind="cross_symbol",
        aggregate_group_id=group.id,
        role=role,
        cycle_id=cycle,
        side="short" if is_source else "long",
        leg_id=leg.id,
        allocations=allocations,
    )
    return candidate(
        candidate_id=f"cand-{role}",
        trigger_identity=f"trigger-{role}",
        purpose="cross_take_profit",
        contract=contract,
        side="buy" if is_source else "sell",
        quantity="2.000000000000000000",
        reduce_only=True,
        config_version=1,
        position_version=1,
        aggregate_group_version=group.version,
        aggregate_plan=plan,
        calculation_evidence=replace(
            candidate().calculation_evidence,
            batch_ids=tuple(str(item.batch_id) for item in allocations),
        ),
    )


def test_repository_direct_preparation_is_idempotent_and_version_rejection_is_empty(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    direct = candidate(
        candidate_id="cand-direct",
        trigger_identity="trigger-direct",
        contract="BTC_USDT",
        config_version=1,
        position_version=1,
        aggregate_group_version=1,
    )

    first = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", direct, holder_id="order-worker"
    )
    replay = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", direct, holder_id="order-worker"
    )

    assert first == replay
    assert first.aggregate_allocations == ()
    with database.session() as session:
        counts = (
            session.scalar(select(func.count()).select_from(ExecutionIntent)),
            session.scalar(select(func.count()).select_from(ManagedOrder)),
        )
    with pytest.raises(CandidateSafetyRejected, match="stale_position"):
        repository.prepare_market_engine_candidate(
            ids["group"],
            "gen-1",
            replace(direct, position_version=2),
            holder_id="order-worker",
        )
    with database.session() as session:
        assert (
            session.scalar(select(func.count()).select_from(ExecutionIntent)),
            session.scalar(select(func.count()).select_from(ManagedOrder)),
        ) == counts


def test_repository_allocates_rust_single_batch_take_profit_layer_one(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        batches = list(
            session.scalars(
                select(VirtualBatch)
                .where(
                    VirtualBatch.side_cycle_id == ids["BTC_USDT:cycle"]
                )
                .order_by(VirtualBatch.sequence_no)
            )
        )
        first, sole = batches
        first.remaining_quantity = Decimal("0")
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id
                == ids["BTC_USDT:cycle"]
            )
        )
        runtime.rolling_base_batch_id = sole.id
        runtime.rolling_base_reference_quantity = Decimal("2")
        runtime.rolling_base_reference_average_price = sole.average_price
        audit = session.scalar(
            select(PositionAuditSnapshot)
            .where(
                PositionAuditSnapshot.run_id == ids["BTC_USDT:run"]
            )
            .order_by(PositionAuditSnapshot.id.desc())
        )
        audit.local_long_size = audit.gate_long_size = Decimal("2")
        audit.local_long_average_price = audit.gate_long_entry_price = (
            sole.average_price
        )
        session.commit()
        sole_id = sole.id

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-single-batch",
        candidate(
            candidate_id="cand-single-batch",
            trigger_identity="trigger-single-batch",
            purpose="take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="2.000000000000000000",
            reduce_only=True,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=(str(sole_id),),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "filled"
        order.gate_order_id = "880041"
        order.gate_order_id_format_version = 1
        order.filled_quantity = order.requested_quantity
        order.terminal_fill_quantity = order.requested_quantity
        order.average_fill_price = Decimal("103")
        order.version += 1
        intent.status = "confirmed"
        intent.gate_order_id = "880041"
        intent.gate_order_id_format_version = 1
        intent.version += 1
        session.commit()

    result = repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("2"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )

    assert result.cycle.status == "running"
    assert result.cycle.next_layer == 1
    assert all(item.remaining_quantity == Decimal("0") for item in result.batches)


def test_repository_expires_prepared_market_engine_ordinary_candidate_from_old_generation(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    prepared = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-old",
        candidate(
            candidate_id="cand-expired",
            trigger_identity="trigger-expired",
            contract="BTC_USDT",
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )

    assert (
        repository.expire_prepared_market_engine_candidates(
            ids["group"], "gen-old"
        )
        == ()
    )
    expired = repository.expire_prepared_market_engine_candidates(
        ids["group"], "gen-new"
    )

    assert expired == (prepared.intent_id,)
    with database.session() as session:
        intent = session.get(ExecutionIntent, prepared.intent_id)
        order = session.get(ManagedOrder, prepared.managed_order_id)
        assert intent.status == "failed"
        assert intent.error_code == "market_engine_candidate_generation_expired"
        assert order.status == "failed"
        assert order.gate_order_id is None


def test_repository_entry_completion_persists_atomic_direct_recovery_outcome(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-entry",
        candidate(
            candidate_id="cand-entry",
            trigger_identity="trigger-entry",
            purpose="replenishment",
            contract="BTC_USDT",
            side="buy",
            quantity="2.000000000000000000",
            reduce_only=False,
            layer_no=3,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "open"
        order.gate_order_id = "8401"
        order.gate_order_id_format_version = 1
        intent.status = "confirmed"
        intent.gate_order_id = "8401"
        intent.gate_order_id_format_version = 1
        session.commit()

    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "84001",
        3,
        Decimal("2"),
        Decimal("99"),
        Decimal("0"),
        occurred_at=NOW,
    )
    repository.apply_entry_order_completion(
        ids["BTC_USDT:cycle"], prepared_value.managed_order_id
    )

    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-entry"
    )
    assert len(outcomes) == 1
    assert outcomes[0].outcome_kind == "fill"
    assert outcomes[0].aggregate_kind is None
    assert outcomes[0].terminal is True
    assert outcomes[0].post_position_version == 2
    assert outcomes[0].post_state_version == 2
    assert outcomes[0].receipt_payload_json is not None


def test_repository_normalizes_rust_initial_layer_one_on_completion(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        for batch in session.scalars(
            select(VirtualBatch).where(
                VirtualBatch.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        ):
            batch.remaining_quantity = Decimal("0")
        cycle = session.get(SideCycle, ids["BTC_USDT:cycle"])
        cycle.next_layer = 1
        cycle.last_fill_price = None
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id
                == ids["BTC_USDT:cycle"]
            )
        )
        runtime.rolling_base_batch_id = None
        runtime.rolling_base_reference_quantity = None
        runtime.rolling_base_reference_average_price = None
        audit = session.scalar(
            select(PositionAuditSnapshot)
            .where(
                PositionAuditSnapshot.run_id == ids["BTC_USDT:run"]
            )
            .order_by(PositionAuditSnapshot.id.desc())
        )
        audit.local_long_size = audit.gate_long_size = Decimal("0")
        audit.local_long_average_price = audit.gate_long_entry_price = None
        session.commit()

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-initial",
        candidate(
            candidate_id="cand-initial",
            trigger_identity="trigger-initial",
            purpose="initial",
            contract="BTC_USDT",
            side="buy",
            quantity="2.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "open"
        order.gate_order_id = "8402"
        order.gate_order_id_format_version = 1
        intent.status = "confirmed"
        intent.gate_order_id = "8402"
        intent.gate_order_id_format_version = 1
        session.commit()

    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "84002",
        1,
        Decimal("2"),
        Decimal("99"),
        Decimal("0"),
        occurred_at=NOW,
    )
    result = repository.apply_entry_order_completion(
        ids["BTC_USDT:cycle"], prepared_value.managed_order_id
    )

    assert result.cycle.next_layer == 1
    assert result.cycle.last_fill_price == Decimal("99")
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        batch = session.scalar(
            select(VirtualBatch).where(
                VirtualBatch.source_order_id == order.id
            )
        )
        assert order.layer_no == 0
        assert batch.layer_no == 0


def test_repository_base_refill_deltas_persist_atomic_cumulative_outcomes(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        base = session.get(VirtualBatch, ids["BTC_USDT:batch:1"])
        base.original_quantity = Decimal("20")
        session.commit()
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-refill",
        candidate(
            candidate_id="cand-refill",
            trigger_identity="trigger-refill",
            purpose="base_refill",
            contract="BTC_USDT",
            side="buy",
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(ids["BTC_USDT:batch:1"]),),
            ),
        ),
        holder_id="order-worker",
    )
    repository.bind_base_refill_order(
        ids["BTC_USDT:cycle"],
        1,
        prepared_value.managed_order_id,
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "open"
        order.gate_price_order_id = "8500"
        order.gate_order_id = "8501"
        order.gate_order_id_format_version = 1
        intent.status = "confirmed"
        intent.gate_order_id = "8500"
        intent.gate_order_id_format_version = 1
        session.commit()

    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "85001",
        0,
        Decimal("10"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=NOW,
    )
    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "85002",
        0,
        Decimal("9"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=NOW + timedelta(milliseconds=1),
    )
    repository.apply_confirmed_base_refill(
        prepared_value.managed_order_id,
        Decimal("10"),
        Decimal("100"),
        "execution-fill:85001",
    )
    repository.apply_confirmed_base_refill(
        prepared_value.managed_order_id,
        Decimal("9"),
        Decimal("101"),
        "execution-fill:85002",
    )

    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-refill"
    )
    assert [item.cumulative_quantity for item in outcomes] == [
        Decimal("10"),
        Decimal("19"),
    ]
    assert [item.terminal for item in outcomes] == [False, True]
    assert [item.post_position_version for item in outcomes] == [2, 3]
    assert [item.post_state_version for item in outcomes] == [2, 3]
    assert all(item.receipt_payload_json is not None for item in outcomes)


@pytest.mark.parametrize(
    ("contract", "side", "callback_price"),
    (
        ("BTC_USDT", "buy", "100.000000000000000000"),
        ("ETH_USDT", "sell", "102.000000000000000000"),
    ),
)
def test_repository_arms_anchor_triggered_base_refill_instead_of_immediate_ioc(
    tmp_path,
    contract,
    side,
    callback_price,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    cycle_id = ids[f"{contract}:cycle"]
    batch_id = ids[f"{contract}:batch:1"]
    with database.session() as session:
        base = session.get(VirtualBatch, batch_id)
        base.original_quantity = Decimal("20")
        base.remaining_quantity = Decimal("1")
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle_id
            )
        )
        runtime.rolling_base_batch_id = batch_id
        runtime.rolling_base_reference_quantity = Decimal("20")
        runtime.rolling_base_reference_average_price = Decimal("101")
        session.commit()

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        f"gen-crossed-refill-{side}",
        candidate(
            candidate_id=f"cand-crossed-refill-{side}",
            trigger_identity=f"trigger-crossed-refill-{side}",
            purpose="base_refill",
            contract=contract,
            side=side,
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                callback_price=callback_price,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(batch_id),),
            ),
        ),
        holder_id="order-worker",
    )

    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle_id
            )
        )
        payload = json.loads(intent.payload_json)

    assert order.kind == "price_triggered"
    assert order.trigger_price == Decimal("101")
    assert intent.kind == "create_price_triggered"
    assert payload["order_kind"] == "price_triggered"
    assert payload["trigger_price"] == "101"
    assert payload["rule"] == (1 if side == "buy" else 2)
    assert payload["initial_price"] == "0"
    assert payload["tif"] == "ioc"
    assert runtime.rolling_base_refill_order_id == order.id


def test_repository_rounds_off_tick_long_base_refill_anchor_upward(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    cycle_id = ids["BTC_USDT:cycle"]
    batch_id = ids["BTC_USDT:batch:1"]
    with database.session() as session:
        base = session.get(VirtualBatch, batch_id)
        base.original_quantity = Decimal("20")
        base.remaining_quantity = Decimal("19")
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle_id
            )
        )
        runtime.rolling_base_batch_id = batch_id
        runtime.rolling_base_reference_quantity = Decimal("20")
        runtime.rolling_base_reference_average_price = Decimal("117.785789473684210526")
        session.commit()

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-crossed-off-tick-refill-buy",
        candidate(
            candidate_id="cand-crossed-off-tick-refill-buy",
            trigger_identity="trigger-crossed-off-tick-refill-buy",
            purpose="base_refill",
            contract="BTC_USDT",
            side="buy",
            quantity="1.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                callback_price="107.140000000000000000",
                target_reference_price="117.785789473684210526",
                batch_ids=(str(batch_id),),
            ),
        ),
        holder_id="order-worker",
    )

    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        payload = json.loads(intent.payload_json)

    assert order.kind == "price_triggered"
    assert order.trigger_price == Decimal("117.78578948")
    assert payload["trigger_price"] == "117.78578948"
    assert payload["rule"] == 1
    assert payload["tif"] == "ioc"


def test_repository_prepares_cancel_only_for_the_bound_refill_order(tmp_path) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        session.get(
            VirtualBatch, ids["BTC_USDT:batch:1"]
        ).original_quantity = Decimal("20")
        session.commit()
    refill = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-refill-cancel",
        candidate(
            candidate_id="cand-refill-open",
            trigger_identity="trigger-refill-open",
            purpose="base_refill",
            contract="BTC_USDT",
            side="buy",
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(ids["BTC_USDT:batch:1"]),),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, refill.managed_order_id)
        intent = session.get(ExecutionIntent, refill.intent_id)
        order.status = "open"
        order.gate_price_order_id = "8599"
        intent.status = "confirmed"
        intent.gate_order_id = "8599"
        intent.gate_order_id_format_version = 1
        session.commit()

    prepared_cancel = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-refill-cancel",
        candidate(
            candidate_id="cand-refill-cancel",
            trigger_identity="trigger-refill-cancel",
            purpose="base_refill_cancel",
            contract="BTC_USDT",
            side="buy",
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            cancel_managed_order_id=refill.managed_order_id,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(ids["BTC_USDT:batch:1"]),),
            ),
        ),
        holder_id="order-worker",
    )

    assert prepared_cancel.managed_order_id == refill.managed_order_id
    with database.session() as session:
        cancel_intent = session.get(ExecutionIntent, prepared_cancel.intent_id)
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        )
    assert cancel_intent.kind == "cancel_price_triggered"
    assert runtime.rolling_base_refill_order_id == refill.managed_order_id


def test_repository_releases_rejected_bound_market_engine_refill(tmp_path) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        session.get(
            VirtualBatch, ids["BTC_USDT:batch:1"]
        ).original_quantity = Decimal("20")
        session.commit()
    refill = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-refill-rejected",
        candidate(
            candidate_id="cand-refill-rejected",
            trigger_identity="trigger-refill-rejected",
            purpose="base_refill",
            contract="BTC_USDT",
            side="buy",
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(ids["BTC_USDT:batch:1"]),),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, refill.managed_order_id)
        intent = session.get(ExecutionIntent, refill.intent_id)
        order.status = "failed"
        order.version += 1
        intent.status = "failed"
        intent.error_code = "gate_price_create_rejected"
        intent.version += 1
        session.commit()

    released = repository.release_rejected_base_refill_price_order(
        refill.managed_order_id
    )

    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id
                == ids["BTC_USDT:cycle"]
            )
        )
    assert released.status == "canceled"
    assert released.terminal_fill_quantity == Decimal("0")
    assert runtime.rolling_base_refill_order_id is None
    assert runtime.rolling_base_reference_version == 2


def test_repository_base_refill_same_cumulative_terminal_is_a_distinct_idempotent_outcome(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        session.get(
            VirtualBatch, ids["BTC_USDT:batch:1"]
        ).original_quantity = Decimal("20")
        session.commit()
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-refill-same-cumulative",
        candidate(
            candidate_id="cand-refill-same-cumulative",
            trigger_identity="trigger-refill-same-cumulative",
            purpose="base_refill",
            contract="BTC_USDT",
            side="buy",
            quantity="19.000000000000000000",
            reduce_only=False,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                target_reference_price="101.000000000000000000",
                batch_ids=(str(ids["BTC_USDT:batch:1"]),),
            ),
        ),
        holder_id="order-worker",
    )
    repository.bind_base_refill_order(
        ids["BTC_USDT:cycle"], 1, prepared_value.managed_order_id
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "partially_filled"
        order.gate_price_order_id = "8500"
        order.gate_order_id = "8502"
        order.gate_order_id_format_version = 1
        order.version += 1
        intent.status = "confirmed"
        intent.gate_order_id = "8500"
        intent.gate_order_id_format_version = 1
        intent.version += 1
        session.commit()
    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "85021",
        0,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=NOW,
    )
    repository.apply_confirmed_base_refill(
        prepared_value.managed_order_id,
        Decimal("3"),
        Decimal("103"),
        "execution-fill:85021",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("3")
        order.version += 1
        session.commit()
    repository.apply_confirmed_base_refill(
        prepared_value.managed_order_id,
        Decimal("3"),
        Decimal("103"),
        "execution-fill:85021",
    )
    repository.apply_confirmed_base_refill(
        prepared_value.managed_order_id,
        Decimal("3"),
        Decimal("103"),
        "execution-fill:85021",
    )

    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-refill-same-cumulative"
    )
    assert [(item.cumulative_quantity, item.terminal) for item in outcomes] == [
        (Decimal("3"), False),
        (Decimal("3"), True),
    ]
    assert len({item.outcome_identity for item in outcomes}) == 2
    assert [item.post_position_version for item in outcomes] == [2, 3]
    assert [item.post_state_version for item in outcomes] == [2, 3]


def test_repository_no_fill_outcome_is_atomic_unique_cross_generation_and_absorbed_only_by_proven_snapshot(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-recovery",
        candidate(
            candidate_id="cand-recovery-zero",
            trigger_identity="trigger-recovery-zero",
            contract="BTC_USDT",
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.gate_order_id = "880001"
        order.gate_order_id_format_version = 1
        order.status = "submitted"
        order.version += 1
        intent.gate_order_id = "880001"
        intent.gate_order_id_format_version = 1
        intent.status = "submitted"
        intent.version += 1
        session.commit()
        order_version = order.version

    terminal = repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=order_version,
        gate_order_id="880001",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("0"),
    )
    assert terminal.status == "canceled"
    pending = repository.pending_market_engine_recovery_outcomes(
        ids["group"], None
    )
    assert len(pending) == 1
    outcome = pending[0]
    assert (
        outcome.source_engine_generation,
        outcome.run_id,
        outcome.candidate_intent_id,
        outcome.managed_order_id,
        outcome.outcome_kind,
        outcome.outcome_identity,
        outcome.cumulative_quantity,
        outcome.terminal,
        outcome.aggregate_kind,
        outcome.aggregate_group_id,
        outcome.post_position_version,
        outcome.post_state_version,
        outcome.status,
    ) == (
        "gen-recovery",
        ids["BTC_USDT:run"],
        prepared_value.intent_id,
        prepared_value.managed_order_id,
        "no_fill",
        f"order:{prepared_value.managed_order_id}:kind:no_fill:cumulative:0:terminal:1",
        Decimal("0"),
        True,
        None,
        None,
        2,
        2,
        "pending",
    )
    with database.session() as session:
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 2
        assert session.scalar(
            select(func.count()).select_from(MarketEngineRecoveryOutcomeRecord)
        ) == 1

    replay_terminal = repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=terminal.version,
        gate_order_id="880001",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("0"),
    )
    assert replay_terminal.status == "canceled"
    with database.session() as session:
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 2
        assert session.scalar(
            select(func.count()).select_from(MarketEngineRecoveryOutcomeRecord)
        ) == 1

    first = repository.prepare_market_engine_recovery_batch(
        ids["group"],
        "gen-next",
        "event:private-order-880001",
        expected_config_version=1,
        expected_state_version=1,
    )
    assert first is not None
    replay = repository.prepare_market_engine_recovery_batch(
        ids["group"],
        "gen-next",
        "event:private-order-880001",
        expected_config_version=1,
        expected_state_version=1,
    )

    assert replay == first
    assert first.request_id.startswith("recovery:")
    assert tuple(item.outcome_identity for item in first.outcomes) == (
        outcome.outcome_identity,
    )
    assert tuple(item.status for item in first.outcomes) == ("batch_claimed",)
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], "gen-next"
    ) == (first,)
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], None
    ) == (first,)
    assert repository.pending_market_engine_recovery_outcomes(
        ids["group"], None
    ) == ()
    assert repository.prepare_market_engine_recovery_batch(
        ids["group"],
        "gen-next",
        "event:private-order-880001-second",
        expected_config_version=1,
        expected_state_version=1,
    ) is None
    with pytest.raises(StateConflict, match="recovery snapshot floor"):
        repository.mark_market_engine_recovery_absorbed(
            first.id,
            engine_generation="gen-next",
            snapshot_config_version=1,
            snapshot_state_version=2,
            snapshot_position_versions=((ids["BTC_USDT:run"], 1),),
        )
    absorbed = repository.mark_market_engine_recovery_absorbed(
        first.id,
        engine_generation="gen-next",
        snapshot_engine_generation="gen-next",
        snapshot_config_version=1,
        snapshot_state_version=2,
        snapshot_position_versions=((ids["BTC_USDT:run"], 2),),
    )
    assert absorbed.status == "absorbed"
    assert absorbed.snapshot_engine_generation == "gen-next"
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], "gen-next"
    ) == ()
    with database.session() as session:
        stored = session.get(MarketEngineRecoveryBatch, first.id)
        item = session.scalar(
            select(MarketEngineRecoveryItem).where(
                MarketEngineRecoveryItem.recovery_batch_id == first.id
            )
        )
        stored_outcome = session.get(MarketEngineRecoveryOutcomeRecord, outcome.id)
        assert stored.status == item.status == "absorbed"
        assert stored_outcome.status == "snapshot_absorbed"
        assert (
            stored.snapshot_engine_generation,
            stored.snapshot_config_version,
            stored.snapshot_state_version,
        ) == ("gen-next", 1, 2)


def test_direct_partial_stage_atomically_advances_versions_and_persists_each_cumulative_outcome(
    tmp_path, monkeypatch,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        first = session.get(VirtualBatch, ids["BTC_USDT:batch:1"])
        second = session.get(VirtualBatch, ids["BTC_USDT:batch:2"])
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id
                == ids["BTC_USDT:cycle"]
            )
        )
        first.original_quantity = Decimal("10")
        first.remaining_quantity = Decimal("10")
        second.original_quantity = Decimal("10")
        second.remaining_quantity = Decimal("10")
        runtime.rolling_base_batch_id = first.id
        runtime.rolling_base_reference_quantity = Decimal("10")
        runtime.rolling_base_reference_average_price = first.average_price
        audit = session.scalar(
            select(PositionAuditSnapshot)
            .where(
                PositionAuditSnapshot.run_id == ids["BTC_USDT:run"]
            )
            .order_by(PositionAuditSnapshot.id.desc())
        )
        audit.local_long_size = audit.gate_long_size = Decimal("20")
        audit.local_long_average_price = audit.gate_long_entry_price = Decimal(
            "101.5"
        )
        session.commit()

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-partial",
        candidate(
            candidate_id="cand-partial",
            trigger_identity="trigger-partial",
            purpose="take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="15.000000000000000000",
            reduce_only=True,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=(
                    str(ids["BTC_USDT:batch:1"]),
                    str(ids["BTC_USDT:batch:2"]),
                ),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.gate_order_id = "880002"
        order.gate_order_id_format_version = 1
        order.status = "submitted"
        order.version += 1
        intent.gate_order_id = "880002"
        intent.gate_order_id_format_version = 1
        intent.status = "submitted"
        intent.version += 1
        session.commit()
        order_version = order.version

    repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=order_version,
        gate_order_id="880002",
        order_status="partially_filled",
        cumulative_filled_quantity=Decimal("3"),
    )
    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "880021",
        1,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=NOW + timedelta(seconds=1),
    )
    persist_outcome = repository._persist_market_engine_recovery_outcome_in_session

    def fail_after_ledger(*_args, **_kwargs):
        raise StateConflict("injected outcome failure")

    monkeypatch.setattr(
        repository,
        "_persist_market_engine_recovery_outcome_in_session",
        fail_after_ledger,
    )
    with pytest.raises(StateConflict, match="injected outcome failure"):
        repository.allocate_executable_batch_exit(
            ids["BTC_USDT:cycle"],
            prepared_value.managed_order_id,
            Decimal("3"),
            size_step=Decimal("1"),
            allow_partial_market_engine=True,
        )
    with database.session() as session:
        assert [
            item.remaining_quantity
            for item in session.scalars(
                select(VirtualBatch)
                .where(
                    VirtualBatch.side_cycle_id == ids["BTC_USDT:cycle"]
                )
                .order_by(VirtualBatch.sequence_no)
            )
        ] == [Decimal("10"), Decimal("10")]
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 1
        assert session.get(StrategyGroup, ids["group"]).version == 1
        assert session.scalar(
            select(func.count()).select_from(
                MarketEngineRecoveryOutcomeRecord
            )
        ) == 0
    monkeypatch.setattr(
        repository,
        "_persist_market_engine_recovery_outcome_in_session",
        persist_outcome,
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("3"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )

    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        first_version = order.version
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 2
    repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=first_version,
        gate_order_id="880002",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("5"),
    )
    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "880022",
        1,
        Decimal("2"),
        Decimal("105.5"),
        Decimal("0"),
        occurred_at=NOW + timedelta(seconds=2),
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("5"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("5"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )

    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-partial"
    )
    assert tuple(
        (
            item.outcome_identity,
            item.cumulative_quantity,
            item.terminal,
            item.post_position_version,
            item.post_state_version,
        )
        for item in outcomes
    ) == (
        (
            f"order:{prepared_value.managed_order_id}:kind:fill:cumulative:3:terminal:0",
            Decimal("3"),
            False,
            2,
            2,
        ),
        (
            f"order:{prepared_value.managed_order_id}:kind:fill:cumulative:5:terminal:1",
            Decimal("5"),
            True,
            3,
            3,
        ),
    )
    assert all(item.receipt_payload_json is not None for item in outcomes)
    assert repository.claim_singleton_market_engine_incremental_fill(
        ids["group"],
        "gen-partial",
        request_message_id="123e4567-e89b-12d3-a456-426614174001",
    ) is None
    with database.session() as session:
        first_outcome = session.get(
            MarketEngineRecoveryOutcomeRecord, outcomes[0].id
        )
        first_outcome.status = "snapshot_absorbed"
        session.commit()
    claimed = repository.claim_singleton_market_engine_incremental_fill(
        ids["group"],
        "gen-partial",
        request_message_id="123e4567-e89b-12d3-a456-426614174001",
    )
    assert claimed is not None
    assert claimed.id == outcomes[1].id
    assert claimed.status == "incremental_claimed"
    assert repository.claim_singleton_market_engine_incremental_fill(
        ids["group"],
        "gen-partial",
        request_message_id="123e4567-e89b-12d3-a456-426614174002",
    ) is None
    with pytest.raises(StateConflict, match="incremental acknowledgement"):
        repository.mark_market_engine_incremental_fill_applied(
            claimed.id,
            request_message_id="wrong-request",
            candidate_id="cand-partial",
            intent_id=f"intent:{prepared_value.intent_id}",
            outcome_identity=claimed.outcome_identity,
            post_position_version=3,
            post_state_version=3,
        )
    applied = repository.mark_market_engine_incremental_fill_applied(
        claimed.id,
        request_message_id="123e4567-e89b-12d3-a456-426614174001",
        candidate_id="cand-partial",
        intent_id=f"intent:{prepared_value.intent_id}",
        outcome_identity=claimed.outcome_identity,
        post_position_version=3,
        post_state_version=3,
    )
    assert applied.status == "incremental_applied"
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        assert order.average_fill_price == Decimal("104")
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 3
        assert session.get(StrategyGroup, ids["group"]).version == 3
        assert session.scalar(
            select(func.count()).select_from(
                MarketEngineRecoveryOutcomeRecord
            )
        ) == 2


def test_direct_partial_same_cumulative_terminal_is_a_distinct_idempotent_outcome(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        first = session.get(VirtualBatch, ids["BTC_USDT:batch:1"])
        second = session.get(VirtualBatch, ids["BTC_USDT:batch:2"])
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id
                == ids["BTC_USDT:cycle"]
            )
        )
        first.original_quantity = first.remaining_quantity = Decimal("10")
        second.original_quantity = second.remaining_quantity = Decimal("10")
        runtime.rolling_base_batch_id = first.id
        runtime.rolling_base_reference_quantity = Decimal("10")
        runtime.rolling_base_reference_average_price = first.average_price
        audit = session.scalar(
            select(PositionAuditSnapshot)
            .where(PositionAuditSnapshot.run_id == ids["BTC_USDT:run"])
            .order_by(PositionAuditSnapshot.id.desc())
        )
        audit.local_long_size = audit.gate_long_size = Decimal("20")
        audit.local_long_average_price = audit.gate_long_entry_price = Decimal(
            "101.5"
        )
        session.commit()
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-direct-same-cumulative",
        candidate(
            candidate_id="cand-direct-same-cumulative",
            trigger_identity="trigger-direct-same-cumulative",
            purpose="take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="15.000000000000000000",
            reduce_only=True,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=(
                    str(ids["BTC_USDT:batch:1"]),
                    str(ids["BTC_USDT:batch:2"]),
                ),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "submitted"
        order.gate_order_id = "880003"
        order.gate_order_id_format_version = 1
        order.version += 1
        intent.status = "submitted"
        intent.gate_order_id = "880003"
        intent.gate_order_id_format_version = 1
        intent.version += 1
        session.commit()
        order_version = order.version
    repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=order_version,
        gate_order_id="880003",
        order_status="partially_filled",
        cumulative_filled_quantity=Decimal("3"),
    )
    repository.record_fill(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        "880031",
        1,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=NOW,
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("3"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )
    with database.session() as session:
        first_version = session.get(
            ManagedOrder, prepared_value.managed_order_id
        ).version
    repository.apply_ordinary_order_lifecycle_snapshot(
        prepared_value.managed_order_id,
        expected_version=first_version,
        gate_order_id="880003",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("3"),
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("3"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )
    repository.allocate_executable_batch_exit(
        ids["BTC_USDT:cycle"],
        prepared_value.managed_order_id,
        Decimal("3"),
        size_step=Decimal("1"),
        allow_partial_market_engine=True,
    )

    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-direct-same-cumulative"
    )
    assert [(item.cumulative_quantity, item.terminal) for item in outcomes] == [
        (Decimal("3"), False),
        (Decimal("3"), True),
    ]
    assert len({item.outcome_identity for item in outcomes}) == 2
    assert [item.post_position_version for item in outcomes] == [2, 3]
    assert [item.post_state_version for item in outcomes] == [2, 3]


def test_repository_aggregate_preparation_freezes_rows_and_duplicate_ids(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    aggregation = GroupAggregationRepository(database)
    group = aggregation.upsert_tracking_group(tracking_plan(ids))
    group = aggregation.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = aggregation.leg(group.id, "source")
    value = cross_candidate(ids, group, source_leg)

    first = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )
    replay = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )

    assert first == replay
    assert len(first.aggregate_allocations) == 1
    with database.session() as session:
        row = session.get(
            CrossSymbolBatchAllocation,
            first.aggregate_allocations[0].allocation_id,
        )
        assert row.planned_quantity == Decimal("2")
        assert row.applied_quantity == Decimal("0")


def test_repository_allocation_mismatch_rolls_back_every_row_and_intent(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    aggregation = GroupAggregationRepository(database)
    group = aggregation.upsert_tracking_group(tracking_plan(ids))
    group = aggregation.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = aggregation.leg(group.id, "target")
    valid = cross_candidate(ids, group, target_leg, role="target")
    forged = replace(
        valid,
        aggregate_plan=replace(
            valid.aggregate_plan,
            allocations=(
                valid.aggregate_plan.allocations[0],
                replace(
                    valid.aggregate_plan.allocations[1],
                    allocation_id=999_999,
                    installed_at_candidate=True,
                ),
            ),
        ),
    )

    with pytest.raises(CandidateSafetyRejected, match="aggregate_allocation"):
        repository.prepare_market_engine_candidate(
            ids["group"], "gen-1", forged, holder_id="order-worker"
        )

    with database.session() as session:
        assert session.scalar(
            select(func.count()).select_from(CrossSymbolBatchAllocation)
        ) == 0
        assert session.scalar(select(func.count()).select_from(ExecutionIntent)) == 0


def test_repository_duplicate_rejects_changed_frozen_plan_without_mutation(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
    aggregation = GroupAggregationRepository(database)
    group = aggregation.upsert_tracking_group(tracking_plan(ids))
    group = aggregation.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = aggregation.leg(group.id, "source")
    value = cross_candidate(ids, group, source_leg)
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )
    allocation_id = prepared_value.aggregate_allocations[0].allocation_id
    forged = replace(
        value,
        aggregate_plan=replace(
            value.aggregate_plan,
            allocations=(
                replace(
                    value.aggregate_plan.allocations[0],
                    allocation_id=allocation_id,
                    installed_at_candidate=True,
                    planned_quantity="3.000000000000000000",
                    applied_quantity="1.000000000000000000",
                ),
            ),
        ),
    )

    with pytest.raises(CandidateSafetyRejected, match="aggregate_allocation"):
        repository.prepare_market_engine_candidate(
            ids["group"], "gen-1", forged, holder_id="order-worker"
        )

    with database.session() as session:
        row = session.get(CrossSymbolBatchAllocation, allocation_id)
        assert row.planned_quantity == Decimal("2")
        assert row.applied_quantity == Decimal("0")
        assert session.scalar(select(func.count()).select_from(ExecutionIntent)) == 1


def test_repository_same_symbol_ioc_resolves_allocation_and_begins_dispatch(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        opposite = SideCycle(
            run_id=ids["BTC_USDT:run"],
            side="short",
            cycle_no=1,
            status="running",
            next_layer=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(opposite)
        session.flush()
        session.add(
            ExecutionCycleRuntime(
                side_cycle_id=opposite.id,
                rolling_base_reference_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        group = CrossAggregateGroup(
            run_id=ids["BTC_USDT:run"],
            initiator_cycle_id=ids["BTC_USDT:cycle"],
            opposite_cycle_id=opposite.id,
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("2"),
            aggregate_quantity=Decimal("1"),
            net_quantity=Decimal("1"),
            initiator_reference_price=Decimal("101"),
            opposite_reference_price=Decimal("101"),
            virtual_price=Decimal("101"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        allocation = CrossAggregateAllocation(
            group_id=group.id,
            leg="initiator",
            batch_id=ids["BTC_USDT:batch:1"],
            planned_quantity=Decimal("1"),
            applied_quantity=Decimal("0"),
        )
        session.add(allocation)
        session.commit()
        group_id = group.id
        group_version = group.version
        allocation_id = allocation.id

    plan = AggregatePreparationPlan(
        kind="same_symbol",
        aggregate_group_id=group_id,
        role="initiator",
        cycle_id=ids["BTC_USDT:cycle"],
        side="long",
        leg_id=None,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=allocation_id,
                installed_at_candidate=True,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity="1.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
    )
    value = candidate(
        candidate_id="cand-same",
        trigger_identity="trigger-same",
        purpose="cross_take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="1.000000000000000000",
        reduce_only=True,
        config_version=1,
        position_version=1,
        aggregate_group_version=group_version,
        aggregate_plan=plan,
        calculation_evidence=replace(
            candidate().calculation_evidence,
            batch_ids=(str(ids["BTC_USDT:batch:1"]),),
        ),
    )

    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )

    assert prepared_value.aggregate_allocations == (
        PreparedAggregateAllocationBinding(
            allocation_id=allocation_id,
            kind="same_symbol",
            aggregate_group_id=group_id,
            candidate_id="cand-same",
            trigger_identity="trigger-same",
            role="initiator",
            batch_id=ids["BTC_USDT:batch:1"],
            intent_id=f"intent:{prepared_value.intent_id}",
        ),
    )
    permit = repository.begin_intent_dispatch(
        prepared_value.intent_id,
        prepared_value.managed_order_id,
        "order-worker",
        expected_intent_version=prepared_value.intent_version,
        expected_order_version=prepared_value.managed_order_version,
    )
    dispatch = repository.inspect_intent_dispatch(permit)

    assert dispatch.kind == "create_ordinary"
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared_value.intent_id).status == (
            "dispatching"
        )


def test_repository_dispatch_binding_preserves_full_frozen_candidate(tmp_path) -> None:
    _database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    direct = candidate(
        candidate_id="cand-bound",
        trigger_identity="trigger-bound",
        contract="BTC_USDT",
        config_version=1,
        position_version=1,
        aggregate_group_version=1,
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", direct, holder_id="order-worker"
    )

    permit = repository.begin_intent_dispatch(
        prepared_value.intent_id,
        prepared_value.managed_order_id,
        "order-worker",
        expected_intent_version=prepared_value.intent_version,
        expected_order_version=prepared_value.managed_order_version,
    )
    dispatch = repository.inspect_intent_dispatch(permit)
    binding = json.loads(dispatch.payload_json)["market_engine_binding"]

    assert binding["candidate_id"] == direct.candidate_id
    assert binding["trigger_identity"] == direct.trigger_identity
    assert binding["aggregate_plan"] is None
    assert binding["resolved_allocations"] == []


def test_repository_finalizes_direct_fill_once_with_exact_version_step(tmp_path) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    direct = candidate(
        candidate_id="cand-direct-fill",
        trigger_identity="trigger-direct-fill",
        purpose="take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="1.000000000000000000",
        reduce_only=True,
        config_version=1,
        position_version=1,
        aggregate_group_version=1,
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", direct, holder_id="order-worker"
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        create_intent = session.get(ExecutionIntent, prepared_value.intent_id)
        cycle = session.get(SideCycle, ids["BTC_USDT:cycle"])
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == cycle.id
            )
        )
        batch = session.get(VirtualBatch, ids["BTC_USDT:batch:2"])
        order.status = "filled"
        order.gate_order_id = "8001"
        order.filled_quantity = order.requested_quantity
        order.terminal_fill_quantity = order.requested_quantity
        order.average_fill_price = Decimal("102")
        create_intent.status = "confirmed"
        create_intent.gate_order_id = "8001"
        create_intent.gate_order_id_format_version = 1
        batch.remaining_quantity -= Decimal("1")
        cycle.version += 1
        runtime.version += 1
        session.add(
            ExecutionIntent(
                run_id=order.run_id,
                side=order.side,
                kind="allocate_executable_batch_exit",
                idempotency_key=f"test-direct-exit:{order.id}",
                payload_json=json.dumps(
                    {"managed_order_id": order.id}, separators=(",", ":")
                ),
                status="confirmed",
            )
        )
        batches = list(
            session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.side_cycle_id == cycle.id,
                    VirtualBatch.remaining_quantity > 0,
                )
            )
        )
        local_size = sum(
            (item.remaining_quantity for item in batches), Decimal("0")
        )
        local_average = sum(
            (
                item.remaining_quantity * item.average_price
                for item in batches
            ),
            Decimal("0"),
        ) / local_size
        run = session.get(StrategyRun, order.run_id)
        session.add(
            PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=NOW + timedelta(seconds=1),
                reason="take_profit_fill",
                consistency_status="matched",
                event_fingerprint=format(uuid4().int, "064x"),
                gate_long_size=local_size,
                gate_long_entry_price=local_average,
                gate_short_size=Decimal("0"),
                local_long_size=local_size,
                local_long_average_price=local_average,
                local_short_size=Decimal("0"),
                open_ordinary_orders=0,
                open_condition_orders=0,
            )
        )
        session.commit()

    first = repository.committed_market_engine_fills(
        ids["group"], "gen-1", ids["BTC_USDT:run"]
    )
    replay = repository.committed_market_engine_fills(
        ids["group"], "gen-1", ids["BTC_USDT:run"]
    )

    assert len(first) == 1
    assert replay == ()
    assert first[0]["candidate_id"] == "cand-direct-fill"
    assert first[0]["position_version"] == 2
    assert first[0]["state_version"] == 2
    assert first[0]["aggregate_transition"] is None
    with database.session() as session:
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 2


def test_repository_claims_canceled_zero_market_engine_order_once(tmp_path) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-1",
        candidate(
            candidate_id="cand-zero",
            trigger_identity="trigger-zero",
            contract="BTC_USDT",
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "canceled"
        order.gate_order_id = "8002"
        order.filled_quantity = Decimal("0")
        order.terminal_fill_quantity = Decimal("0")
        intent.status = "confirmed"
        intent.gate_order_id = "8002"
        intent.gate_order_id_format_version = 1
        session.commit()

    first = repository.committed_market_engine_no_fills(
        ids["group"], "gen-1", ids["BTC_USDT:run"]
    )
    replay = repository.committed_market_engine_no_fills(
        ids["group"], "gen-1", ids["BTC_USDT:run"]
    )

    assert first == (
        {
            "candidate_id": "cand-zero",
            "intent_id": f"intent:{prepared_value.intent_id}",
            "aggregate_kind": None,
            "aggregate_group_id": None,
        },
    )
    assert replay == ()


def test_repository_emergency_close_persists_atomic_direct_recovery_outcome_once(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-emergency-close",
        candidate(
            candidate_id="cand-emergency-close",
            trigger_identity="trigger-emergency-close",
            purpose="emergency_close",
            contract="BTC_USDT",
            side="sell",
            quantity="3.000000000000000000",
            reduce_only=True,
            layer_no=1,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "filled"
        order.gate_order_id = "8601"
        order.gate_order_id_format_version = 1
        order.filled_quantity = order.requested_quantity
        order.terminal_fill_quantity = order.requested_quantity
        order.average_fill_price = Decimal("103")
        intent.status = "confirmed"
        intent.gate_order_id = "8601"
        intent.gate_order_id_format_version = 1
        session.commit()

    first = repository.allocate_emergency_close(
        ids["BTC_USDT:cycle"], prepared_value.managed_order_id
    )
    duplicate = repository.allocate_emergency_close(
        ids["BTC_USDT:cycle"], prepared_value.managed_order_id
    )

    assert first.cycle.status == duplicate.cycle.status == "complete"
    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-emergency-close"
    )
    assert len(outcomes) == 1
    assert outcomes[0].outcome_kind == "fill"
    assert outcomes[0].terminal is True
    assert outcomes[0].aggregate_kind is None
    assert outcomes[0].post_position_version == 2
    assert outcomes[0].post_state_version == 2
    assert outcomes[0].receipt_payload_json is not None
    with database.session() as session:
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 2


def test_repository_finalizes_same_symbol_fill_with_exact_terminal_proof(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        opposite = SideCycle(
            run_id=ids["BTC_USDT:run"],
            side="short",
            cycle_no=1,
            status="running",
            next_layer=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(opposite)
        session.flush()
        session.add(
            ExecutionCycleRuntime(
                side_cycle_id=opposite.id,
                rolling_base_reference_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        group = CrossAggregateGroup(
            run_id=ids["BTC_USDT:run"],
            initiator_cycle_id=ids["BTC_USDT:cycle"],
            opposite_cycle_id=opposite.id,
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("2"),
            aggregate_quantity=Decimal("1"),
            net_quantity=Decimal("1"),
            initiator_reference_price=Decimal("101"),
            opposite_reference_price=Decimal("101"),
            virtual_price=Decimal("101"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        allocation = CrossAggregateAllocation(
            group_id=group.id,
            leg="initiator",
            batch_id=ids["BTC_USDT:batch:1"],
            planned_quantity=Decimal("1"),
            applied_quantity=Decimal("0"),
        )
        session.add(allocation)
        session.commit()
        group_id = group.id
        group_version = group.version
        allocation_id = allocation.id

    plan = AggregatePreparationPlan(
        kind="same_symbol",
        aggregate_group_id=group_id,
        role="initiator",
        cycle_id=ids["BTC_USDT:cycle"],
        side="long",
        leg_id=None,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=allocation_id,
                installed_at_candidate=True,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity="1.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
    )
    value = candidate(
        candidate_id="cand-same-fill",
        trigger_identity="trigger-same-fill",
        purpose="cross_take_profit",
        contract="BTC_USDT",
        side="sell",
        quantity="1.000000000000000000",
        reduce_only=True,
        config_version=1,
        position_version=1,
        aggregate_group_version=group_version,
        aggregate_plan=plan,
        calculation_evidence=replace(
            candidate().calculation_evidence,
            batch_ids=(str(ids["BTC_USDT:batch:1"]),),
        ),
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "filled"
        order.gate_order_id = "8101"
        order.filled_quantity = order.requested_quantity
        order.terminal_fill_quantity = order.requested_quantity
        order.average_fill_price = Decimal("103")
        intent.status = "confirmed"
        intent.gate_order_id = "8101"
        intent.gate_order_id_format_version = 1
        session.commit()

    receipt = repository.apply_prepared_same_symbol_fill(
        prepared_value.managed_order_id,
        Decimal("1"),
        "order-terminal",
        expected_group_version=group_version,
        frozen_allocations=(
            FrozenSameSymbolAllocation(
                allocation_id=allocation_id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
        ),
        candidate_namespace="me:same:root-1",
    )
    assert receipt is not None and receipt.terminal is True
    with database.session() as session:
        advanced_group = session.get(CrossAggregateGroup, group_id)
        advanced_group.version += 1
        session.commit()

    replay = repository.apply_prepared_same_symbol_fill(
        prepared_value.managed_order_id,
        Decimal("0"),
        "order-terminal-after-peer-leg",
        expected_group_version=group_version,
        frozen_allocations=(
            FrozenSameSymbolAllocation(
                allocation_id=allocation_id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
        ),
        candidate_namespace="me:same:root-1",
    )
    assert replay is None
    with database.session() as session:
        run = session.get(StrategyRun, ids["BTC_USDT:run"])
        session.add(
            PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=NOW + timedelta(seconds=1),
                reason="cross_take_profit_fill",
                consistency_status="matched",
                event_fingerprint=format(uuid4().int, "064x"),
                gate_long_size=Decimal("2"),
                gate_long_entry_price=Decimal("102"),
                gate_short_size=Decimal("0"),
                local_long_size=Decimal("2"),
                local_long_average_price=Decimal("102"),
                local_short_size=Decimal("0"),
                open_ordinary_orders=0,
                open_condition_orders=0,
            )
        )
        session.commit()

    payloads = repository.committed_market_engine_fills(
        ids["group"],
        "gen-1",
        ids["BTC_USDT:run"],
        aggregate_receipts=((prepared_value.intent_id, receipt),),
    )

    assert payloads == ()
    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-1"
    )
    assert len(outcomes) == 1
    assert outcomes[0].aggregate_kind == "same_symbol"
    assert outcomes[0].aggregate_group_id == group_id
    assert outcomes[0].post_position_version == 2
    assert outcomes[0].post_state_version == 2


def test_repository_finalizes_cross_symbol_fill_with_exact_active_proof(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    aggregation = GroupAggregationRepository(database)
    group = aggregation.upsert_tracking_group(tracking_plan(ids))
    group = aggregation.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = aggregation.leg(group.id, "source")
    target_leg = aggregation.leg(group.id, "target")
    value = cross_candidate(ids, group, source_leg)
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", value, holder_id="order-worker"
    )
    target_value = cross_candidate(
        ids, group, target_leg, role="target"
    )
    target_prepared = repository.prepare_market_engine_candidate(
        ids["group"], "gen-1", target_value, holder_id="order-worker"
    )
    allocation_id = prepared_value.aggregate_allocations[0].allocation_id
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "filled"
        order.gate_order_id = "8201"
        order.filled_quantity = order.requested_quantity
        order.terminal_fill_quantity = order.requested_quantity
        order.average_fill_price = Decimal("103")
        intent.status = "confirmed"
        intent.gate_order_id = "8201"
        intent.gate_order_id_format_version = 1
        target_order = session.get(ManagedOrder, target_prepared.managed_order_id)
        target_intent = session.get(ExecutionIntent, target_prepared.intent_id)
        target_order.status = "filled"
        target_order.gate_order_id = "8202"
        target_order.filled_quantity = target_order.requested_quantity
        target_order.terminal_fill_quantity = target_order.requested_quantity
        target_order.average_fill_price = Decimal("100")
        target_intent.status = "confirmed"
        target_intent.gate_order_id = "8202"
        target_intent.gate_order_id_format_version = 1
        session.commit()

    receipt = aggregation.apply_prepared_leg_fill(
        source_leg.id,
        fill_id="source-order-terminal",
        quantity=Decimal("2"),
        price=Decimal("103"),
        allocations=(
            FrozenCrossSymbolAllocation(
                allocation_id=allocation_id,
                batch_id=ids["ETH_USDT:batch:2"],
                planned_quantity=Decimal("2"),
                applied_quantity=Decimal("0"),
            ),
        ),
        expected_group_version=group.version,
        source_namespace="me:cross:root-1",
        candidate_intent_id=prepared_value.intent_id,
        managed_order_id=prepared_value.managed_order_id,
    )
    assert receipt is not None and receipt.terminal is False
    with database.session() as session:
        run = session.get(StrategyRun, ids["ETH_USDT:run"])
        session.add(
            PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=NOW + timedelta(seconds=1),
                reason="cross_take_profit_fill",
                consistency_status="matched",
                event_fingerprint=format(uuid4().int, "064x"),
                gate_long_size=Decimal("0"),
                gate_short_size=Decimal("2"),
                gate_short_entry_price=Decimal("101"),
                local_long_size=Decimal("0"),
                local_short_size=Decimal("2"),
                local_short_average_price=Decimal("101"),
                open_ordinary_orders=0,
                open_condition_orders=0,
            )
        )
        session.commit()

    payloads = repository.committed_market_engine_fills(
        ids["group"],
        "gen-1",
        ids["ETH_USDT:run"],
        aggregate_receipts=((prepared_value.intent_id, receipt),),
    )

    assert payloads == ()
    source_outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-1"
    )
    assert len(source_outcomes) == 1
    assert source_outcomes[0].aggregate_kind == "cross_symbol"
    assert source_outcomes[0].aggregate_group_id == group.id
    assert source_outcomes[0].run_id == ids["ETH_USDT:run"]
    assert source_outcomes[0].post_position_version == 2
    assert source_outcomes[0].post_state_version == 2

    target_receipt = aggregation.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="target-order-terminal",
        quantity=Decimal("2"),
        price=Decimal("100"),
        allocations=tuple(
            FrozenCrossSymbolAllocation(
                allocation_id=item.allocation_id,
                batch_id=item.batch_id,
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            )
            for item in target_prepared.aggregate_allocations
        ),
        expected_group_version=group.version,
        source_namespace="me:cross:root-1",
        candidate_intent_id=target_prepared.intent_id,
        managed_order_id=target_prepared.managed_order_id,
    )
    assert target_receipt is not None and target_receipt.terminal is True
    with database.session() as session:
        run = session.get(StrategyRun, ids["BTC_USDT:run"])
        session.add(
            PositionAuditSnapshot(
                run_id=run.id,
                strategy_id=run.strategy_id,
                api_connection_id=run.api_connection_id,
                environment=run.environment,
                settle=run.settle,
                contract=run.contract,
                observed_at=NOW + timedelta(seconds=1),
                reason="cross_take_profit_fill",
                consistency_status="matched",
                event_fingerprint=format(uuid4().int, "064x"),
                gate_long_size=Decimal("1"),
                gate_long_entry_price=Decimal("102"),
                gate_short_size=Decimal("0"),
                local_long_size=Decimal("1"),
                local_long_average_price=Decimal("102"),
                local_short_size=Decimal("0"),
                open_ordinary_orders=0,
                open_condition_orders=0,
            )
        )
        session.commit()

    target_payloads = repository.committed_market_engine_fills(
        ids["group"],
        "gen-1",
        ids["BTC_USDT:run"],
        aggregate_receipts=((target_prepared.intent_id, target_receipt),),
    )

    assert target_payloads == ()
    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-1"
    )
    assert len(outcomes) == 2
    source_outcome = next(
        item for item in outcomes if item.run_id == ids["ETH_USDT:run"]
    )
    target_outcome = next(
        item for item in outcomes if item.run_id == ids["BTC_USDT:run"]
    )
    assert source_outcome.post_position_version == 2
    assert source_outcome.post_state_version == 2
    assert target_outcome.aggregate_kind == "cross_symbol"
    assert target_outcome.aggregate_group_id == group.id
    assert target_outcome.post_position_version == 2
    assert target_outcome.post_state_version == 3
    with database.session() as session:
        assert session.get(StrategyRun, ids["ETH_USDT:run"]).version == 2
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 2
        assert session.get(StrategyGroup, ids["group"]).version == 3


def test_repository_same_symbol_partial_same_cumulative_terminal_persists_terminal_stage(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    with database.session() as session:
        opposite = SideCycle(
            run_id=ids["BTC_USDT:run"],
            side="short",
            cycle_no=1,
            status="running",
            next_layer=1,
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(opposite)
        session.flush()
        session.add(
            ExecutionCycleRuntime(
                side_cycle_id=opposite.id,
                rolling_base_reference_version=1,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        group = CrossAggregateGroup(
            run_id=ids["BTC_USDT:run"],
            initiator_cycle_id=ids["BTC_USDT:cycle"],
            opposite_cycle_id=opposite.id,
            initiator_side="long",
            status="planned",
            opposite_layer_count=1,
            selection_share=Decimal("0.5"),
            initiator_quantity=Decimal("3"),
            aggregate_quantity=Decimal("2"),
            net_quantity=Decimal("1"),
            initiator_reference_price=Decimal("101"),
            opposite_reference_price=Decimal("101"),
            virtual_price=Decimal("101"),
            created_at=NOW,
            updated_at=NOW,
        )
        session.add(group)
        session.flush()
        allocation = CrossAggregateAllocation(
            group_id=group.id,
            leg="initiator",
            batch_id=ids["BTC_USDT:batch:2"],
            planned_quantity=Decimal("2"),
            applied_quantity=Decimal("0"),
        )
        session.add(allocation)
        session.commit()
        group_version = group.version
        allocation_id = allocation.id
    plan = AggregatePreparationPlan(
        kind="same_symbol",
        aggregate_group_id=group.id,
        role="initiator",
        cycle_id=ids["BTC_USDT:cycle"],
        side="long",
        leg_id=None,
        allocations=(
            AggregateAllocationDemand(
                allocation_id=allocation_id,
                installed_at_candidate=True,
                batch_id=ids["BTC_USDT:batch:2"],
                planned_quantity="2.000000000000000000",
                applied_quantity="0.000000000000000000",
            ),
        ),
    )
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-same-terminal-stage",
        candidate(
            candidate_id="cand-same-terminal-stage",
            trigger_identity="trigger-same-terminal-stage",
            purpose="cross_take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="2.000000000000000000",
            reduce_only=True,
            config_version=1,
            position_version=1,
            aggregate_group_version=group_version,
            aggregate_plan=plan,
            calculation_evidence=replace(
                candidate().calculation_evidence,
                batch_ids=(str(ids["BTC_USDT:batch:2"]),),
            ),
        ),
        holder_id="order-worker",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "partially_filled"
        order.gate_order_id = "8301"
        order.filled_quantity = Decimal("1")
        order.average_fill_price = Decimal("103")
        intent.status = "submitted"
        intent.gate_order_id = "8301"
        intent.gate_order_id_format_version = 1
        session.commit()
    frozen = (
        FrozenSameSymbolAllocation(
            allocation_id=allocation_id,
            batch_id=ids["BTC_USDT:batch:2"],
            planned_quantity=Decimal("2"),
            applied_quantity=Decimal("0"),
        ),
    )
    partial = repository.apply_prepared_same_symbol_fill(
        prepared_value.managed_order_id,
        Decimal("1"),
        "order-partial-1",
        expected_group_version=group_version,
        frozen_allocations=frozen,
        candidate_namespace="me:same:terminal-stage",
    )
    assert partial is not None and partial.terminal is False
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("1")
        intent.status = "confirmed"
        session.commit()
    terminal = repository.apply_prepared_same_symbol_fill(
        prepared_value.managed_order_id,
        Decimal("0"),
        "order-terminal-1",
        expected_group_version=group_version,
        frozen_allocations=frozen,
        candidate_namespace="me:same:terminal-stage",
    )
    duplicate = repository.apply_prepared_same_symbol_fill(
        prepared_value.managed_order_id,
        Decimal("0"),
        "order-terminal-1",
        expected_group_version=group_version,
        frozen_allocations=frozen,
        candidate_namespace="me:same:terminal-stage",
    )
    assert terminal is duplicate is None
    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-same-terminal-stage"
    )
    assert [(item.cumulative_quantity, item.terminal) for item in outcomes] == [
        (Decimal("1"), False),
        (Decimal("1"), True),
    ]
    assert len({item.outcome_identity for item in outcomes}) == 2
    assert [item.post_position_version for item in outcomes] == [2, 3]
    assert [item.post_state_version for item in outcomes] == [2, 3]


def test_repository_cross_symbol_partial_same_cumulative_terminal_persists_terminal_stage(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    aggregation = GroupAggregationRepository(database)
    group = aggregation.upsert_tracking_group(tracking_plan(ids))
    group = aggregation.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = aggregation.leg(group.id, "source")
    prepared_value = repository.prepare_market_engine_candidate(
        ids["group"],
        "gen-cross-terminal-stage",
        cross_candidate(ids, group, source_leg),
        holder_id="order-worker",
    )
    allocation = prepared_value.aggregate_allocations[0]
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "partially_filled"
        order.gate_order_id = "8401"
        order.filled_quantity = Decimal("1")
        order.average_fill_price = Decimal("103")
        intent.status = "submitted"
        intent.gate_order_id = "8401"
        intent.gate_order_id_format_version = 1
        session.commit()
    frozen = (
        FrozenCrossSymbolAllocation(
            allocation_id=allocation.allocation_id,
            batch_id=allocation.batch_id,
            planned_quantity=Decimal("2"),
            applied_quantity=Decimal("0"),
        ),
    )
    partial = aggregation.apply_prepared_leg_fill(
        source_leg.id,
        fill_id="order-partial-1",
        quantity=Decimal("1"),
        price=Decimal("103"),
        allocations=frozen,
        expected_group_version=group.version,
        source_namespace="me:cross:terminal-stage",
        candidate_intent_id=prepared_value.intent_id,
        managed_order_id=prepared_value.managed_order_id,
    )
    assert partial is not None and partial.terminal is False
    with database.session() as session:
        order = session.get(ManagedOrder, prepared_value.managed_order_id)
        intent = session.get(ExecutionIntent, prepared_value.intent_id)
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("1")
        intent.status = "confirmed"
        session.commit()
    terminal = aggregation.apply_prepared_leg_fill(
        source_leg.id,
        fill_id="order-terminal-1",
        quantity=Decimal("0"),
        price=Decimal("103"),
        allocations=frozen,
        expected_group_version=group.version,
        source_namespace="me:cross:terminal-stage",
        candidate_intent_id=prepared_value.intent_id,
        managed_order_id=prepared_value.managed_order_id,
    )
    duplicate = aggregation.apply_prepared_leg_fill(
        source_leg.id,
        fill_id="order-terminal-1",
        quantity=Decimal("0"),
        price=Decimal("103"),
        allocations=frozen,
        expected_group_version=group.version,
        source_namespace="me:cross:terminal-stage",
        candidate_intent_id=prepared_value.intent_id,
        managed_order_id=prepared_value.managed_order_id,
    )
    assert terminal is duplicate is None
    outcomes = repository.pending_market_engine_recovery_outcomes(
        ids["group"], "gen-cross-terminal-stage"
    )
    assert [(item.cumulative_quantity, item.terminal) for item in outcomes] == [
        (Decimal("1"), False),
        (Decimal("1"), True),
    ]
    assert len({item.outcome_identity for item in outcomes}) == 2
    assert [item.post_position_version for item in outcomes] == [2, 3]
    assert [item.post_state_version for item in outcomes] == [2, 3]


def test_repository_requires_resnapshot_for_two_unhandoff_direct_fills(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(
        tmp_path, canonical_namespace=True
    )
    prepared_orders = []
    for suffix in ("one", "two"):
        value = candidate(
            candidate_id=f"cand-direct-{suffix}",
            trigger_identity=f"trigger-direct-{suffix}",
            purpose="take_profit",
            contract="BTC_USDT",
            side="sell",
            quantity="1.000000000000000000",
            reduce_only=True,
            config_version=1,
            position_version=1,
            aggregate_group_version=1,
        )
        prepared_value = repository.prepare_market_engine_candidate(
            ids["group"], "gen-1", value, holder_id="order-worker"
        )
        prepared_orders.append(prepared_value)
        with database.session() as session:
            order = session.get(ManagedOrder, prepared_value.managed_order_id)
            intent = session.get(ExecutionIntent, prepared_value.intent_id)
            order.status = "filled"
            order.gate_order_id = str(8300 + len(prepared_orders))
            order.filled_quantity = order.requested_quantity
            order.terminal_fill_quantity = order.requested_quantity
            order.average_fill_price = Decimal("103")
            intent.status = "confirmed"
            intent.gate_order_id = order.gate_order_id
            intent.gate_order_id_format_version = 1
            session.add(
                ExecutionIntent(
                    run_id=order.run_id,
                    side=order.side,
                    kind="allocate_executable_batch_exit",
                    idempotency_key=f"test-coalesced:{order.id}",
                    payload_json=json.dumps(
                        {"managed_order_id": order.id}, separators=(",", ":")
                    ),
                    status="confirmed",
                )
            )
            session.commit()

    with pytest.raises(StateConflict, match="full resnapshot"):
        repository.committed_market_engine_fills(
            ids["group"], "gen-1", ids["BTC_USDT:run"]
        )

    with database.session() as session:
        assert session.get(StrategyRun, ids["BTC_USDT:run"]).version == 1
        assert session.get(StrategyGroup, ids["group"]).version == 1
        assert session.scalar(
            select(func.count()).select_from(ExecutionIntent).where(
                ExecutionIntent.kind == "market_engine_fill_handoff"
            )
        ) == 0
