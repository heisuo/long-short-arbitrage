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

    def prepare_market_engine_candidate(self, *args, **kwargs):
        self.prepare_calls += 1
        if isinstance(self.prepared, Exception):
            raise self.prepared
        return self.prepared

    def begin_intent_dispatch(self, *args, **kwargs):
        self.begin_calls += 1
        return object()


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


class Coordinator:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = []

    async def create_ordinary_order(self, permit):
        self.calls.append(permit)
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
):
    return MarketEngineDispatcher(
        strategy_group_id=7,
        engine_generation="gen-1",
        holder_id="order-worker",
        repository=repository,
        market_engine_client=client,
        ordinary_coordinator=coordinator,
        execution_fence=fence or ExecutionFence(),
        private_execution_ready=private_ready,
        wall_clock_ms=now_ms,
        resnapshot_coordinator=resnapshot_coordinator,
    )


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

    outcome = await dispatcher(repository, client, coordinator).handle(frame(value))

    assert outcome.status == "submitted"
    assert repository.prepare_calls == repository.begin_calls == 1
    assert len(coordinator.calls) == 1
    assert client.rejected == []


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


def test_repository_recovery_batch_is_durable_exact_and_absorbed_only_by_proven_snapshot(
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
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("0")
        order.version += 1
        intent.gate_order_id = "880001"
        intent.gate_order_id_format_version = 1
        intent.status = "confirmed"
        intent.version += 1
        session.commit()

    collected = repository.collect_market_engine_recovery_outcomes(
        ids["group"],
        "gen-recovery",
        (ids["BTC_USDT:run"],),
    )
    assert collected == (
        MarketEngineRecoveryOutcome(
            run_id=ids["BTC_USDT:run"],
            candidate_intent_id=prepared_value.intent_id,
            managed_order_id=prepared_value.managed_order_id,
            outcome_kind="no_fill",
            outcome_identity=(
                f"order:{prepared_value.managed_order_id}:cumulative:0"
            ),
            cumulative_quantity=Decimal("0"),
            terminal=True,
            aggregate_kind=None,
            aggregate_group_id=None,
        ),
    )
    outcome = collected[0]
    first = repository.prepare_market_engine_recovery_batch(
        ids["group"],
        "gen-recovery",
        "event:private-order-880001",
        expected_config_version=1,
        expected_state_version=1,
        outcomes=(outcome,),
    )
    replay = repository.prepare_market_engine_recovery_batch(
        ids["group"],
        "gen-recovery",
        "event:private-order-880001",
        expected_config_version=1,
        expected_state_version=1,
        outcomes=(outcome,),
    )

    assert replay == first
    assert first.request_id.startswith("recovery:")
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], "gen-recovery"
    ) == (first,)
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], None
    ) == (first,)
    assert repository.collect_market_engine_recovery_outcomes(
        ids["group"], "gen-recovery", (ids["BTC_USDT:run"],)
    ) == ()
    with pytest.raises(StateConflict, match="recovery batch replay"):
        repository.prepare_market_engine_recovery_batch(
            ids["group"],
            "gen-recovery",
            "event:private-order-880001",
            expected_config_version=1,
            expected_state_version=1,
            outcomes=(
                replace(
                    outcome,
                    outcome_identity=(
                        f"order:{prepared_value.managed_order_id}:cumulative:changed"
                    ),
                ),
            ),
        )
    with pytest.raises(StateConflict, match="recovery snapshot floor"):
        repository.mark_market_engine_recovery_absorbed(
            first.id,
            engine_generation="gen-recovery",
            snapshot_config_version=1,
            snapshot_state_version=0,
        )
    absorbed = repository.mark_market_engine_recovery_absorbed(
        first.id,
        engine_generation="gen-recovery",
        snapshot_engine_generation="gen-next",
        snapshot_config_version=1,
        snapshot_state_version=1,
    )
    assert absorbed.status == "absorbed"
    assert absorbed.snapshot_engine_generation == "gen-next"
    assert repository.pending_market_engine_recovery_batches(
        ids["group"], "gen-recovery"
    ) == ()
    with database.session() as session:
        stored = session.get(MarketEngineRecoveryBatch, first.id)
        item = session.scalar(
            select(MarketEngineRecoveryItem).where(
                MarketEngineRecoveryItem.recovery_batch_id == first.id
            )
        )
        assert stored.status == item.status == "absorbed"
        assert (
            stored.snapshot_engine_generation,
            stored.snapshot_config_version,
            stored.snapshot_state_version,
        ) == ("gen-next", 1, 1)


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


def test_repository_same_symbol_plan_resolves_only_exact_installed_row(
    tmp_path,
) -> None:
    database, ids, repository = repository_context(tmp_path)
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

    assert len(payloads) == 1
    transition = payloads[0]["aggregate_transition"]
    assert transition["kind"] == "same_symbol"
    assert transition["leg"] == "initiator"
    assert transition["leg_fill"] is None
    assert transition["quantity_lock_fill"] is None
    assert transition["allocation_fills"][0]["leg_id"] is None
    assert transition["batch_fills"][0]["after"]["outcome"] == "consumed"
    assert payloads[0]["same_symbol_aggregate_groups"] == []
    assert payloads[0]["cross_symbol_aggregate_groups"] == []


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

    assert len(payloads) == 1
    transition = payloads[0]["aggregate_transition"]
    assert transition["kind"] == "cross_symbol"
    assert transition["leg"] == "source"
    assert transition["leg_fill"]["leg_id"] == source_leg.id
    assert transition["quantity_lock_fill"] is not None
    assert transition["allocation_fills"][0]["leg_id"] == source_leg.id
    assert len(payloads[0]["cross_symbol_aggregate_groups"]) == 1
    assert len(payloads[0]["cross_symbol_legs"]) == 2
    assert payloads[0]["same_symbol_aggregate_groups"] == []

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

    assert len(target_payloads) == 1
    target_transition = target_payloads[0]["aggregate_transition"]
    assert target_transition["outcome"] == "terminal"
    assert target_transition["expected_root_version"] == (
        receipt.group_version_after_fill
    )
    assert target_payloads[0]["cross_symbol_aggregate_groups"] == []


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
