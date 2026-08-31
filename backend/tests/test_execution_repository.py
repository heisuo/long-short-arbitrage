from __future__ import annotations

from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal, getcontext, setcontext, Context
import json
import threading

import pytest
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

import app.services.execution_repository as repository_module
from app.core.database import Database
from app.domain.execution.ledger import BASE_SHARE, select_aggregate_slice
from app.domain.execution.types import VirtualBatchView
from app.models import (
    ApiConnection,
    CrossAggregateAllocation,
    CrossAggregateGroup,
    ExecutionFill,
    ExecutionCycleRuntime,
    ExecutionIntent,
    FillWatermark,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
    WorkerLease,
)
from app.services.execution_repository import (
    AllocationConflict,
    CrossAggregateReplanUnsafeStateConflict,
    CrossPriceOrderPreparation,
    ExecutionRepository,
    ExecutionRepositoryError,
    FillConflict,
    IdempotencyConflict,
    IntentDispatchBinding,
    RepositoryNotFound,
    RepositoryValidationError,
    StateConflict,
)


FILL_OCCURRED_AT = datetime(2026, 8, 8, 0, 0, tzinfo=timezone.utc)


class ManualClock:
    def __init__(self) -> None:
        self.value = datetime(2026, 8, 8, 1, 2, 3, 456789, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.value

    def advance(self, *, seconds: int) -> None:
        self.value += timedelta(seconds=seconds)


@pytest.fixture
def frozen_clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def database(tmp_path) -> Database:
    database = Database(f"sqlite:///{tmp_path / 'repository.db'}")
    database.migrate()
    return database


@pytest.fixture
def repository(database: Database, frozen_clock: ManualClock) -> ExecutionRepository:
    return ExecutionRepository(database, clock=frozen_clock)


@pytest.fixture
def strategy_ids(database: Database) -> tuple[int, int]:
    with database.session() as session:
        connection = ApiConnection(
            name="repository-testnet",
            environment="testnet",
            api_key_masked="TEST",
            api_key_encrypted="encrypted",
            api_secret_encrypted="encrypted",
        )
        strategy = StrategyConfig(
            name="repository-strategy",
            connection=connection,
            symbol="BTC_USDT",
        )
        session.add(strategy)
        session.commit()
        return strategy.id, connection.id


@pytest.fixture
def strategy_run(repository: ExecutionRepository, strategy_ids: tuple[int, int]) -> StrategyRun:
    strategy_id, connection_id = strategy_ids
    return repository.create_run(
        strategy_id,
        connection_id,
        "testnet",
        {"symbol": "BTC_USDT", "rules": {"share": "0.10"}},
        source_namespace="testnet.gate.account-1.usdt",
    )


@pytest.fixture
def side_cycle(repository: ExecutionRepository, strategy_run: StrategyRun) -> SideCycle:
    return repository.create_side_cycle(strategy_run.id, "long", 1)


def _order(
    database: Database,
    run: StrategyRun,
    cycle: SideCycle,
    *,
    client_tag: str,
    quantity: str = "3",
    purpose: str = "initial",
    reduce_only: bool = False,
    layer_no: int | None = 0,
    status: str = "open",
    terminal_fill_quantity: str | None = None,
) -> ManagedOrder:
    with database.session() as session:
        order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side=cycle.side,
            source_namespace=run.source_namespace,
            purpose=purpose,
            client_tag=client_tag,
            status=status,
            requested_quantity=Decimal(quantity),
            terminal_fill_quantity=(
                Decimal(terminal_fill_quantity)
                if terminal_fill_quantity is not None
                else None
            ),
            reduce_only=reduce_only,
            layer_no=layer_no,
        )
        session.add(order)
        session.commit()
        session.expunge(order)
        return order


def _seed_virtual_batch_history(
    database: Database,
    run: StrategyRun,
    cycle: SideCycle,
    *,
    total_count: int,
    active_count: int,
) -> None:
    assert 0 <= active_count <= total_count
    with database.session() as session:
        for sequence_no in range(1, total_count + 1):
            layer_no = min(sequence_no - 1, 30)
            order = ManagedOrder(
                run_id=run.id,
                side_cycle_id=cycle.id,
                side=cycle.side,
                source_namespace=run.source_namespace,
                purpose="initial" if sequence_no == 1 else "replenishment",
                client_tag=f"t-history-{sequence_no:02d}",
                status="filled",
                requested_quantity=Decimal("1"),
                filled_quantity=Decimal("1"),
                terminal_fill_quantity=Decimal("1"),
                average_fill_price=Decimal("100"),
                reduce_only=False,
                layer_no=layer_no,
            )
            session.add(order)
            session.flush()
            session.add(
                VirtualBatch(
                    side_cycle_id=cycle.id,
                    sequence_no=sequence_no,
                    layer_no=layer_no,
                    source_order_id=order.id,
                    original_quantity=Decimal("1"),
                    remaining_quantity=(
                        Decimal("1")
                        if sequence_no > total_count - active_count
                        else Decimal("0")
                    ),
                    average_price=Decimal("100"),
                    opened_at=FILL_OCCURRED_AT + timedelta(seconds=sequence_no),
                )
            )
        session.commit()


def _base_batch(
    database: Database,
    run: StrategyRun,
    cycle: SideCycle,
    *,
    sequence_no: int,
    quantity: str,
    remaining: str,
    price: str,
) -> VirtualBatch:
    with database.session() as session:
        order = ManagedOrder(
            run_id=run.id,
            side_cycle_id=cycle.id,
            side=cycle.side,
            source_namespace=run.source_namespace,
            purpose="initial" if sequence_no == 1 else "replenishment",
            client_tag=f"t-base-{cycle.id}-{sequence_no}",
            status="filled",
            requested_quantity=Decimal(quantity),
            filled_quantity=Decimal(quantity),
            terminal_fill_quantity=Decimal(quantity),
            average_fill_price=Decimal(price),
            reduce_only=False,
            layer_no=sequence_no - 1,
        )
        session.add(order)
        session.flush()
        batch = VirtualBatch(
            side_cycle_id=cycle.id,
            sequence_no=sequence_no,
            layer_no=sequence_no - 1,
            source_order_id=order.id,
            original_quantity=Decimal(quantity),
            remaining_quantity=Decimal(remaining),
            average_price=Decimal(price),
            opened_at=FILL_OCCURRED_AT + timedelta(seconds=sequence_no),
        )
        session.add(batch)
        session.commit()
        session.expunge(batch)
        return batch


@pytest.mark.parametrize(
    "unresolved_status",
    ("prepared", "open", "partially_filled", "cancel_pending", "unknown"),
)
def test_rolling_base_reference_refuses_promotion_until_refill_is_terminally_released(
    database, repository, strategy_run, side_cycle, unresolved_status
):
    repository.ensure_cycle_runtime(side_cycle.id)
    first = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=1, quantity="24", remaining="0", price="100"
    )
    second = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=2, quantity="12", remaining="7", price="90"
    )

    initialized = repository.initialize_rolling_base_reference(
        side_cycle.id, first.id, Decimal("24"), Decimal("100")
    )
    with database.session() as session:
        old_refill = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=side_cycle.id,
            side=side_cycle.side,
            source_namespace=strategy_run.source_namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag=f"t-old-refill-{side_cycle.id}",
            status=unresolved_status,
            requested_quantity=Decimal("24"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
        )
        session.add(old_refill)
        session.commit()
        old_refill_id = old_refill.id
    bound = repository.bind_base_refill_order(
        side_cycle.id,
        initialized.rolling_base_reference_version,
        old_refill_id,
    )
    with pytest.raises(StateConflict, match="refill"):
        repository.promote_rolling_base_reference(
            side_cycle.id, first.id, second.id
        )
    with database.session() as session:
        old_refill = session.get(ManagedOrder, old_refill_id)
        old_refill.status = "canceled"
        old_refill.filled_quantity = Decimal("0")
        old_refill.terminal_fill_quantity = Decimal("0")
        session.commit()
    released = repository.clear_terminal_base_refill_binding(old_refill_id)
    promoted = repository.promote_rolling_base_reference(
        side_cycle.id, first.id, second.id
    )

    assert initialized.rolling_base_batch_id == first.id
    assert initialized.rolling_base_reference_quantity == Decimal("24")
    assert initialized.rolling_base_reference_average_price == Decimal("100")
    assert released.rolling_base_refill_order_id is None
    assert promoted.rolling_base_batch_id == second.id
    assert promoted.rolling_base_reference_quantity == Decimal("7")
    assert promoted.rolling_base_reference_average_price == Decimal("90")
    assert promoted.rolling_base_refill_order_id is None
    assert bound.rolling_base_refill_order_id == old_refill_id
    assert promoted.rolling_base_reference_version == 3
    with pytest.raises(StateConflict, match="stale|conflict"):
        repository.promote_rolling_base_reference(
            side_cycle.id, first.id, second.id
        )


def test_base_refill_binding_and_confirmed_fill_are_versioned_and_idempotent(
    database, repository, strategy_run, side_cycle
):
    repository.ensure_cycle_runtime(side_cycle.id)
    base = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=1, quantity="24", remaining="2", price="100"
    )
    initialized = repository.initialize_rolling_base_reference(
        side_cycle.id, base.id, Decimal("24"), Decimal("100")
    )
    with database.session() as session:
        order = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=side_cycle.id,
            side=side_cycle.side,
            source_namespace=strategy_run.source_namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag=f"t-refill-{side_cycle.id}",
            status="filled",
            requested_quantity=Decimal("22"),
            filled_quantity=Decimal("22"),
            terminal_fill_quantity=Decimal("22"),
            average_fill_price=Decimal("100.05"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
        )
        session.add(order)
        session.commit()
        order_id = order.id

    bound = repository.bind_base_refill_order(
        side_cycle.id,
        initialized.rolling_base_reference_version,
        order_id,
    )
    partially_applied = repository.apply_confirmed_base_refill(
        order_id,
        Decimal("10"),
        Decimal("100.1"),
        "gate-fill:refill-1a",
    )
    applied = repository.apply_confirmed_base_refill(
        order_id,
        Decimal("12"),
        Decimal("99.9"),
        "gate-fill:refill-1b",
    )
    replayed = repository.apply_confirmed_base_refill(
        order_id,
        Decimal("12"),
        Decimal("99.9"),
        "gate-fill:refill-1b",
    )

    assert bound.rolling_base_refill_order_id == order_id
    assert applied.rolling_base_reference_quantity == Decimal("24")
    assert partially_applied.rolling_base_refill_order_id == order_id
    assert applied.rolling_base_reference_average_price == Decimal(
        "99.991666666666666666"
    )
    assert applied.rolling_base_refill_order_id is None
    assert replayed.rolling_base_reference_version == (
        applied.rolling_base_reference_version
    )
    with database.session() as session:
        stored = session.get(VirtualBatch, base.id)
        assert stored.remaining_quantity == Decimal("24")


def test_canceled_partial_base_refill_applies_fill_then_releases_for_rearm(
    database, repository, strategy_run, side_cycle
):
    repository.ensure_cycle_runtime(side_cycle.id)
    base = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=1, quantity="24", remaining="2", price="100"
    )
    initialized = repository.initialize_rolling_base_reference(
        side_cycle.id, base.id, Decimal("24"), Decimal("100")
    )
    with database.session() as session:
        canceled = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=side_cycle.id,
            side=side_cycle.side,
            source_namespace=strategy_run.source_namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag=f"t-canceled-partial-refill-{side_cycle.id}",
            gate_price_order_id="7000000000000041",
            gate_order_id="8000000000000041",
            status="partially_filled",
            requested_quantity=Decimal("22"),
            filled_quantity=Decimal("5"),
            terminal_fill_quantity=None,
            average_fill_price=Decimal("100.2"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
        )
        session.add(canceled)
        session.commit()
        canceled_id = canceled.id

    repository.bind_base_refill_order(
        side_cycle.id,
        initialized.rolling_base_reference_version,
        canceled_id,
    )
    with database.session() as session:
        terminal = session.get(ManagedOrder, canceled_id)
        terminal.status = "canceled"
        terminal.terminal_fill_quantity = Decimal("5")
        session.commit()
    applied = repository.apply_confirmed_base_refill(
        canceled_id,
        Decimal("5"),
        Decimal("100.2"),
        "gate-fill:canceled-partial-refill",
    )
    released = repository.clear_terminal_base_refill_binding(canceled_id)

    with database.session() as session:
        stored = session.get(VirtualBatch, base.id)
        assert stored.remaining_quantity == Decimal("7")
    replacement = repository.prepare_price_order_create(
        strategy_run.id,
        side_cycle.id,
        expected_run_version=strategy_run.version,
        operation="long_base_refill",
        purpose="base_refill",
        client_tag=f"t-rearmed-refill-{side_cycle.id}",
        requested_quantity=Decimal("17"),
        trigger_price=Decimal("100"),
        expiration=86400,
        max_trade_age_seconds=300,
        full_close=False,
        idempotency_key=f"base-refill-rearm:{side_cycle.id}:2",
        layer_no=0,
        attempt_no=2,
    )
    replacement_id = replacement.order.id

    rebound = repository.bind_base_refill_order(
        side_cycle.id,
        released.rolling_base_reference_version,
        replacement_id,
    )

    assert applied.rolling_base_refill_order_id == canceled_id
    assert released.rolling_base_refill_order_id is None
    assert rebound.rolling_base_refill_order_id == replacement_id


def test_filled_base_refill_can_release_after_an_exit_increases_the_deficit(
    database, repository, strategy_run, side_cycle
):
    repository.ensure_cycle_runtime(side_cycle.id)
    base = _base_batch(
        database,
        strategy_run,
        side_cycle,
        sequence_no=1,
        quantity="8",
        remaining="6",
        price="100",
    )
    initialized = repository.initialize_rolling_base_reference(
        side_cycle.id, base.id, Decimal("8"), Decimal("100")
    )
    with database.session() as session:
        refill = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=side_cycle.id,
            side=side_cycle.side,
            source_namespace=strategy_run.source_namespace,
            purpose="base_refill",
            kind="price_triggered",
            client_tag=f"t-filled-under-refill-{side_cycle.id}",
            gate_price_order_id="7000000000000042",
            gate_order_id="8000000000000042",
            status="filled",
            requested_quantity=Decimal("2"),
            filled_quantity=Decimal("2"),
            terminal_fill_quantity=Decimal("2"),
            average_fill_price=Decimal("100.2"),
            trigger_price=Decimal("100"),
            reduce_only=False,
            layer_no=0,
        )
        session.add(refill)
        session.commit()
        refill_id = refill.id

    repository.bind_base_refill_order(
        side_cycle.id,
        initialized.rolling_base_reference_version,
        refill_id,
    )
    with database.session() as session:
        session.get(VirtualBatch, base.id).remaining_quantity = Decimal("5")
        session.commit()

    applied = repository.apply_confirmed_base_refill(
        refill_id,
        Decimal("2"),
        Decimal("100.2"),
        "gate-fill:filled-under-refill",
    )
    released = repository.clear_terminal_base_refill_binding(refill_id)

    assert applied.rolling_base_refill_order_id == refill_id
    assert released.rolling_base_refill_order_id is None
    with database.session() as session:
        assert session.get(VirtualBatch, base.id).remaining_quantity == Decimal("7")


def test_base_refill_rejects_stale_binding_and_overfill(
    database, repository, strategy_run, side_cycle
):
    repository.ensure_cycle_runtime(side_cycle.id)
    base = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=1, quantity="24", remaining="23", price="100"
    )
    initialized = repository.initialize_rolling_base_reference(
        side_cycle.id, base.id, Decimal("24"), Decimal("100")
    )
    with pytest.raises(StateConflict, match="version"):
        repository.bind_base_refill_order(
            side_cycle.id,
            initialized.rolling_base_reference_version + 1,
            999,
        )


def _cross_group_fixture(database, repository, strategy_run, side_cycle):
    opposite = repository.create_side_cycle(strategy_run.id, "short", 1)
    with database.session() as session:
        for cycle_id in (side_cycle.id, opposite.id):
            session.get(SideCycle, cycle_id).status = "running"
        session.commit()
    repository.ensure_cycle_runtime(side_cycle.id)
    repository.ensure_cycle_runtime(opposite.id)
    initiator = _base_batch(
        database, strategy_run, side_cycle,
        sequence_no=1, quantity="24", remaining="24", price="300"
    )
    opposite_base = _base_batch(
        database, strategy_run, opposite,
        sequence_no=1, quantity="8", remaining="2", price="100"
    )
    opposite_tail = _base_batch(
        database, strategy_run, opposite,
        sequence_no=2, quantity="6", remaining="6", price="90"
    )
    repository.initialize_rolling_base_reference(
        side_cycle.id, initiator.id, Decimal("24"), Decimal("300")
    )
    repository.initialize_rolling_base_reference(
        opposite.id, opposite_base.id, Decimal("8"), Decimal("100")
    )
    with database.session() as session:
        initiator_cycle = session.get(SideCycle, side_cycle.id)
        initiator_cycle.last_fill_price = Decimal("300")
        initiator_cycle.next_layer = 1
        initiator_cycle.armed = True
        initiator_cycle.extremum_price = Decimal("290")
        opposite_cycle = session.get(SideCycle, opposite.id)
        opposite_cycle.last_fill_price = Decimal("90")
        opposite_cycle.next_layer = 2
        opposite_cycle.armed = True
        opposite_cycle.extremum_price = Decimal("95")
        session.commit()
        cycles = {
            item.id: item.version
            for item in session.scalars(
                select(SideCycle).where(
                    SideCycle.id.in_((side_cycle.id, opposite.id))
                )
            )
        }
        runtimes = {
            item.side_cycle_id: item.version
            for item in session.scalars(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id.in_(
                        (side_cycle.id, opposite.id)
                    )
                )
            )
        }
    return opposite, initiator, opposite_base, opposite_tail, cycles, runtimes


def _max_depth_cross_group_fixture(
    database,
    repository,
    strategy_run,
    long_cycle,
    *,
    target_base_remaining: str = "19",
):
    """Seed the canonical long-10/short-2 source-tail/target-base case."""
    short_cycle = repository.create_side_cycle(strategy_run.id, "short", 1)
    with database.session() as session:
        for cycle_id in (long_cycle.id, short_cycle.id):
            session.get(SideCycle, cycle_id).status = "running"
        session.commit()
    repository.ensure_cycle_runtime(long_cycle.id)
    repository.ensure_cycle_runtime(short_cycle.id)

    long_base = _base_batch(
        database,
        strategy_run,
        long_cycle,
        sequence_no=1,
        quantity="19",
        remaining=target_base_remaining,
        price="100",
    )
    long_batches = [long_base]
    for sequence_no in range(2, 11):
        long_batches.append(
            _base_batch(
                database,
                strategy_run,
                long_cycle,
                sequence_no=sequence_no,
                quantity="2",
                remaining="2",
                price=str(100 + sequence_no),
            )
        )
    short_base = _base_batch(
        database,
        strategy_run,
        short_cycle,
        sequence_no=1,
        quantity="3",
        remaining="3",
        price="90",
    )
    short_tail = _base_batch(
        database,
        strategy_run,
        short_cycle,
        sequence_no=2,
        quantity="4",
        remaining="4",
        price="80",
    )
    repository.initialize_rolling_base_reference(
        long_cycle.id, long_base.id, Decimal("19"), Decimal("100")
    )
    repository.initialize_rolling_base_reference(
        short_cycle.id, short_base.id, Decimal("3"), Decimal("90")
    )
    with database.session() as session:
        long_row = session.get(SideCycle, long_cycle.id)
        long_row.last_fill_price = Decimal("110")
        long_row.next_layer = 10
        long_row.armed = True
        long_row.extremum_price = Decimal("105")
        short_row = session.get(SideCycle, short_cycle.id)
        short_row.last_fill_price = Decimal("80")
        short_row.next_layer = 2
        short_row.armed = True
        short_row.extremum_price = Decimal("85")
        session.commit()
        cycles = {
            item.id: item.version
            for item in session.scalars(
                select(SideCycle).where(
                    SideCycle.id.in_((long_cycle.id, short_cycle.id))
                )
            )
        }
        runtimes = {
            item.side_cycle_id: item.version
            for item in session.scalars(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id.in_(
                        (long_cycle.id, short_cycle.id)
                    )
                )
            )
        }
    return {
        "long": long_cycle,
        "short": short_cycle,
        "long_batches": long_batches,
        "short_base": short_base,
        "short_tail": short_tail,
        "cycles": cycles,
        "runtimes": runtimes,
    }


def _create_max_depth_cross_group(repository, strategy_run, fixture):
    return repository.create_cross_aggregate_group(
        strategy_run.id,
        fixture["short"].id,
        fixture["long"].id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=fixture["cycles"],
        expected_runtime_versions=fixture["runtimes"],
        size_step=Decimal("1"),
    )


def _prepare_target_take_profit(
    repository,
    strategy_run,
    fixture,
    *,
    base_allocation_quantity: str | None,
    cycle_key: str = "long",
    tag_suffix: str = "",
    attempt_no: int = 1,
    allocation_mode: str | None = "aggregate",
    requested_quantity: Decimal | None = None,
):
    base_allocation = (
        None
        if base_allocation_quantity is None
        else Decimal(base_allocation_quantity)
    )
    allocation_tag = (
        "none"
        if base_allocation_quantity is None
        else base_allocation_quantity.replace(".", "-")
    )
    cycle = fixture[cycle_key]
    return repository.prepare_price_order_create(
        strategy_run.id,
        cycle.id,
        expected_run_version=strategy_run.version,
        operation=f"{cycle.side}_take_profit",
        purpose="take_profit",
        client_tag=(
            f"t-target-tp-{allocation_tag}"
            f"{tag_suffix}"
        ),
        requested_quantity=(
            Decimal("2") + (base_allocation or Decimal("0"))
            if requested_quantity is None
            else requested_quantity
        ),
        trigger_price=Decimal("120"),
        expiration=86400,
        max_trade_age_seconds=300,
        full_close=False,
        idempotency_key=(
            f"target-tp:{allocation_tag}:{cycle_key}:{tag_suffix}"
        ),
        layer_no=9 if cycle_key == "long" else 1,
        attempt_no=attempt_no,
        allocation_mode=allocation_mode,
        base_allocation_quantity=base_allocation,
    )


def _advance_target_take_profit_parent(
    repository,
    strategy_run,
    prepared,
    *,
    lifecycle_state: str,
):
    dispatching = repository.transition_intent(
        prepared.intent.id,
        "dispatching",
        expected_version=prepared.intent.version,
    )
    binding = IntentDispatchBinding(
        intent_id=dispatching.id,
        intent_version=dispatching.version,
        managed_order_id=prepared.order.id,
        managed_order_version=prepared.order.version,
        run_id=strategy_run.id,
        run_version=strategy_run.version,
        api_connection_id=strategy_run.api_connection_id,
        environment=strategy_run.environment,
        account_identity="0" * 64,
        source_namespace=strategy_run.source_namespace,
        settle=strategy_run.settle,
        contract=strategy_run.contract,
        side=prepared.order.side,
        kind=prepared.intent.kind,
        payload_json=prepared.intent.payload_json,
        client_tag=prepared.order.client_tag,
        operation="long_take_profit",
        holder_id="target-tp-lifecycle-test",
    )
    submitted = repository.complete_price_create_dispatch(
        binding,
        gate_price_order_id="7000000000000081",
    )
    return repository.apply_price_order_snapshot(
        submitted.intent.id,
        submitted.order.id,
        expected_intent_version=submitted.intent.version,
        expected_order_version=submitted.order.version,
        gate_price_order_id="7000000000000081",
        lifecycle_state=lifecycle_state,
        gate_order_id=(
            "8000000000000081" if lifecycle_state == "triggered" else None
        ),
    )


def _terminalize_locally_crossed_price_create(database, prepared) -> None:
    with database.session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        order.status = "canceled"
        order.terminal_fill_quantity = Decimal("0")
        order.version += 1
        intent.status = "failed"
        intent.error_code = repository_module.PRICE_TRIGGER_CROSSED_BEFORE_SEND_ERROR
        intent.version += 1
        session.commit()


def _partially_fill_cross_target(
    database,
    repository,
    strategy_run,
    fixture,
    group,
    *,
    fill_quantity: Decimal,
):
    tracked = repository.update_cross_aggregate_tracker(
        group.id,
        expected_version=group.version,
        peak_profit_rate=Decimal("0.02"),
        active_tier=1,
        trigger_price=Decimal("120"),
    )
    common = {
        "run_id": strategy_run.id,
        "expected_run_version": strategy_run.version,
        "purpose": "cross_take_profit",
        "trigger_price": Decimal("120"),
        "expiration": 86400,
        "max_trade_age_seconds": 300,
        "full_close": False,
        "layer_no": 0,
        "attempt_no": 1,
        "cross_aggregate_group_id": tracked.id,
        "cross_aggregate_group_version": tracked.version,
    }
    pair = repository.prepare_cross_price_order_pair(
        (
            CrossPriceOrderPreparation(
                side_cycle_id=fixture["short"].id,
                operation="short_cross_take_profit_lte",
                client_tag=f"t-g{tracked.id}-partial-i",
                requested_quantity=tracked.initiator_quantity,
                idempotency_key=f"cross-partial-capacity:{tracked.id}:i",
                cross_aggregate_leg="initiator",
                **common,
            ),
            CrossPriceOrderPreparation(
                side_cycle_id=fixture["long"].id,
                operation="long_cross_take_profit_lte",
                client_tag=f"t-g{tracked.id}-partial-o",
                requested_quantity=tracked.aggregate_quantity,
                idempotency_key=f"cross-partial-capacity:{tracked.id}:o",
                cross_aggregate_leg="opposite",
                **common,
            ),
        )
    )
    opposite = next(
        item for item in pair.orders
        if item.order.cross_aggregate_leg == "opposite"
    )
    with database.session() as session:
        order = session.get(ManagedOrder, opposite.order.id)
        intent = session.get(ExecutionIntent, opposite.intent.id)
        order.status = "partially_filled"
        order.gate_price_order_id = "7000000000000091"
        order.gate_order_id = "8000000000000091"
        order.gate_order_id_format_version = 1
        order.filled_quantity = fill_quantity
        order.average_fill_price = Decimal("120")
        order.version += 1
        intent.status = "confirmed"
        intent.gate_order_id = order.gate_price_order_id
        intent.gate_order_id_format_version = 1
        intent.version += 1
        session.commit()
    return repository.apply_confirmed_cross_aggregate_fill(
        opposite.order.id,
        fill_quantity,
        f"gate-cross:partial-capacity-{tracked.id}",
    )


def test_cross_group_reserves_short_tail_and_only_long_rolling_base(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )

    group = _create_max_depth_cross_group(repository, strategy_run, fixture)

    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(CrossAggregateAllocation.group_id == group.id)
                .order_by(CrossAggregateAllocation.leg)
            )
        )
    assert group.initiator_cycle_id == fixture["short"].id
    assert group.opposite_cycle_id == fixture["long"].id
    assert group.opposite_layer_count == 9
    assert group.total_layer_count == 10
    assert group.selection_share == Decimal("0.05")
    assert group.aggregate_quantity == Decimal("1")
    assert [
        (item.leg, item.batch_id, item.planned_quantity)
        for item in allocations
    ] == [
        ("initiator", fixture["short_tail"].id, Decimal("4")),
        ("opposite", fixture["long_batches"][0].id, Decimal("1")),
    ]


def test_target_take_profit_create_rejects_combined_cross_base_reservation_over_capacity(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="1",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)

    with pytest.raises(StateConflict, match="reservation|capacity|insufficient"):
        _prepare_target_take_profit(
            repository,
            strategy_run,
            fixture,
            base_allocation_quantity="1",
            tag_suffix="-cx-over",
        )


def test_target_take_profit_create_allows_combined_cross_base_reservation_at_capacity(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)

    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
        tag_suffix="-cx-exact",
    )

    assert prepared.order.status == "prepared"


@pytest.mark.parametrize("group_status", ("active", "draining"))
def test_cross_target_take_profit_requires_explicit_allocation_metadata(
    database, repository, strategy_run, side_cycle, group_status
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    if group_status == "active":
        group = repository.transition_cross_aggregate_group(
            group.id,
            expected_version=group.version,
            status="prepared",
        )
    repository.transition_cross_aggregate_group(
        group.id,
        expected_version=group.version,
        status=group_status,
    )

    with pytest.raises(StateConflict, match="allocation.*metadata|provenance"):
        _prepare_target_take_profit(
            repository,
            strategy_run,
            fixture,
            base_allocation_quantity=None,
            allocation_mode=None,
            tag_suffix=f"-no-meta-{group_status[0]}",
        )


@pytest.mark.parametrize(
    ("allocation_mode", "base_allocation_quantity"),
    (
        ("legacy", "1"),
        ("aggregate", None),
        ("tail_only", "1"),
    ),
)
def test_cross_target_take_profit_rejects_invalid_allocation_metadata(
    database,
    repository,
    strategy_run,
    side_cycle,
    allocation_mode,
    base_allocation_quantity,
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    group = repository.transition_cross_aggregate_group(
        group.id,
        expected_version=group.version,
        status="prepared",
    )
    repository.transition_cross_aggregate_group(
        group.id,
        expected_version=group.version,
        status="active",
    )

    with pytest.raises(
        (RepositoryValidationError, StateConflict),
        match="allocation|mode",
    ):
        _prepare_target_take_profit(
            repository,
            strategy_run,
            fixture,
            base_allocation_quantity=base_allocation_quantity,
            allocation_mode=allocation_mode,
            requested_quantity=Decimal("3"),
            tag_suffix=f"-bad-{str(allocation_mode)[0]}",
        )


def test_target_take_profit_replace_rejects_combined_cross_base_reservation_over_capacity(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)
    first = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
        tag_suffix="-rp-o1",
    )
    _terminalize_locally_crossed_price_create(database, first)

    with pytest.raises(StateConflict, match="reservation|capacity|insufficient"):
        _prepare_target_take_profit(
            repository,
            strategy_run,
            fixture,
            base_allocation_quantity="2",
            tag_suffix="-rp-o2",
            attempt_no=2,
        )


def test_target_take_profit_replace_counts_only_new_attempt_at_exact_capacity(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)
    first = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
        tag_suffix="-rp-e1",
    )
    _terminalize_locally_crossed_price_create(database, first)

    replacement = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
        tag_suffix="-rp-e2",
        attempt_no=2,
    )

    assert replacement.order.attempt_no == 2


def test_target_take_profit_create_uses_cross_pending_after_partial_fill_at_capacity(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _partially_fill_cross_target(
        database,
        repository,
        strategy_run,
        fixture,
        group,
        fill_quantity=Decimal("0.5"),
    )
    with database.session() as session:
        allocation = session.scalar(
            select(CrossAggregateAllocation).where(
                CrossAggregateAllocation.group_id == group.id,
                CrossAggregateAllocation.leg == "opposite",
            )
        )
        assert allocation.applied_quantity == Decimal("0.5")
        assert session.get(
            VirtualBatch,
            fixture["long_batches"][0].id,
        ).remaining_quantity == Decimal("1.5")

    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
        tag_suffix="-pf-exact",
    )

    assert prepared.order.status == "prepared"


def test_target_take_profit_create_rejects_over_capacity_after_cross_partial_fill(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _partially_fill_cross_target(
        database,
        repository,
        strategy_run,
        fixture,
        group,
        fill_quantity=Decimal("0.5"),
    )

    with pytest.raises(StateConflict, match="reservation|capacity|insufficient"):
        _prepare_target_take_profit(
            repository,
            strategy_run,
            fixture,
            base_allocation_quantity="1.1",
            requested_quantity=Decimal("3"),
            tag_suffix="-pf-over",
        )


def test_cross_capacity_check_does_not_block_source_take_profit(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="1",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)

    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity=None,
        allocation_mode=None,
        cycle_key="short",
        requested_quantity=Decimal("3"),
        tag_suffix="-source",
    )

    assert prepared.order.side_cycle_id == fixture["short"].id


def test_cross_capacity_check_does_not_block_target_tail_only_take_profit(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="1",
    )
    _create_max_depth_cross_group(repository, strategy_run, fixture)

    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="0",
        allocation_mode="tail_only",
        tag_suffix="-tail",
    )

    assert prepared.order.status == "prepared"


def test_cross_capacity_check_does_not_apply_without_an_active_cross_group(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="1",
    )

    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity=None,
        allocation_mode=None,
        tag_suffix="-none",
    )

    assert prepared.order.status == "prepared"


def test_cross_group_allows_an_unfilled_target_gtc_base_refill_binding(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="18",
    )
    refill = repository.prepare_ordinary_order_create(
        strategy_run.id,
        fixture["long"].id,
        expected_run_version=strategy_run.version,
        operation="long_open",
        purpose="base_refill",
        client_tag="t-target-base-refill",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="target-base-refill",
        layer_no=0,
        limit_price=Decimal("100"),
        time_in_force="gtc",
    )
    repository.bind_base_refill_order(
        fixture["long"].id,
        1,
        refill.order.id,
    )
    with database.session() as session:
        fixture["runtimes"][fixture["long"].id] = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == fixture["long"].id
            )
        ).version

    group = _create_max_depth_cross_group(repository, strategy_run, fixture)

    assert group.status == "planned"
    assert group.aggregate_quantity == Decimal("1")


@pytest.mark.parametrize("lifecycle_state", ("prepared", "open"))
def test_cross_group_allows_target_take_profit_when_combined_base_reservation_fits(
    database, repository, strategy_run, side_cycle, lifecycle_state
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )
    if lifecycle_state == "open":
        opened = _advance_target_take_profit_parent(
            repository,
            strategy_run,
            prepared,
            lifecycle_state="open",
        )
        assert opened.order.status == "open"
        assert opened.intent.status == "submitted"
        assert opened.order.gate_price_order_id == opened.intent.gate_order_id

    group = _create_max_depth_cross_group(repository, strategy_run, fixture)

    assert group.status == "planned"
    assert group.aggregate_quantity == Decimal("1")


@pytest.mark.parametrize("lifecycle_state", ("triggered", "unknown"))
def test_cross_group_rejects_triggered_or_unknown_target_take_profit(
    database,
    repository,
    strategy_run,
    side_cycle,
    lifecycle_state,
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )
    advanced = _advance_target_take_profit_parent(
        repository,
        strategy_run,
        prepared,
        lifecycle_state=lifecycle_state,
    )
    assert advanced.order.status == (
        "submitted" if lifecycle_state == "triggered" else "unknown"
    )

    with pytest.raises(StateConflict, match="triggered|unresolved|unknown"):
        _create_max_depth_cross_group(repository, strategy_run, fixture)


def test_cross_group_rejects_malformed_target_take_profit_allocation_payload(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )
    with database.session() as session:
        intent = session.get(ExecutionIntent, prepared.intent.id)
        payload = json.loads(intent.payload_json)
        del payload["base_allocation_quantity"]
        intent.payload_json = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
        )
        session.commit()

    with pytest.raises(StateConflict, match="allocation provenance"):
        _create_max_depth_cross_group(repository, strategy_run, fixture)


@pytest.mark.parametrize(
    ("order_status", "intent_status", "parent_id"),
    (
        ("prepared", "submitted", None),
        ("open", "confirmed", "7000000000000083"),
    ),
)
def test_cross_group_rejects_impossible_target_take_profit_create_state(
    database,
    repository,
    strategy_run,
    side_cycle,
    order_status,
    intent_status,
    parent_id,
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    prepared = _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        order.status = order_status
        order.gate_price_order_id = parent_id
        intent.status = intent_status
        intent.gate_order_id = parent_id
        intent.gate_order_id_format_version = 1 if parent_id is not None else None
        session.commit()

    with pytest.raises(StateConflict, match="create state is unresolved"):
        _create_max_depth_cross_group(repository, strategy_run, fixture)


def test_cross_group_cascades_past_fully_reserved_rolling_base(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="1",
    )
    _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )

    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.leg == "opposite",
                )
                .order_by(CrossAggregateAllocation.id)
            )
        )
    assert [(item.batch_id, item.planned_quantity) for item in allocations] == [
        (fixture["long_batches"][1].id, Decimal("1")),
    ]


def test_replan_cascades_when_base_falls_below_combined_target_reservation(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="2",
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _prepare_target_take_profit(
        repository,
        strategy_run,
        fixture,
        base_allocation_quantity="1",
    )
    with database.session() as session:
        session.get(
            VirtualBatch,
            fixture["long_batches"][0].id,
        ).remaining_quantity = Decimal("1")
        session.commit()
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )

    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(
                    CrossAggregateAllocation.group_id == replanned.id,
                    CrossAggregateAllocation.leg == "opposite",
                )
                .order_by(CrossAggregateAllocation.id)
            )
        )
    assert [(item.batch_id, item.planned_quantity) for item in allocations] == [
        (fixture["long_batches"][1].id, Decimal("1")),
    ]


def test_cross_group_cascades_target_base_shortage_to_next_batch(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database,
        repository,
        strategy_run,
        side_cycle,
        target_base_remaining="0.5",
    )

    group = _create_max_depth_cross_group(repository, strategy_run, fixture)

    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.leg == "opposite",
                )
                .order_by(CrossAggregateAllocation.id)
            )
        )
    assert [(item.batch_id, item.planned_quantity) for item in allocations] == [
        (fixture["long_batches"][0].id, Decimal("0.5")),
        (fixture["long_batches"][1].id, Decimal("0.5")),
    ]


def _terminalize_cross_parents(database, strategy_run, fixture, group):
    with database.session() as session:
        for leg, cycle, quantity in (
            ("initiator", fixture["short"], Decimal("4")),
            ("opposite", fixture["long"], Decimal("1")),
        ):
            session.add(
                ManagedOrder(
                    run_id=strategy_run.id,
                    side_cycle_id=cycle.id,
                    side=cycle.side,
                    source_namespace=strategy_run.source_namespace,
                    purpose="cross_take_profit",
                    kind="price_triggered",
                    client_tag=f"t-replan-{group.id}-{leg[0]}",
                    status="canceled",
                    requested_quantity=quantity,
                    filled_quantity=Decimal("0"),
                    terminal_fill_quantity=Decimal("0"),
                    trigger_price=Decimal("75"),
                    reduce_only=True,
                    layer_no=0,
                    cross_aggregate_group_id=group.id,
                    cross_aggregate_leg=leg,
                )
            )
        session.commit()


def test_replan_apply_rejects_terminal_cap_before_fill_recovery(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _terminalize_cross_parents(database, strategy_run, fixture, group)
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )
    with database.session() as session:
        parent = session.scalar(
            select(ManagedOrder)
            .where(ManagedOrder.cross_aggregate_group_id == group.id)
            .order_by(ManagedOrder.id)
        )
        assert parent is not None
        parent.terminal_fill_quantity = Decimal("1")
        session.commit()

    with pytest.raises(CrossAggregateReplanUnsafeStateConflict):
        repository.apply_cross_aggregate_replan(
            group.id,
            expected_version=requested.version,
            size_step=Decimal("1"),
        )


def test_replan_preserves_frozen_target_when_real_batch_counts_tie(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _terminalize_cross_parents(database, strategy_run, fixture, group)
    with database.session() as session:
        for batch in fixture["long_batches"][2:]:
            session.get(VirtualBatch, batch.id).remaining_quantity = Decimal("0")
        session.commit()

    requested = repository.request_cross_aggregate_replan(
        group.id, expected_version=group.version
    )
    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    with database.session() as session:
        assert list(
            session.scalars(
                select(CrossAggregateAllocation).where(
                    CrossAggregateAllocation.group_id == group.id
                )
            )
        )


def test_replan_does_not_reselect_target_from_real_batch_counts(
    database, repository, strategy_run, side_cycle
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _terminalize_cross_parents(database, strategy_run, fixture, group)
    with database.session() as session:
        for batch in fixture["long_batches"][2:]:
            session.get(VirtualBatch, batch.id).remaining_quantity = Decimal("0")
        session.commit()
    _base_batch(
        database,
        strategy_run,
        fixture["short"],
        sequence_no=3,
        quantity="2",
        remaining="2",
        price="70",
    )

    requested = repository.request_cross_aggregate_replan(
        group.id, expected_version=group.version
    )
    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    assert replanned.initiator_cycle_id == fixture["short"].id
    assert replanned.opposite_cycle_id == fixture["long"].id
    with database.session() as session:
        assert list(
            session.scalars(
                select(CrossAggregateAllocation).where(
                    CrossAggregateAllocation.group_id == group.id
                )
            )
        )


@pytest.mark.parametrize("group_status", ("prepared", "active"))
def test_replan_rejects_dispatched_group_without_parent_orders(
    database, repository, strategy_run, side_cycle, group_status
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    with database.session() as session:
        session.get(CrossAggregateGroup, group.id).status = group_status
        session.commit()
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )

    with pytest.raises(StateConflict, match="parent pair"):
        repository.apply_cross_aggregate_replan(
            group.id,
            expected_version=requested.version,
            size_step=Decimal("1"),
        )


@pytest.mark.parametrize("group_status", ("prepared", "active"))
def test_replan_rejects_dispatched_group_with_only_one_terminal_parent(
    database, repository, strategy_run, side_cycle, group_status
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    with database.session() as session:
        session.get(CrossAggregateGroup, group.id).status = group_status
        session.add(
            ManagedOrder(
                run_id=strategy_run.id,
                side_cycle_id=fixture["short"].id,
                side="short",
                source_namespace=strategy_run.source_namespace,
                purpose="cross_take_profit",
                kind="price_triggered",
                client_tag=f"t-one-parent-{group_status[0]}",
                status="canceled",
                requested_quantity=Decimal("4"),
                filled_quantity=Decimal("0"),
                terminal_fill_quantity=Decimal("0"),
                trigger_price=Decimal("75"),
                reduce_only=True,
                layer_no=0,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg="initiator",
            )
        )
        session.commit()
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )

    with pytest.raises(StateConflict, match="parent pair"):
        repository.apply_cross_aggregate_replan(
            group.id,
            expected_version=requested.version,
            size_step=Decimal("1"),
        )


@pytest.mark.parametrize("group_status", ("prepared", "active"))
def test_replan_accepts_dispatched_group_with_both_terminal_parents(
    database, repository, strategy_run, side_cycle, group_status
):
    fixture = _max_depth_cross_group_fixture(
        database, repository, strategy_run, side_cycle
    )
    group = _create_max_depth_cross_group(repository, strategy_run, fixture)
    _terminalize_cross_parents(database, strategy_run, fixture, group)
    with database.session() as session:
        session.get(CrossAggregateGroup, group.id).status = group_status
        session.commit()
    _base_batch(
        database,
        strategy_run,
        fixture["long"],
        sequence_no=11,
        quantity="2",
        remaining="2",
        price="111",
    )
    requested = repository.request_cross_aggregate_replan(
        group.id,
        expected_version=group.version,
    )

    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    assert replanned.total_layer_count == 10


def test_cross_group_reserves_source_tail_and_only_target_base(
    database, repository, strategy_run, side_cycle
):
    opposite, initiator, opposite_base, opposite_tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )

    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )

    assert group.status == "planned"
    assert group.opposite_layer_count == 1
    assert group.selection_share == Decimal("0.25")
    assert group.initiator_quantity == Decimal("24")
    assert group.aggregate_quantity == Decimal("2")
    assert group.net_quantity == Decimal("22")
    assert group.virtual_price == Decimal("318.181818181818181818")
    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(CrossAggregateAllocation.group_id == group.id)
                .order_by(CrossAggregateAllocation.leg, CrossAggregateAllocation.id)
            )
        )
    assert [
        (item.leg, item.batch_id, item.planned_quantity)
        for item in allocations
    ] == [
        ("initiator", initiator.id, Decimal("24")),
        ("opposite", opposite_base.id, Decimal("2")),
    ]


def test_cross_group_rejects_duplicate_overlap_and_stale_versions(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with pytest.raises(StateConflict, match="active|reserved|version"):
        repository.create_cross_aggregate_group(
            strategy_run.id,
            side_cycle.id,
            opposite.id,
            expected_run_version=strategy_run.version,
            expected_cycle_versions=cycles,
            expected_runtime_versions=runtimes,
            size_step=Decimal("1"),
        )


@pytest.mark.parametrize("purpose", ("take_profit", "base_refill"))
def test_cross_group_rejects_existing_active_feature_order(
    database, repository, strategy_run, side_cycle, purpose
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    with database.session() as session:
        session.add(
            ManagedOrder(
                run_id=strategy_run.id,
                side_cycle_id=side_cycle.id,
                side="long",
                source_namespace=strategy_run.source_namespace,
                purpose=purpose,
                kind="price_triggered",
                client_tag=f"t-block-cross-{purpose}",
                status="open",
                requested_quantity=Decimal("1"),
                trigger_price=Decimal("301"),
                reduce_only=purpose == "take_profit",
                layer_no=0,
            )
        )
        session.commit()

    with pytest.raises(StateConflict, match="take-profit|refill|active order"):
        repository.create_cross_aggregate_group(
            strategy_run.id,
            side_cycle.id,
            opposite.id,
            expected_run_version=strategy_run.version,
            expected_cycle_versions=cycles,
            expected_runtime_versions=runtimes,
            size_step=Decimal("1"),
        )


def test_cross_group_can_cancel_only_before_any_order_is_sent(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )

    canceled = repository.cancel_planned_cross_aggregate_group(
        group.id, expected_version=group.version
    )

    assert canceled.status == "canceled"
    with pytest.raises(StateConflict, match="planned"):
        repository.cancel_planned_cross_aggregate_group(
            group.id, expected_version=canceled.version
        )


def test_cross_group_replan_preserves_frozen_price_depth_and_resets_tracker(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    group = repository.update_cross_aggregate_tracker(
        group.id,
        expected_version=group.version,
        peak_profit_rate=Decimal("0.02"),
        active_tier=1,
        trigger_price=Decimal("350"),
    )
    _base_batch(
        database,
        strategy_run,
        opposite,
        sequence_no=3,
        quantity="7",
        remaining="7",
        price="80",
    )

    requested = repository.request_cross_aggregate_replan(
        group.id, expected_version=group.version
    )
    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.replan_requested is False
    assert replanned.total_layer_count == 2
    assert replanned.opposite_layer_count == 1
    assert replanned.selection_share == Decimal("0.25")
    assert replanned.aggregate_quantity == Decimal("2")
    assert replanned.net_quantity == Decimal("22")
    assert replanned.virtual_price == Decimal("318.181818181818181818")
    assert replanned.active_tier is None
    assert replanned.peak_profit_rate == Decimal("0")
    assert replanned.trigger_price is None


def test_cross_group_replan_keeps_an_unfilled_target_gtc_refill(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    with database.session() as session:
        session.get(VirtualBatch, base.id).remaining_quantity = Decimal("7")
        session.commit()
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    refill = repository.prepare_ordinary_order_create(
        strategy_run.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        operation="short_open",
        purpose="base_refill",
        client_tag="t-replan-target-refill",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="replan-target-refill",
        layer_no=0,
        limit_price=Decimal("80"),
        time_in_force="gtc",
    )
    repository.bind_base_refill_order(opposite.id, 1, refill.order.id)
    requested = repository.request_cross_aggregate_replan(
        group.id, expected_version=group.version
    )

    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    assert replanned.replan_requested is False


def test_cross_group_replan_uses_next_source_tail_with_frozen_target_depth(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with database.session() as session:
        session.get(VirtualBatch, tail.id).remaining_quantity = Decimal("0")
        session.commit()

    requested = repository.request_cross_aggregate_replan(
        group.id, expected_version=group.version
    )
    replanned = repository.apply_cross_aggregate_replan(
        group.id,
        expected_version=requested.version,
        size_step=Decimal("1"),
    )

    assert replanned.status == "planned"
    assert replanned.replan_requested is False


def test_cross_price_pair_rolls_back_both_legs_when_second_is_invalid(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    group = repository.update_cross_aggregate_tracker(
        group.id,
        expected_version=group.version,
        peak_profit_rate=Decimal("0.02"),
        active_tier=1,
        trigger_price=Decimal("400"),
    )
    common = {
        "run_id": strategy_run.id,
        "expected_run_version": strategy_run.version,
        "purpose": "cross_take_profit",
        "trigger_price": Decimal("400"),
        "expiration": 86400,
        "max_trade_age_seconds": 300,
        "full_close": False,
        "layer_no": 0,
        "attempt_no": 1,
        "cross_aggregate_group_id": group.id,
        "cross_aggregate_group_version": group.version,
    }
    preparations = (
        CrossPriceOrderPreparation(
            side_cycle_id=side_cycle.id,
            operation="long_cross_take_profit_lte",
            client_tag=f"t-g{group.id}i1",
            requested_quantity=Decimal("24"),
            idempotency_key=f"cross-pair:{group.id}:initiator",
            cross_aggregate_leg="initiator",
            **common,
        ),
        CrossPriceOrderPreparation(
            side_cycle_id=opposite.id,
            operation="short_cross_take_profit_lte",
            client_tag=f"t-g{group.id}o1",
            requested_quantity=Decimal("7"),
            idempotency_key=f"cross-pair:{group.id}:opposite",
            cross_aggregate_leg="opposite",
            **common,
        ),
    )

    with pytest.raises(StateConflict, match="binding"):
        repository.prepare_cross_price_order_pair(preparations)

    with database.session() as session:
        assert list(
            session.scalars(
                select(ManagedOrder).where(
                    ManagedOrder.cross_aggregate_group_id == group.id
                )
            )
        ) == []
        assert session.get(CrossAggregateGroup, group.id).status == "planned"


def test_rejected_cross_leg_can_be_replaced_before_prepared_peer_dispatches(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    group = repository.update_cross_aggregate_tracker(
        group.id,
        expected_version=group.version,
        peak_profit_rate=Decimal("0.02"),
        active_tier=1,
        trigger_price=Decimal("400"),
    )
    common = {
        "run_id": strategy_run.id,
        "expected_run_version": strategy_run.version,
        "purpose": "cross_take_profit",
        "trigger_price": Decimal("400"),
        "expiration": 86400,
        "max_trade_age_seconds": 300,
        "full_close": False,
        "layer_no": 0,
        "attempt_no": 1,
        "cross_aggregate_group_id": group.id,
        "cross_aggregate_group_version": group.version,
    }
    pair = repository.prepare_cross_price_order_pair(
        (
            CrossPriceOrderPreparation(
                side_cycle_id=side_cycle.id,
                operation="long_cross_take_profit_lte",
                client_tag=f"t-g{group.id}i1",
                requested_quantity=Decimal("24"),
                idempotency_key=f"cross-recover:{group.id}:initiator:1",
                cross_aggregate_leg="initiator",
                **common,
            ),
            CrossPriceOrderPreparation(
                side_cycle_id=opposite.id,
                operation="short_cross_take_profit_lte",
                client_tag=f"t-g{group.id}o1",
                requested_quantity=Decimal("2"),
                idempotency_key=f"cross-recover:{group.id}:opposite:1",
                cross_aggregate_leg="opposite",
                **common,
            ),
        )
    )
    rejected_order = pair.orders[0].order
    waiting_order = pair.orders[1].order
    with database.session() as session:
        stored_order = session.get(ManagedOrder, rejected_order.id)
        stored_order.status = "failed"
        stored_order.version += 1
        intent = session.get(ExecutionIntent, pair.orders[0].intent.id)
        intent.status = "failed"
        intent.error_code = "gate_price_create_rejected"
        intent.version += 1
        session.commit()

    assert repository.cross_price_order_dispatch_ready(waiting_order.id) is False
    repository.release_rejected_cross_price_order(rejected_order.id)
    replacement = repository.prepare_price_order_create(
        strategy_run.id,
        side_cycle.id,
        expected_run_version=strategy_run.version,
        operation="long_cross_take_profit_lte",
        purpose="cross_take_profit",
        client_tag=f"t-g{group.id}i2",
        requested_quantity=Decimal("24"),
        trigger_price=Decimal("400"),
        expiration=86400,
        max_trade_age_seconds=300,
        full_close=False,
        idempotency_key=f"cross-recover:{group.id}:initiator:2",
        layer_no=0,
        attempt_no=2,
        cross_aggregate_group_id=group.id,
        cross_aggregate_leg="initiator",
        cross_aggregate_group_version=pair.group.version,
    )

    assert repository.cross_price_order_dispatch_ready(replacement.order.id) is True
    assert repository.cross_price_order_dispatch_ready(waiting_order.id) is True


def test_canceled_partial_cross_leg_can_replace_only_its_unfilled_remainder(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    group = repository.update_cross_aggregate_tracker(
        group.id,
        expected_version=group.version,
        peak_profit_rate=Decimal("0.02"),
        active_tier=1,
        trigger_price=Decimal("400"),
    )
    common = {
        "run_id": strategy_run.id,
        "expected_run_version": strategy_run.version,
        "purpose": "cross_take_profit",
        "trigger_price": Decimal("400"),
        "expiration": 86400,
        "max_trade_age_seconds": 300,
        "full_close": False,
        "layer_no": 0,
        "attempt_no": 1,
        "cross_aggregate_group_id": group.id,
        "cross_aggregate_group_version": group.version,
    }
    pair = repository.prepare_cross_price_order_pair(
        (
            CrossPriceOrderPreparation(
                side_cycle_id=side_cycle.id,
                operation="long_cross_take_profit_lte",
                client_tag=f"t-g{group.id}pi1",
                requested_quantity=Decimal("24"),
                idempotency_key=f"cross-partial:{group.id}:initiator:1",
                cross_aggregate_leg="initiator",
                **common,
            ),
            CrossPriceOrderPreparation(
                side_cycle_id=opposite.id,
                operation="short_cross_take_profit_lte",
                client_tag=f"t-g{group.id}po1",
                requested_quantity=Decimal("2"),
                idempotency_key=f"cross-partial:{group.id}:opposite:1",
                cross_aggregate_leg="opposite",
                **common,
            ),
        )
    )
    partial = pair.orders[0]
    with database.session() as session:
        order = session.get(ManagedOrder, partial.order.id)
        order.status = "canceled"
        order.gate_price_order_id = "7000000000000031"
        order.gate_order_id = "8000000000000031"
        order.filled_quantity = Decimal("5")
        order.terminal_fill_quantity = Decimal("5")
        order.average_fill_price = Decimal("401")
        order.version += 1
        intent = session.get(ExecutionIntent, partial.intent.id)
        intent.status = "confirmed"
        intent.gate_order_id = order.gate_price_order_id
        intent.gate_order_id_format_version = 1
        intent.version += 1
        session.commit()
    applied = repository.apply_confirmed_cross_aggregate_fill(
        partial.order.id,
        Decimal("5"),
        "gate-cross:canceled-partial-initiator",
    )

    replacement = repository.prepare_price_order_create(
        strategy_run.id,
        side_cycle.id,
        expected_run_version=strategy_run.version,
        operation="long_cross_take_profit_lte",
        purpose="cross_take_profit",
        client_tag=f"t-g{group.id}pi2",
        requested_quantity=Decimal("19"),
        trigger_price=Decimal("400"),
        expiration=86400,
        max_trade_age_seconds=300,
        full_close=False,
        idempotency_key=f"cross-partial:{group.id}:initiator:2",
        layer_no=0,
        attempt_no=2,
        cross_aggregate_group_id=group.id,
        cross_aggregate_leg="initiator",
        cross_aggregate_group_version=applied.version,
    )

    assert replacement.order.requested_quantity == Decimal("19")
    assert repository.cross_price_order_dispatch_ready(replacement.order.id) is True


def test_cross_group_cascades_insufficient_target_base_inventory(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, base, tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    with database.session() as session:
        session.get(VirtualBatch, base.id).remaining_quantity = Decimal("1")
        session.commit()

    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with database.session() as session:
        allocations = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.leg == "opposite",
                )
                .order_by(CrossAggregateAllocation.id)
            )
        )
    assert [(item.batch_id, item.planned_quantity) for item in allocations] == [
        (base.id, Decimal("1")),
        (tail.id, Decimal("1")),
    ]


def test_cross_group_with_a_prepared_leg_cannot_release_reservations(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with database.session() as session:
        session.add(
            ManagedOrder(
                run_id=strategy_run.id,
                side_cycle_id=side_cycle.id,
                side="long",
                source_namespace=strategy_run.source_namespace,
                purpose="cross_take_profit",
                kind="price_triggered",
                client_tag=f"t-cross-{group.id}",
                status="prepared",
                requested_quantity=Decimal("24"),
                trigger_price=Decimal("400"),
                reduce_only=True,
                layer_no=0,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg="initiator",
            )
        )
        session.commit()

    with pytest.raises(StateConflict, match="unsent"):
        repository.cancel_planned_cross_aggregate_group(
            group.id, expected_version=group.version
        )


def test_cross_group_applies_either_leg_first_and_finalizes_only_after_both(
    database, repository, strategy_run, side_cycle
):
    opposite, initiator, opposite_base, opposite_tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with database.session() as session:
        orders = {}
        for leg, cycle, side, quantity in (
            ("initiator", side_cycle, "long", Decimal("24")),
            ("opposite", opposite, "short", Decimal("2")),
        ):
            order = ManagedOrder(
                run_id=strategy_run.id,
                side_cycle_id=cycle.id,
                side=side,
                source_namespace=strategy_run.source_namespace,
                purpose="cross_take_profit",
                kind="ordinary",
                client_tag=f"t-cross-fill-{leg[0]}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=Decimal("110"),
                reduce_only=True,
                layer_no=0,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg=leg,
            )
            session.add(order)
            session.flush()
            orders[leg] = order.id
        session.commit()

    first = repository.apply_confirmed_cross_aggregate_fill(
        orders["opposite"], Decimal("2"), "gate-cross:opposite-1"
    )
    with database.session() as session:
        waiting_cycle = session.get(SideCycle, opposite.id)
        waiting_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == opposite.id
            )
        )
        assert waiting_cycle.last_fill_price == Decimal("90")
        assert waiting_cycle.next_layer == 2
        assert waiting_cycle.armed is True
        assert waiting_runtime.rolling_base_batch_id == opposite_tail.id
    replay = repository.apply_confirmed_cross_aggregate_fill(
        orders["opposite"], Decimal("2"), "gate-cross:opposite-1"
    )
    completed = repository.apply_confirmed_cross_aggregate_fill(
        orders["initiator"], Decimal("24"), "gate-cross:initiator-1"
    )

    assert first.status == "draining"
    assert replay.version == first.version
    assert completed.status == "completed"
    with database.session() as session:
        assert session.get(VirtualBatch, initiator.id).remaining_quantity == 0
        assert session.get(VirtualBatch, opposite_base.id).remaining_quantity == 0
        assert session.get(VirtualBatch, opposite_tail.id).remaining_quantity == 6
        source_cycle = session.get(SideCycle, side_cycle.id)
        source_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == side_cycle.id
            )
        )
        assert source_cycle.status == "running"
        assert source_cycle.last_fill_price is None
        assert source_cycle.next_layer == 1
        assert source_runtime.rolling_base_batch_id is None
        target_cycle = session.get(SideCycle, opposite.id)
        target_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == opposite.id
            )
        )
        assert target_cycle.status == "running"
        assert target_cycle.last_fill_price == Decimal("90")
        assert target_cycle.next_layer == 2
        assert target_runtime.rolling_base_batch_id == opposite_tail.id


def test_cross_group_partial_fill_applies_only_the_reserved_target_base(
    database, repository, strategy_run, side_cycle
):
    opposite, _initiator, opposite_base, opposite_tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    with database.session() as session:
        order = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=opposite.id,
            side="short",
            source_namespace=strategy_run.source_namespace,
            purpose="cross_take_profit",
            kind="ordinary",
            client_tag="t-cross-partial",
            status="partially_filled",
            requested_quantity=Decimal("2"),
            filled_quantity=Decimal("1"),
            average_fill_price=Decimal("110"),
            reduce_only=True,
            layer_no=0,
            cross_aggregate_group_id=group.id,
            cross_aggregate_leg="opposite",
        )
        session.add(order)
        session.commit()
        order_id = order.id

    repository.apply_confirmed_cross_aggregate_fill(
        order_id, Decimal("1"), "gate-cross:partial-1"
    )

    with database.session() as session:
        applied = session.get(CrossAggregateGroup, group.id)
        assert applied.status == "draining"
        assert session.get(VirtualBatch, opposite_base.id).remaining_quantity == 1
        assert session.get(VirtualBatch, opposite_tail.id).remaining_quantity == 6
        rows = list(
            session.scalars(
                select(CrossAggregateAllocation)
                .where(
                    CrossAggregateAllocation.group_id == group.id,
                    CrossAggregateAllocation.leg == "opposite",
                )
                .order_by(CrossAggregateAllocation.id)
            )
        )
        assert [item.applied_quantity for item in rows] == [Decimal("1")]


def test_completed_cross_group_keeps_nonempty_single_mode_target_running(
    database, repository, strategy_run, side_cycle
):
    with database.session() as session:
        run = session.get(StrategyRun, strategy_run.id)
        run.config_snapshot_json = '{"cycle_mode":"single"}'
        session.commit()
    opposite, _initiator, _base, _tail, cycles, runtimes = (
        _cross_group_fixture(database, repository, strategy_run, side_cycle)
    )
    group = repository.create_cross_aggregate_group(
        strategy_run.id,
        side_cycle.id,
        opposite.id,
        expected_run_version=strategy_run.version,
        expected_cycle_versions=cycles,
        expected_runtime_versions=runtimes,
        size_step=Decimal("1"),
    )
    order_ids = []
    with database.session() as session:
        for leg, cycle_id, side, quantity in (
            ("initiator", side_cycle.id, "long", Decimal("24")),
            ("opposite", opposite.id, "short", Decimal("2")),
        ):
            order = ManagedOrder(
                run_id=strategy_run.id,
                side_cycle_id=cycle_id,
                side=side,
                source_namespace=strategy_run.source_namespace,
                purpose="cross_take_profit",
                kind="ordinary",
                client_tag=f"t-cross-single-{leg[0]}",
                status="filled",
                requested_quantity=quantity,
                filled_quantity=quantity,
                terminal_fill_quantity=quantity,
                average_fill_price=Decimal("110"),
                reduce_only=True,
                layer_no=0,
                cross_aggregate_group_id=group.id,
                cross_aggregate_leg=leg,
            )
            session.add(order)
            session.flush()
            order_ids.append(order.id)
        session.commit()

    repository.apply_confirmed_cross_aggregate_fill(
        order_ids[0], Decimal("24"), "gate-cross:single-initiator"
    )
    repository.apply_confirmed_cross_aggregate_fill(
        order_ids[1], Decimal("2"), "gate-cross:single-opposite"
    )

    with database.session() as session:
        assert {
            item.side: item.status
            for item in session.scalars(
                select(SideCycle).where(SideCycle.run_id == strategy_run.id)
            )
        } == {"long": "complete", "short": "running"}


def test_recovered_smoke_can_stop_only_after_exact_local_entry_exit_balance(
    database: Database,
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
):
    opened = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-smoke-open",
        quantity="1",
        purpose="initial",
        reduce_only=False,
    )
    closed = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-smoke-close",
        quantity="1",
        purpose="emergency_close",
        reduce_only=True,
    )
    _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-smoke-rejected-price",
        quantity="1",
        purpose="take_profit",
        reduce_only=True,
        status="failed",
    )
    repository.record_fill(
        side_cycle.id,
        opened.id,
        "70001",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0.01"),
        occurred_at=FILL_OCCURRED_AT,
    )
    repository.record_fill(
        side_cycle.id,
        closed.id,
        "70002",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0.01"),
        occurred_at=FILL_OCCURRED_AT,
    )
    with database.session() as session:
        run = session.get(StrategyRun, strategy_run.id)
        cycle = session.get(SideCycle, side_cycle.id)
        run.config_snapshot_json = '{"smoke":true,"symbol":"BTC_USDT"}'
        run.status = "error"
        run.last_error_code = "gate_outcome_unknown"
        cycle.status = "error"
        session.commit()
        run_version = run.version
        cycle_version = cycle.version

    run, cycle = repository.finish_recovered_smoke_run(
        strategy_run.id,
        side_cycle.id,
        expected_run_version=run_version,
        expected_cycle_version=cycle_version,
    )

    assert run.status == "stopped"
    assert run.desired_state == "stopped"
    assert run.last_error_code == "smoke_recovered_flat"
    assert cycle.status == "complete"


def test_create_run_serializes_snapshot_deterministically_and_detaches(
    repository: ExecutionRepository,
    database: Database,
    strategy_ids: tuple[int, int],
) -> None:
    strategy_id, connection_id = strategy_ids
    snapshot = {"z": [True, None, 3], "a": {"coin": "比特币"}}
    run = repository.create_run(
        strategy_id,
        connection_id,
        "testnet",
        snapshot,
        source_namespace="testnet.gate.account-2.usdt",
    )
    snapshot["z"].append("mutated")

    assert run.id > 0
    assert run.status == "starting"
    assert run.settle == "usdt"
    assert run.contract == "BTC_USDT"
    assert run.config_snapshot_json == '{"a":{"coin":"比特币"},"z":[true,null,3]}'
    with database.session() as session:
        stored = session.get(StrategyRun, run.id)
        assert stored.config_snapshot_json == run.config_snapshot_json


def test_create_run_rejects_mismatched_strategy_connection_or_environment_atomically(
    repository: ExecutionRepository,
    database: Database,
    strategy_ids: tuple[int, int],
) -> None:
    strategy_id, connection_id = strategy_ids
    with database.session() as session:
        other = ApiConnection(
            name="repository-live",
            environment="live",
            api_key_masked="LIVE",
            api_key_encrypted="encrypted",
            api_secret_encrypted="encrypted",
        )
        session.add(other)
        session.commit()
        other_id = other.id

    for supplied_connection, environment in (
        (other_id, "live"),
        (connection_id, "live"),
        (999999, "testnet"),
    ):
        with pytest.raises((RepositoryNotFound, StateConflict)):
            repository.create_run(
                strategy_id,
                supplied_connection,
                environment,
                {},
                source_namespace="testnet.gate.account.usdt",
            )

    with database.session() as session:
        assert session.scalar(select(StrategyRun).where(StrategyRun.strategy_id == strategy_id)) is None


@pytest.mark.parametrize(
    "source_namespace",
    ["", "bad namespace", "中", "a" * 81, "testnet/gate"],
)
def test_create_run_rejects_untrusted_source_namespace(
    repository: ExecutionRepository,
    strategy_ids: tuple[int, int],
    source_namespace: str,
) -> None:
    with pytest.raises(RepositoryValidationError):
        repository.create_run(
            *strategy_ids,
            "testnet",
            {},
            source_namespace=source_namespace,
        )


@pytest.mark.parametrize(
    "snapshot",
    [
        {1: "non-string key"},
        {"decimal": Decimal("1")},
        {"nan": float("nan")},
        {"infinity": float("inf")},
        {"bytes": b"secret"},
        {"set": {1}},
        {"surrogate": "\ud800"},
        {"huge_integer": 10**100_000},
    ],
)
def test_json_payloads_fail_closed_on_ambiguous_or_nonfinite_types(
    repository: ExecutionRepository,
    strategy_ids: tuple[int, int],
    snapshot: object,
) -> None:
    with pytest.raises(RepositoryValidationError):
        repository.create_run(
            *strategy_ids,
            "testnet",
            snapshot,
            source_namespace="testnet.gate.account.usdt",
        )


def test_json_payloads_have_depth_and_size_limits(
    repository: ExecutionRepository,
    strategy_ids: tuple[int, int],
) -> None:
    nested: object = "leaf"
    for _ in range(40):
        nested = {"x": nested}
    with pytest.raises(RepositoryValidationError, match="depth"):
        repository.create_run(
            *strategy_ids,
            "testnet",
            nested,
            source_namespace="testnet.gate.account.usdt",
        )
    with pytest.raises(RepositoryValidationError, match="size"):
        repository.create_run(
            *strategy_ids,
            "testnet",
            {"blob": "x" * 70_000},
            source_namespace="testnet.gate.account.usdt",
        )


def test_run_snapshot_and_intent_payload_must_be_json_objects(
    repository: ExecutionRepository,
    strategy_ids: tuple[int, int],
    strategy_run: StrategyRun,
) -> None:
    with pytest.raises(RepositoryValidationError):
        repository.create_run(
            *strategy_ids,
            "testnet",
            ["not", "an", "object"],
            source_namespace="testnet.gate.account.usdt",
        )
    with pytest.raises(RepositoryValidationError):
        repository.prepare_intent(
            strategy_run.id, "long", "create_initial", "scalar-payload", "1"
        )


def test_create_side_cycle_is_idempotent_for_natural_key_and_validates_input(
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
) -> None:
    first = repository.create_side_cycle(strategy_run.id, "short", 2)
    second = repository.create_side_cycle(strategy_run.id, "short", 2)
    assert first.id == second.id
    assert first.run_id == strategy_run.id
    with pytest.raises(RepositoryValidationError):
        repository.create_side_cycle(strategy_run.id, "both", 1)
    with pytest.raises(RepositoryValidationError):
        repository.create_side_cycle(strategy_run.id, "long", True)
    with pytest.raises(RepositoryValidationError):
        repository.create_side_cycle(strategy_run.id, "long", 2**63)
    with pytest.raises(RepositoryNotFound):
        repository.create_side_cycle(999999, "long", 1)


def test_prepare_intent_is_idempotent_only_for_identical_canonical_content(
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
) -> None:
    first = repository.prepare_intent(
        strategy_run.id,
        "long",
        "create_initial",
        "run-1-long-initial-1",
        {"z": 2, "quantity": "2"},
    )
    second = repository.prepare_intent(
        strategy_run.id,
        "long",
        "create_initial",
        "run-1-long-initial-1",
        {"quantity": "2", "z": 2},
    )
    assert first.id == second.id
    assert first.payload_json == '{"quantity":"2","z":2}'

    for changed in (
        (strategy_run.id, "short", "create_initial", {"quantity": "2", "z": 2}),
        (strategy_run.id, "long", "replace_initial", {"quantity": "2", "z": 2}),
        (strategy_run.id, "long", "create_initial", {"quantity": "3", "z": 2}),
    ):
        with pytest.raises(IdempotencyConflict):
            repository.prepare_intent(
                changed[0], changed[1], changed[2], "run-1-long-initial-1", changed[3]
            )


def test_prepare_intent_concurrent_same_key_creates_one_row(
    database: Database,
    strategy_run: StrategyRun,
    frozen_clock: ManualClock,
) -> None:
    barrier = threading.Barrier(2)

    def prepare() -> int:
        barrier.wait()
        repo = ExecutionRepository(database, clock=frozen_clock)
        return repo.prepare_intent(
            strategy_run.id, "long", "create_initial", "concurrent-intent", {"quantity": "1"}
        ).id

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(lambda _: prepare(), range(2)))
    assert ids[0] == ids[1]
    with database.session() as session:
        assert len(session.scalars(select(ExecutionIntent)).all()) == 1


def test_prepare_intent_reserves_internal_repository_keyspace(
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
) -> None:
    with pytest.raises(RepositoryValidationError, match="reserved"):
        repository.prepare_intent(
            strategy_run.id,
            "long",
            "create_initial",
            "repo-exit:attacker-controlled",
            {},
        )


def test_mark_intent_submitted_is_idempotent_and_conflicts_on_rebinding(
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
) -> None:
    intent = repository.prepare_intent(
        strategy_run.id, "long", "create_initial", "submit-intent", {"quantity": "1"}
    )
    intent = repository.transition_intent(
        intent.id, "dispatching", expected_version=intent.version
    )
    submitted = repository.mark_intent_submitted(intent.id, "123456")
    repeated = repository.mark_intent_submitted(intent.id, "123456")
    assert submitted.status == repeated.status == "submitted"
    assert repeated.gate_order_id == "123456"
    with pytest.raises(IdempotencyConflict):
        repository.mark_intent_submitted(intent.id, "654321")

    with pytest.raises(RepositoryNotFound):
        repository.mark_intent_submitted(999999, "1")
    with pytest.raises(RepositoryValidationError):
        repository.mark_intent_submitted(intent.id, "")
    with pytest.raises(RepositoryValidationError):
        repository.mark_intent_submitted(intent.id, "bad\x00id")


def test_mark_intent_submitted_rejects_failed_state(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
) -> None:
    intent = repository.prepare_intent(
        strategy_run.id, "long", "create_initial", "failed-intent", {}
    )
    with database.session() as session:
        stored = session.get(ExecutionIntent, intent.id)
        stored.status = "failed"
        session.commit()
    with pytest.raises(StateConflict):
        repository.mark_intent_submitted(intent.id, "123")


def test_record_fill_is_idempotent_and_updates_order_and_batch_atomically(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    frozen_clock: ManualClock,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-fill-one")
    first = repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("-0.01"),
        occurred_at=FILL_OCCURRED_AT,
    )
    second = repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("-0.01"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert first.id == second.id
    assert first.source_namespace == strategy_run.source_namespace
    assert first.occurred_at == FILL_OCCURRED_AT
    batch = repository.batch_for_order(order.id)
    assert batch.original_quantity == batch.remaining_quantity == Decimal("1")
    assert batch.average_price == Decimal("100")
    assert batch.sequence_no == 1
    with database.session() as session:
        stored_order = session.get(ManagedOrder, order.id)
        assert stored_order.filled_quantity == Decimal("1")
        assert stored_order.average_fill_price == Decimal("100")
        assert stored_order.status == "partially_filled"
        assert len(session.scalars(select(ExecutionFill)).all()) == 1


@pytest.mark.parametrize(
    "kind",
    [
        "create_ordinary",
        "cancel_ordinary",
        "create_price_triggered",
        "cancel_price_triggered",
    ],
)
def test_generic_intent_api_rejects_specialized_execution_kinds(
    repository: ExecutionRepository,
    strategy_run: StrategyRun,
    kind: str,
) -> None:
    with pytest.raises(RepositoryValidationError, match="atomic preparation API"):
        repository.prepare_intent(
            strategy_run.id,
            "long",
            kind,
            f"generic-bypass-{kind}",
            {},
        )


@pytest.mark.parametrize("terminal_status", ["canceled", "filled"])
def test_record_fill_accepts_late_historical_fills_without_reopening_terminal_order(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    terminal_status: str,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag=f"t-late-{terminal_status}",
        quantity="2",
        status=terminal_status,
        terminal_fill_quantity="2",
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "901",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("-0.01"),
        occurred_at=FILL_OCCURRED_AT,
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "902",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("102"),
        fee=Decimal("-0.01"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=1),
    )
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.status == terminal_status
        assert stored.filled_quantity == Decimal("2")
        assert stored.average_fill_price == Decimal("101")
    assert repository.batch_for_order(order.id).original_quantity == Decimal("2")


def test_record_fill_rejects_failed_terminal_order(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-late-failed",
        status="failed",
    )
    with pytest.raises(StateConflict, match="state machine"):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "903",
            layer_no=0,
            quantity=Decimal("1"),
            price=Decimal("100"),
            fee=Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )


def test_record_fill_requires_actual_aware_occurrence_time_and_binds_it_to_idempotency(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-fill-time")
    with pytest.raises(TypeError):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
        )
    with pytest.raises(RepositoryValidationError):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=datetime(2026, 8, 8),
        )
    actual = datetime(
        2026, 8, 8, 8, 0, 0, 123456, tzinfo=timezone(timedelta(hours=8))
    )
    fill = repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=actual,
    )
    assert fill.occurred_at == datetime(
        2026, 8, 8, 0, 0, 0, 123456, tzinfo=timezone.utc
    )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )


def test_out_of_order_actual_fills_reorder_batches_by_earliest_fill_time(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    received_first = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-later-batch",
        quantity="1",
        purpose="replenishment",
        layer_no=1,
    )
    received_later = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-earlier-batch",
        quantity="2",
        purpose="initial",
        layer_no=0,
    )
    later_time = FILL_OCCURRED_AT + timedelta(seconds=20)
    earlier_time = FILL_OCCURRED_AT + timedelta(seconds=10)
    earliest_same_order = FILL_OCCURRED_AT
    repository.record_fill(
        side_cycle.id,
        received_first.id,
        "1",
        1,
        Decimal("1"),
        Decimal("90"),
        Decimal("0"),
        occurred_at=later_time,
    )
    repository.record_fill(
        side_cycle.id,
        received_later.id,
        "2",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=earlier_time,
    )
    repository.record_fill(
        side_cycle.id,
        received_later.id,
        "3",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=earliest_same_order,
    )
    with database.session() as session:
        batches = session.scalars(
            select(VirtualBatch).order_by(VirtualBatch.sequence_no)
        ).all()
        assert [batch.source_order_id for batch in batches] == [
            received_later.id,
            received_first.id,
        ]
        assert batches[0].opened_at == earliest_same_order
        assert batches[1].opened_at == later_time
        aggregate = select_aggregate_slice(
            tuple(
                VirtualBatchView(
                    id=batch.id,
                    sequence_no=batch.sequence_no,
                    original_quantity=batch.original_quantity,
                    remaining_quantity=batch.remaining_quantity,
                    average_price=batch.average_price,
                )
                for batch in batches
            ),
            BASE_SHARE,
        )
        assert aggregate.base_batch_id == batches[0].id
        assert aggregate.tail_batch_id == batches[1].id


def test_record_fill_has_bounded_per_order_fact_history(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(repository_module, "MAX_FILLS_PER_ORDER", 2)
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-fill-limit",
        quantity="3",
    )
    for trade_id in ("1", "2"):
        repository.record_fill(
            side_cycle.id,
            order.id,
            trade_id,
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with pytest.raises(FillConflict, match="manual recovery"):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "3",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    replay = repository.record_fill(
        side_cycle.id,
        order.id,
        "2",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert replay.gate_trade_id == "2"
    with database.session() as session:
        assert len(session.scalars(select(ExecutionFill)).all()) == 2
        assert session.get(ManagedOrder, order.id).filled_quantity == Decimal("2")


def test_record_fill_second_trade_uses_exact_context_independent_weighted_average(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-fill-two")
    original_context = getcontext().copy()
    try:
        setcontext(Context(prec=4))
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0.01"),
            occurred_at=FILL_OCCURRED_AT,
        )
        repository.record_fill(
            side_cycle.id,
            order.id,
            "2",
            0,
            Decimal("2"),
            Decimal("103"),
            Decimal("0.02"),
            occurred_at=FILL_OCCURRED_AT,
        )
    finally:
        setcontext(original_context)
    batch = repository.batch_for_order(order.id)
    assert batch.original_quantity == batch.remaining_quantity == Decimal("3")
    assert batch.average_price == Decimal("102")


def test_record_fill_rounds_nonterminating_average_to_persistable_scale_half_even(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-fill-round", quantity="3")
    repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("1"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "2",
        0,
        Decimal("2"),
        Decimal("2"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert repository.batch_for_order(order.id).average_price == Decimal("1.666666666666666667")


def test_record_fill_recomputes_average_from_raw_fills_without_rounding_drift(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-no-drift", quantity="6")
    for trade_id, quantity, price in (
        ("1", Decimal("1"), Decimal("1")),
        ("2", Decimal("2"), Decimal("2")),
        ("3", Decimal("3"), Decimal("1")),
    ):
        repository.record_fill(
            side_cycle.id,
            order.id,
            trade_id,
            0,
            quantity,
            price,
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    assert repository.batch_for_order(order.id).average_price == Decimal("1.333333333333333333")


@pytest.mark.parametrize(
    "changed",
    [
        {"quantity": Decimal("1.1")},
        {"price": Decimal("101")},
        {"fee": Decimal("0.02")},
        {"layer_no": 1},
        {"occurred_at": FILL_OCCURRED_AT + timedelta(microseconds=1)},
    ],
)
def test_record_fill_same_namespace_trade_conflict_never_mutates_state(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    changed: dict[str, object],
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-fill-conflict")
    original = {
        "layer_no": 0,
        "quantity": Decimal("1"),
        "price": Decimal("100"),
        "fee": Decimal("0.01"),
        "occurred_at": FILL_OCCURRED_AT,
    }
    repository.record_fill(side_cycle.id, order.id, "1", **original)
    with pytest.raises(FillConflict):
        repository.record_fill(side_cycle.id, order.id, "1", **(original | changed))
    assert repository.batch_for_order(order.id).original_quantity == Decimal("1")


def test_record_fill_namespace_isolation_allows_same_trade_id(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    strategy_ids: tuple[int, int],
) -> None:
    first_order = _order(database, strategy_run, side_cycle, client_tag="t-repo-namespace-one")
    repository.record_fill(
        side_cycle.id,
        first_order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    second_run = repository.create_run(
        *strategy_ids,
        "testnet",
        {},
        source_namespace="testnet.gate.account-2.usdt",
    )
    second_cycle = repository.create_side_cycle(second_run.id, "long", 1)
    second_order = _order(database, second_run, second_cycle, client_tag="t-repo-namespace-two")
    second_fill = repository.record_fill(
        second_cycle.id,
        second_order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert second_fill.source_namespace == second_run.source_namespace


@pytest.mark.parametrize("trade_id", ["0", "01", "-1", "+1", "1.0", "x", "9223372036854775808", ""])
def test_record_fill_requires_canonical_positive_int64_trade_id(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    trade_id: str,
) -> None:
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-bad-trade")
    with pytest.raises(RepositoryValidationError):
        repository.record_fill(
            side_cycle.id,
            order.id,
            trade_id,
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )


def test_record_fill_rejects_cross_cycle_order_and_overfill_without_partial_writes(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    short_cycle = repository.create_side_cycle(strategy_run.id, "short", 1)
    order = _order(database, strategy_run, side_cycle, client_tag="t-repo-cross-cycle", quantity="1")
    with pytest.raises(StateConflict):
        repository.record_fill(
            short_cycle.id,
            order.id,
            "1",
            0,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "2",
            0,
            Decimal("2"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with database.session() as session:
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(VirtualBatch)) is None
        assert session.get(ManagedOrder, order.id).filled_quantity == Decimal("0")


def test_record_fill_requires_initial_or_replenishment_layer_to_match_order(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    initial = _order(database, strategy_run, side_cycle, client_tag="t-repo-layer-initial")
    replenishment = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-layer-replenish",
        purpose="replenishment",
        layer_no=2,
    )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            initial.id,
            "1",
            1,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            replenishment.id,
            "2",
            1,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )


def test_record_fill_binds_null_reduce_only_layer_and_replays_same_trade(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-null-tp-layer",
        quantity="2",
        purpose="take_profit",
        reduce_only=True,
        layer_no=None,
    )
    first = repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    replayed = repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert replayed.id == first.id
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.layer_no == 0
        assert stored.filled_quantity == Decimal("1")
        assert session.scalar(select(VirtualBatch)) is None


def test_capless_legacy_terminal_replays_existing_trade_but_rolls_back_new_fill_batch(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    legacy = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-capless-legacy",
        quantity="3",
    )
    first = repository.record_fill(
        side_cycle.id,
        legacy.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    with database.engine.begin() as connection:
        connection.exec_driver_sql("PRAGMA ignore_check_constraints=ON")
        connection.exec_driver_sql(
            "UPDATE managed_orders SET status='canceled', "
            "terminal_fill_quantity=NULL WHERE id=?",
            (legacy.id,),
        )
        connection.exec_driver_sql("PRAGMA ignore_check_constraints=OFF")

    replay = repository.record_fill(
        side_cycle.id,
        legacy.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    assert replay.id == first.id

    healthy = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-batch-rollback",
        quantity="3",
        purpose="replenishment",
        layer_no=1,
    )
    complete_through = FILL_OCCURRED_AT + timedelta(seconds=2)
    with pytest.raises(FillConflict, match="missing terminal fill quantity"):
        repository.ingest_fill_batch(
            strategy_run.source_namespace,
            "usdt",
            [
                {
                    "side_cycle_id": side_cycle.id,
                    "managed_order_id": healthy.id,
                    "gate_trade_id": "2",
                    "layer_no": 1,
                    "quantity": Decimal("1"),
                    "price": Decimal("99"),
                    "fee": Decimal("0"),
                    "occurred_at": FILL_OCCURRED_AT + timedelta(seconds=1),
                },
                {
                    "side_cycle_id": side_cycle.id,
                    "managed_order_id": legacy.id,
                    "gate_trade_id": "3",
                    "layer_no": 0,
                    "quantity": Decimal("1"),
                    "price": Decimal("98"),
                    "fee": Decimal("0"),
                    "occurred_at": complete_through,
                },
            ],
            complete_through=complete_through,
            overlap_window_version=1,
        )

    with database.session() as session:
        stored_legacy = session.get(ManagedOrder, legacy.id)
        stored_healthy = session.get(ManagedOrder, healthy.id)
        assert (stored_legacy.status, stored_legacy.filled_quantity) == (
            "canceled",
            Decimal("1"),
        )
        assert stored_legacy.terminal_fill_quantity is None
        assert stored_healthy.filled_quantity == Decimal("0")
        assert [
            fill.gate_trade_id
            for fill in session.scalars(
                select(ExecutionFill).order_by(ExecutionFill.id)
            ).all()
        ] == ["1"]
        assert session.scalar(select(FillWatermark)) is None
        assert session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == healthy.id)
        ) is None


def test_record_fill_binds_null_replenishment_layer_and_rejects_later_layer_atomically(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-null-replenish",
        quantity="3",
        purpose="replenishment",
        layer_no=None,
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        2,
        Decimal("1"),
        Decimal("98"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "2",
            3,
            Decimal("1"),
            Decimal("97"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        batch = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == order.id)
        )
        assert stored.layer_no == 2
        assert stored.filled_quantity == Decimal("1")
        assert batch.layer_no == 2
        assert batch.original_quantity == batch.remaining_quantity == Decimal("1")
        assert len(session.scalars(select(ExecutionFill)).all()) == 1


def test_record_fill_same_trade_with_different_layer_conflicts_after_null_binding(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-trade-layer-proof",
        purpose="replenishment",
        layer_no=None,
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "1",
        4,
        Decimal("1"),
        Decimal("96"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            5,
            Decimal("1"),
            Decimal("96"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    assert repository.batch_for_order(order.id).layer_no == 4


def test_record_fill_initial_null_layer_rejects_nonzero_without_binding(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-null-initial",
        purpose="initial",
        layer_no=None,
    )
    with pytest.raises(FillConflict):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1",
            1,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.layer_no is None
        assert stored.filled_quantity == Decimal("0")
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(VirtualBatch)) is None


def test_record_fill_rejects_reduce_only_role_mismatch_before_ledger_mutation(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    malformed_tp = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-bad-tp-role",
        purpose="take_profit",
        reduce_only=False,
    )
    malformed_entry = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-bad-entry-role",
        purpose="initial",
        reduce_only=True,
    )
    for order, trade_id in ((malformed_tp, "1"), (malformed_entry, "2")):
        with pytest.raises(StateConflict):
            repository.record_fill(
                side_cycle.id,
                order.id,
                trade_id,
                0,
                Decimal("1"),
                Decimal("100"),
                Decimal("0"),
                occurred_at=FILL_OCCURRED_AT,
            )
    with database.session() as session:
        assert session.scalar(select(ExecutionFill)) is None
        assert session.scalar(select(VirtualBatch)) is None


def test_batch_sequence_is_deterministic_per_cycle(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    first = _order(database, strategy_run, side_cycle, client_tag="t-repo-sequence-one", quantity="1")
    second = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-sequence-two",
        quantity="1",
        purpose="replenishment",
        layer_no=1,
    )
    repository.record_fill(
        side_cycle.id,
        first.id,
        "1",
        0,
        Decimal("1"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    repository.record_fill(
        side_cycle.id,
        second.id,
        "2",
        1,
        Decimal("1"),
        Decimal("98"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=1),
    )
    assert repository.batch_for_order(first.id).sequence_no == 1
    assert repository.batch_for_order(second.id).sequence_no == 2


def test_record_fill_allows_new_batch_after_depleted_history_exceeds_active_limit(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    _seed_virtual_batch_history(
        database,
        strategy_run,
        side_cycle,
        total_count=31,
        active_count=3,
    )
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-history-single-new",
        quantity="1",
        purpose="replenishment",
        layer_no=9,
    )

    repository.record_fill(
        side_cycle.id,
        order.id,
        "1001",
        9,
        Decimal("1"),
        Decimal("99"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=32),
    )

    with database.session() as session:
        batches = list(
            session.scalars(
                select(VirtualBatch)
                .where(VirtualBatch.side_cycle_id == side_cycle.id)
                .order_by(VirtualBatch.sequence_no)
            ).all()
        )
        assert len(batches) == 32
        assert sum(batch.remaining_quantity > 0 for batch in batches) == 4
        assert batches[-1].source_order_id == order.id
        assert batches[-1].sequence_no == 32


def test_ingest_fill_batch_allows_new_batch_after_depleted_history_exceeds_active_limit(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    _seed_virtual_batch_history(
        database,
        strategy_run,
        side_cycle,
        total_count=31,
        active_count=3,
    )
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-history-batch-new",
        quantity="1",
        purpose="replenishment",
        layer_no=9,
    )
    occurred_at = FILL_OCCURRED_AT + timedelta(seconds=32)

    accepted, _watermark = repository.ingest_fill_batch(
        strategy_run.source_namespace,
        "usdt",
        [
            {
                "side_cycle_id": side_cycle.id,
                "managed_order_id": order.id,
                "gate_trade_id": "1002",
                "layer_no": 9,
                "quantity": Decimal("1"),
                "price": Decimal("99"),
                "fee": Decimal("0"),
                "occurred_at": occurred_at,
            }
        ],
        complete_through=occurred_at,
        overlap_window_version=1,
    )

    assert [fill.gate_trade_id for fill in accepted] == ["1002"]
    with database.session() as session:
        batches = list(
            session.scalars(
                select(VirtualBatch).where(
                    VirtualBatch.side_cycle_id == side_cycle.id
                )
            ).all()
        )
        assert len(batches) == 32
        assert sum(batch.remaining_quantity > 0 for batch in batches) == 4


def test_record_fill_rejects_actual_thirty_second_active_batch_atomically(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    _seed_virtual_batch_history(
        database,
        strategy_run,
        side_cycle,
        total_count=31,
        active_count=31,
    )
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-active-limit-new",
        quantity="1",
        purpose="replenishment",
        layer_no=9,
    )

    with pytest.raises(FillConflict, match="virtual batch safety limit"):
        repository.record_fill(
            side_cycle.id,
            order.id,
            "1003",
            9,
            Decimal("1"),
            Decimal("99"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT + timedelta(seconds=32),
        )

    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.status == "open"
        assert stored.filled_quantity == Decimal("0")
        assert session.scalar(
            select(ExecutionFill).where(ExecutionFill.gate_trade_id == "1003")
        ) is None
        assert session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == order.id)
        ) is None


def test_concurrent_first_fills_get_unique_batch_sequences_and_preserve_totals(
    database: Database,
    frozen_clock: ManualClock,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    first = _order(database, strategy_run, side_cycle, client_tag="t-repo-concurrent-one", quantity="1")
    second = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-concurrent-two",
        quantity="1",
        purpose="replenishment",
        layer_no=1,
    )
    barrier = threading.Barrier(2)

    def record(spec: tuple[ManagedOrder, str, int]) -> int:
        order, trade_id, layer = spec
        barrier.wait()
        ExecutionRepository(database, clock=frozen_clock).record_fill(
            side_cycle.id,
            order.id,
            trade_id,
            layer,
            Decimal("1"),
            Decimal("100"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT,
        )
        return order.id

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(record, ((first, "1", 0), (second, "2", 1))))
    with database.session() as session:
        batches = session.scalars(
            select(VirtualBatch).order_by(VirtualBatch.sequence_no)
        ).all()
        assert [batch.sequence_no for batch in batches] == [1, 2]
        assert sum(batch.original_quantity for batch in batches) == Decimal("2")


def test_batch_for_order_rejects_missing_batch(repository: ExecutionRepository) -> None:
    with pytest.raises(RepositoryNotFound):
        repository.batch_for_order(999999)


def _seed_exit_ledger(
    repository: ExecutionRepository,
    database: Database,
    run: StrategyRun,
    cycle: SideCycle,
    *,
    initial_exit_fill: Decimal | None = Decimal("2.5"),
) -> tuple[ManagedOrder, ManagedOrder, ManagedOrder]:
    base = _order(database, run, cycle, client_tag="t-repo-exit-base", quantity="10")
    tail = _order(
        database,
        run,
        cycle,
        client_tag="t-repo-exit-tail",
        quantity="2",
        purpose="replenishment",
        layer_no=1,
    )
    repository.record_fill(
        cycle.id,
        base.id,
        "1",
        0,
        Decimal("10"),
        Decimal("100"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    repository.record_fill(
        cycle.id,
        tail.id,
        "2",
        1,
        Decimal("2"),
        Decimal("90"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=1),
    )
    take_profit = _order(
        database,
        run,
        cycle,
        client_tag="t-repo-exit-tp",
        quantity="3",
        purpose="take_profit",
        reduce_only=True,
        layer_no=0,
        status="open",
    )
    if initial_exit_fill is not None:
        repository.record_fill(
            cycle.id,
            take_profit.id,
            "3",
            0,
            initial_exit_fill,
            Decimal("101"),
            Decimal("0.01"),
            occurred_at=FILL_OCCURRED_AT + timedelta(seconds=2),
        )
    return base, tail, take_profit


def test_allocate_batch_exit_uses_fixed_ten_percent_tail_first_and_conserves(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    base, tail, take_profit = _seed_exit_ledger(repository, database, strategy_run, side_cycle)
    with database.session() as session:
        take_profit_version = session.get(ManagedOrder, take_profit.id).version
    take_profit = repository.bind_managed_order_ids(
        take_profit.id,
        gate_order_id="901",
        expected_version=take_profit_version,
    )
    updated = repository.allocate_batch_exit(
        side_cycle.id, take_profit.id, Decimal("2.5")
    )
    by_id = {batch.source_order_id: batch for batch in updated}
    assert by_id[tail.id].remaining_quantity == Decimal("0")
    assert by_id[base.id].remaining_quantity == Decimal("9.5")
    assert sum((Decimal("10"), Decimal("2"))) - sum(
        batch.remaining_quantity for batch in updated
    ) == Decimal("2.5")
    replayed = repository.allocate_batch_exit(
        side_cycle.id, take_profit.id, Decimal("2.5")
    )
    assert {
        batch.source_order_id: batch.remaining_quantity for batch in replayed
    } == {
        tail.id: Decimal("0"),
        base.id: Decimal("9.5"),
    }
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.kind == "allocate_batch_exit"
            )
        )
        assert receipt.gate_order_id == "901"
        assert receipt.gate_order_id_format_version == 1
    with pytest.raises(AllocationConflict):
        repository.allocate_batch_exit(
            side_cycle.id, take_profit.id, Decimal("2.6")
        )


def test_allocate_batch_exit_rejects_non_tp_wrong_cycle_and_oversize_atomically(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    base, tail, take_profit = _seed_exit_ledger(repository, database, strategy_run, side_cycle)
    non_tp = _order(database, strategy_run, side_cycle, client_tag="t-repo-not-tp", quantity="1")
    short_cycle = repository.create_side_cycle(strategy_run.id, "short", 1)
    for order_id, cycle_id, quantity in (
        (non_tp.id, side_cycle.id, Decimal("1")),
        (take_profit.id, short_cycle.id, Decimal("1")),
        (take_profit.id, side_cycle.id, Decimal("2.4")),
        (take_profit.id, side_cycle.id, Decimal("3.000000000000000001")),
    ):
        with pytest.raises((AllocationConflict, StateConflict)):
            repository.allocate_batch_exit(cycle_id, order_id, quantity)
    assert repository.batch_for_order(base.id).remaining_quantity == Decimal("10")
    assert repository.batch_for_order(tail.id).remaining_quantity == Decimal("2")


def test_allocate_batch_exit_supports_cumulative_partials_without_switching_tail(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    base, tail, take_profit = _seed_exit_ledger(
        repository,
        database,
        strategy_run,
        side_cycle,
        initial_exit_fill=None,
    )
    cumulative_steps = (
        ("3", Decimal("1"), Decimal("1"), Decimal("10"), Decimal("1")),
        ("4", Decimal("1.5"), Decimal("2.5"), Decimal("9.5"), Decimal("0")),
        ("5", Decimal("0.5"), Decimal("3"), Decimal("9"), Decimal("0")),
    )
    for index, (trade_id, increment, cumulative, base_remaining, tail_remaining) in enumerate(
        cumulative_steps,
        start=2,
    ):
        repository.record_fill(
            side_cycle.id,
            take_profit.id,
            trade_id,
            0,
            increment,
            Decimal("101"),
            Decimal("0"),
            occurred_at=FILL_OCCURRED_AT + timedelta(seconds=index),
        )
        updated = repository.allocate_batch_exit(
            side_cycle.id, take_profit.id, cumulative
        )
        replayed = repository.allocate_batch_exit(
            side_cycle.id, take_profit.id, cumulative
        )
        for result in (updated, replayed):
            by_order = {batch.source_order_id: batch for batch in result}
            assert by_order[base.id].remaining_quantity == base_remaining
            assert by_order[tail.id].remaining_quantity == tail_remaining

    with pytest.raises(AllocationConflict):
        repository.allocate_batch_exit(
            side_cycle.id, take_profit.id, Decimal("2.5")
        )
    with database.session() as session:
        receipt = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.idempotency_key.like("repo-exit:%")
            )
        )
        payload = json.loads(receipt.payload_json)
        assert payload["base_batch_id"] == repository.batch_for_order(base.id).id
        assert payload["tail_batch_id"] == repository.batch_for_order(tail.id).id
        assert payload["base_authorized_quantity"] == "1"
        assert payload["tail_authorized_quantity"] == "2"
        assert payload["requested_quantity"] == "3"
        assert payload["allocated_quantity"] == "3"


def test_ordinary_lifecycle_snapshot_persists_partial_then_terminal_cumulative_cap(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    order = _order(
        database,
        strategy_run,
        side_cycle,
        client_tag="t-repo-real-ioc-lifecycle",
        quantity="10",
        purpose="take_profit",
        reduce_only=True,
        status="open",
    )
    order = repository.bind_managed_order_ids(
        order.id,
        gate_order_id="9901",
        expected_version=order.version,
    )
    with database.session() as session:
        session.add(
            ExecutionIntent(
                run_id=strategy_run.id,
                managed_order_id=order.id,
                side=order.side,
                kind="create_ordinary",
                idempotency_key="real-ioc-lifecycle-create",
                payload_json=json.dumps(
                    {
                        "managed_order_id": order.id,
                        "order_kind": "ordinary",
                    },
                    separators=(",", ":"),
                    sort_keys=True,
                ),
                status="submitted",
                gate_order_id="9901",
                gate_order_id_format_version=1,
            )
        )
        session.commit()

    partial = repository.apply_ordinary_order_lifecycle_snapshot(
        order.id,
        expected_version=order.version,
        gate_order_id="9901",
        order_status="partially_filled",
        cumulative_filled_quantity=Decimal("3"),
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "99001",
        0,
        Decimal("3"),
        Decimal("103"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT,
    )
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.status == "partially_filled"
        assert stored.terminal_fill_quantity is None
        assert stored.filled_quantity == Decimal("3")
        assert stored.average_fill_price == Decimal("103")
        partial_version = stored.version

    terminal = repository.apply_ordinary_order_lifecycle_snapshot(
        order.id,
        expected_version=partial_version,
        gate_order_id="9901",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("5"),
    )
    repository.record_fill(
        side_cycle.id,
        order.id,
        "99002",
        0,
        Decimal("2"),
        Decimal("105.5"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=1),
    )
    with database.session() as session:
        terminal_fill_version = session.get(ManagedOrder, order.id).version
    replay = repository.apply_ordinary_order_lifecycle_snapshot(
        order.id,
        expected_version=terminal_fill_version,
        gate_order_id="9901",
        order_status="canceled",
        cumulative_filled_quantity=Decimal("5"),
    )

    assert partial.status == "partially_filled"
    assert terminal.status == "canceled"
    assert terminal.terminal_fill_quantity == Decimal("5")
    assert replay.version == terminal_fill_version
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        intent = session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.managed_order_id == order.id,
                ExecutionIntent.kind == "create_ordinary",
            )
        )
        assert stored.status == "canceled"
        assert stored.terminal_fill_quantity == Decimal("5")
        assert stored.filled_quantity == Decimal("5")
        assert stored.average_fill_price == Decimal("104")
        assert intent.status == "confirmed"


def test_allocate_batch_exit_detects_external_slice_change_and_rolls_back_delta(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
) -> None:
    base, tail, take_profit = _seed_exit_ledger(
        repository,
        database,
        strategy_run,
        side_cycle,
        initial_exit_fill=None,
    )
    repository.record_fill(
        side_cycle.id,
        take_profit.id,
        "3",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=2),
    )
    repository.allocate_batch_exit(side_cycle.id, take_profit.id, Decimal("1"))
    repository.record_fill(
        side_cycle.id,
        take_profit.id,
        "4",
        0,
        Decimal("1"),
        Decimal("101"),
        Decimal("0"),
        occurred_at=FILL_OCCURRED_AT + timedelta(seconds=3),
    )
    with database.session() as session:
        stored_tail = session.scalar(
            select(VirtualBatch).where(VirtualBatch.source_order_id == tail.id)
        )
        stored_tail.remaining_quantity = Decimal("0.5")
        session.commit()
    with pytest.raises(AllocationConflict, match="changed"):
        repository.allocate_batch_exit(side_cycle.id, take_profit.id, Decimal("2"))
    assert repository.batch_for_order(base.id).remaining_quantity == Decimal("10")
    assert repository.batch_for_order(tail.id).remaining_quantity == Decimal("0.5")


def test_allocate_batch_exit_failure_rolls_back_batches_and_internal_receipt(
    repository: ExecutionRepository,
    database: Database,
    strategy_run: StrategyRun,
    side_cycle: SideCycle,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base, tail, take_profit = _seed_exit_ledger(
        repository, database, strategy_run, side_cycle
    )

    def fail_after_mutation(_session, _values):
        raise RuntimeError("injected failure")

    monkeypatch.setattr(repository, "_detach_many", fail_after_mutation)
    with pytest.raises(RuntimeError, match="injected"):
        repository.allocate_batch_exit(
            side_cycle.id, take_profit.id, Decimal("2.5")
        )
    assert repository.batch_for_order(base.id).remaining_quantity == Decimal("10")
    assert repository.batch_for_order(tail.id).remaining_quantity == Decimal("2")
    with database.session() as session:
        assert session.scalar(
            select(ExecutionIntent).where(
                ExecutionIntent.idempotency_key.like("repo-exit:%")
            )
        ) is None


@pytest.mark.parametrize(
    "method,args",
    [
        ("acquire_lease", ("", "holder", 10)),
        ("acquire_lease", ("execution", "", 10)),
        ("acquire_lease", ("execution", "holder", 0)),
        ("acquire_lease", ("execution", "holder", True)),
        ("acquire_lease", ("execution", "holder", 86401)),
        ("acquire_lease", ("bad name", "holder", 10)),
        ("acquire_lease", ("execution", "bad\x00holder", 10)),
    ],
)
def test_lease_inputs_are_bounded(
    repository: ExecutionRepository,
    method: str,
    args: tuple[object, ...],
) -> None:
    with pytest.raises(RepositoryValidationError):
        getattr(repository, method)(*args)


def test_acquire_lease_insert_same_holder_renew_expiry_takeover_and_release(
    repository: ExecutionRepository,
    database: Database,
    frozen_clock: ManualClock,
) -> None:
    assert repository.acquire_lease("execution", "worker-a", 10)
    assert repository.acquire_lease("execution", "worker-a", 20)
    assert not repository.acquire_lease("execution", "worker-b", 10)
    frozen_clock.advance(seconds=20)
    assert repository.acquire_lease("execution", "worker-b", 10)
    assert not repository.release_lease("execution", "worker-a")
    assert repository.release_lease("execution", "worker-b")
    assert not repository.release_lease("execution", "worker-b")
    with database.session() as session:
        assert session.get(WorkerLease, "execution") is None


def test_renew_requires_same_unexpired_holder(
    repository: ExecutionRepository,
    frozen_clock: ManualClock,
) -> None:
    assert repository.acquire_lease("execution", "worker-a", 10)
    assert not repository.renew_lease("execution", "worker-b", 10)
    assert repository.renew_lease("execution", "worker-a", 20)
    frozen_clock.advance(seconds=21)
    assert not repository.renew_lease("execution", "worker-a", 10)
    assert repository.acquire_lease("execution", "worker-b", 10)


def test_acquire_samples_clock_only_after_immediate_transaction_lock(
    repository: ExecutionRepository,
    database: Database,
    frozen_clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_transaction = repository._transaction

    @contextmanager
    def delayed_transaction(*, immediate: bool = True):
        with original_transaction(immediate=immediate) as session:
            frozen_clock.advance(seconds=20)
            yield session

    monkeypatch.setattr(repository, "_transaction", delayed_transaction)
    assert repository.acquire_lease("execution", "worker-a", 10)
    with database.session() as session:
        lease = session.get(WorkerLease, "execution")
        assert lease.heartbeat_at == frozen_clock.value
        assert lease.expires_at == frozen_clock.value + timedelta(seconds=10)


def test_renew_does_not_return_success_after_lock_wait_outlives_lease(
    repository: ExecutionRepository,
    database: Database,
    frozen_clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert repository.acquire_lease("execution", "worker-a", 10)
    original_transaction = repository._transaction

    @contextmanager
    def delayed_transaction(*, immediate: bool = True):
        with original_transaction(immediate=immediate) as session:
            frozen_clock.advance(seconds=11)
            yield session

    monkeypatch.setattr(repository, "_transaction", delayed_transaction)
    assert not repository.renew_lease("execution", "worker-a", 10)
    with database.session() as session:
        lease = session.get(WorkerLease, "execution")
        assert lease.expires_at < frozen_clock.value


def test_lease_clock_must_be_aware_utc(database: Database) -> None:
    naive = ExecutionRepository(database, clock=lambda: datetime(2026, 1, 1))
    with pytest.raises(RepositoryValidationError):
        naive.acquire_lease("execution", "worker", 10)
    offset = ExecutionRepository(
        database,
        clock=lambda: datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=8))),
    )
    assert offset.acquire_lease("execution", "worker", 10)
    with database.session() as session:
        lease = session.get(WorkerLease, "execution")
        assert lease.heartbeat_at == datetime(2025, 12, 31, 16, tzinfo=timezone.utc)


def test_two_repositories_cannot_acquire_same_unexpired_lease_concurrently(
    database: Database,
    frozen_clock: ManualClock,
) -> None:
    barrier = threading.Barrier(2)

    def acquire(holder: str) -> bool:
        barrier.wait()
        return ExecutionRepository(database, clock=frozen_clock).acquire_lease(
            "execution", holder, 10
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, ("worker-a", "worker-b")))
    assert sorted(results) == [False, True]
    with database.session() as session:
        leases = session.scalars(select(WorkerLease)).all()
        assert len(leases) == 1
        assert leases[0].holder_id in {"worker-a", "worker-b"}


def test_transaction_begin_failure_is_stable_and_closes_connection(
    database: Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BrokenConnection:
        def __init__(self) -> None:
            self.info: dict[str, object] = {}
            self.dialect = type("Dialect", (), {"name": "sqlite"})()
            self.closed = False

        def begin(self) -> None:
            raise OperationalError("BEGIN IMMEDIATE", {}, RuntimeError("locked"))

        def close(self) -> None:
            self.closed = True

    broken = BrokenConnection()
    monkeypatch.setattr(database.engine, "connect", lambda: broken)
    with pytest.raises(ExecutionRepositoryError, match="database operation"):
        ExecutionRepository(database).batch_for_order(1)
    assert broken.closed
