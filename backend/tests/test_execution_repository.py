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
    ExecutionFill,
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
    ExecutionRepository,
    ExecutionRepositoryError,
    FillConflict,
    IdempotencyConflict,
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
