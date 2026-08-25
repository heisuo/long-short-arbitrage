from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import time

import pytest
from sqlalchemy import select

from app.core.database import Database
from app.models import WorkerLease, WorkerRuntimeStatus
from app.services.worker_runtime import (
    WorkerRuntimeConflict,
    WorkerRuntimeRepository,
    WorkerRuntimeValidationError,
)


class ManualClock:
    def __init__(self) -> None:
        self.value = datetime(2026, 8, 10, 1, 2, 3, 456789, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.value

    def advance(self, seconds: int) -> None:
        self.value += timedelta(seconds=seconds)


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def database(tmp_path) -> Database:
    result = Database(f"sqlite:///{tmp_path / 'worker-runtime.db'}")
    result.migrate()
    return result


@pytest.fixture
def repository(database: Database, clock: ManualClock) -> WorkerRuntimeRepository:
    return WorkerRuntimeRepository(database, clock=clock)


def test_runtime_lifecycle_is_singleton_redacted_and_optimistically_versioned(
    repository: WorkerRuntimeRepository,
    database: Database,
    clock: ManualClock,
) -> None:
    initial = repository.ensure_row()
    assert initial.name == "execution-observer"
    assert initial.environment == "testnet"
    assert initial.observer_only is True
    assert initial.phase == "stopped"
    assert initial.version == 1

    claimed = repository.claim_holder("worker-a")
    assert claimed.phase == "starting"
    assert claimed.version == 2
    assert claimed.last_heartbeat_at == clock.value

    reconciling = repository.transition(
        "worker-a",
        "reconciling",
        active_runs=2,
        active_contracts=1,
        rest_failures=0,
    )
    assert reconciling.version == 3
    clock.advance(1)
    repository.heartbeat("worker-a", last_ws_message_at=clock.value)
    observing = repository.transition(
        "worker-a",
        "observing",
        active_runs=2,
        active_contracts=1,
        rest_failures=0,
        last_rest_success_at=clock.value,
    )
    assert observing.phase == "observing"
    assert observing.last_rest_success_at == clock.value

    public = repository.public_status(enabled=True)
    assert public.online is True
    assert public.enabled is True
    assert public.phase == "observing"
    assert public.active_runs == 2
    assert public.active_contracts == 1
    assert not hasattr(public, "holder_id")

    released = repository.release_holder("worker-a")
    assert released.phase == "stopped"
    assert released.holder_id is None
    assert repository.public_status(enabled=True).online is False

    with database.session() as session:
        assert session.scalars(select(WorkerRuntimeStatus)).all() == [
            session.get(WorkerRuntimeStatus, "execution-observer")
        ]


def test_runtime_keeps_latest_ws_receipt_time_when_host_clock_moves_back(
    repository: WorkerRuntimeRepository,
    clock: ManualClock,
) -> None:
    repository.ensure_row()
    repository.claim_holder("worker-a")
    repository.transition("worker-a", "reconciling")
    clock.advance(10)
    latest = clock.value
    repository.heartbeat("worker-a", last_ws_message_at=latest)

    clock.advance(-2)
    heartbeat = repository.heartbeat(
        "worker-a", last_ws_message_at=clock.value
    )

    assert heartbeat.last_heartbeat_at == clock.value
    assert heartbeat.last_ws_message_at == latest


def test_runtime_rejects_invalid_identity_transition_and_holder_mismatch(
    repository: WorkerRuntimeRepository,
) -> None:
    repository.ensure_row()
    for holder in ("", "bad holder", "x" * 121):
        with pytest.raises(WorkerRuntimeValidationError):
            repository.claim_holder(holder)

    repository.claim_holder("worker-a")
    with pytest.raises(WorkerRuntimeConflict):
        repository.claim_holder("worker-b")
    with pytest.raises(WorkerRuntimeConflict):
        repository.heartbeat("worker-b")
    with pytest.raises(WorkerRuntimeValidationError):
        repository.transition("worker-a", "unknown")
    with pytest.raises(WorkerRuntimeConflict):
        repository.transition("worker-a", "observing")
    with pytest.raises(WorkerRuntimeValidationError):
        repository.transition("worker-a", "reconciling", active_runs=-1)
    with pytest.raises(WorkerRuntimeValidationError):
        repository.transition(
            "worker-a", "reconciling", last_rest_success_at=datetime(2026, 8, 10)
        )
    with pytest.raises(WorkerRuntimeValidationError):
        repository.transition("worker-a", "error", error_code="secret value")


def test_runtime_error_holder_can_be_replaced_after_new_global_lease_owner_starts(
    repository: WorkerRuntimeRepository,
) -> None:
    repository.claim_holder("worker-a")
    repository.transition("worker-a", "error", error_code="GROUP_RUNTIME_FAILED")

    with pytest.raises(WorkerRuntimeConflict):
        repository.claim_holder("worker-b")

    claimed = repository.claim_holder("worker-b", allow_error_takeover=True)

    assert claimed.holder_id == "worker-b"
    assert claimed.phase == "starting"
    assert claimed.last_error_code is None


def test_runtime_error_takeover_is_atomically_bound_to_current_global_lease(
    repository: WorkerRuntimeRepository,
    database: Database,
    clock: ManualClock,
) -> None:
    repository.claim_holder("worker-a")
    repository.transition("worker-a", "error", error_code="GROUP_RUNTIME_FAILED")
    with database.session() as session:
        session.add(
            WorkerLease(
                name="execution-observer",
                holder_id="worker-b",
                heartbeat_at=clock.value,
                expires_at=clock.value + timedelta(seconds=10),
            )
        )
        session.commit()

    claimed = repository.claim_holder_for_lease(
        "worker-b",
        lease_name="execution-observer",
        allow_error_takeover=True,
    )

    assert claimed.holder_id == "worker-b"
    assert claimed.phase == "starting"


def test_runtime_error_takeover_rejects_expired_or_foreign_global_lease(
    repository: WorkerRuntimeRepository,
    database: Database,
    clock: ManualClock,
) -> None:
    repository.claim_holder("worker-a")
    repository.transition("worker-a", "error", error_code="GROUP_RUNTIME_FAILED")
    with database.session() as session:
        session.add(
            WorkerLease(
                name="execution-observer",
                holder_id="worker-b",
                heartbeat_at=clock.value,
                expires_at=clock.value + timedelta(seconds=1),
            )
        )
        session.commit()
    clock.advance(2)

    with pytest.raises(WorkerRuntimeConflict, match="lease"):
        repository.claim_holder_for_lease(
            "worker-b",
            lease_name="execution-observer",
            allow_error_takeover=True,
        )

    with database.session() as session:
        runtime = session.get(WorkerRuntimeStatus, "execution-observer")
        assert runtime.holder_id == "worker-a"
        assert runtime.phase == "error"


def test_public_status_fails_closed_when_missing_disabled_or_stale(
    database: Database,
    clock: ManualClock,
) -> None:
    repository = WorkerRuntimeRepository(database, clock=clock)
    missing = repository.public_status(enabled=False)
    assert missing.enabled is False
    assert missing.online is False
    assert missing.phase == "stopped"

    repository.claim_holder("worker-a")
    assert repository.public_status(enabled=False).online is False
    assert repository.public_status(enabled=True, stale_after_seconds=10).online is True
    clock.advance(11)
    assert repository.public_status(enabled=True, stale_after_seconds=10).online is False


def test_public_status_can_identify_an_authorized_live_executor(
    repository: WorkerRuntimeRepository,
) -> None:
    status = repository.public_status(
        enabled=True,
        environment="live",
        observer_only=False,
    )
    assert status.environment == "live"
    assert status.observer_only is False


def test_runtime_write_waits_before_reading_when_another_writer_commits(
    repository: WorkerRuntimeRepository,
    database: Database,
) -> None:
    repository.ensure_row()
    repository.claim_holder("worker-a")

    writer = database.engine.connect()
    writer.info["migration_transaction"] = True
    transaction = writer.begin()
    writer.exec_driver_sql(
        "UPDATE worker_runtime_status SET version = version + 100 WHERE name = ?",
        ("execution-observer",),
    )
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            heartbeat = executor.submit(repository.heartbeat, "worker-a")
            time.sleep(0.1)
            assert heartbeat.done() is False
            transaction.commit()
            result = heartbeat.result(timeout=2)
    finally:
        if transaction.is_active:
            transaction.rollback()
        writer.close()

    assert result.version == 103


@pytest.mark.parametrize(
    "kwargs",
    [
        {"enabled": 1},
        {"enabled": True, "stale_after_seconds": 0},
        {"enabled": True, "stale_after_seconds": 86401},
        {"enabled": True, "environment": "paper"},
        {"enabled": True, "observer_only": 0},
    ],
)
def test_public_status_rejects_ambiguous_options(
    repository: WorkerRuntimeRepository,
    kwargs: dict,
) -> None:
    with pytest.raises(WorkerRuntimeValidationError):
        repository.public_status(**kwargs)
