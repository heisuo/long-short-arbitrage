import asyncio
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import func, select

from app.domain.execution.types import Side
from app.models import PositionAuditSnapshot, StrategyRun
from app.services.gate_trading_client import GateFuturesPosition
from app.services.live_execution_worker import LiveStrategyWorker
from app.services.position_audit import PositionAuditService
from tests.test_execution_live_runtime import _filled_entry, _runtime_fixture


NOW = datetime(2026, 8, 11, 4, 30, tzinfo=timezone.utc)


def _position(
    mode: str,
    size: Decimal,
    entry: Decimal,
    *,
    contract: str = "SOXL_USDT",
) -> GateFuturesPosition:
    return GateFuturesPosition(
        contract=contract,
        mode=mode,
        size=size,
        pos_margin_mode="cross",
        leverage=Decimal("0"),
        cross_leverage_limit=Decimal("20"),
        lever=Decimal("20"),
        entry_price=entry,
        mark_price=Decimal("103"),
        margin=Decimal("15"),
        unrealized_pnl=Decimal("3"),
        liquidation_price=Decimal("60") if mode == "dual_long" else Decimal("160"),
    )


class PositionClient:
    def __init__(
        self,
        *,
        fail: bool = False,
        extra_positions: tuple[GateFuturesPosition, ...] = (),
    ) -> None:
        self.fail = fail
        self.extra_positions = extra_positions
        self.position_reads = 0

    async def list_positions(self, _settle):
        self.position_reads += 1
        if self.fail:
            raise RuntimeError("raw upstream secret must not be persisted")
        return (
            _position("dual_long", Decimal("7"), Decimal("100")),
            _position("dual_short", Decimal("-7"), Decimal("105")),
            *self.extra_positions,
        )


def _worker(database, repository, client):
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._strategy_id = 1
    worker._repository = repository
    worker._client = client
    worker._audit = PositionAuditService(database, clock=lambda: NOW)
    worker._strategy_records = lambda: (
        type("Strategy", (), {"symbol": "SOXL_USDT"})(),
        None,
        (),
        (),
    )
    return worker


def test_position_projection_ignores_non_strategy_contract_position() -> None:
    worker = object.__new__(LiveStrategyWorker)
    worker._strategy_records = lambda: (
        type("Strategy", (), {"symbol": "SOXL_USDT"})(),
        None,
        (),
        (),
    )
    worker._client = PositionClient(
        extra_positions=(
            _position(
                "dual_long",
                Decimal("1"),
                Decimal("64042.7"),
                contract="BTC_USDT",
            ),
        )
    )

    positions = asyncio.run(worker._positions())

    assert positions == {
        Side.LONG: Decimal("7"),
        Side.SHORT: Decimal("7"),
    }


def test_position_audit_ignores_non_strategy_contract_position(tmp_path) -> None:
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=791,
    )
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=792,
    )
    client = PositionClient(
        extra_positions=(
            _position(
                "dual_long",
                Decimal("1"),
                Decimal("64042.7"),
                contract="BTC_USDT",
            ),
        )
    )
    worker = _worker(database, repository, client)

    asyncio.run(
        worker._record_position_event(
            run_id,
            reason="startup_reconcile",
            event_key="startup:run-1:manual-btc-is-out-of-scope",
        )
    )

    with database.session() as session:
        row = session.scalar(select(PositionAuditSnapshot))
    assert row is not None
    assert row.consistency_status == "matched"
    assert row.gate_long_size == Decimal("7")
    assert row.gate_short_size == Decimal("7")


def test_startup_and_fill_events_append_once_per_stable_event_key(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=801,
    )
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=802,
    )
    client = PositionClient()
    worker = _worker(database, repository, client)

    asyncio.run(
        worker._record_position_event(
            run_id,
            reason="startup_reconcile",
            event_key="startup:run-1:recovery-1",
        )
    )
    asyncio.run(worker._process_completed_orders(run_id))
    asyncio.run(worker._process_completed_orders(run_id))

    with database.session() as session:
        rows = list(
            session.scalars(
                select(PositionAuditSnapshot).order_by(PositionAuditSnapshot.id)
            ).all()
        )
    assert [row.reason for row in rows] == [
        "startup_reconcile",
        "initial_fill",
        "initial_fill",
    ]
    assert {row.consistency_status for row in rows} == {"matched"}
    assert client.position_reads == 3


def test_error_event_persists_unavailable_without_raw_upstream_detail(tmp_path):
    database, repository, _namespace, (run_id, _cycles) = _runtime_fixture(tmp_path)
    worker = _worker(database, repository, PositionClient(fail=True))

    asyncio.run(
        worker._record_position_event_before_error(
            run_id,
            event_key="error:run-1:attempt-1",
            safe_error_code="PRICE_RECONCILE_FAILED",
        )
    )

    with database.session() as session:
        row = session.scalar(select(PositionAuditSnapshot))
    assert row is not None
    assert row.consistency_status == "unavailable"
    assert row.safe_error_code == "PRICE_RECONCILE_FAILED"
    assert "secret" not in row.safe_error_code.lower()


def test_matching_position_check_does_not_create_periodic_audit_rows(tmp_path):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["long"],
        side="long",
        layer=0,
        order_id=811,
    )
    _filled_entry(
        database,
        namespace,
        run_id,
        cycles["short"],
        side="short",
        layer=0,
        order_id=812,
    )
    worker = _worker(database, repository, PositionClient())
    worker._sleep = asyncio.sleep

    asyncio.run(worker._assert_position_ledger_match(run_id))

    with database.session() as session:
        assert session.scalar(select(func.count(PositionAuditSnapshot.id))) == 0
