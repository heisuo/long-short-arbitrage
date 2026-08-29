from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.models import StrategyGroup

from app.services.cross_symbol_executor import (
    CrossSymbolDispatchResult,
    CrossSymbolExecutor,
    CrossSymbolFill,
    CrossSymbolOwnershipError,
    ReconciledCrossSymbolDispatcher,
)
from app.services.group_aggregation_repository import (
    GroupAggregationConflict,
    GroupAggregationRepository,
)
from app.services.live_market_hub import MarketDataUnavailable
from app.services.live_group_runtime import LiveGroupExecutionWorker
from app.services.market_engine_shadow import MarketEngineShadowRuntime
from tests.cross_symbol_fixtures import cross_symbol_context
from tests.test_group_aggregation_repository import plan


class Quote:
    def __init__(self, bid: str, ask: str) -> None:
        self.bid = Decimal(bid)
        self.ask = Decimal(ask)


class Hub:
    def __init__(self) -> None:
        self.fresh = True
        self.quotes = {
            "ETH_USDT": Quote("99", "100"),
            "BTC_USDT": Quote("99", "100"),
        }

    def assert_fresh(self, contracts) -> None:
        if not self.fresh:
            raise MarketDataUnavailable("market quote is stale")
        assert set(contracts) == {"ETH_USDT", "BTC_USDT"}

    def quote(self, contract: str):
        return self.quotes[contract]


class Dispatcher:
    def __init__(self) -> None:
        self.orders = []
        self.results = defaultdict(deque)

    async def submit(self, order):
        self.orders.append(order)
        if self.results[order.role]:
            return self.results[order.role].popleft()
        return CrossSymbolDispatchResult(
            status="terminal",
            gate_order_id=str(len(self.orders)),
            fills=(
                CrossSymbolFill(
                    fill_id=f"fill-{len(self.orders)}",
                    quantity=order.quantity,
                    price=Decimal("99"),
                ),
            ),
        )


def test_terminal_dispatch_requires_exact_recovered_fill_quantity() -> None:
    managed = SimpleNamespace(
        status="filled",
        gate_order_id="11",
        terminal_fill_quantity=Decimal("2"),
        filled_quantity=Decimal("1"),
    )
    fill = SimpleNamespace(
        gate_trade_id="trade-1",
        quantity=Decimal("1"),
        price=Decimal("99"),
    )

    result = ReconciledCrossSymbolDispatcher._terminal_dispatch_result(
        (managed,), (fill,), fallback_gate_order_id="11"
    )

    assert result.status == "unknown"
    assert result.fills == ()


def build(
    tmp_path,
    *,
    owner_contract="ETH_USDT",
    clock=None,
    decision_observer=None,
    decision_completed_observer=None,
):
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    hub = Hub()
    dispatcher = Dispatcher()
    executor = CrossSymbolExecutor(
        database=database,
        repository=repo,
        market_hub=hub,
        owner_symbol_id=ids[f"{owner_contract}:symbol"],
        owner_contract=owner_contract,
        dispatcher=dispatcher,
        **({"clock": clock} if clock is not None else {}),
        **(
            {"decision_observer": decision_observer}
            if decision_observer is not None
            else {}
        ),
        **(
            {"decision_completed_observer": decision_completed_observer}
            if decision_completed_observer is not None
            else {}
        ),
    )
    return database, ids, repo, group, hub, dispatcher, executor


@pytest.mark.asyncio
async def test_eth_source_executor_submits_source_then_target_market_ioc(tmp_path):
    _database, ids, repo, group, _hub, gate, executor = build(tmp_path)

    outcome = await executor.fire(group.id)

    assert outcome == "completed"
    assert [
        (order.contract, order.reduce_only, order.tif, order.price)
        for order in gate.orders
    ] == [
        ("ETH_USDT", True, "ioc", Decimal("0")),
        ("BTC_USDT", True, "ioc", Decimal("0")),
    ]
    assert all(order.owner_symbol == "ETH_USDT" for order in gate.orders)
    assert repo.group(group.id).status == "completed"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")


@pytest.mark.asyncio
async def test_target_rejection_keeps_frozen_group_and_lock_for_recovery(tmp_path):
    _database, ids, repo, group, _hub, gate, executor = build(tmp_path)
    gate.results["target"].append(
        CrossSymbolDispatchResult(status="rejected", gate_order_id=None)
    )

    outcome = await executor.fire(group.id)

    assert outcome == "recovery_required"
    assert repo.group(group.id).status == "draining"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("2")
    assert repo.leg(group.id, "source").filled_quantity == Decimal("2")
    assert repo.leg(group.id, "target").filled_quantity == Decimal("0")


@pytest.mark.asyncio
async def test_partial_terminal_retry_submits_only_remaining_quantity(tmp_path):
    _database, _ids, repo, group, _hub, gate, executor = build(tmp_path)
    gate.results["source"].append(
        CrossSymbolDispatchResult(
            status="terminal",
            gate_order_id="11",
            fills=(CrossSymbolFill("partial", Decimal("1"), Decimal("99")),),
        )
    )

    assert await executor.fire(group.id) == "recovery_required"
    assert await executor.fire(group.id) == "completed"

    source_orders = [item for item in gate.orders if item.role == "source"]
    target_orders = [item for item in gate.orders if item.role == "target"]
    assert [item.quantity for item in source_orders] == [Decimal("2"), Decimal("1")]
    assert len({item.client_tag for item in source_orders}) == 2
    assert len(target_orders) == 1


@pytest.mark.asyncio
async def test_unknown_result_is_not_blindly_retried(tmp_path):
    _database, _ids, repo, group, _hub, gate, executor = build(tmp_path)
    gate.results["source"].append(
        CrossSymbolDispatchResult(status="unknown", gate_order_id=None)
    )

    assert await executor.fire(group.id) == "recovery_required"
    first_count = len(gate.orders)
    assert await executor.fire(group.id) == "recovery_required"
    assert len(gate.orders) == first_count
    assert repo.leg(group.id, "source").status == "unknown"


@pytest.mark.asyncio
async def test_restart_recovers_unknown_source_by_durable_leg_without_duplicate_post(
    tmp_path,
):
    database, ids, repo, group, hub, gate, executor = build(tmp_path)
    gate.results["source"].append(
        CrossSymbolDispatchResult(status="unknown", gate_order_id="source-unknown")
    )
    assert await executor.fire(group.id) == "recovery_required"
    assert [item.role for item in gate.orders] == ["source", "target"]

    class RecoveringDispatcher(Dispatcher):
        def __init__(self):
            super().__init__()
            self.recoveries = []

        async def recover(self, aggregate_group_id, leg_id):
            self.recoveries.append((aggregate_group_id, leg_id))
            leg = repo.leg(aggregate_group_id, "source")
            assert leg.id == leg_id
            return CrossSymbolDispatchResult(
                status="terminal",
                gate_order_id="source-recovered",
                fills=(
                    CrossSymbolFill(
                        "source-recovered-fill",
                        leg.planned_quantity,
                        Decimal("99"),
                    ),
                ),
            )

    recovery = RecoveringDispatcher()
    restarted = CrossSymbolExecutor(
        database=database,
        repository=repo,
        market_hub=hub,
        owner_symbol_id=ids["ETH_USDT:symbol"],
        owner_contract="ETH_USDT",
        dispatcher=recovery,
    )

    assert await restarted.recover(group.id) == "completed"
    assert len(recovery.recoveries) == 1
    assert recovery.orders == []
    assert repo.group(group.id).status == "completed"


@pytest.mark.asyncio
async def test_stale_either_quote_rejects_before_freeze_or_send(tmp_path):
    _database, ids, repo, group, hub, gate, executor = build(tmp_path)
    hub.fresh = False

    with pytest.raises(MarketDataUnavailable, match="stale"):
        await executor.fire(group.id)

    assert repo.group(group.id).status == "tracking"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")
    assert gate.orders == []


@pytest.mark.asyncio
async def test_fully_proven_fills_complete_and_release_locks_while_quotes_are_stale(
    tmp_path,
):
    _database, ids, repo, group, hub, gate, executor = build(tmp_path)
    frozen = repo.freeze_and_lock(group.id, expected_version=group.version)
    for role in ("source", "target"):
        leg = repo.leg(group.id, role)
        repo.apply_leg_fill(
            leg.id,
            fill_id=f"{role}-offline-fill",
            quantity=leg.planned_quantity,
            price=Decimal("99"),
        )
    hub.fresh = False

    assert await executor.fire(frozen.id) == "completed"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")
    assert gate.orders == []


@pytest.mark.asyncio
async def test_prepared_btc_target_does_not_retarget_to_sol(tmp_path):
    _database, _ids, repo, group, _hub, gate, executor = build(tmp_path)
    frozen = repo.freeze_and_lock(group.id, expected_version=group.version)
    assert frozen.target_contract == "BTC_USDT"

    assert await executor.fire(group.id) == "completed"
    assert [item.contract for item in gate.orders] == ["ETH_USDT", "BTC_USDT"]


@pytest.mark.asyncio
async def test_target_symbol_executor_cannot_duplicate_source_owned_order(tmp_path):
    _database, _ids, _repo, group, _hub, gate, executor = build(
        tmp_path, owner_contract="BTC_USDT"
    )

    with pytest.raises(CrossSymbolOwnershipError, match="source executor"):
        await executor.fire(group.id)
    assert gate.orders == []


@pytest.mark.asyncio
async def test_minimum_target_contract_falls_back_before_locking(tmp_path):
    _database, ids, repo, group, hub, gate, executor = build(tmp_path)
    hub.quotes["BTC_USDT"] = Quote("3000", "3001")

    assert await executor.fire(group.id) == "normal_take_profit"
    assert repo.group(group.id).status == "canceled"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")
    assert gate.orders == []


@pytest.mark.asyncio
async def test_market_changes_track_combined_rate_then_fire_on_drawdown(tmp_path):
    _database, _ids, repo, group, hub, gate, executor = build(tmp_path)
    hub.quotes["ETH_USDT"] = Quote("79", "80")

    assert await executor.on_market_change(group.id, group.source_run_id) == "tracking"
    peak = repo.group(group.id)
    assert peak.active_tier == 4
    assert gate.orders == []

    hub.quotes["ETH_USDT"] = Quote("84", "85")
    assert await executor.on_market_change(group.id, group.source_run_id) == "completed"
    assert [item.contract for item in gate.orders] == ["ETH_USDT", "BTC_USDT"]


@pytest.mark.asyncio
async def test_snapshot_market_changes_avoid_per_tick_repository_io(
    tmp_path, monkeypatch
):
    now = [datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)]
    _database, _ids, repo, group, _hub, gate, executor = build(
        tmp_path, clock=lambda: now[0]
    )
    calls = {"group": 0, "legacy_advance": 0, "checkpoint": 0}
    original_group = repo.group
    original_checkpoint = repo.write_metric

    def counted_group(group_id):
        calls["group"] += 1
        return original_group(group_id)

    def forbidden_legacy(*args, **kwargs):
        calls["legacy_advance"] += 1
        raise AssertionError("per-tick durable tracking must not run")

    def counted_checkpoint(metric):
        calls["checkpoint"] += 1
        return original_checkpoint(metric)

    monkeypatch.setattr(repo, "group", counted_group)
    monkeypatch.setattr(repo, "advance_tracking_metrics", forbidden_legacy)
    monkeypatch.setattr(repo, "write_metric", counted_checkpoint)

    for sequence in range(100):
        assert (
            await executor.on_market_change(
                group.id,
                group.source_run_id,
                group_snapshot=group,
                quote_sequence=sequence,
                observed_at=now[0],
            )
            == "tracking"
        )

    assert calls == {"group": 0, "legacy_advance": 0, "checkpoint": 0}
    now[0] += timedelta(seconds=1)
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=100,
            observed_at=now[0],
        )
        == "tracking"
    )
    assert calls == {"group": 0, "legacy_advance": 0, "checkpoint": 1}
    assert gate.orders == []

    persisted = original_group(group.id)
    assert persisted.version == group.version
    assert persisted.combined_projected_pnl_usdt == Decimal(
        "0.036000000000000000"
    )


@pytest.mark.asyncio
async def test_snapshot_trigger_freezes_version_before_first_gate_post(
    tmp_path, monkeypatch
):
    _database, _ids, repo, group, hub, gate, executor = build(tmp_path)
    original_submit = gate.submit

    async def assert_frozen_before_submit(order):
        assert repo.group(order.aggregate_group_id).status != "tracking"
        return await original_submit(order)

    monkeypatch.setattr(gate, "submit", assert_frozen_before_submit)
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=observed_at,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            observed_at=observed_at,
        )
        == "completed"
    )
    assert [item.contract for item in gate.orders] == ["ETH_USDT", "BTC_USDT"]


@pytest.mark.asyncio
async def test_snapshot_trigger_observes_cross_decision_before_metric_write_and_gate(
    tmp_path,
) -> None:
    observations = []
    completions = []
    holder = {}

    async def observe(decision):
        repo = holder["repo"]
        gate = holder["gate"]
        assert repo.group(decision.group.id).status == "tracking"
        assert gate.orders == []
        observations.append(decision)

    async def complete(decision):
        assert decision is observations[0]
        assert [item.contract for item in holder["gate"].orders] == [
            "ETH_USDT",
            "BTC_USDT",
        ]
        assert holder["repo"].group(decision.group.id).status == "completed"
        completions.append(decision)

    _database, _ids, repo, group, hub, gate, executor = build(
        tmp_path,
        decision_observer=observe,
        decision_completed_observer=complete,
    )
    holder.update(repo=repo, gate=gate)
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            decision_receive_sequence=101,
            observed_at=observed_at,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            decision_receive_sequence=102,
            observed_at=observed_at,
        )
        == "completed"
    )
    assert len(observations) == 1
    observation = observations[0]
    assert observation.group is group
    assert observation.metric.group_version == group.version
    assert observation.source_quote is hub.quotes["ETH_USDT"]
    assert observation.target_quote is hub.quotes["BTC_USDT"]
    assert observation.metric.quote_sequence == 2
    assert observation.receive_sequence == 102
    assert completions == [observation]


@pytest.mark.asyncio
async def test_snapshot_trigger_revalidates_freshness_after_shadow_observer(
    tmp_path, monkeypatch
) -> None:
    now = [datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)]
    observations = []

    def observe(decision):
        observations.append(decision)
        now[0] += timedelta(milliseconds=201)

    _database, _ids, repo, group, hub, gate, executor = build(
        tmp_path,
        clock=lambda: now[0],
        decision_observer=observe,
    )
    writes = []
    original_write = repo.write_metric

    def counted_write(metric):
        writes.append(metric)
        return original_write(metric)

    monkeypatch.setattr(repo, "write_metric", counted_write)
    observed_at = now[0]
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            decision_receive_sequence=101,
            observed_at=observed_at,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            decision_receive_sequence=102,
            observed_at=observed_at,
        )
        == "stale"
    )
    assert len(observations) == 1
    assert writes == []
    assert gate.orders == []
    assert repo.group(group.id).status == "tracking"


@pytest.mark.asyncio
async def test_shadow_cross_completion_acks_frozen_pre_fill_identities_after_two_leg_dispatch(
    tmp_path,
) -> None:
    holder = {}
    completed: list[tuple[str, ...]] = []

    def observe(decision):
        holder["owner"]._observe_cross_symbol_shadow_decision(decision)

    def complete(decision):
        holder["owner"]._complete_cross_symbol_shadow_decision(decision)

    database, ids, repo, group, hub, gate, executor = build(
        tmp_path,
        decision_observer=observe,
        decision_completed_observer=complete,
    )
    runtime = MarketEngineShadowRuntime(
        strategy_group_id=ids["group"],
        database=database,
        clock_ms=lambda: 1_000,
    )
    runtime.install_snapshot(
        SimpleNamespace(
            strategy_group_id=ids["group"],
            engine_generation="gen-cross-freeze",
            config_version=3,
            state_version=5,
        )
    )
    owner = object.__new__(LiveGroupExecutionWorker)
    owner._market_engine_shadow_runtime = runtime
    owner._market_engine_shadow_lifecycle = SimpleNamespace(
        authoritative_completed=completed.append
    )
    owner._market_engine_cross_shadow_identities = {}
    holder["owner"] = owner
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            decision_receive_sequence=101,
            observed_at=observed_at,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            decision_receive_sequence=102,
            observed_at=observed_at,
        )
        == "completed"
    )

    assert [item.role for item in gate.orders] == ["source", "target"]
    assert repo.group(group.id).status == "completed"
    assert len(completed) == 1
    assert len(completed[0]) == 2
    assert len(set(completed[0])) == 1
    assert owner._market_engine_cross_shadow_identities == {}
    assert runtime.comparator.promotion_eligible is True
    runtime.finalize()


@pytest.mark.asyncio
async def test_cross_decision_observer_failure_does_not_stop_python_fire(
    tmp_path,
) -> None:
    def broken(_decision):
        raise RuntimeError("shadow observer failed")

    _database, _ids, _repo, group, hub, gate, executor = build(
        tmp_path, decision_observer=broken
    )
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            decision_receive_sequence=1,
            observed_at=observed_at,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            decision_receive_sequence=2,
            observed_at=observed_at,
        )
        == "completed"
    )
    assert [item.role for item in gate.orders] == ["source", "target"]


@pytest.mark.asyncio
async def test_stale_snapshot_trigger_is_rejected_before_gate_post(tmp_path) -> None:
    _database, _ids, repo, group, hub, gate, executor = build(tmp_path)
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=observed_at,
        )
        == "tracking"
    )
    repo.advance_tracking_metrics(
        group.id,
        expected_version=group.version,
        source_pnl_usdt=Decimal("0"),
        target_pnl_usdt=Decimal("0"),
        combined_pnl_usdt=Decimal("0"),
        current_profit_rate=Decimal("0"),
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            observed_at=observed_at,
        )
        == "stale"
    )

    assert gate.orders == []


@pytest.mark.asyncio
async def test_authoritative_config_change_rejects_cached_cross_trigger(
    tmp_path,
) -> None:
    database, ids, repo, group, hub, gate, executor = build(tmp_path)
    observed_at = datetime.now(timezone.utc)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=observed_at,
        )
        == "tracking"
    )
    with database.session() as session:
        session.get(StrategyGroup, ids["group"]).config_version += 1
        session.commit()
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            observed_at=observed_at,
        )
        == "stale"
    )
    assert repo.group(group.id).status == "tracking"
    assert gate.orders == []


@pytest.mark.asyncio
async def test_expired_snapshot_trigger_is_rejected_before_metric_write(
    tmp_path, monkeypatch
) -> None:
    now = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)
    _database, _ids, repo, group, hub, gate, executor = build(
        tmp_path, clock=lambda: now
    )
    writes = []
    original = repo.write_metric

    def counted(metric):
        writes.append(metric)
        return original(metric)

    monkeypatch.setattr(repo, "write_metric", counted)
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=now - timedelta(milliseconds=201),
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            observed_at=now - timedelta(milliseconds=201),
        )
        == "stale"
    )
    assert writes == []
    assert gate.orders == []


@pytest.mark.asyncio
async def test_completed_group_ignores_following_cached_tracking_snapshot(
    tmp_path,
) -> None:
    now = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)
    _database, _ids, _repo, group, hub, gate, executor = build(
        tmp_path, clock=lambda: now
    )
    hub.quotes["ETH_USDT"] = Quote("79", "80")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=now,
        )
        == "tracking"
    )
    hub.quotes["ETH_USDT"] = Quote("84", "85")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=2,
            observed_at=now,
        )
        == "completed"
    )

    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=3,
            observed_at=now,
        )
        == "stale"
    )
    assert len(gate.orders) == 2


@pytest.mark.asyncio
async def test_shutdown_flushes_latest_pending_aggregate_metric(tmp_path) -> None:
    now = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)
    _database, _ids, repo, group, hub, _gate, executor = build(
        tmp_path, clock=lambda: now
    )
    hub.quotes["ETH_USDT"] = Quote("98", "99")
    assert (
        await executor.on_market_change(
            group.id,
            group.source_run_id,
            group_snapshot=group,
            quote_sequence=1,
            observed_at=now,
        )
        == "tracking"
    )
    assert repo.group(group.id).current_profit_rate == Decimal("0")

    assert executor.flush_metrics() == 1

    assert repo.group(group.id).current_profit_rate != Decimal("0")
