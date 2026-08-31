from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import time

import pytest

from app.services.gate_stream_protocol import GateStreamEvent
from app.services.gate_stream_client import GateStreamFailure
from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed
from app.services.live_group_worker import LiveGroupCleanupTimeout, LiveGroupWorker
from app.services.live_market_hub import LiveMarketHub, MarketDataUnavailable
from app.services.live_symbol_executor import LiveSymbolExecutor
from app.services.market_engine_dispatcher import (
    CommittedMarketEngineFill,
    MarketEngineDispatcher,
)


NOW = datetime(2026, 8, 25, tzinfo=timezone.utc)


def trade(contract: str, sequence: int = 1) -> GateStreamEvent:
    return GateStreamEvent(
        kind="trade",
        channel="futures.trades",
        event="update",
        occurred_at=NOW + timedelta(milliseconds=sequence),
        contract=contract,
        price=Decimal("100") + sequence,
        identifier=str(sequence),
    )


def book(contract: str, sequence: int = 1) -> GateStreamEvent:
    return GateStreamEvent(
        kind="book_ticker",
        channel="futures.book_ticker",
        event="update",
        occurred_at=NOW + timedelta(milliseconds=sequence),
        contract=contract,
        identifier=str(sequence),
        payload={
            "bid": Decimal("100"),
            "bid_size": Decimal("1"),
            "ask": Decimal("102"),
            "ask_size": Decimal("1"),
        },
    )


def executor(contract: str, *, cross_market_change=None) -> LiveSymbolExecutor:
    return LiveSymbolExecutor(
        contract=contract,
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        cross_market_change=cross_market_change,
    )


@pytest.mark.asyncio
async def test_group_routes_eth_quote_only_to_eth_executor() -> None:
    btc = executor("BTC_USDT")
    eth = executor("ETH_USDT")
    await btc.start()
    await eth.start()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc, eth))

    await worker.handle_event(trade("ETH_USDT"))
    await worker.handle_event(book("ETH_USDT"))

    assert eth.quote_sequences == [2]
    assert btc.quote_sequences == []


@pytest.mark.asyncio
async def test_shadow_bbo_parity_mode_decides_without_trade_and_ignores_later_trade() -> None:
    observed: list[tuple[int, int, Decimal]] = []

    async def decide(quote):
        observed.append((quote.sequence, quote.bbo_sequence, quote.last))
        return ()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
        bbo_decision_source=True,
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        bbo_decisions_only=True,
    )

    await worker.handle_event(book("BTC_USDT", 1))
    await worker.handle_event(trade("BTC_USDT", 2))

    assert observed == [(1, 1, Decimal("101"))]
    assert hub.quote("BTC_USDT").last == Decimal("101")


@pytest.mark.asyncio
async def test_default_python_mode_still_decides_on_trade_after_bbo() -> None:
    observed: list[tuple[int, int]] = []

    async def decide(quote):
        observed.append((quote.sequence, quote.bbo_sequence))
        return ()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc,))

    await worker.handle_event(trade("BTC_USDT", 1))
    await worker.handle_event(book("BTC_USDT", 1))
    await worker.handle_event(trade("BTC_USDT", 2))

    assert observed == [(2, 1), (3, 1)]


@pytest.mark.asyncio
async def test_rust_mode_disables_public_decisions_but_keeps_private_events() -> None:
    private_events: list[str] = []
    stop = asyncio.Event()

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(trade("BTC_USDT"))
        await on_event(book("BTC_USDT"))
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-1",
            )
        )
        observed_stop.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (_ for _ in ()).throw(
            AssertionError("Python public decision path must be disabled")
        ),
        submit_market=lambda _signal: None,
        apply_private=lambda event: private_events.append(event.identifier),
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
        public_decisions_enabled=False,
    )

    await worker.run(stop)

    assert btc.quote_sequences == []
    assert private_events == ["position-1"]


@pytest.mark.asyncio
async def test_partial_stale_quote_is_skipped_without_dropping_stream() -> None:
    current = [NOW]
    btc = executor("BTC_USDT")
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: current[0],
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc,))

    await worker.handle_event(trade("BTC_USDT"))
    current[0] += timedelta(seconds=4)
    await worker.handle_event(book("BTC_USDT", 2))

    assert btc.quote_sequences == []
    assert hub.connected is True


@pytest.mark.asyncio
async def test_executor_freshness_gate_skips_quote_without_dropping_stream() -> None:
    def stale_decision(_quote):
        raise MarketDataUnavailable("quote became stale during decision")

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=stale_decision,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc,))

    await worker.handle_event(trade("BTC_USDT"))
    await worker.handle_event(book("BTC_USDT"))

    assert btc.quote_sequences == []
    assert hub.connected is True


@pytest.mark.asyncio
async def test_target_quote_notifies_source_cross_symbol_tracker() -> None:
    observed: list[str] = []
    btc = executor("BTC_USDT")
    eth = executor(
        "ETH_USDT",
        cross_market_change=lambda quote: observed.append(quote.contract),
    )
    await btc.start()
    await eth.start()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc, eth))

    await worker.handle_event(trade("BTC_USDT"))
    await worker.handle_event(book("BTC_USDT"))

    assert observed == ["BTC_USDT"]


@pytest.mark.asyncio
async def test_runtime_symbol_addition_stays_stopped_until_started() -> None:
    btc = executor("BTC_USDT")
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    changed: list[frozenset[str]] = []
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        contracts_changed=lambda contracts: changed.append(contracts),
    )
    sol = executor("SOL_USDT")
    await worker.add_symbol(sol)

    assert changed == [frozenset({"BTC_USDT", "SOL_USDT"})]

    await worker.handle_event(trade("SOL_USDT"))
    await worker.handle_event(book("SOL_USDT"))
    assert sol.quote_sequences == []

    await worker.start_symbol("SOL_USDT")
    await worker.handle_event(trade("SOL_USDT", 2))
    assert sol.quote_sequences == [3]


@pytest.mark.asyncio
async def test_private_account_failure_pauses_whole_group() -> None:
    btc = executor("BTC_USDT")
    eth = executor("ETH_USDT")
    await btc.start()
    await eth.start()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc, eth))

    await worker.fail_account_private_stream("private_stream_disconnected")

    assert worker.lifecycle_state == "paused"
    assert btc.lifecycle_state == "isolated"
    assert eth.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_account_wide_two_aggregate_fills_finish_each_resnapshot_before_next_lane() -> None:
    events: list[str] = []
    completed = asyncio.Event()
    fence = ExecutionFence()

    class Repository:
        def prepare_market_engine_candidate(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot prepare a candidate")

        def begin_intent_dispatch(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot dispatch an order")

    class Client:
        async def prepare_candidate(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot prepare a candidate")

        async def reject_candidate(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot reject a candidate")

        async def report_dispatch_result(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot report dispatch")

        async def reconcile_candidate_no_fill(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff is not a no-fill")

        async def apply_fill(self, payload):
            events.append(f"apply:{payload['candidate_id']}")
            return object()

    class Coordinator:
        async def create_ordinary_order(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot submit an order")

        async def cancel_ordinary_order(self, *_args, **_kwargs):
            raise AssertionError("private fill handoff cannot cancel an order")

    async def resnapshot(_request):
        events.append("resnapshot-ready")

    dispatcher = MarketEngineDispatcher(
        strategy_group_id=1,
        engine_generation="gen-two-leg",
        holder_id="two-leg-test",
        repository=Repository(),
        market_engine_client=Client(),
        ordinary_coordinator=Coordinator(),
        execution_fence=fence,
        private_execution_ready=lambda: True,
        wall_clock_ms=lambda: 1,
        resnapshot_coordinator=resnapshot,
    )

    def fill(candidate_id: str, aggregate_group_id: int):
        return CommittedMarketEngineFill(
            payload={
                "candidate_id": candidate_id,
                "intent_id": f"intent:{candidate_id}",
                "aggregate_transition": {
                    "kind": "cross_symbol",
                    "aggregate_group_id": aggregate_group_id,
                },
            }
        )

    async def apply_btc(_event):
        await dispatcher.apply_committed_fill(fill("source-leg", 31))
        events.append("source-returned")

    async def apply_eth(_event):
        assert events[-2:] == ["resnapshot-ready", "source-returned"]
        await dispatcher.apply_committed_fill(fill("target-leg", 31))
        events.append("target-returned")
        completed.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_btc,
    )
    eth = LiveSymbolExecutor(
        contract="ETH_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_eth,
    )
    await btc.start()
    await eth.start()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc, eth),
        execution_fence=fence,
    )
    await hub.publish(
        GateStreamEvent(
            kind="private",
            channel="futures.usertrades",
            event="update",
            occurred_at=NOW,
            contract=None,
            identifier="account-fill-two-leg",
        )
    )
    task = asyncio.create_task(worker._dispatch_private())
    await asyncio.wait_for(completed.wait(), timeout=0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == [
        "apply:source-leg",
        "resnapshot-ready",
        "source-returned",
        "apply:target-leg",
        "resnapshot-ready",
        "target-returned",
    ]
    assert worker.pause_reason is None
    fence.assert_open()


@pytest.mark.asyncio
async def test_account_private_recovery_stages_every_lane_then_audits_then_recovers_once() -> None:
    events: list[str] = []
    completed = asyncio.Event()

    async def apply_btc(_event):
        events.append("stage:BTC")
        return "BTC-stage"

    async def apply_eth(_event):
        events.append("stage:ETH")
        return "ETH-stage"

    async def audit(stages):
        assert stages == ("BTC-stage", "ETH-stage")
        events.extend(("audit:BTC", "audit:ETH"))

    async def finalize(event, stages):
        assert event.identifier == "account-recovery-two-leg"
        assert stages == ("BTC-stage", "ETH-stage")
        events.append("recovery:ready")
        completed.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_btc,
    )
    eth = LiveSymbolExecutor(
        contract="ETH_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_eth,
    )
    await btc.start()
    await eth.start()
    hub = LiveMarketHub(
        {"BTC_USDT", "ETH_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc, eth),
        private_stage_audit=audit,
        private_stage_finalize=finalize,
    )
    await hub.publish(
        GateStreamEvent(
            kind="private",
            channel="futures.usertrades",
            event="update",
            occurred_at=NOW,
            contract=None,
            identifier="account-recovery-two-leg",
        )
    )
    task = asyncio.create_task(worker._dispatch_private())
    await asyncio.wait_for(completed.wait(), timeout=0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == [
        "stage:BTC",
        "stage:ETH",
        "audit:BTC",
        "audit:ETH",
        "recovery:ready",
    ]


@pytest.mark.asyncio
async def test_balance_private_event_is_observed_without_entering_execution_lanes() -> None:
    execution_events: list[str] = []

    async def apply_private(event: GateStreamEvent) -> None:
        execution_events.append(event.channel)

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(group_id=1, hub=hub, executors=(btc,))
    await hub.publish(
        GateStreamEvent(
            kind="private",
            channel="futures.balances",
            event="update",
            occurred_at=NOW,
            contract=None,
            identifier="funding-balance-update",
        )
    )

    task = asyncio.create_task(worker._dispatch_private())
    try:
        await asyncio.wait_for(hub.join_account_events(), timeout=0.2)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert execution_events == []
    assert worker.pause_reason is None


@pytest.mark.asyncio
async def test_startup_reconciliation_finishes_before_stream_subscription() -> None:
    order: list[str] = []
    stop = asyncio.Event()

    async def reconcile() -> None:
        order.append("reconcile")

    async def observe(_on_event, observed_stop: asyncio.Event) -> None:
        order.append("subscribe")
        observed_stop.set()

    btc = executor("BTC_USDT")
    hub = LiveMarketHub(
        {"BTC_USDT"},
        stale_after=timedelta(seconds=3),
        clock=lambda: NOW,
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=reconcile,
        observe=observe,
    )

    await worker.run(stop)

    assert order == ["reconcile", "subscribe"]
    assert worker.lifecycle_state == "stopped"


@pytest.mark.asyncio
async def test_private_consumer_failure_is_supervised_and_pauses_group() -> None:
    stop = asyncio.Event()

    async def fail_private(_event: GateStreamEvent) -> None:
        raise RuntimeError("private ledger failed")

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-1",
            )
        )
        await observed_stop.wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=fail_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    with pytest.raises(GateStreamFailure) as caught:
        await asyncio.wait_for(worker.run(stop), timeout=0.2)

    assert caught.value.code == "PRIVATE_EVENT_CONSUMER"
    assert caught.value.diagnostic_code == "RUNTIME_ERROR"
    assert "private ledger failed" not in str(caught.value)
    assert worker.pause_reason == "PRIVATE_EVENT_CONSUMER"
    assert worker.lifecycle_state == "paused"
    assert btc.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_private_failure_poison_blocks_waiting_public_decision() -> None:
    stop = asyncio.Event()
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()
    public_decided = asyncio.Event()

    async def fail_private(_event: GateStreamEvent) -> None:
        handler_started.set()
        await release_handler.wait()
        raise RuntimeError("private ledger failed")

    async def decide(_quote):
        public_decided.set()
        return ()

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-failure",
            )
        )
        await handler_started.wait()
        await on_event(trade("BTC_USDT", 2))
        await asyncio.sleep(0)
        release_handler.set()
        await observed_stop.wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
        apply_private=fail_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    await hub.publish(trade("BTC_USDT"))
    await hub.publish(book("BTC_USDT"))
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    with pytest.raises(GateStreamFailure, match="PRIVATE_EVENT_CONSUMER"):
        await asyncio.wait_for(worker.run(stop), timeout=0.2)

    assert not public_decided.is_set()
    assert btc.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_public_consumer_failure_has_stable_failure_code() -> None:
    stop = asyncio.Event()

    async def fail_decision(_quote):
        raise RuntimeError("public decision failed")

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(trade("BTC_USDT"))
        await on_event(book("BTC_USDT"))
        await observed_stop.wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=fail_decision,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    with pytest.raises(GateStreamFailure) as caught:
        await asyncio.wait_for(worker.run(stop), timeout=0.2)

    assert caught.value.code == "PUBLIC_EVENT_CONSUMER"
    assert caught.value.diagnostic_code == "RUNTIME_ERROR"
    assert "public decision failed" not in str(caught.value)
    assert worker.pause_reason == "PUBLIC_EVENT_CONSUMER"
    assert worker.lifecycle_state == "paused"
    assert btc.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_stream_callback_only_enqueues_while_public_decision_is_slow() -> None:
    stop = asyncio.Event()
    decision_started = asyncio.Event()
    release_decision = asyncio.Event()

    async def slow_decision(_quote):
        decision_started.set()
        await release_decision.wait()
        return ()

    async def release_later() -> None:
        await decision_started.wait()
        await asyncio.sleep(0.1)
        release_decision.set()

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        releaser = asyncio.create_task(release_later())
        await on_event(trade("BTC_USDT"))
        started = time.perf_counter()
        await on_event(book("BTC_USDT"))
        elapsed = time.perf_counter() - started
        await decision_started.wait()
        release_decision.set()
        await releaser
        assert elapsed < 0.05
        observed_stop.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=slow_decision,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    await worker.run(stop)

    assert btc.quote_sequences == [2]


@pytest.mark.asyncio
async def test_clean_shutdown_drains_accepted_private_events() -> None:
    stop = asyncio.Event()
    applied: list[str] = []

    async def apply_private(event: GateStreamEvent) -> None:
        await asyncio.sleep(0)
        applied.append(event.identifier)

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-1",
            )
        )
        observed_stop.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    await worker.run(stop)

    assert applied == ["position-1"]


@pytest.mark.asyncio
async def test_cancelled_shutdown_drains_accepted_private_events() -> None:
    stop = asyncio.Event()
    accepted = asyncio.Event()
    applied: list[str] = []

    async def apply_private(event: GateStreamEvent) -> None:
        await asyncio.sleep(0.02)
        applied.append(event.identifier)

    async def observe(on_event, _observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-before-cancel",
            )
        )
        accepted.set()
        await asyncio.Event().wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    task = asyncio.create_task(worker.run(stop))
    await accepted.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert applied == ["position-before-cancel"]


@pytest.mark.asyncio
async def test_cancelled_shutdown_timeout_isolates_without_lock_deadlock() -> None:
    stop = asyncio.Event()
    handler_started = asyncio.Event()
    release_cancelled_handler = asyncio.Event()

    async def apply_private(_event: GateStreamEvent) -> None:
        handler_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release_cancelled_handler.wait()

    async def observe(on_event, _observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-stuck",
            )
        )
        await asyncio.Event().wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
        private_drain_timeout_seconds=0.02,
    )

    task = asyncio.create_task(worker.run(stop))
    await handler_started.wait()
    private_consumer = worker._private_task
    assert private_consumer is not None
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=0.2)

    assert worker.pause_reason == "PRIVATE_DRAIN_TIMEOUT"
    assert btc.lifecycle_state == "isolated"
    assert private_consumer.done()
    release_cancelled_handler.set()
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_stream_failure_fences_side_effecting_decision_before_old_task_resumes(
) -> None:
    stop = asyncio.Event()
    decision_started = asyncio.Event()
    fence = ExecutionFence()
    side_effects: list[str] = []

    async def decide(_quote):
        decision_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            with pytest.raises(ExecutionFenceClosed, match="STREAM_PROTOCOL"):
                fence.assert_open()
            return ()
        fence.assert_open()
        side_effects.append("order")
        return ()

    async def observe(on_event, _observed_stop: asyncio.Event) -> None:
        await on_event(trade("BTC_USDT"))
        await on_event(book("BTC_USDT"))
        await decision_started.wait()
        raise GateStreamFailure("STREAM_PROTOCOL")

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
        execution_fence=fence,
        private_drain_timeout_seconds=0.02,
    )

    with pytest.raises(GateStreamFailure, match="STREAM_PROTOCOL"):
        await asyncio.wait_for(worker.run(stop), timeout=0.2)

    assert fence.reason == "STREAM_PROTOCOL"
    assert side_effects == []
    assert btc.lifecycle_state == "isolated"


@pytest.mark.asyncio
async def test_cleanup_timeout_retains_stubborn_task_and_forbids_worker_reuse() -> None:
    stop = asyncio.Event()
    handler_started = asyncio.Event()
    release_handler = asyncio.Event()
    cancellations = 0

    async def apply_private(_event: GateStreamEvent) -> None:
        nonlocal cancellations
        handler_started.set()
        while not release_handler.is_set():
            try:
                await release_handler.wait()
            except asyncio.CancelledError:
                cancellations += 1
                if cancellations > 2:
                    raise

    async def observe(on_event, _observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-stubborn",
            )
        )
        await asyncio.Event().wait()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=lambda _quote: (),
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
        private_drain_timeout_seconds=0.01,
    )

    run_task = asyncio.create_task(worker.run(stop))
    await handler_started.wait()
    private_consumer = worker._private_task
    assert private_consumer is not None
    run_task.cancel()
    with pytest.raises(LiveGroupCleanupTimeout):
        await asyncio.wait_for(run_task, timeout=0.2)

    assert cancellations == 2
    assert not private_consumer.done()
    assert private_consumer in worker._shutdown_pending_tasks
    with pytest.raises(LiveGroupCleanupTimeout, match="prior live group tasks"):
        await worker.run(stop)

    release_handler.set()
    await asyncio.gather(private_consumer, return_exceptions=True)
    assert private_consumer.done()


@pytest.mark.asyncio
async def test_private_reconciliation_blocks_later_public_execution() -> None:
    stop = asyncio.Event()
    private_started = asyncio.Event()
    release_private = asyncio.Event()
    public_executed = asyncio.Event()

    async def apply_private(_event: GateStreamEvent) -> None:
        private_started.set()
        await release_private.wait()

    async def decide(_quote):
        public_executed.set()
        return ()

    async def observe(on_event, observed_stop: asyncio.Event) -> None:
        await on_event(
            GateStreamEvent(
                kind="private",
                channel="futures.positions",
                event="update",
                occurred_at=NOW,
                contract="BTC_USDT",
                identifier="position-1",
            )
        )
        await on_event(trade("BTC_USDT"))
        await on_event(book("BTC_USDT"))
        await private_started.wait()
        await asyncio.sleep(0)
        assert not public_executed.is_set()
        release_private.set()
        await public_executed.wait()
        observed_stop.set()

    btc = LiveSymbolExecutor(
        contract="BTC_USDT",
        decide=decide,
        submit_market=lambda _signal: None,
        apply_private=apply_private,
    )
    await btc.start()
    hub = LiveMarketHub(
        {"BTC_USDT"}, stale_after=timedelta(seconds=3), clock=lambda: NOW
    )
    worker = LiveGroupWorker(
        group_id=1,
        hub=hub,
        executors=(btc,),
        reconcile=lambda: None,
        observe=observe,
    )

    await asyncio.wait_for(worker.run(stop), timeout=0.2)

    assert public_executed.is_set()
