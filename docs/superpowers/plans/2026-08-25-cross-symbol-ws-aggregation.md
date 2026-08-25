# Cross-Symbol WebSocket Aggregation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the single-symbol REST polling/price-order runtime with one-account multi-symbol strategy groups, WebSocket-driven local triggers, and source-owned cross-symbol aggregate exits whose ratio comes only from the selected target side's active layer count.

**Architecture:** Preserve the existing durable per-symbol `StrategyConfig`/`StrategyRun` execution ledger as a compatibility boundary, then add a strategy-group layer that owns shared rules and maps each group symbol to one legacy strategy row. A production `LiveGroupWorker` owns one account stream, routes normalized quotes and private events to serial per-symbol executors, and uses durable target-selection, cross-group, leg, and short-lived quantity-lock records for cross-symbol exits.

**Tech Stack:** Python 3.10+, FastAPI, SQLAlchemy 2, Alembic, asyncio, websockets 15+, SQLite, pytest, React 19, TypeScript 5.9, Vitest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-08-25-cross-symbol-ws-aggregation-design.md`

## Global Constraints

- One active strategy group per Gate account; cross-symbol aggregation never crosses account or group boundaries.
- Target selection compares actual floating-loss layer count `L_loss` across every eligible `(symbol, side)` and ignores direction.
- A stable persisted random choice breaks equal maximum `L_loss` ties; an unchanged tie set keeps its prior target.
- Aggregate share is exactly `0.5 / N_target`, where `N_target` is the selected target side's total active layer count including its rolling base.
- Source/profit symbol layer count never enters the aggregate-share calculation.
- Target quantity converts the source tail's fixed entry notional times the target-layer share through the target rolling-base fixed price and contract multiplier, half-up to target size step, minimum one contract.
- Target rolling-base shortage does not change the virtual reference; confirmed target fills allocate oldest-to-newest across real batches.
- Tracking creates no long-term target reservation. Frozen order preparation requires a short-lived exact quantity lock.
- The source symbol executor owns the group and submits both reduce-only market IOC close legs.
- All selected-symbol prices and private account events are WebSocket-driven; REST is startup/reconnect/unknown-result recovery only.
- Replenishment, take profit, and aggregate take profit use local triggers and submit market orders; new Gate price-triggered orders are forbidden in v2 mode.
- Reconnected take profit may execute immediately when still qualified. Severely crossed replenishment waits for return and recross.
- Cross-symbol display uses combined USDT PnL/rate, never a virtual aggregate price.
- Existing live behavior remains available behind a fail-closed runtime mode until controlled production cutover.

---

### Task 1: Pure group target selection, quantity, and PnL domain

**Files:**
- Create: `backend/app/domain/execution/group_aggregation.py`
- Modify: `backend/app/domain/execution/types.py`
- Test: `backend/tests/test_group_aggregation.py`

**Interfaces:**
- Produces: `BatchQuote`, `TargetCandidate`, `TargetSelection`, `CrossSymbolPlan` immutable dataclasses.
- Produces: `floating_loss_layer_count(...)`, `select_group_target(...)`, `plan_cross_symbol_quantity(...)`, and `combined_profit_rate(...)`.
- Consumes later: Tasks 5 and 6 use these functions without duplicating their arithmetic.

- [ ] **Step 1: Write failing target-selection tests**

```python
def test_target_selection_uses_floating_loss_layers_not_total_layers():
    candidates = (
        candidate("BTC_USDT", Side.LONG, loss_layers=4, active_layers=10),
        candidate("SOL_USDT", Side.SHORT, loss_layers=7, active_layers=7),
    )
    selected = select_group_target(candidates, prior=None, choose=lambda rows: rows[0])
    assert (selected.symbol, selected.side, selected.loss_layers) == (
        "SOL_USDT", Side.SHORT, 7
    )


def test_unchanged_tie_keeps_persisted_target():
    prior = TargetSelection("BTC_USDT", Side.LONG, 6, "BTC_USDT:long|SOL_USDT:short")
    selected = select_group_target(
        (
            candidate("SOL_USDT", Side.SHORT, 6, 8),
            candidate("BTC_USDT", Side.LONG, 6, 11),
        ),
        prior=prior,
        choose=lambda rows: rows[-1],
    )
    assert (selected.symbol, selected.side) == ("BTC_USDT", Side.LONG)
```

- [ ] **Step 2: Run RED for selection**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_group_aggregation.py -k "target_selection or unchanged_tie"`

Expected: collection fails because `group_aggregation` does not exist.

- [ ] **Step 3: Implement validated immutable selection types and stable tie logic**

```python
def select_group_target(
    candidates: Sequence[TargetCandidate],
    *,
    prior: TargetSelection | None,
    choose: Callable[[tuple[TargetCandidate, ...]], TargetCandidate],
) -> TargetSelection | None:
    eligible = tuple(item for item in candidates if item.loss_layers > 0)
    if not eligible:
        return None
    maximum = max(item.loss_layers for item in eligible)
    tied = tuple(sorted((item for item in eligible if item.loss_layers == maximum), key=_key))
    digest = "|".join(f"{item.symbol}:{item.side.value}" for item in tied)
    if prior is not None and prior.candidate_digest == digest:
        return prior
    picked = tied[0] if len(tied) == 1 else choose(tied)
    return TargetSelection(picked.symbol, picked.side, maximum, digest)
```

- [ ] **Step 4: Write failing quantity and PnL tests**

```python
def test_source_tail_value_share_converts_to_target_contracts():
    plan = plan_cross_symbol_quantity(
        source_quantity=D("3"),
        source_contract_multiplier=D("0.001"),
        source_entry_price=D("10000"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("50"),
        target_active_layers=10,
        size_step=D("1"),
    )
    assert plan.selection_share == D("0.05")
    assert plan.raw_target_quantity == D("3")
    assert plan.target_quantity == D("3")


def test_short_eth_profit_minus_long_btc_loss_uses_source_notional_denominator():
    rate = combined_profit_rate(
        source=leg(Side.SHORT, "2", "0.01", "2000", "1900"),
        target=leg(Side.LONG, "1", "0.001", "70000", "68000"),
    )
    assert rate.combined_pnl_usdt == D("0")
    assert rate.source_notional_usdt == D("40")
    assert rate.rate == D("0")
```

- [ ] **Step 5: Run RED, implement exact `Fraction` arithmetic, and run GREEN**

Run RED: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_group_aggregation.py`

Implement half-up size-step rounding, minimum one contract, direct-USDT signed PnL, stale/invalid input rejection, and the minimum-contract notional guard. Then run the same command and require all tests to pass.

- [ ] **Step 6: Commit Task 1**

```powershell
git add backend/app/domain/execution/group_aggregation.py backend/app/domain/execution/types.py backend/tests/test_group_aggregation.py
git commit -m "feat: add group aggregation domain"
```

### Task 2: Strategy-group persistence and backward-compatible migration

**Files:**
- Modify: `backend/app/models.py`
- Modify: `backend/app/core/schema_compat.py`
- Create: `backend/alembic/versions/20260825_18_strategy_groups.py`
- Test: `backend/tests/test_strategy_group_models.py`
- Test: `backend/tests/test_execution_migrations.py`

**Interfaces:**
- Produces: `StrategyGroup`, `StrategyGroupSymbol`, `StrategyGroupReplenishmentRule`, and `StrategyGroupTakeProfitTier`.
- Keeps: one `StrategyConfig` compatibility row per group symbol so existing `StrategyRun`, `SideCycle`, order, fill, and virtual-batch foreign keys remain valid.
- Migration: backfills each existing `StrategyConfig` into a one-symbol group without altering its active run or rules.

- [ ] **Step 1: Write failing model and migration tests**

```python
def test_one_account_cannot_have_two_active_groups(session):
    first = group(connection_id=1, desired_state="running")
    second = group(connection_id=1, desired_state="running")
    session.add_all((first, second))
    with pytest.raises(IntegrityError):
        session.commit()


def test_group_symbol_maps_exactly_one_legacy_strategy(session):
    row = StrategyGroupSymbol(
        group_id=1,
        strategy_id=7,
        contract="BTC_USDT",
        leverage=D("20"),
        base_margin_usdt=D("2.5"),
        lifecycle_state="stopped",
    )
    session.add(row)
    session.commit()
    assert session.scalar(select(StrategyGroupSymbol).where(
        StrategyGroupSymbol.strategy_id == 7
    )).contract == "BTC_USDT"
```

Add migration coverage that starts at revision `20260825_17`, inserts one existing strategy with rules and an active run, upgrades, and asserts one group, one group-symbol mapping, exact copied shared rules/tiers, and an unchanged original run ID.

- [ ] **Step 2: Run RED**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_strategy_group_models.py backend/tests/test_execution_migrations.py`

Expected: new model imports and revision are missing.

- [ ] **Step 3: Implement models and migration**

Use these durable states:

```python
GROUP_STATES = ("draft", "validated", "start_requested", "running", "paused", "error", "disabled")
SYMBOL_STATES = (
    "stopped", "start_requested", "running", "exit_only_requested",
    "exit_only", "close_requested", "isolated", "error",
)
```

`strategy_groups` stores connection, shared config version, aggregate enablement, desired/actual state, and timestamps. `strategy_group_symbols` has unique `(group_id, contract)` and unique `strategy_id`. Shared rule tables use unique `(group_id, layer_no/tier_no)`.

Enforce one active group per account with a SQLite partial unique index over states `start_requested`, `running`, and `paused`; application validation repeats the check for clear 409 errors.

- [ ] **Step 4: Run GREEN and schema checks**

Run:

```powershell
backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_strategy_group_models.py backend/tests/test_execution_migrations.py backend/tests/test_database.py
backend/.venv/Scripts/python.exe -m compileall -q backend/app backend/alembic
```

- [ ] **Step 5: Commit Task 2**

```powershell
git add backend/app/models.py backend/app/core/schema_compat.py backend/alembic/versions/20260825_18_strategy_groups.py backend/tests/test_strategy_group_models.py backend/tests/test_execution_migrations.py
git commit -m "feat: persist multi-symbol strategy groups"
```

### Task 3: Group services, API, and independent symbol commands

**Files:**
- Create: `backend/app/schemas/strategy_groups.py`
- Create: `backend/app/services/strategy_groups.py`
- Create: `backend/app/api/strategy_groups.py`
- Modify: `backend/app/main.py`
- Test: `backend/tests/test_strategy_groups_api.py`

**Interfaces:**
- Produces REST collection `/api/strategy-groups` and symbol command routes.
- Produces `StrategyGroupService.create/update/add_symbol/request_symbol_state`.
- Consumes current connection/contract validation and creates one compatibility `StrategyConfig` for each added symbol.

- [ ] **Step 1: Write failing API behavior tests**

```python
def test_create_group_accepts_shared_rules_and_per_symbol_risk(client, csrf):
    response = client.post(
        "/api/strategy-groups",
        headers=csrf,
        json={
            "name": "主套利组",
            "api_connection_id": 1,
            "cross_symbol_aggregate_enabled": True,
            "symbols": [
                {"contract": "BTC_USDT", "leverage": "10", "base_margin_usdt": "5"},
                {"contract": "ETH_USDT", "leverage": "20", "base_margin_usdt": "3"},
            ],
            "replenishment_rules": literal_rules(),
            "take_profit_tiers": literal_tiers(),
        },
    )
    assert response.status_code == 201
    assert [row["contract"] for row in response.json()["symbols"]] == [
        "BTC_USDT", "ETH_USDT"
    ]


def test_symbol_exit_only_and_close_all_are_distinct_commands(client, csrf, running_group):
    first = client.post(f"/api/strategy-groups/{running_group}/symbols/1/exit-only", headers=csrf)
    second = client.post(f"/api/strategy-groups/{running_group}/symbols/2/close", headers=csrf)
    assert first.json()["lifecycle_state"] == "exit_only_requested"
    assert second.json()["lifecycle_state"] == "close_requested"
```

Also cover runtime symbol addition, duplicate contract, account mismatch, second active group 409, active-group shared-rule version update, CSRF/auth, and disabled connection.

- [ ] **Step 2: Run RED**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_strategy_groups_api.py`

- [ ] **Step 3: Implement schemas, service transactions, audit events, and router**

The service creates/updates the group and compatibility strategies in one transaction. Shared-rule changes increment `config_version`; symbol leverage/margin changes increment `symbol.version`. Commands change durable desired state only; the API never submits Gate orders.

- [ ] **Step 4: Run GREEN and existing strategy API regressions**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_strategy_groups_api.py backend/tests/test_strategies_api.py backend/tests/test_auth_api.py`

- [ ] **Step 5: Commit Task 3**

```powershell
git add backend/app/schemas/strategy_groups.py backend/app/services/strategy_groups.py backend/app/api/strategy_groups.py backend/app/main.py backend/tests/test_strategy_groups_api.py
git commit -m "feat: add strategy group control API"
```

### Task 4: Production WebSocket market/account hub

**Files:**
- Modify: `backend/app/services/gate_stream_protocol.py`
- Modify: `backend/app/services/gate_stream_client.py`
- Create: `backend/app/services/live_market_hub.py`
- Modify: `backend/app/core/config.py`
- Test: `backend/tests/test_gate_stream_protocol.py`
- Test: `backend/tests/test_gate_stream_client.py`
- Create: `backend/tests/test_live_market_hub.py`

**Interfaces:**
- Produces: `ExecutableQuote(last, bid, ask, exchange_at, received_at, sequence)`.
- Produces: `LiveMarketHub.quote(contract)`, `wait_for_contract(contract, after_sequence)`, `account_events()` and `assert_fresh(contracts, now)`.
- `GateStreamClient.observe` gains `endpoint` and `on_event` arguments; observer defaults remain TestNet and read-only.

- [ ] **Step 1: Add RED protocol tests for actionable BBO and private events**

```python
def test_book_ticker_decodes_best_bid_and_ask():
    events = decode_gate_message(book_ticker_message("BTC_USDT", "68000", "68001", 1234))
    assert events == (
        GateStreamEvent(
            channel="futures.book_ticker",
            contract="BTC_USDT",
            occurred_at=UTC_1234,
            payload={"bid": D("68000"), "ask": D("68001")},
        ),
    )
```

Extend existing complete private fixtures for `futures.orders`, `futures.usertrades`, and positions; assert IDs, contract, side, size, price, finish status, and event time survive normalization.

- [ ] **Step 2: Run RED, implement protocol/client changes, run focused GREEN**

Run RED then GREEN:

`backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_gate_stream_protocol.py backend/tests/test_gate_stream_client.py`

The client must reject non-allowlisted endpoints, preserve the current observer TestNet default, subscribe BBO for live mode, and invoke `on_event` only after strict decode.

- [ ] **Step 3: Add RED hub concurrency/freshness tests**

```python
async def test_public_ticks_coalesce_but_private_fills_are_lossless():
    hub = LiveMarketHub({"BTC_USDT"}, stale_after=timedelta(seconds=3))
    await hub.publish_trade(trade("BTC_USDT", "68000", sequence=1))
    await hub.publish_trade(trade("BTC_USDT", "68001", sequence=2))
    await hub.publish_private(fill("f1"))
    await hub.publish_private(fill("f2"))
    assert hub.quote("BTC_USDT").last == D("68001")
    assert [event.event_id for event in await take_private(hub, 2)] == ["f1", "f2"]
```

Cover old public event rejection, bounded contracts, stale source/target pair, backpressure that never drops private fills, and disconnect state.

- [ ] **Step 4: Implement hub and run GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_live_market_hub.py backend/tests/test_gate_stream_protocol.py backend/tests/test_gate_stream_client.py backend/tests/test_observer_worker.py`

- [ ] **Step 5: Commit Task 4**

```powershell
git add backend/app/services/gate_stream_protocol.py backend/app/services/gate_stream_client.py backend/app/services/live_market_hub.py backend/app/core/config.py backend/tests/test_gate_stream_protocol.py backend/tests/test_gate_stream_client.py backend/tests/test_live_market_hub.py
git commit -m "feat: stream actionable live futures events"
```

### Task 5: Local-trigger symbol executor and group worker

**Files:**
- Create: `backend/app/services/local_trigger_engine.py`
- Create: `backend/app/services/live_symbol_executor.py`
- Create: `backend/app/services/live_group_worker.py`
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/worker.py`
- Modify: `backend/app/core/config.py`
- Test: `backend/tests/test_local_trigger_engine.py`
- Create: `backend/tests/test_live_symbol_executor.py`
- Create: `backend/tests/test_live_group_worker.py`

**Interfaces:**
- Produces: `LocalTriggerEngine.advance(state, quote) -> LocalTriggerDecision`.
- Produces: `LiveSymbolExecutor.on_quote` and `on_private_event`, each serialized by one symbol lock.
- Produces: `LiveGroupWorker` owning one group/account stream and one executor per running or exit-only symbol.
- Reuses existing ordinary-order coordinator, fill recovery, exact virtual-batch ledger, and risk authority.

- [ ] **Step 1: Write RED local-trigger tests**

```python
def test_replenishment_recross_emits_market_open_not_price_order():
    armed = state_after_adverse_extremum(side=Side.LONG, extremum=D("90"), trigger=D("91"))
    decision = LocalTriggerEngine().advance(armed, quote(last="91", bid="90.9", ask="91.1"))
    assert decision.market_signal == MarketSignal(
        purpose="replenishment", side=Side.LONG, reduce_only=False, layer_no=2
    )
    assert decision.price_order is None


def test_reconnected_replenishment_far_beyond_trigger_waits_for_return_and_recross():
    restored = disconnected_armed_state(trigger=D("91"), last=D("100"))
    first = LocalTriggerEngine(max_overshoot=D("0.01")).restore(restored, quote(last="100"))
    assert first.waiting_for_recross is True
    assert first.market_signal is None


def test_reconnected_take_profit_can_fire_immediately():
    restored = take_profit_state(trigger=D("105"), peak=D("107"), side=Side.LONG)
    decision = LocalTriggerEngine().restore(restored, quote(last="105", bid="105", ask="105.1"))
    assert decision.market_signal.reduce_only is True
```

- [ ] **Step 2: Run RED, implement minimal local trigger mode, run GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_local_trigger_engine.py backend/tests/test_replenishment_state.py backend/tests/test_take_profit_state.py`

The v2 branch of `ExecutionEngine` may emit only ordinary market actions; retain legacy price-order behavior when `execution_runtime_mode=legacy_polling` so cutover is reversible.

- [ ] **Step 3: Write RED symbol/group runtime tests**

Cover one quote waking only its symbol executor, symbol serial execution, group-shared stream, runtime symbol addition, exit-only behavior, close-all behavior, symbol isolation, account-private failure pausing the group, startup REST reconciliation before subscriptions, and no periodic `get_latest_trade` call in v2.

```python
async def test_group_worker_routes_eth_quote_only_to_eth_executor():
    worker, btc, eth = group_worker_fixture()
    await worker.handle_event(book("ETH_USDT", "1900", "1901"))
    assert eth.quote_sequences == [1]
    assert btc.quote_sequences == []
```

- [ ] **Step 4: Implement executors and run focused GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_local_trigger_engine.py backend/tests/test_live_symbol_executor.py backend/tests/test_live_group_worker.py backend/tests/test_execution_live_runtime.py backend/tests/test_observer_worker.py`

- [ ] **Step 5: Commit Task 5**

```powershell
git add backend/app/services/local_trigger_engine.py backend/app/services/live_symbol_executor.py backend/app/services/live_group_worker.py backend/app/services/execution_engine.py backend/app/services/execution_actions.py backend/app/worker.py backend/app/core/config.py backend/tests/test_local_trigger_engine.py backend/tests/test_live_symbol_executor.py backend/tests/test_live_group_worker.py
git commit -m "feat: execute strategies from local websocket triggers"
```

### Task 6: Durable cross-symbol tracking, quantity locks, and dual market exits

**Files:**
- Modify: `backend/app/models.py`
- Modify: `backend/app/core/schema_compat.py`
- Create: `backend/alembic/versions/20260825_19_cross_symbol_aggregates.py`
- Create: `backend/app/services/group_aggregation_repository.py`
- Create: `backend/app/services/cross_symbol_executor.py`
- Modify: `backend/app/services/live_symbol_executor.py`
- Test: `backend/tests/test_cross_symbol_models.py`
- Create: `backend/tests/test_group_aggregation_repository.py`
- Create: `backend/tests/test_cross_symbol_executor.py`
- Modify: `backend/tests/test_execution_migrations.py`

**Interfaces:**
- Produces persistent `GroupTargetSelection`, `CrossSymbolAggregateGroup`, `CrossSymbolAggregateLeg`, and `ExecutionQuantityLock`.
- Produces repository methods `publish_candidate_snapshot`, `upsert_tracking_group`, `freeze_and_lock`, `apply_leg_fill`, and `complete_group`.
- Produces `CrossSymbolExecutor.on_market_change(group_id, source_run_id)` owned by the source symbol executor.

- [ ] **Step 1: Write RED model/repository tests**

```python
def test_tracking_group_does_not_reserve_target_but_freeze_does(session, repo):
    group = repo.upsert_tracking_group(source_batch_id=11, target_cycle_id=22, plan=PLAN)
    assert repo.target_locked_quantity(22) == D("0")
    frozen = repo.freeze_and_lock(group.id, expected_version=group.version)
    assert frozen.status == "prepared"
    assert repo.target_locked_quantity(22) == PLAN.target_quantity


def test_target_first_batch_shortage_allocates_confirmed_fill_oldest_first(repo):
    repo.seed_target_batches((batch(1, remaining="0.4"), batch(2, remaining="2")))
    repo.apply_leg_fill(TARGET_LEG_ID, fill_id="f1", quantity=D("1"), price=D("68000"))
    assert repo.remaining(1) == D("0")
    assert repo.remaining(2) == D("1.4")
```

Cover active-lock oversubscription rejection, no timeout-only lock release, source batch exclusive ownership, target reference-version reset before prepare, no retarget after prepare, and fill replay idempotency.

- [ ] **Step 2: Run RED, implement migration/models/repository, run GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_cross_symbol_models.py backend/tests/test_group_aggregation_repository.py backend/tests/test_execution_migrations.py`

- [ ] **Step 3: Write RED source-owned two-leg tests**

```python
async def test_eth_source_executor_submits_eth_and_btc_close_legs():
    executor, gate = cross_executor_fixture(source="ETH_USDT", target="BTC_USDT")
    await executor.fire(GROUP_ID)
    assert [(o.contract, o.reduce_only, o.tif, o.price) for o in gate.orders] == [
        ("ETH_USDT", True, "ioc", D("0")),
        ("BTC_USDT", True, "ioc", D("0")),
    ]
    assert all(o.owner_symbol == "ETH_USDT" for o in gate.orders)
```

Cover source-first submission, target rejection, either-leg partial fill, unknown result recovered by client ID, retry of only remaining planned quantity, target becoming SOL while prepared still completing BTC, stale source/target quote rejection, minimum-contract notional fallback to normal TP, and BTC executor not duplicating the target order.

- [ ] **Step 4: Implement executor integration and run GREEN**

Use existing `GateOrdinaryOrderCoordinator` and `GateFillRecovery`; both legs are pre-persisted ordinary reduce-only market IOC intents with distinct deterministic client tags. Apply only confirmed user trades and keep the lock until both leg terminal quantities are proven.

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_cross_symbol_executor.py backend/tests/test_group_aggregation_repository.py backend/tests/test_execution_repository.py backend/tests/test_order_reconciler.py backend/tests/test_gate_futures_orders.py`

- [ ] **Step 5: Commit Task 6**

```powershell
git add backend/app/models.py backend/app/core/schema_compat.py backend/alembic/versions/20260825_19_cross_symbol_aggregates.py backend/app/services/group_aggregation_repository.py backend/app/services/cross_symbol_executor.py backend/app/services/live_symbol_executor.py backend/tests/test_cross_symbol_models.py backend/tests/test_group_aggregation_repository.py backend/tests/test_cross_symbol_executor.py backend/tests/test_execution_migrations.py
git commit -m "feat: execute durable cross-symbol aggregate exits"
```

### Task 7: Grouped audit, statistics, and web console

**Files:**
- Modify: `backend/app/api/position_audit.py`
- Modify: `backend/app/services/position_audit.py`
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `backend/app/services/arbitrage_statistics.py`
- Test: `backend/tests/test_position_audit_api.py`
- Test: `backend/tests/test_statistics_api.py`
- Modify: `frontend/src/pages/StrategiesPage.tsx`
- Modify: `frontend/src/pages/StrategyEditorPage.tsx`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Modify: `frontend/src/pages/PositionRecordsPage.tsx`
- Modify: `frontend/src/pages/strategy-pages.test.tsx`
- Modify: `frontend/src/pages/position-audit.test.tsx`
- Modify: `frontend/src/pages/operational-pages.test.tsx`
- Modify: `frontend/src/styles/global.css`

**Interfaces:**
- Group list/editor consumes Task 3 API.
- Audit returns group → symbol → side projections plus `cross_symbol_aggregate` rate/tracker fields.
- Statistics retain actual fill PnL and add group/source/target dimensions.

- [ ] **Step 1: Write RED backend projection tests**

```python
def test_audit_groups_symbols_and_displays_target_based_share(client, seeded_group):
    payload = client.get("/api/position-audit/layers").json()[0]
    eth = next(row for row in payload["symbols"] if row["contract"] == "ETH_USDT")
    aggregate = eth["cross_symbol_aggregate"]
    assert aggregate["target_contract"] == "BTC_USDT"
    assert aggregate["target_layer_count"] == 10
    assert aggregate["selection_share"] == "0.05"
    assert "virtual_price" not in aggregate
```

Cover actual realized fill PnL separate from projected virtual PnL, group filters, source ownership, target oldest-to-newest allocations, and old one-symbol audit compatibility.

- [ ] **Step 2: Run RED, implement backend projections, run GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py backend/tests/test_position_audit_service.py`

- [ ] **Step 3: Write RED frontend interaction tests**

Test multi-select Gate contracts, per-row leverage/margin, shared rules, runtime add symbol, per-symbol start/exit-only/close-all, group-separated audit, cross-symbol PnL text, and absence of cross-symbol virtual price.

```tsx
expect(screen.getByText('目标 BTC_USDT 多仓 · 参考10层 · 比例5.00% · 聚合1张')).toBeInTheDocument()
expect(screen.getByText('跨币种聚合盈亏 1.25%')).toBeInTheDocument()
expect(screen.queryByText(/虚拟聚合价/)).not.toBeInTheDocument()
```

- [ ] **Step 4: Run RED, implement pages, run GREEN/build**

Run from `frontend/`:

```powershell
npm test -- --run
npm run build
```

- [ ] **Step 5: Commit Task 7**

```powershell
git add backend/app/api/position_audit.py backend/app/services/position_audit.py backend/app/schemas/position_audit.py backend/app/services/arbitrage_statistics.py backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py frontend/src/pages frontend/src/styles/global.css
git commit -m "feat: manage and audit multi-symbol groups"
```

### Task 8: End-to-end recovery, documentation, review, and production cutover

**Files:**
- Modify: `compose.yaml`
- Modify: `.env.example`
- Modify: `README.md`
- Create: `backend/tests/test_live_group_recovery.py`
- Modify: implementation files only for failures directly exposed by end-to-end verification.

**Interfaces:**
- Adds fail-closed `LIVE_GROUP_ID` and `LIVE_RUNTIME_MODE=group_websocket`; legacy mode stays explicit for rollback.
- Produces documented backup, shadow-validation, old-condition-order retirement, migration, start, health, and rollback procedure.

- [ ] **Step 1: Write RED end-to-end recovery tests**

Build a real SQLite test database and fake Gate transport covering startup snapshot → subscriptions → quotes → local replenishment → local TP → cross-symbol tracking → dual IOC → one-leg crash → restart → exact fill recovery. Assert no `create_price_triggered` intent exists in group WebSocket mode.

- [ ] **Step 2: Run RED, connect the complete runtime, run focused GREEN**

Run: `backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_live_group_recovery.py backend/tests/test_live_group_worker.py backend/tests/test_cross_symbol_executor.py`

- [ ] **Step 3: Update operational configuration and exact rollback documentation**

`compose.yaml` passes `LIVE_RUNTIME_MODE` and `LIVE_GROUP_ID`. `.env.example` documents bounded live values without real credentials. README uses the existing SQLite online-backup procedure, requires `PRAGMA integrity_check`, preserves the backup off-host, and defines rollback as stopping worker, restoring the prior image/config and the verified pre-migration backup—never `docker compose down -v`.

- [ ] **Step 4: Run fresh full verification**

Backend from repository root:

```powershell
backend/.venv/Scripts/python.exe -m pytest -q
backend/.venv/Scripts/python.exe -m compileall -q backend/app backend/alembic
git diff --check
```

Frontend from `frontend/`:

```powershell
npm test -- --run
npm run build
```

Compose and migration:

```powershell
docker compose config
backend/.venv/Scripts/python.exe -m pytest -q backend/tests/test_execution_migrations.py backend/tests/test_database.py
```

- [ ] **Step 5: Request whole-branch code review and resolve every Critical/Important finding**

Review from merge-base through HEAD against the spec and this plan, emphasizing account isolation, source ownership, target-based ratio, stale quotes, lock release proof, partial fills, idempotent recovery, absence of new price orders, and live rollback.

- [ ] **Step 6: Commit verified implementation**

```powershell
git add compose.yaml .env.example README.md backend/tests/test_live_group_recovery.py
git commit -m "docs: prepare websocket group production cutover"
```

- [ ] **Step 7: Merge and push only after green branch verification**

Merge the reviewed feature branch into `main`, rerun the full backend/frontend/build verification on merged `main`, then push `main` to `origin`. Never force-push.

- [ ] **Step 8: Perform controlled server deployment**

On `myserver`, deploy in `/opt/gate-quant-console` using the README fail-fast upgrade sequence:

1. Record current Git SHA, container image IDs, Compose status, worker health, Gate/local positions, ordinary orders, price-triggered orders, and active unknown intents.
2. Stop API and worker writers; keep the current web state available only if it cannot mutate data.
3. Create SQLite online backup, run `PRAGMA integrity_check`, copy it off-host, and perform the documented restore rehearsal.
4. Pull the exact reviewed commit and build images without deleting volumes.
5. Run application `Database.migrate()` and verify Alembic revision `20260825_19` plus backfilled current one-symbol group.
6. Start in shadow mode: production WebSocket reads and decision audit enabled, trading writes disabled. Compare live quotes, target selection, ratios, and projected triggers with Gate for a bounded observation window.
7. Stop the legacy worker. Reconcile every strategy-owned old price-triggered order; cancel only those proven to belong to this strategy and record terminal state/fills.
8. Enable `LIVE_RUNTIME_MODE=group_websocket` for the migrated current group and start worker.
9. Verify worker stream health, group/symbol state, Gate/local long-short equality, zero unexplained orders, no new Gate price-triggered orders, private fill ingestion, and web audit.
10. Keep off-host backup and prior image/config. If any invariant fails, stop the new worker and execute the documented rollback; do not improvise database edits.

- [ ] **Step 9: Post-deploy observation and handoff**

Observe at least one complete WebSocket reconnect or controlled restart recovery and, if safely reachable, one minimum-size local trigger path. Report exact deployed SHA, database revision, group/symbol states, worker health, Gate/local position equality, remaining ordinary/condition orders, and whether any part stayed disabled for safety.
