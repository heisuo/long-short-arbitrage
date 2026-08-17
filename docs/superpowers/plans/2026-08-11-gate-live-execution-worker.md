# Gate Live Execution Worker Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking. Do not use subagents for this plan.

**Goal:** Complete the approved Gate dual-side execution engine, prove it with deterministic exchange simulations and a bounded real-market smoke test, then run `SOXL_USDT` live with 0.5 USDT base margin, 20x cross leverage, no opening double, cycle mode, and the existing default replenishment/take-profit tables.

**Architecture:** Keep `GateTradingClient` as the only signed-write boundary and `OrderReconciler` as the only order lifecycle facade. Add a durable `ExecutionWorker` that recovers exchange truth before every active session, advances each side independently from persisted fills and virtual batches, manages one replenishment and one aggregate take-profit price order per side, and pauses closed on ambiguity. Live authority is a separate, explicit, bounded capability requiring server configuration, a live trading connection, a contract allowlist, and per-order/account caps; observer and TestNet behavior remain safe by default.

**Tech Stack:** Python 3.10, asyncio, FastAPI, SQLAlchemy 2, SQLite WAL, Alembic, httpx/websockets, pytest, React/Vitest, Docker Compose.

---

## Fixed release configuration

- Contract: `SOXL_USDT`, Gate USDT perpetual, integer contracts only.
- Current public rule baseline: multiplier `0.01`, minimum size `1`, tick `0.01`, maximum leverage `50`.
- Strategy: `cycle_mode=cycle`, `leverage=20`, `base_margin_usdt=0.5`, `opening_double_enabled=false`, default 30 replenishment layers and four take-profit tiers.
- Initial quantity is calculated with `floor(0.5 * 20 / (last_price * 0.01))`; at a last price near 133.9 this is 7 contracts and is recalculated immediately before dispatch.
- Because SOXL contracts are integer-only, each completed aggregate exit adds exactly 10% of the rolling base's original quantity to a durable entitlement carry. Only whole executable contracts are added to the tail exit; the fractional remainder survives restarts and base promotion. For a 7-contract base the first events authorize 0, 1, 1, 0, ... base contracts and total exactly 7 over ten completed exits.
- Budget rate `70%`, fee buffer `20%`, MMR actions exactly follow the approved design (`250/200/150/120%`).
- Live account must begin with no position and no ordinary/price-triggered orders for `SOXL_USDT`; current read-only preflight observed total/available `299.99`, position mode `dual`, zero position margin, zero order margin, and no open orders.
- Statistics never label unrealized position PnL as arbitrage profit. Per contract and side, principal quantity/margin/average/mark/unrealized PnL are shown separately from realized managed-exit gross PnL, fees, funding and net arbitrage profit, with current-cycle, today and all-time buckets.
- No order is sent until Tasks 1–8 and their verification gates pass. The first live write is Task 9's bounded smoke; autonomous cycling is Task 10.

## File responsibility map

- `backend/app/core/config.py`: default-off execution authority and bounded live limits.
- `backend/app/services/execution_authority.py`: immutable environment/contract/risk capability checked before each signed write.
- `backend/app/services/execution_state.py`: immutable projection of one run and its two side cycles from durable rows.
- `backend/app/services/execution_engine.py`: one-tick orchestration; no raw HTTP and no ORM session ownership.
- `backend/app/services/execution_recovery.py`: exchange/local reconciliation and safe restart decision.
- `backend/app/execution_worker.py`: unique lease, stream/poll lifecycle, health, pause, and notifications.
- `backend/app/api/runs.py`, `backend/app/schemas/runs.py`: CSRF-protected start/pause/stop/emergency commands and redacted status.
- `backend/alembic/versions/20260811_11_execution_worker.py`: durable runtime command and risk state.
- `backend/app/cli/live_smoke.py`: bounded open-long/open-short/close-long/close-short real-market proof; never starts a loop.
- Existing `gate_trading_client.py`, `order_reconciler.py`, and `execution_repository.py`: extend narrowly; do not create a second transport or order path.

### Task 1: Add explicit bounded live execution authority

**Files:**
- Create: `backend/app/services/execution_authority.py`
- Modify: `backend/app/core/config.py`
- Modify: `.env.example`
- Modify: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_execution_authority.py`
- Test: `backend/tests/test_gate_trading_live_guard.py`

- [x] **Step 1: Write failing authority tests**

```python
def test_live_authority_requires_every_gate_and_exact_contract():
    settings = settings_for_test(
        EXECUTION_MODE="live",
        LIVE_TRADING_ACK="GATE_LIVE_REAL_FUNDS",
        LIVE_ALLOWED_CONTRACTS="SOXL_USDT",
        LIVE_MAX_LEVERAGE="20",
        LIVE_MAX_BASE_MARGIN_USDT="0.5",
        LIVE_MAX_ORDER_CONTRACTS="100",
        LIVE_MAX_STRATEGY_MARGIN_USDT="210",
    )
    authority = ExecutionAuthority.from_settings(settings)
    authority.assert_write(
        environment="live", contract="SOXL_USDT", leverage=Decimal("20"),
        base_margin_usdt=Decimal("0.5"), order_contracts=Decimal("7"),
        projected_margin_usdt=Decimal("0.5"),
    )
    with pytest.raises(ExecutionAuthorityDenied):
        authority.assert_write(
            environment="live", contract="BTC_USDT", leverage=Decimal("20"),
            base_margin_usdt=Decimal("0.5"), order_contracts=Decimal("1"),
            projected_margin_usdt=Decimal("0.5"),
        )
```

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_authority.py backend/tests/test_gate_trading_live_guard.py`

Expected: FAIL because `ExecutionAuthority` and live settings do not exist.

- [x] **Step 3: Implement the minimal capability**

Implement a frozen `ExecutionAuthority` with modes `observer|testnet|live`. `live` requires the exact acknowledgement, non-empty canonical allowlist, and positive caps. Change the trading client write guard to require a capability supplied by controlled construction; callers cannot pass booleans to bypass it. Preserve default TestNet-only smoke behavior and ensure live credentials never become valid when mode is `observer` or `testnet`.

- [x] **Step 4: Run GREEN and regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_authority.py backend/tests/test_gate_trading_live_guard.py backend/tests/test_gate_futures_orders.py backend/tests/test_gate_trading_preflight.py`

- [x] **Step 5: Commit**

Run: `git add .env.example backend/app backend/tests && git commit -m "Gate live writes behind bounded authority"`

### Task 2: Persist worker command, side triggers, and risk state

**Files:**
- Modify: `backend/app/models.py`
- Create: `backend/alembic/versions/20260811_11_execution_worker.py`
- Modify: `backend/app/core/schema_compat.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_worker_models.py`
- Test: `backend/tests/test_execution_migrations.py`

- [x] **Step 1: Write failing migration/repository tests**

```python
def test_cycle_state_persists_exact_replenishment_and_take_profit_targets(repository):
    cycle = prepared_running_cycle(repository)
    updated = repository.update_cycle_trackers(
        cycle.id, expected_version=cycle.version,
        next_layer=2, armed=True, extremum_price=Decimal("120"),
        replenishment_target=Decimal("120.60"), peak_profit_rate=Decimal("2.20"),
        active_tier=2, take_profit_target=Decimal("118.80"),
    )
    assert updated.replenishment_target == Decimal("120.60")
    assert updated.take_profit_target == Decimal("118.80")
```

Cover optimistic versions, target/armed pairs, command sequence, last processed market timestamp, risk zone, consecutive REST failures, and immutable run config snapshot.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker_models.py backend/tests/test_execution_migrations.py`

- [x] **Step 3: Implement migration and repository transitions**

Add only the state required for deterministic restart. Commands are monotonic (`start|pause|stop|emergency_close` plus sequence); tracker updates are compare-and-swap; a cycle cannot advance a layer without a terminal filled replenishment and cannot complete without zero remaining virtual quantity.

- [x] **Step 4: Run GREEN and schema compatibility tests**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker_models.py backend/tests/test_execution_migrations.py backend/tests/test_execution_repository.py`

- [x] **Step 5: Commit**

Run: `git add backend && git commit -m "Persist autonomous execution worker state"`

### Task 3: Build deterministic run projection and decision engine

**Files:**
- Create: `backend/app/services/execution_state.py`
- Create: `backend/app/services/execution_engine.py`
- Test: `backend/tests/test_execution_engine.py`
- Test: `backend/tests/test_execution_engine_paths.py`

- [x] **Step 1: Write failing decision tests**

Use real domain functions and repository fixtures to prove:

```python
async def test_first_tick_opens_equal_long_and_short_from_margin(engine):
    actions = await engine.decide(empty_soxl_run(last=Decimal("133.92")))
    assert [(a.side, a.quantity, a.purpose) for a in actions] == [
        (Side.LONG, Decimal("7"), "initial"),
        (Side.SHORT, Decimal("7"), "initial"),
    ]

async def test_long_replenishment_tracks_lower_extremum_and_replaces_only_changed_target(engine):
    state = long_after_fill(price=Decimal("100"), current=Decimal("97"))
    first = await engine.decide(state)
    second = await engine.decide(state.with_price(Decimal("96")))
    assert first.one_price_order.trigger_price == Decimal("97.49")
    assert second.one_price_order.trigger_price == Decimal("96.48")
    assert second.cancel_order_id == first.one_price_order.managed_order_id
```

Add mirrored short paths, unchanged extrema, 30 layers, base promotion after 10% depletion, four TP tier upgrades, one-batch no-TP, cycle completion/reopen, partial fills, stale prices, and exact quantity/tick rounding.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine.py backend/tests/test_execution_engine_paths.py`

- [x] **Step 3: Implement pure decisions**

The engine receives `ExecutionState` plus a validated market/account snapshot and returns typed actions. It never performs I/O. It permits at most one external action per side per tick, always processes terminal fills before new orders, and never creates a replacement until the prior condition order is durably terminal.

- [x] **Step 4: Run GREEN and domain regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine.py backend/tests/test_execution_engine_paths.py backend/tests/test_replenishment_state.py backend/tests/test_take_profit_state.py backend/tests/test_virtual_ledger.py backend/tests/test_execution_pricing.py`

- [x] **Step 5: Commit**

Run: `git add backend && git commit -m "Decide dual-side strategy actions deterministically"`

### Task 4: Execute and compensate the dual initial open

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/order_reconciler.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_dual_initial_open.py`

- [x] **Step 1: Write failing lifecycle tests**

Cover both fills, long-only fill, short-only fill, rejection, timeout accepted by Gate, timeout absent from Gate, partial fill, process crash after each durable boundary, and compensation close failure. Required result:

```python
assert result.status == "running"
assert result.long_batch.quantity == Decimal("7")
assert result.short_batch.quantity == Decimal("7")
```

If only one side exists after the single allowed recovery pass, submit one reduce-only close for exactly that observed side, confirm zero, mark run paused, and emit a critical trading event. Never retry an unresolved create blindly.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_dual_initial_open.py`

- [x] **Step 3: Implement coordinated open with durable pair identity**

Reuse `OrdinaryCreateRequest` and existing fill recovery; add only a pair-level coordinator that serializes durable preparation but may dispatch the two already-prepared permits concurrently. Gate fills, not requested quantities, create virtual batches.

- [x] **Step 4: Run GREEN and order lifecycle regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_dual_initial_open.py backend/tests/test_gate_futures_orders.py backend/tests/test_order_reconciler.py`

- [x] **Step 5: Commit**

Run: `git add backend && git commit -m "Open and compensate dual initial positions"`

### Task 5: Manage replenishment and aggregate trailing take-profit orders

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_replenishment_orders.py`
- Test: `backend/tests/test_execution_take_profit_orders.py`

- [ ] **Step 1: Write failing cancel/replace/trigger tests**

For both sides verify: activation without immediate fill; changed extremum causes cancel-then-create; unchanged extremum causes no write; cancel sees already-triggered parent and ingests child; trigger fills advance one layer; rejected trigger resets from current price only while still beyond the gap line; crossing back through the gap line disarms; TP uses exactly tail plus 10% of current base original quantity; partial reduce-only fills allocate tail first and base second; exhausted base promotes the next batch.

- [ ] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_replenishment_orders.py backend/tests/test_execution_take_profit_orders.py`

- [ ] **Step 3: Implement one active stream per side/purpose**

Use existing `PriceCreateRequest`, `CancelRequest`, `GatePriceOrderCoordinator`, fill recovery and repository stream uniqueness. Replacements wait for durable terminal state. Trigger prices are rounded conservatively using contract tick rules. A TP order is always reduce-only and cannot exceed the projected aggregate quantity.

- [ ] **Step 4: Run GREEN and recovery regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_replenishment_orders.py backend/tests/test_execution_take_profit_orders.py backend/tests/test_gate_price_orders.py backend/tests/test_gate_fill_recovery.py`

- [ ] **Step 5: Commit**

Run: `git add backend && git commit -m "Manage replenishment and aggregate exits"`

### Task 6: Add recovery, risk monitor, and fail-closed pause

**Files:**
- Create: `backend/app/services/execution_recovery.py`
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/notifications.py`
- Test: `backend/tests/test_execution_recovery.py`
- Test: `backend/tests/test_execution_risk_runtime.py`

- [ ] **Step 1: Write failing recovery/risk tests**

Cover restart at every order state, duplicate/late/out-of-order stream events, unexplained position, unknown ordinary/price order, stale market data, 3 REST failures, budget rejection, and every MMR threshold. Assert no create/cancel writes occur until reconciliation proves identity and quantities.

- [ ] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_recovery.py backend/tests/test_execution_risk_runtime.py`

- [ ] **Step 3: Implement bounded recovery and risk projection**

Recovery queries positions, ordinary orders, price orders and overlapping fills, then compares them with the durable namespace. `WARN` notifies; `STOP_ADDS` cancels known replenishment orders and preserves TP; `PAUSE/CRITICAL` preserve only proven reduce-only protection. Ambiguity pauses without market liquidation.

- [ ] **Step 4: Run GREEN and notification regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_recovery.py backend/tests/test_execution_risk_runtime.py backend/tests/test_notification_outbox.py`

- [ ] **Step 5: Commit**

Run: `git add backend && git commit -m "Recover execution and enforce runtime risk"`

### Task 7: Replace observer-only loop with authority-aware execution worker

**Files:**
- Create: `backend/app/execution_worker.py`
- Modify: `backend/app/worker.py`
- Modify: `backend/app/services/worker_runtime.py`
- Modify: `backend/app/schemas/worker.py`
- Modify: `docker-compose.yml`
- Test: `backend/tests/test_execution_worker.py`
- Test: `backend/tests/test_execution_worker_lifetime.py`

- [ ] **Step 1: Write failing worker lifetime tests**

Prove lease exclusivity, no writes before recovery, one-second tick cadence without overlap, immediate stop on lease loss, reconnect recovery, per-side serialization, live authority mismatch refusal, clean shutdown, uncaught exception pause, and no task/session growth over 10,000 synthetic ticks.

- [ ] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker.py backend/tests/test_execution_worker_lifetime.py`

- [ ] **Step 3: Implement execution loop while preserving observer mode**

`EXECUTION_MODE=observer` runs the existing observer unchanged. `testnet|live` constructs `ExecutionWorker`; it owns one account/contract lease, one bounded snapshot store, and one `OrderReconciler`. Stream events only mark data dirty; the serialized tick performs durable reconciliation/decisions.

- [ ] **Step 4: Run GREEN and worker regression**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker.py backend/tests/test_execution_worker_lifetime.py backend/tests/test_observer_worker.py backend/tests/test_observer_recovery.py`

- [ ] **Step 5: Commit**

Run: `git add backend docker-compose.yml && git commit -m "Run single-owner autonomous execution worker"`

### Task 8: Add audited run control, SOXL configuration, and separated arbitrage statistics

**Files:**
- Create: `backend/app/schemas/runs.py`
- Create: `backend/app/api/runs.py`
- Create: `backend/app/services/arbitrage_statistics.py`
- Create: `backend/app/schemas/statistics.py`
- Create: `backend/app/api/statistics.py`
- Modify: `backend/app/main.py`
- Modify: `frontend/src/api/client.ts`
- Modify: `frontend/src/pages/StrategyListPage.tsx`
- Create: `frontend/src/pages/ArbitrageStatisticsPage.tsx`
- Test: `backend/tests/test_runs_api.py`
- Test: `backend/tests/test_arbitrage_statistics.py`
- Test: `frontend/src/pages/run-controls.test.tsx`
- Test: `frontend/src/pages/arbitrage-statistics.test.tsx`

- [ ] **Step 1: Write failing API/UI tests**

Start requires enabled strategy, live trading connection, exact contract, server live authority and typed confirmation `SOXL_USDT`. Pause/stop are idempotent; emergency close requires a distinct confirmation. Responses expose no balance, key, holder ID or raw Gate body. Statistics prove that live unrealized loss remains in the principal panel and that only managed reduce-only fills are included in realized arbitrage PnL; fees and funding remain explicit components rather than being hidden in one number.

- [ ] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_runs_api.py`

Run: `PYTHONPATH=backend pytest -q backend/tests/test_arbitrage_statistics.py`

Run: `npm --prefix frontend test -- --run src/pages/run-controls.test.tsx`

- [ ] **Step 3: Implement commands and exact strategy snapshot**

Create/update the strategy with `cycle`, leverage `20`, base margin `0.5`, no double, default rules. Start only persists a command; the worker performs preflight and creates the run under lease. Attribute realized gross PnL from immutable exit-fill allocations against virtual-batch cost basis, use the fresh Gate position snapshot for principal unrealized PnL, and ingest funding as a separately identified contract cashflow. UI shows a permanent LIVE/real-funds warning plus per-symbol long/short principal and arbitrage panels for current cycle, today and all time.

- [ ] **Step 4: Run GREEN and builds**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_runs_api.py backend/tests/test_strategies_api.py backend/tests/test_arbitrage_statistics.py`

Run: `npm --prefix frontend test -- --run && npm --prefix frontend run build`

- [ ] **Step 5: Commit**

Run: `git add backend frontend && git commit -m "Control runs and separate arbitrage statistics"`

### Task 9: Prove the real Gate write path with a bounded SOXL smoke

**Files:**
- Create: `backend/app/cli/live_smoke.py`
- Modify: `README.md`
- Test: `backend/tests/test_live_smoke_cli.py`

- [ ] **Step 1: Write failing safety-gate tests**

The CLI defaults to read-only and requires all of: `--execute`, `--yes`, `--connection-id`, `--symbol SOXL_USDT`, `--max-contracts 7`, `--max-notional-usdt 11`, live authority, zero initial positions/orders, and fresh ticker. It must refuse any other contract or larger order.

- [ ] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_live_smoke_cli.py`

- [ ] **Step 3: Implement fixed smoke sequence**

Sequence: read-only preflight → ensure dual cross 20x → open 7 long → prove fill/position → open 7 short → prove both sides → close long reduce-only → close short reduce-only → recover fills → prove zero positions, zero ordinary orders, zero price orders. On any ambiguous write, stop and report the durable run/intent IDs instead of submitting another write.

- [ ] **Step 4: Run local simulated GREEN, then execute once on server**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_live_smoke_cli.py backend/tests/test_testnet_smoke_cli.py`

Real execution acceptance: final Gate snapshot contains two zero-size dual cross positions for `SOXL_USDT`, no open orders, and the local audit has exactly four terminal ordinary orders.

- [ ] **Step 5: Commit smoke evidence without balances or credentials**

Run: `git add backend README.md && git commit -m "Prove bounded Gate live SOXL lifecycle"`

### Task 10: Deploy, start, and monitor the requested strategy

**Files:**
- Modify: `README.md`
- Runtime only: server `/opt/gate-quant-console/.env` and encrypted database connection row

- [ ] **Step 1: Run complete verification before deployment**

Run: `PYTHONPATH=backend pytest -q backend/tests`

Run: `python3 -m compileall -q backend/app`

Run: `npm --prefix frontend test -- --run && npm --prefix frontend run build`

Run: `docker compose config`

- [ ] **Step 2: Back up and deploy without copying plaintext secrets**

Create a verified SQLite online backup and encrypted `.env` backup, deploy the committed tree, install Docker/Compose if still absent, and enter Gate/PushPlus secrets only through hidden server input into encrypted application storage.

- [ ] **Step 3: Start with live authority but no run**

Validate health, migrations, encrypted connection, Gate account identity, dual mode, cross 20x capability, SOXL rules, empty positions/orders, PushPlus dispatch, and worker lease.

- [ ] **Step 4: Start the exact SOXL strategy and observe first cycle**

Persist the start command for the exact strategy snapshot. Confirm both 7-contract initial fills, two virtual base batches, independent side cycles, no unexpected ordinary orders, and at most the expected managed condition orders. Keep monitoring through the first replenishment or aggregate take-profit event; any mismatch pauses automatically.

- [ ] **Step 5: Record final operational handoff**

Report deployment URL, service status, run ID, exact strategy snapshot, current positions/order counts, worker health, and safe pause/stop/emergency commands. Never report API secrets, full account balance history or server password.

---

## Plan self-review

- Spec coverage: dual initial open, callback replenishment, tail+10% base aggregate TP with integer entitlement carry, rolling base promotion, independent cycling, recovery, budget/MMR, notifications, run controls, separated principal/arbitrage statistics, deployment and live proof are each mapped to a task.
- No live order occurs before deterministic tests, full regression and a separately bounded smoke.
- Types remain consistent with existing `Decimal`, integer Gate contract sizes, `Side`, `OrderReconciler`, `ExecutionRepository`, and immutable run snapshots.
- The plan deliberately excludes multi-exchange support, manual position adoption, decimal-size contracts, multiple strategies per account/contract, automatic liquidation on ambiguity, and any withdrawal capability.
