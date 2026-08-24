# Cross-First-Order Aggregation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an opt-in, hot-toggleable cross-direction first-order aggregation system with fixed reference quantities, anchor-price refill, capacity-preserving same-side exits, exact two-leg recovery, and auditable Web configuration.

**Architecture:** Keep quantity and signed-price math in pure domain modules. Persist reference inventory and cross-group reservations before extending the durable Gate order pipeline; repositories apply confirmed fills idempotently, and the engine only decides from versioned projections. The feature remains default-off through migration, deployment, and post-deployment verification.

**Tech Stack:** Python 3.12, Decimal/Fraction, FastAPI, Pydantic v2, SQLAlchemy 2, Alembic, SQLite WAL, pytest, React 19, TypeScript, Vitest, Gate USDT perpetual price-triggered market orders, PushPlus.

**Approved design:** `docs/superpowers/specs/2026-08-21-cross-first-order-aggregate-design.md`

---

## File map

- Create `backend/app/domain/execution/cross_aggregate.py` for pure ratio, rounding and signed virtual-price calculations.
- Create `backend/app/domain/execution/base_refill.py` for deficit, trigger direction and weighted reference-price calculations.
- Create `backend/alembic/versions/20260821_14_cross_aggregate_foundation.py` for all new persisted state.
- Modify `backend/app/models.py` and `backend/app/core/schema_compat.py` for ORM and fresh-schema parity.
- Modify strategy schemas/API/services and worker snapshots for default-off configuration and hot updates.
- Modify projection, engine, repository, action executor, Gate adapter and reconciler for refill and cross-group lifecycle.
- Modify position-audit API and React pages for exact audit data and display-only two-decimal formatting.
- Modify notification/statistics services for deduplicated events and realized completed-group profit only.

## Task 1: Pure cross-aggregate mathematics

**Files:**
- Create: `backend/app/domain/execution/cross_aggregate.py`
- Modify: `backend/app/domain/execution/types.py`
- Test: `backend/tests/test_cross_aggregate.py`

- [x] **Step 1: Write the failing 24/8 and layer-decay tests**

```python
def test_twenty_four_contracts_at_fifty_percent_aggregates_eight():
    result = plan_cross_aggregate(
        initiator_side=Side.LONG,
        initiator_reference_quantity=D("24"),
        initiator_reference_price=D("300"),
        opposite_reference_price=D("100"),
        opposite_layer_count=1,
        size_step=D("1"),
    )
    assert result.selection_share == D("0.5")
    assert result.aggregate_quantity == D("8")
    assert result.net_quantity == D("16")
    assert result.virtual_price == D("400")


def test_two_opposite_layers_rounds_four_point_eight_to_five():
    result = plan_cross_aggregate(
        Side.LONG, D("24"), D("100"), D("90"), 2, D("1")
    )
    assert result.selection_share == D("0.25")
    assert result.raw_aggregate_quantity == D("4.8")
    assert result.aggregate_quantity == D("5")
```

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_cross_aggregate.py`

Expected: collection fails because `cross_aggregate` does not exist.

- [x] **Step 3: Implement immutable `CrossAggregatePlan` and `plan_cross_aggregate`**

Use `Fraction` for `r=1/(2*N)`, `raw_x=S*r/(1+r)`, half-up step rounding with minimum one step, `Q=S-x`, and `Pv=(S*Pi-x*Po)/Q`. Validate strict Decimal inputs, step alignment, `N` in 1..30, positive prices/quantities, `x<S` and positive virtual price.

- [x] **Step 4: Add short-side, invalid-input and fixed-reference tests**

The tests must prove current remaining quantity is not an input and cannot shrink the planned eight contracts.

- [x] **Step 5: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_cross_aggregate.py backend/tests/test_virtual_ledger.py`

Commit: `git add backend/app/domain/execution/cross_aggregate.py backend/app/domain/execution/types.py backend/tests/test_cross_aggregate.py && git commit -m "feat: add cross aggregate domain math"`

## Task 2: Database and ORM foundation

**Files:**
- Create: `backend/alembic/versions/20260821_14_cross_aggregate_foundation.py`
- Modify: `backend/app/models.py`
- Modify: `backend/app/core/schema_compat.py`
- Test: `backend/tests/test_execution_worker_models.py`
- Test: `backend/tests/test_execution_models.py`
- Test: `backend/tests/test_execution_migrations.py`

- [x] **Step 1: Write failing model/migration tests**

Assert: strategy flag defaults false; run runtime defaults `disabled`; reference batch/quantity/price form an all-null or all-present triple; group/allocation Decimal and status checks hold; `base_refill` is non-reduce-only; `cross_take_profit` is reduce-only and has a complete group/leg binding.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker_models.py backend/tests/test_execution_models.py backend/tests/test_execution_migrations.py -k 'cross or reference or purpose'`

- [x] **Step 3: Add the exact ORM fields**

```python
StrategyConfig.cross_first_order_aggregate_enabled: bool = False
ExecutionRunRuntime.cross_first_order_aggregate_status: str = "disabled"
ExecutionCycleRuntime.rolling_base_reference_average_price: Decimal | None
ExecutionCycleRuntime.rolling_base_refill_order_id: int | None
ExecutionCycleRuntime.rolling_base_reference_version: int = 1
ManagedOrder.cross_aggregate_group_id: int | None
ManagedOrder.cross_aggregate_leg: str | None
```

Create `CrossAggregateGroup` with immutable planned quantities/prices, both cycle IDs, tracker fields, status, timestamps and version. Create `CrossAggregateAllocation` with group, leg, batch, planned quantity and applied quantity.

- [x] **Step 4: Add revision 14 and schema compatibility**

Set down revision to `20260814_13`. Backfill all existing strategies false and run runtimes disabled. Rebuild managed-order checks and add indexes for one active refill stream per cycle and one active order per group leg. Make schema-compat definitions byte-for-byte equivalent in columns, checks and indexes.

- [x] **Step 5: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_worker_models.py backend/tests/test_execution_models.py backend/tests/test_execution_migrations.py`

Expected: upgrade from revision 13, safe downgrade with no feature rows, downgrade refusal with feature rows, `foreign_key_check` and `quick_check` all pass.

Commit: `git add backend/alembic/versions/20260821_14_cross_aggregate_foundation.py backend/app/models.py backend/app/core/schema_compat.py backend/tests/test_execution_worker_models.py backend/tests/test_execution_models.py backend/tests/test_execution_migrations.py && git commit -m "feat: add cross aggregate persistence foundation"`

## Task 3: Strategy configuration and run snapshots

**Files:**
- Modify: `backend/app/schemas/strategies.py`
- Modify: `backend/app/api/strategies.py`
- Modify: `backend/app/services/strategies.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/app/services/execution_projection.py`
- Test: `backend/tests/test_strategies_api.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing tests**

Test omitted create=false, explicit true, ordinary edit, clone, response, worker snapshot, and legacy snapshot normalization to false.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py -k cross_first_order`

- [x] **Step 3: Flow a strict boolean through every layer**

Add `cross_first_order_aggregate_enabled` to create/update/response, scalar fields, clone, worker snapshot and projected execution state. Legacy persisted snapshots are normalized once during repository load; the engine never guesses.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py`

Commit: `git add backend/app/schemas/strategies.py backend/app/api/strategies.py backend/app/services/strategies.py backend/app/services/live_execution_worker.py backend/app/services/execution_projection.py backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py && git commit -m "feat: persist cross aggregate strategy option"`

## Task 4: Rolling-base refill domain

**Files:**
- Create: `backend/app/domain/execution/base_refill.py`
- Modify: `backend/app/domain/execution/types.py`
- Test: `backend/tests/test_base_refill.py`

- [x] **Step 1: Write failing refill tests**

```python
def test_long_two_remaining_arms_twenty_two_at_anchor():
    plan = plan_base_refill(
        Side.LONG, D("24"), D("2"), D("100"), D("90"), D("1")
    )
    assert plan.quantity == D("22")
    assert plan.trigger_price == D("100")
    assert plan.trigger_direction == "rise_to_or_above"


def test_confirmed_fill_uses_actual_vwap():
    rebuilt = rebuild_reference(D("2"), D("100"), D("22"), D("100.05"))
    assert rebuilt.quantity == D("24")
    assert rebuilt.average_price == D("100.0458333333333333333333333")
```

Also cover short direction, full base=no plan, partial fills, fixed target, invalid step and fees excluded from reference price.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_base_refill.py`

- [x] **Step 3: Implement pure immutable planning and rebuild functions**

Use existing execution Decimal validators and Fraction-weighted averages. Never silently floor a deficit that is not step-aligned.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_base_refill.py backend/tests/test_execution_pricing.py`

Commit: `git add backend/app/domain/execution/base_refill.py backend/app/domain/execution/types.py backend/tests/test_base_refill.py && git commit -m "feat: add rolling base refill math"`

## Task 5: Persist rolling-base reference lifecycle

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/execution_projection.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing repository tests**

Cover initial reference ID/quantity/price; same-side exit reducing remaining without shrinking reference; promotion using promoted current remaining/price; old refill binding cleared atomically; confirmed partial/full refill VWAP; replay idempotence; stale versions rejected.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py -k 'rolling_base_reference or base_refill'`

- [x] **Step 3: Implement four explicit immediate-transaction methods**

```python
initialize_rolling_base_reference(cycle_id, batch_id, quantity, average_price)
promote_rolling_base_reference(cycle_id, expected_batch_id, next_batch_id)
bind_base_refill_order(cycle_id, expected_reference_version, order_id)
apply_confirmed_base_refill(order_id, exact_fill_delta, fill_vwap, fingerprint)
```

Each method must compare cycle/runtime/reference versions. Fill application changes remaining quantity and weighted reference price, not the fixed target.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py`

Commit: `git add backend/app/services/execution_repository.py backend/app/services/execution_projection.py backend/app/services/live_execution_worker.py backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py && git commit -m "feat: persist rolling base reference lifecycle"`

## Task 6: Preserve first-order aggregation capacity in same-side exits

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/domain/execution/types.py`
- Test: `backend/tests/test_execution_engine_paths.py`

- [x] **Step 1: Write failing long/short boundary tests**

For long, target below reference uses tail+base; target equal/above reference uses tail-only. Mirror for short. Assert tail-only has zero base allocation and the mode cannot revert after its order version is prepared.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py -k 'capacity or tail_only'`

- [x] **Step 3: Implement `allocation_mode`**

Add `Literal["aggregate", "tail_only"]` to decisions. Tail-only uses tail remaining/average, preserves tier/peak, and does not change base entitlement carry.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py backend/tests/test_virtual_ledger.py backend/tests/test_take_profit_state.py`

Commit: `git add backend/app/services/execution_engine.py backend/app/domain/execution/types.py backend/tests/test_execution_engine_paths.py && git commit -m "feat: preserve base capacity in favorable exits"`

## Task 7: Execute anchor-price base refills

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/app/services/order_reconciler.py`
- Test: `backend/tests/test_execution_engine_paths.py`
- Test: `backend/tests/test_gate_price_orders.py`
- Test: `backend/tests/test_order_reconciler.py`

- [x] **Step 1: Write failing lifecycle tests**

Assert one 22-contract `base_refill` condition-market order; no churn when reference/version/deficit is unchanged; cancel-confirm-recreate on change; pre-send crossed fallback; partial exact fill; old-base isolation after promotion.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py -k base_refill`

- [x] **Step 3: Implement one durable refill stream per cycle**

Tags bind run, side, reference version and attempt. Preserve `base_refill` through Gate child order and fill recovery. Reference mismatch blocks new dispatch until old cancellation is proven.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_execution_live_runtime.py`

Commit: `git add backend/app/services/execution_engine.py backend/app/services/execution_actions.py backend/app/services/gate_trading_client.py backend/app/services/order_reconciler.py backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py && git commit -m "feat: execute anchor price base refills"`

## Task 8: Persist cross-group reservations

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/execution_projection.py`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing reservation tests**

Create 24/8 only when initiator has one active batch, opposite has `N>=1`, total allocatable is at least eight, and no overlap exists. Prove oldest-first allocation, fixed reference price/quantity, insufficient-total rejection, stale/duplicate behavior and cancel-only-if-unsent.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py -k 'cross_group or cross_allocation'`

- [x] **Step 3: Implement atomic create/cancel/activate/drain/finalize methods**

Creation locks both cycle/runtime versions, calls pure math, stores immutable snapshots, reserves initiator `S` and opposite `x`, and increments both versions. Projection returns at most one nonterminal group per initiator and fails closed on malformed allocations.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py`

Commit: `git add backend/app/services/execution_repository.py backend/app/services/execution_projection.py backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py && git commit -m "feat: reserve cross aggregate groups"`

## Task 9: Execute and recover cross take-profit legs

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/app/services/order_reconciler.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_engine_paths.py`
- Test: `backend/tests/test_gate_price_orders.py`
- Test: `backend/tests/test_order_reconciler.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing decision tests**

Prove four-tier tracking uses `Q/Pv` and resets by group version; two reduce-only legs share trigger/group but have distinct legs; ordinary single-base TP is suppressed while the group owns the initiator.

- [x] **Step 2: Write failing recovery tests**

Cover either leg first, partial fills, unknown POST, rejection, restart between legs, replayed allocations and finalization only after both planned quantities are proven.

Also prove that a completed group in cycle mode reopens the initiator first order, recalculates `N/x/Pv` from the current opposite state, and starts a fresh four-tier tracker without the previous peak or tier.

- [x] **Step 3: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_execution_live_runtime.py -k 'cross_take_profit or cross_group'`

- [x] **Step 4: Implement durable two-leg execution**

Prepare both local rows/intents atomically; dispatch independently. Apply only confirmed fill deltas to that leg. Unknown/rejected status moves the group to draining and blocks overlap. Permit cycle reopen only after both legs finalize.

- [x] **Step 5: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_execution_live_runtime.py backend/tests/test_dual_initial_open.py`

Commit: `git add backend/app/services/execution_engine.py backend/app/services/execution_actions.py backend/app/services/gate_trading_client.py backend/app/services/order_reconciler.py backend/app/services/live_execution_worker.py backend/tests/test_execution_engine_paths.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_execution_live_runtime.py && git commit -m "feat: execute cross aggregate take profit legs"`

## Task 10: Runtime hot toggle

**Files:**
- Modify: `backend/app/schemas/strategies.py`
- Modify: `backend/app/api/strategies.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_strategies_api.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing endpoint tests**

Cover enable, idempotent repeat, unique active run, snapshot mismatch, transient create/cancel rejection, live authority, audit old/new values, and disable to draining.

- [x] **Step 2: Run RED**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py -k cross_first_order_aggregate`

- [x] **Step 3: Implement the atomic PATCH**

Add `PATCH /api/strategies/{id}/cross-first-order-aggregate`. Follow base-margin hot-update locking, extend transient checks to cancel intents, use `enabled_waiting_cycle` on enable, and safe `draining` on disable. Existing first orders are not retroactively grouped.

- [x] **Step 4: Run GREEN and commit**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py`

Commit: `git add backend/app/schemas/strategies.py backend/app/api/strategies.py backend/app/services/live_execution_worker.py backend/tests/test_strategies_api.py backend/tests/test_execution_live_runtime.py && git commit -m "feat: hot toggle cross aggregate strategy"`

## Task 11: Position audit API and page

**Files:**
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `backend/app/api/position_audit.py`
- Test: `backend/tests/test_position_audit_api.py`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Test: `frontend/src/pages/position-audit.test.tsx`

- [x] **Step 1: Write failing backend tests**

Base rows return config/runtime status, opposite side/layer count, theoretical ratio, fixed reference, `x`, `Q`, exact `Pv`, group version/status. Replenishment rows return null. Malformed state returns unavailable without hiding real layers.

- [x] **Step 2: Run backend RED, implement, run GREEN**

Run RED: `PYTHONPATH=backend pytest -q backend/tests/test_position_audit_api.py -k cross_aggregate`

Run GREEN: `PYTHONPATH=backend pytest -q backend/tests/test_position_audit_api.py`

- [x] **Step 3: Write failing frontend tests**

Render `活动中：50%（8张）· 虚拟价 400.00` plus disabled/waiting/draining/unavailable. Ensure `399.995` displays `400.00` through existing string/BigInt half-up logic.

- [x] **Step 4: Run frontend RED, implement one separate column, run GREEN**

Run: `npm --prefix frontend test -- --run src/pages/position-audit.test.tsx` before and after implementation.

- [x] **Step 5: Commit**

Commit: `git add backend/app/schemas/position_audit.py backend/app/api/position_audit.py backend/tests/test_position_audit_api.py frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/position-audit.test.tsx && git commit -m "feat: audit cross aggregate positions"`

## Task 12: Web configuration, notifications and statistics

**Files:**
- Modify: `frontend/src/pages/StrategyEditorPage.tsx`
- Test: `frontend/src/pages/strategy-pages.test.tsx`
- Modify: `backend/app/services/notification_dispatcher.py`
- Modify: `backend/app/services/arbitrage_statistics.py`
- Test: `backend/tests/test_notification_dispatcher.py`
- Test: `backend/tests/test_arbitrage_statistics.py`

- [x] **Step 1: Write failing Web tests**

New form defaults unchecked; server value loads; active mode leaves only this control editable; PATCH failure restores checkbox; draining is shown.

- [x] **Step 2: Run RED, implement and run GREEN**

Run: `npm --prefix frontend test -- --run src/pages/strategy-pages.test.tsx` before and after implementation.

- [x] **Step 3: Write failing notification/statistics tests**

Refill and each cross leg create deduplicated position-change notices when enabled. Unknown/rejected/allocation conflicts create deduplicated errors. Realized arbitrage profit posts once only after both legs finish and uses actual fills/fees.

- [x] **Step 4: Run RED, implement and run GREEN**

Run: `PYTHONPATH=backend pytest -q backend/tests/test_notification_dispatcher.py backend/tests/test_arbitrage_statistics.py -k 'base_refill or cross_aggregate'` before implementation, then both full files after.

- [x] **Step 5: Commit**

Commit: `git add frontend/src/pages/StrategyEditorPage.tsx frontend/src/pages/strategy-pages.test.tsx backend/app/services/notification_dispatcher.py backend/app/services/arbitrage_statistics.py backend/tests/test_notification_dispatcher.py backend/tests/test_arbitrage_statistics.py && git commit -m "feat: expose and report cross aggregate lifecycle"`

## Task 13: Full verification and disabled deployment

**Files:**
- Modify: `README.md` only if public configuration documentation needs the new option.
- Modify: `/home/heisuo/project/work/.codex-memory/workspace-memory.md` after verified deployment.

- [x] **Step 1: Run complete backend verification**

Run: `PYTHONPATH=backend pytest -q backend/tests && python3 -m compileall -q backend/app`

Expected: all tests pass and the test count is not below the pre-change baseline.

- [x] **Step 2: Run complete frontend verification**

Run: `npm --prefix frontend test -- --run && npm --prefix frontend run build`

Expected: all Vitest tests pass and production build succeeds.

- [x] **Step 3: Verify migration on database copies**

Upgrade a temporary revision-13 database and a fresh database. Verify all strategy flags false, then run `foreign_key_check`, `integrity_check`, `quick_check` and schema-compat startup.

- [x] **Step 4: Inspect the source result**

Run: `git diff --check && git status --short && git log --oneline -15`

Expected: no secrets, databases, archives or unrelated edits.

- [ ] **Step 5: Perform production read-only preflight**

Identify actual host, directory, compose services, worker PID/container, deployed commit/image, Gate SOXL positions, local active batches, ordinary/price orders, unknown intents and DB quick-check. Do not touch BTC or user-managed positions.

- [ ] **Step 6: Back up and deploy disabled**

Create and verify an SQLite online backup and application archive. Stop only affected services, migrate once, deploy the exact verified commit and recreate in health-checked order. Do not enable the new feature.

- [ ] **Step 7: Post-deployment acceptance**

Prove worker freshness, Gate/local SOXL quantity and layer equality, no unknown intent, reconciled active conditions, strategy and run snapshot both false, unchecked Web switch, correct audit rows and no repeated PushPlus error fingerprint.

- [ ] **Step 8: Record verified evidence**

Update workspace memory with exact test/build counts, revision, deployed commit/image, backup path and disabled status. Commit documentation only after checking it contains no credentials.

## Self-review checklist

- [x] Every approved design section maps to a task.
- [x] The 24/8 fixed-reference example fails before implementation and passes after.
- [x] Anchor refill and same-side capacity preservation are separate tested behaviors.
- [x] No cross leg reaches Gate before persistence, reservations and recovery pass.
- [x] Config false and runtime draining remain distinct.
- [x] Backend precision is exact; two-decimal rounding is display-only.
- [x] Deployment cannot enable the feature or change current positions automatically.
