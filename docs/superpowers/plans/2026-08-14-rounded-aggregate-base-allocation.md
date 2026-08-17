# Rounded Aggregate Base Allocation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace fractional carry-based aggregate exits with a durable rolling-base reference, `50% / tail layer` half-up contract rounding (minimum one contract), virtual trigger pricing, and oldest-first real batch deductions, then deploy the verified behavior to the live SOXL strategy.

**Architecture:** A pure ledger planner will produce one immutable authorization containing the virtual combination and the exact real per-batch deduction map. The execution cycle runtime will persist the rolling-base batch identity and fixed reference quantity; the engine will create orders from the plan and the repository will independently recompute and atomically enforce it after a proven full fill. A controlled migration/deployment will clear legacy carry and bind existing SOXL cycles from auditable initial-batch facts while all writers are stopped.

**Tech Stack:** Python 3.12, FastAPI, SQLAlchemy 2, Alembic, SQLite, pytest, React 18, TypeScript, Vitest, Docker Compose, Gate USDT perpetual API.

---

### Task 1: Pure rounded aggregate planner

**Files:**
- Modify: `backend/app/domain/execution/types.py`
- Modify: `backend/app/domain/execution/ledger.py`
- Test: `backend/tests/test_virtual_ledger.py`

- [x] **Step 1: Add failing planner tests**

Add focused tests that construct chronological `VirtualBatchView` values and assert an `AggregateExitPlan` with:

```python
assert plan.raw_base_quantity == Decimal("0.8")
assert plan.planned_base_quantity == Decimal("1")
assert plan.virtual_quantity == Decimal("22")
assert plan.actual_quantity == Decimal("22")
assert plan.base_allocations == ((base.id, Decimal("1")),)
```

Cover `.49` down, `.50` up, minimum one contract, no carry input/output, the three approved 21-tail cases, oldest-first allocation across multiple old batches, and exclusion of the current tail from base allocation.

- [x] **Step 2: Verify the new tests fail for the missing planner**

Run: `docker compose run --rm api pytest tests/test_virtual_ledger.py -q`

Expected: FAIL because `AggregateExitPlan` / `plan_rounded_aggregate_exit` do not exist.

- [x] **Step 3: Implement the minimal pure planner**

Define immutable allocation/plan values and implement:

```python
def plan_rounded_aggregate_exit(
    batches: tuple[VirtualBatchView, ...] | list[VirtualBatchView],
    *,
    tail_layer: int,
    rolling_base_batch_id: int,
    base_reference_quantity: Decimal,
    size_step: Decimal,
) -> AggregateExitPlan:
    raw = base_reference_quantity * aggregate_base_share(tail_layer)
    planned = max(round_half_up_to_step(raw, size_step), round_half_up_to_step(ONE, size_step))
    # Price the full planned quantity at the rolling base price, but allocate
    # only real older non-tail quantities, oldest first.
```

Validate a distinct active base/tail, a bound oldest base, positive fixed reference, layers 1–30, canonical quantities, and an executable full tail.

- [x] **Step 4: Run ledger tests green and refactor names**

Run: `docker compose run --rm api pytest tests/test_virtual_ledger.py -q`

Expected: PASS.

- [x] **Step 5: Commit the pure behavior**

```bash
git add backend/app/domain/execution/types.py backend/app/domain/execution/ledger.py backend/tests/test_virtual_ledger.py
git commit -m "feat: plan rounded aggregate exits"
```

### Task 2: Persist the rolling-base identity and fixed reference

**Files:**
- Modify: `backend/app/models.py`
- Modify: `backend/app/core/schema_compat.py`
- Modify: `backend/app/services/execution_state.py`
- Create: `backend/alembic/versions/20260814_13_rounded_aggregate_base.py`
- Test: `backend/tests/test_execution_worker_models.py`
- Test: `backend/tests/test_execution_migrations.py`
- Test: `backend/tests/test_schema_compatibility.py`

- [x] **Step 1: Add failing model and migration tests**

Assert that `execution_cycle_runtime` has nullable paired columns:

```python
rolling_base_batch_id: int | None
rolling_base_reference_quantity: Decimal | None
```

Assert both are null or both non-null, the reference is canonical and positive, migration `20260814_13` upgrades/downgrades safely, and the frozen schema matches ORM metadata.

- [x] **Step 2: Run focused tests and observe schema failures**

Run: `docker compose run --rm api pytest tests/test_execution_worker_models.py tests/test_execution_migrations.py tests/test_schema_compatibility.py -q`

Expected: FAIL because the columns and revision are absent.

- [x] **Step 3: Add ORM, immutable state, frozen schema, and Alembic revision**

The revision adds the nullable pair and constraints, leaves existing rows unbound for an explicit audited transition, and sets every legacy `base_exit_entitlement_carry` to canonical zero. Downgrade must preflight that no non-null rolling-base state would be silently discarded.

- [x] **Step 4: Run the focused model/migration suite green**

Run: `docker compose run --rm api pytest tests/test_execution_worker_models.py tests/test_execution_migrations.py tests/test_schema_compatibility.py -q`

Expected: PASS.

- [x] **Step 5: Commit the durable state**

```bash
git add backend/app/models.py backend/app/core/schema_compat.py backend/app/services/execution_state.py backend/alembic/versions/20260814_13_rounded_aggregate_base.py backend/tests/test_execution_worker_models.py backend/tests/test_execution_migrations.py backend/tests/test_schema_compatibility.py
git commit -m "feat: persist rolling aggregate base"
```

### Task 3: Project and initialize rolling-base state

**Files:**
- Modify: `backend/app/services/execution_projection.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_projection.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Add failing initialization and recovery tests**

Test that the first completed entry atomically binds its batch and actual fill quantity, replenishments do not change an existing reference, an unbound/mismatched active runtime fails closed during projection, an empty side has no binding, and restart projection restores the exact persisted reference rather than deriving it from remaining quantity.

- [x] **Step 2: Verify projection/repository tests fail**

Run: `docker compose run --rm api pytest tests/test_execution_projection.py tests/test_execution_live_runtime.py -q`

Expected: FAIL on missing rolling-base state behavior.

- [x] **Step 3: Implement binding and projection invariants**

Bind the first batch inside `apply_entry_order_completion`, clear both fields whenever a side becomes flat, preserve them across normal projections, and require an active binding to identify the oldest remaining batch with a positive reference.

- [x] **Step 4: Run focused tests green**

Run: `docker compose run --rm api pytest tests/test_execution_projection.py tests/test_execution_live_runtime.py -q`

Expected: PASS.

- [x] **Step 5: Commit initialization and recovery**

```bash
git add backend/app/services/execution_projection.py backend/app/services/execution_repository.py backend/tests/test_execution_projection.py backend/tests/test_execution_live_runtime.py
git commit -m "feat: bind rolling base on entry"
```

### Task 4: Drive order creation from the virtual/actual plan

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_actions.py`
- Test: `backend/tests/test_execution_engine_paths.py`

- [x] **Step 1: Add failing engine path tests**

For multi-batch sides, assert monitoring uses `virtual_average_price`, the price-order quantity uses `actual_quantity`, legacy carry stays zero, layer 1 follows the generic aggregate rule, and single-batch mode still exits the full remaining sole batch.

- [x] **Step 2: Observe the tests fail against carry/floor logic**

Run: `docker compose run --rm api pytest tests/test_execution_engine_paths.py -q`

Expected: FAIL because the engine still uses separate fractional monitoring and executable slices.

- [x] **Step 3: Replace engine selection with one planner call**

Call `plan_rounded_aggregate_exit` using the persisted rolling-base values. Use its virtual average for tier activation and callback price, its actual quantity for the reduce-only order, and always project canonical zero carry.

- [x] **Step 4: Run engine tests green**

Run: `docker compose run --rm api pytest tests/test_execution_engine_paths.py -q`

Expected: PASS.

- [x] **Step 5: Commit engine behavior**

```bash
git add backend/app/services/execution_engine.py backend/app/services/execution_actions.py backend/tests/test_execution_engine_paths.py
git commit -m "feat: create rounded aggregate exits"
```

### Task 5: Enforce exact real allocation and rolling-base promotion

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_live_runtime.py`
- Test: `backend/tests/test_live_execution_worker.py`

- [x] **Step 1: Add failing transactional allocation tests**

Cover all three approved cases, allocation through two or more old batches, exact full-tail deduction, request/fill/allocation mismatch rejection, idempotent receipt replay, no tail double deduction, fixed reference preservation, promotion to the next oldest batch using its post-deduction remainder, full-side clearing, and immediate post-fill handoff that discards the old peak.

- [x] **Step 2: Verify repository and worker tests fail**

Run: `docker compose run --rm api pytest tests/test_execution_live_runtime.py tests/test_live_execution_worker.py -q`

Expected: FAIL because allocation is still restricted to one base batch and carry.

- [x] **Step 3: Recompute and atomically enforce the plan after fill**

Independently recompute the planner result in `allocate_executable_batch_exit`; require `requested == terminal_fill == filled == plan.actual_quantity`, fully deduct the tail, apply every authorized oldest-first base allocation, promote/clear rolling-base state in the same transaction, and save receipt version 3 with:

```json
{
  "tail_layer": 5,
  "rolling_base_batch_id": 10,
  "base_reference_quantity": "8",
  "raw_base_quantity": "0.8",
  "planned_base_quantity": "1",
  "virtual_average_price": "...",
  "actual_base_quantity": "1",
  "base_allocations": [{"batch_id": 10, "quantity": "1"}],
  "tail_quantity": "21",
  "actual_quantity": "22"
}
```

Handoff monitoring must recompute from the new rolling state and the latest remaining tail; statistics continue reading actual fills.

- [x] **Step 4: Run repository/worker tests green**

Run: `docker compose run --rm api pytest tests/test_execution_live_runtime.py tests/test_live_execution_worker.py -q`

Expected: PASS.

- [x] **Step 5: Commit transactional enforcement**

```bash
git add backend/app/services/execution_repository.py backend/app/services/live_execution_worker.py backend/tests/test_execution_live_runtime.py backend/tests/test_live_execution_worker.py
git commit -m "feat: allocate aggregate exits oldest first"
```

### Task 6: Update the web explanation without misreporting virtual quantity

**Files:**
- Modify: `frontend/src/components/TakeProfitTiers.tsx`
- Modify: `frontend/src/components/ReplenishmentTable.tsx`
- Modify: `frontend/src/pages/ArbitrageStatisticsPage.tsx`
- Modify: `frontend/src/pages/strategy-pages.test.tsx`

- [x] **Step 1: Add failing UI assertions**

Assert the strategy page says `50% ÷ N，四舍五入，最低 1 张`, explains that trigger pricing is virtual while actual exits use available real old batches, and does not describe fractional accumulation.

- [x] **Step 2: Run the frontend test and observe failure**

Run: `docker compose run --rm web npm test -- --run src/pages/strategy-pages.test.tsx`

Expected: FAIL on the old formula text.

- [x] **Step 3: Update concise user-facing copy**

Keep the percentage column as the raw per-layer formula, add the integer rounding/minimum rule, and preserve the statistics wording that realized profit is based only on actual aggregate fills.

- [x] **Step 4: Run frontend tests and build green**

Run: `docker compose run --rm web npm test -- --run`

Run: `docker compose run --rm web npm run build`

Expected: all tests PASS and the production bundle builds.

- [x] **Step 5: Commit web copy**

```bash
git add frontend/src/components/TakeProfitTiers.tsx frontend/src/components/ReplenishmentTable.tsx frontend/src/pages/ArbitrageStatisticsPage.tsx frontend/src/pages/strategy-pages.test.tsx
git commit -m "docs: explain rounded aggregate exits"
```

### Task 7: Full local verification and deployment artifact

**Files:**
- Modify if required by failures: only files already in this plan
- Update: `docs/superpowers/plans/2026-08-14-rounded-aggregate-base-allocation.md`

- [x] **Step 1: Run the full backend suite**

Run: `docker compose run --rm api pytest -q`

Expected: all tests PASS with no new warnings/errors.

- [x] **Step 2: Verify migrations from empty and previous head**

Run the repository's migration verification commands from `backend/tests/test_execution_migrations.py`, including empty upgrade/current/check and `20260811_12 -> 20260814_13 -> 20260811_12 -> 20260814_13` on a disposable database.

Expected: schema checks and round trip PASS.

- [x] **Step 3: Run static/build checks and inspect the diff**

Run: `docker compose run --rm api python -m compileall app`

Run: `docker compose run --rm web npm test -- --run && docker compose run --rm web npm run build`

Run: `git diff --check && git status --short && git log --oneline -8`

Expected: all commands succeed; only planned files differ before the final commit.

- [x] **Step 4: Commit any verification-only corrections**

```bash
git add -u
git commit -m "test: verify rounded aggregate lifecycle"
```

### Task 8: Controlled live SOXL migration, deployment, and observation

**Files:**
- Server application: `/opt/gate-quant-console`
- Server database: resolve from the running Compose configuration before backup

- [x] **Step 1: Stop writers and capture a read-only pre-deploy audit**

Stop the worker first, then record current strategy/run, SOXL Gate long/short positions, local open batches, active Gate/local orders, runtime carry/base fields, service image IDs, and Git revision. Do not query, cancel, close, or alter BTC beyond account-level reads that cannot mutate it.

- [x] **Step 2: Back up and prove the backup is readable**

Create timestamped application and SQLite online backups with explicit resolved paths. Open the copied database read-only, run `PRAGMA integrity_check`, and verify the key strategy/run/batch counts before touching the live schema.

- [x] **Step 3: Build and migrate while every database writer is stopped**

Deploy the exact verified commit, rebuild images, run Alembic to `20260814_13`, and confirm `alembic current` plus schema compatibility before starting the worker.

- [x] **Step 4: Perform the audited existing-cycle transition**

In one immediate database transaction, require the observed live facts to still match the pre-deploy audit. For each active SOXL side whose oldest batch is provably its initial batch, bind `rolling_base_batch_id` to that oldest batch and `rolling_base_reference_quantity` to its original fill quantity; clear legacy carry to zero. For the previously observed state this means long reference 20 and short reference 8 even though short remaining was 7. Abort on any changed or ambiguous fact; never modify batch original/remaining quantities or prices.

- [x] **Step 5: Start API/web, verify read-only views, then start worker**

Confirm health, strategy configuration, position audit, active batches, formula text, and absence of unplanned orders before enabling the worker. Then start the worker and require Gate/local SOXL quantities to match.

- [x] **Step 6: Observe multiple lease/order-maintenance windows**

Check worker heartbeat/restart count/error state, outbox/PushPlus noise, active-order stability, runtime base reference/carry, logs, and database integrity for several execution windows. If any invariant fails, stop the worker and restore the prior application/database artifacts rather than improvising a live state mutation.

- [x] **Step 7: Record the deployed revision and final evidence**

Update this plan's checkboxes, append the verified deployment state to workspace memory, and report the public web address, deployed commit, strategy status, SOXL position/order reconciliation, and test counts.

### Deployment evidence

- Verified backend revision: `35b6ff2`; final backend image: `sha256:adc9770baf9efb0a122ab9aae8a0f402280a206e152fb5011be5e9c26b848c37`.
- Local verification: `1759 passed, 1 warning`; Python compileall passed. Frontend verification earlier in this plan: 26 tests and production build passed.
- Live migration: `20260814_13`; SQLite `PRAGMA quick_check` returned `ok`.
- Pre-restart frozen reconciliation: SOXL local/Gate long 60 and short 37, with no local or Gate open order.
- Post-restart reconciliation: worker `observing`, restart count 0, no last error, startup audit 1547 `matched`; local/Gate remained long 60 and short 37 with no open order.
- Statistics compatibility: all 16 historical standalone/aggregate exits calculate completely; gross 7.5325 USDT, fees -0.146866 USDT, net 7.385634 USDT.
- Backup: `/opt/gate-quant-backups/20260813-201339-stats-fix/` contains application, database, and SHA-256 manifests; copied database quick check passed.
