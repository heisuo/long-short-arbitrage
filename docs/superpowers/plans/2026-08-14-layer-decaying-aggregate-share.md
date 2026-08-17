# Layer-Decaying Aggregate Share Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace fixed 10% aggregate base participation and replenishment martingale with 1B layers and the fixed `50% / tail layer` formula.

**Architecture:** Put the formula in the pure execution ledger and consume it from engine monitoring/execution, repository allocation/handoff, and live authority bounds. Keep the legacy database share column for compatibility while defaults/validation and UI enforce fixed 1B replenishment.

**Tech Stack:** Python 3.12, Decimal, SQLAlchemy, FastAPI, React/TypeScript, Vitest, Docker Compose

---

### Task 1: Formula and execution behavior

**Files:**
- Modify: `backend/app/domain/execution/ledger.py`
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_virtual_ledger.py`
- Test: `backend/tests/test_execution_engine_paths.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] Add failing formula checkpoints for layers 1, 2, 3, 5, 10, 15, 20, 25, and 30.
- [ ] Add failing engine coverage proving a layer-1 aggregate uses 50% and a layer-5 aggregate uses 10%, including integer carry.
- [ ] Implement a validated shared `aggregate_base_share(layer_no)` Decimal function.
- [ ] Replace fixed `BASE_SHARE` in engine selection, repository executable authorization, receipt evidence, and post-exit handoff with the tail layer formula.
- [ ] Run focused ledger/engine/runtime tests.

### Task 2: Fixed 1B defaults, validation, previews, and authority

**Files:**
- Modify: `backend/app/domain/strategy.py`
- Modify: `backend/app/services/strategies.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/app/api/strategies.py`
- Modify: `backend/app/schemas/strategies.py`
- Test: `backend/tests/test_strategy_math.py`
- Test: `backend/tests/test_strategies_api.py`

- [ ] Change all default replenishment multiples to 1 and add validation rejecting any active non-1 multiple.
- [ ] Use 50% as the maximum possible aggregate base share for order authority; preserve actual current batches.
- [ ] Rename preview combination semantics to layer-decaying share and expose the formula label.
- [ ] Update backend tests for 30B replenishment and 31B/32B totals.

### Task 3: Web representation

**Files:**
- Modify: `frontend/src/domain/strategyDefaults.ts`
- Modify: `frontend/src/components/ReplenishmentTable.tsx`
- Modify: `frontend/src/components/TakeProfitTiers.tsx`
- Modify: `frontend/src/pages/OverviewPage.tsx`
- Modify: `frontend/src/pages/strategy-pages.test.tsx`

- [ ] Make all 30 local defaults 1×.
- [ ] Render multiplier as fixed and add automatic `50% ÷ N` aggregate-share values.
- [ ] Update formula text, risk totals, and frontend tests.
- [ ] Run Vitest, TypeScript check, and production build.

### Task 4: Full verification and commit

- [ ] Run all backend tests and compileall.
- [ ] Run all frontend tests, TypeScript, and production build.
- [ ] Run `git diff --check`, review the diff, and commit.

### Task 5: Controlled live transition

- [ ] Stop worker and prove Gate/local SOXL position and active-order equality; do not touch BTC.
- [ ] Back up and integrity-check the live database and application.
- [ ] Deploy verified backend/frontend files.
- [ ] Atomically set strategy and active-run snapshot replenishment multiples to 1, increment run version, and add an audit record without modifying existing batches.
- [ ] Rebuild/restart services and recover through system audit if required.
- [ ] Verify strategy/worker health, 3-second lease renewals, Gate/local positions and parent IDs, no new PushPlus error, database quick check, and public health over multiple cycles.

