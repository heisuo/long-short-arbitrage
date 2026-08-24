# Dynamic Cross-First-Order Aggregate Implementation Plan

> **Execution rule:** Implement with test-driven development and verify each durable order-state transition before live deployment.

**Goal:** Fix rolling-base refill while hot-enabled, compute cross-first-order aggregation from the live sum of long and short replenishment depths, safely rebuild untriggered two-leg exits when that plan changes, and display aggregate quantity plus virtual price in position audit.

**Architecture:** Add a pure dynamic-depth calculation and a persisted plan signature. The engine may detect a changed signature every tick, but an existing Gate order is never mutated in place: both untriggered parent legs are canceled and reconciled before a replacement group version is prepared. Triggered or filled legs freeze the old version until exact-fill recovery completes. Rolling-base refill is independent of the cross-group activation gate.

**Approved design:** `docs/superpowers/specs/2026-08-21-cross-first-order-aggregate-design.md`

## Task 1: Reproduce and fix the waiting-cycle refill bug

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Test: `backend/tests/test_execution_engine_paths.py`

- [x] Add a failing test proving `enabled_waiting_cycle` with a base deficit creates/maintains `base_refill` while no cross group is created.
- [x] Separate refill eligibility from cross-group creation eligibility.
- [x] Cover enabled, waiting, disabled and draining states.

## Task 2: Dynamic total-depth domain math and persistence

**Files:**
- Modify: `backend/app/domain/execution/cross_aggregate.py`
- Modify: `backend/app/domain/execution/types.py`
- Modify: `backend/app/models.py`
- Modify: `backend/app/core/schema_compat.py`
- Create: `backend/alembic/versions/20260821_15_dynamic_cross_aggregate.py`
- Test: `backend/tests/test_cross_aggregate.py`
- Test: `backend/tests/test_execution_models.py`
- Test: `backend/tests/test_execution_migrations.py`

- [x] Add RED tests for `(long, short)=(0,0),(0,1),(1,1),(2,3)` and the supported maximum total depth.
- [x] Replace the opposite-only layer input with an explicit dynamic total depth.
- [x] Persist the total-depth plan signature and derive its current long/short components for audit; expand database constraints safely.
- [x] Prove historical rows migrate without losing orders, fills, batches, audits or statistics.

## Task 3: Versioned dynamic replanning

**Files:**
- Modify: `backend/app/services/execution_state.py`
- Modify: `backend/app/services/execution_projection.py`
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_engine_paths.py`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_execution_live_runtime.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [x] Compute the plan signature every decision from both sides' active batches and rolling-base references.
- [x] Permit non-conflicting replenishment/refill decisions while a cross tracker exists.
- [x] On signature change, cancel both untriggered price parents and wait for confirmed terminal state before releasing allocations.
- [x] Create a replacement group with new quantities/prices, incremented version and reset tracker.
- [x] If either leg triggered or filled during cancellation, freeze the old version and complete exact-fill recovery before any replacement.
- [x] Prove no quantity is double-reserved, no stale order is rebound, and no next cycle starts after only one leg completes.

## Task 4: Audit API and Web display

**Files:**
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `backend/app/api/position_audit.py`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Test: `backend/tests/test_position_audit_api.py`
- Test: `frontend/src/pages/position-audit.test.tsx`

- [x] Return long depth, short depth, total depth, aggregate quantity and full-precision virtual price.
- [x] Render `聚合8张 · 虚拟聚合价 123.45` on rolling-base rows.
- [x] Render `聚合0张 · —` when total depth is zero.
- [x] Keep all calculations full precision and round only the displayed price to two decimals.

## Task 5: Regression, deployment and live verification

- [x] Run focused backend and frontend tests during implementation.
- [x] Run the complete backend suite, frontend tests/typecheck/build, migration upgrade/downgrade safety checks, and `git diff --check`.
- [x] Back up the live SQLite database and deployed application.
- [x] Stop the quant worker and API, deploy the verified commit, run migration 15, and restart API, worker and Web services.
- [x] Verify health, worker lease, SOXL local/Gate position equality, current active batches, dynamic audit fields, and expected refill/cross condition orders.
- [x] Do not alter BTC or any non-strategy/manual position.

## Verification evidence

- Backend complete suite: `1902 passed, 1 warning`.
- Focused backend regression: `147 passed, 1 warning`.
- Frontend: `27 passed`; TypeScript check and production build passed.
- Live database: Alembic revision `20260821_15`; SQLite `quick_check=ok`.
- Deployed commit: `fb67b25 feat: dynamically reprice cross first-order aggregates`.
- SOXL local/Gate positions after deployment: long `207`, short `69`.
- Rolling-base refill parents confirmed open at Gate: long `5 @ 156.33`, short `8 @ 116.55`.
- Dynamic audit after deployment: long depth `9`, short depth `2`, total depth `11`; both rolling-base previews show aggregate quantity `1` and a computed virtual price.
- No BTC or other manual position was changed.
