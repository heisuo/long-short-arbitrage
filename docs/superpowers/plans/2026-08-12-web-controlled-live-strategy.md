# Web-Controlled Live Strategy Implementation Plan

> Execute in the existing `feat/live-execution-worker` worktree. Use test-driven development and do not start production trading until every release gate passes.

## Task 1: Correct aggregate monitoring and sequential handoff

**Files:** `backend/app/domain/execution/ledger.py`, `backend/app/services/execution_state.py`, `backend/app/services/execution_projection.py`, `backend/app/services/execution_engine.py`, `backend/app/services/execution_repository.py`, executor tests.

1. Add failing tests proving exact conceptual 10% monitoring differs from whole-contract execution carry.
2. Add failing tests proving configured snapshot tiers are used.
3. Add failing repository tests for tail exit cursor rewind, peak reset/handoff at fill price, and idempotent replay.
4. Implement conceptual monitoring plus executable quantity separation.
5. Carry snapshot tiers in `ExecutionState` and use them in every tracker advance.
6. Atomically rebuild replenishment state and seed only the new tail tracker during exit allocation.
7. Run focused ledger/TP/engine/repository tests.

## Task 2: Make single-side cycle restart executable

**Files:** `backend/app/services/execution_engine.py`, `backend/app/services/execution_actions.py`, `backend/app/services/live_execution_worker.py`, live runtime tests.

1. Add failing tests for cycle-mode one-side re-open and single-mode completion.
2. Add failing action-executor tests for durable ordinary initial creation and fill recovery.
3. Implement ordinary side restart through `OrderReconciler`, never a raw Gate write.
4. Cancel stale same-side replenishment orders immediately after aggregate allocation.
5. Run focused engine/action/worker tests.

## Task 3: Add durable web start and one-click close

**Files:** `backend/app/api/strategies.py`, `backend/app/schemas/strategies.py`, `backend/app/services/live_execution_worker.py`, `backend/app/services/execution_repository.py`, strategy/live runtime tests.

1. Add failing authenticated API tests for start/close authorization, CSRF, validation, conflicts, and status responses.
2. Add failing repository tests for idempotent full-side emergency allocation and flat-run completion.
3. Add failing worker tests for idle residency, start request acknowledgement, exact two-side close, cancellation-before-close, and already-flat idempotence.
4. Implement API status commands without Gate I/O.
5. Implement worker idle/start/close state machine and exact emergency-close ledger allocation.
6. Add externally-flat reconciliation helper for the already manually closed old run.
7. Run focused strategy/repository/live worker tests.

## Task 4: Fix arbitrage statistics and add fill-only position records

**Files:** `backend/app/api/statistics.py`, `backend/app/services/arbitrage_statistics.py`, new schemas/API as needed, statistics tests.

1. Add failing tests proving long+short are merged, only existing strategy symbols appear, unrealized/non-TP/emergency data are excluded, and only TP exit fees apply.
2. Add failing tests for fill-only position records and action labels.
3. Implement per-strategy combined realized TP attribution.
4. Implement position-record pagination/query from execution fills only.
5. Run focused API/service tests.

## Task 5: Add realtime virtual-layer audit

**Files:** `backend/app/api/position_audit.py`, `backend/app/schemas/position_audit.py`, position audit API tests.

1. Add failing tests for current protected strategy runs, all long/short layers, role promotion, and exclusion of stopped/unrelated symbols.
2. Implement the read-only layer projection endpoint.
3. Run focused audit tests.

## Task 6: Add position-change PushPlus behavior

**Files:** notification services/dispatcher, live worker, notification tests.

1. Add failing tests showing position events honor `transaction_enabled` while `live_execution_*` errors bypass it at enqueue and dispatch.
2. Add failing tests for idempotent initial/replenishment/aggregate/emergency notifications.
3. Implement mandatory-error classification and position-change event emission.
4. Run notification and worker tests.

## Task 7: Build the web controls and operational pages

**Files:** strategy pages, statistics page, new position-record page, position-audit page, notification page, API client, App/AppShell, CSS and frontend tests.

1. Add failing UI tests for validate-and-run, status polling, close action, combined statistics, fill-only records, two-second layer polling, and position-push checkbox.
2. Implement the strategy controls and remove read-only wording.
3. Replace split long/short/floating statistics with one combined realized-arbitrage card per strategy.
4. Add the transaction-only position-record page.
5. Add the live layer table above existing audit history.
6. Relabel notification switch and document mandatory error pushes.
7. Run frontend tests and production build.

## Task 8: Full verification, production reconciliation, and SOXL restart

1. Run complete backend tests, compileall, migration/schema checks, frontend tests, build, and diff checks.
2. Commit the verified release.
3. Reconfirm production SOXL/BTC positions and all ordinary/condition orders read-only.
4. Create SQLite online backup and verify `quick_check`.
5. Deploy API/web/worker image and run any migrations.
6. Execute the bounded external-flat reconciliation for old run 11 using the two observed SOXL App reduce-only fills; verify old run stopped, ledger zero, stats unaffected.
7. Start the idle worker and confirm healthy paused/idle status.
8. Submit strategy 1 start through the durable web/API path.
9. Observe at least two minutes: worker online without restart/error, SOXL Gate and local ledgers exactly matched, one long and one short base layer present, no duplicate/unmanaged order, audit/layer/record/stat endpoints correct, database `quick_check` clean, and no new abnormal PushPlus event.
