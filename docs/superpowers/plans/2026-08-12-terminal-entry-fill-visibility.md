# Terminal Entry Fill Visibility Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Recover a just-filled Gate initial/replenishment order by exact order ID before entry completion when account-wide fill visibility lags.

**Architecture:** Keep ordinary order creation unchanged. At the completed-order consumption boundary, gate entry completion on a complete local fill quantity and reuse the existing bounded exact-order fill ingester to create the missing durable fill and virtual batch.

**Tech Stack:** Python 3.12, asyncio, SQLAlchemy, pytest, Gate API v4.

---

### Task 1: Reproduce the missing-batch race

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] Create a terminal `filled` initial order with requested/terminal quantity 7, local filled quantity 0 and no VirtualBatch.
- [ ] Invoke `_process_completed_orders` with an exact-fill test hook that records the missing fill.
- [ ] Assert the current implementation fails before calling the hook.

### Task 2: Recover exact entry fills before completion

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] Load the run execution identity together with completed orders.
- [ ] For initial/replenishment orders whose local filled quantity differs from requested quantity, require a Gate order ID and call `_ingest_exact_fills` with connection, contract, Gate ID and requested quantity.
- [ ] Only after exact ingestion call `apply_entry_order_completion`.
- [ ] Assert the regression test passes and the created VirtualBatch has quantity 7 and price 139.08.

### Task 3: Verify, deploy and recover

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] Run compileall, worker/runtime tests, full backend tests and `git diff --check`.
- [ ] Commit the fix and back up the server database/application.
- [ ] Deploy the backend image while strategy remains error/paused.
- [ ] Recover order166 by exact Gate order fill, process entry completion, and prove local/Gate positions match.
- [ ] Resume the existing run, verify no duplicate initial order, observe normal polling, and confirm no new error notification.
