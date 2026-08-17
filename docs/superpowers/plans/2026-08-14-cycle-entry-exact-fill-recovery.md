# Cycle Entry Exact Fill Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Recover a newly reopened cycle entry by its unique Gate order ID without depending on a possibly stale account-wide fill watermark.

**Architecture:** Inject an optional exact-entry recovery callback into the action executor. Production supplies a live-worker callback that validates the durable initial order and reuses the existing exact fill ingestion loop; isolated executor tests without the callback retain the old generic facade path.

**Tech Stack:** Python 3.12, asyncio, pytest, SQLAlchemy, Docker Compose

---

### Task 1: Prove cycle re-entry selects exact recovery

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] Extend the existing flat-side reopen test with an exact-entry callback and assert the callback receives the returned managed-order ID while generic `recover_fills` is not called.
- [ ] Run `pytest -q backend/tests/test_execution_live_runtime.py -k action_executor_reopens_only_the_flat_cycle_side` and confirm RED because the executor does not accept the callback.

### Task 2: Implement exact entry recovery

**Files:**
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] Add and validate the optional async callback dependency in `ExecutionActionExecutor`.
- [ ] On completed initial create, require a managed-order ID and invoke the callback when configured; retain generic recovery only for callers without it.
- [ ] Add the live-worker callback that validates run/order/purpose/kind/status/Gate ID/terminal quantity and calls `_ingest_exact_fills` for exactly the requested quantity.
- [ ] Wire the callback into the production executor.
- [ ] Re-run the focused test and confirm GREEN.

### Task 3: Verify and commit

**Files:**
- Verify: `backend/app/services/execution_actions.py`
- Verify: `backend/app/services/live_execution_worker.py`
- Verify: `backend/tests/test_execution_live_runtime.py`

- [ ] Run the complete live runtime tests.
- [ ] Run all backend tests plus `python3 -m compileall -q backend/app`.
- [ ] Run `git diff --check`, review the focused diff, and commit.

### Task 4: Deploy and recover incident order 1102

**Files:**
- Deploy the two changed backend service files under `/opt/gate-quant-console/backend/app/services/`.

- [ ] Stop only the worker and re-query Gate order `350999296997290021`, SOXL positions, and all SOXL open orders.
- [ ] Verify local order 1102 is terminal filled with zero local fill and no virtual batch; back up and integrity-check the database and application.
- [ ] Deploy/rebuild/restart the worker while strategy remains `error`, verify hashes and background lease health, then set strategy to `start_requested` with a system audit record.
- [ ] Confirm the existing completed-order pass records exactly 20 contracts for order 1102, creates one long batch, and restores Gate/local long 20 / short 60 before normal condition tracking resumes.
- [ ] Observe multiple cycles for worker status, lease renewal, Gate/local condition IDs, PushPlus errors, database integrity, and public health. Do not touch BTC.

