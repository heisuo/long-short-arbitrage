# Live Worker Lease Heartbeat Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep the live worker's global lease renewed during slow Gate execution iterations without weakening fail-closed behavior.

**Architecture:** Add one background coroutine owned by `LiveStrategyWorker.run` that renews the global lease at the already configured renewal interval. Communicate failure through an event checked by the foreground loop, then reuse the existing error/audit/notification path.

**Tech Stack:** Python 3.12, asyncio, pytest, SQLAlchemy, Docker Compose

---

### Task 1: Reproduce missed renewal during a long trading step

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Write the failing asynchronous regression test**

Add a worker-run test whose fake repository sets an event from `renew_lease`, whose `_step` waits for that event, and whose renewal interval is short. The test asserts the step completes only because renewal happens concurrently.

- [ ] **Step 2: Run the focused test and verify RED**

Run: `pytest -q backend/tests/test_execution_live_runtime.py -k renews_global_lease_while_execution_step_is_blocked`

Expected: FAIL by timeout because the current worker renews only before the step.

### Task 2: Add the background lease heartbeat

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Add a private renewal coroutine**

The coroutine waits `execution_worker_renew_interval_seconds`, calls the existing `_renew_global_lease`, and sets a supplied lease-loss event on any failure. It exits on stop or lease loss.

- [ ] **Step 2: Own the task from `run`**

Start the task immediately after runtime ownership is claimed. Check lease loss before and after long foreground work, include it in the polling wait, and cancel/await the task in `finally` before lease release.

- [ ] **Step 3: Verify GREEN and related behavior**

Run: `pytest -q backend/tests/test_execution_live_runtime.py -k 'renews_global_lease_while_execution_step_is_blocked or enters_reconciling_before_observing'`

Expected: both tests pass.

### Task 3: Regression verification and commit

**Files:**
- Verify: `backend/app/services/live_execution_worker.py`
- Verify: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Run the live runtime suite**

Run: `pytest -q backend/tests/test_execution_live_runtime.py`

Expected: all tests pass.

- [ ] **Step 2: Run the full backend suite and compile check**

Run: `pytest -q backend/tests && python3 -m compileall -q backend/app`

Expected: all tests pass and compile exits zero.

- [ ] **Step 3: Review and commit**

Run: `git diff --check && git status --short`

Commit the test and implementation with message `fix: renew live worker lease during slow steps`.

### Task 4: Deploy and safely recover SOXL

**Files:**
- Deploy: `/opt/gate-quant-console/backend/app/services/live_execution_worker.py`
- Preserve: `/data/gate_quant.db`

- [ ] **Step 1: Stop only the worker and snapshot state**

Stop the worker container, query Gate SOXL positions and open ordinary/price orders, and compare them with local active batches and managed orders. Do not touch BTC.

- [ ] **Step 2: Back up before mutation**

Create a SQLite online backup and application archive under the existing backup conventions. Run `PRAGMA quick_check` on the database backup.

- [ ] **Step 3: Deploy and restart**

Copy the verified backend file, rebuild/recreate only the worker as needed, confirm deployed SHA-256 equals local, and verify worker health.

- [ ] **Step 4: Recover through the existing audit path**

Only after Gate/local equality is proven, change the strategy from `error` back to `running` through the existing system-audit recovery mechanism. Do not synthesize missed historical extrema or orders.

- [ ] **Step 5: Observe multiple renewal windows**

Verify strategy/run status, worker phase/error/restart count, global lease heartbeats, Gate/local positions, active conditions, PushPlus outbox, database integrity, and public health over at least three renewal intervals.

