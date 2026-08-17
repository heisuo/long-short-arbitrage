# Take-Profit Layer and Manual Exit Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Restore aggregate take-profit order creation, reduce the live poll rate to two seconds, and safely execute the currently owed short aggregate exit.

**Architecture:** Correct the repository's purpose-specific layer invariant and extend the existing executable aggregate allocator with strict ordinary-order evidence. Reuse the established durable ordinary coordinator, fill ingestion, allocation, and audit services for a guarded one-time live exit while the worker owns no lease.

**Tech Stack:** Python 3.12, SQLAlchemy, SQLite, pytest, Docker Compose, Gate Futures REST.

---

### Task 1: Purpose-specific price-order layer invariant

**Files:**
- Modify: `backend/tests/test_gate_price_orders.py`
- Modify: `backend/app/services/execution_repository.py`

- [ ] Add a regression test with a short cycle at `next_layer=2` proving `short_take_profit`, `layer_no=1` prepares successfully.
- [ ] Add rejection assertions for take-profit layer 2 and replenishment layer 1 in that state.
- [ ] Run the new test and confirm the valid take-profit case fails with `price-order layer conflicts with strategy progress`.
- [ ] Change the new-slot invariant to `next_layer` for replenishment and `next_layer - 1` for take-profit, rejecting take-profit before a tail exists.
- [ ] Update the existing filled take-profit retry fixture to establish `next_layer=2`, then run the complete Gate price-order test file.

### Task 2: Proven ordinary aggregate exit

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`
- Modify: `backend/app/services/execution_repository.py`

- [ ] Add a test creating a fully filled ordinary `short_close` take-profit with one confirmed `create_ordinary` intent and prove `allocate_executable_batch_exit` removes the executable tail quantity, carries the fractional base entitlement, and is idempotent.
- [ ] Run the test and confirm it fails because the allocator only accepts `price_triggered` evidence.
- [ ] Split the evidence predicate into exact price-triggered and exact ordinary branches without weakening common side, quantity, fill, and reduce-only checks.
- [ ] Add a negative test for mismatched ordinary intent/order IDs and run the runtime repository tests.

### Task 3: Two-second live cadence

**Files:**
- Modify: `backend/tests/test_execution_authority.py`
- Modify: `backend/app/core/config.py`
- Modify: `compose.yaml`
- Modify: `.env.example`

- [ ] Add a settings-default assertion for a two-second live poll and confirm it fails at one second.
- [ ] Change the Settings default and both Compose fallbacks to 2, and update `.env.example`.
- [ ] Run the settings/authority tests and render Compose configuration to verify both API and worker receive `LIVE_POLL_INTERVAL_SECONDS=2` when no override is supplied.

### Task 4: Offline verification and deployment

**Files:**
- Verify all changed files.

- [ ] Run the focused Gate price-order, live runtime, authority, reconciler, and trading-client tests.
- [ ] Run the full backend suite, compileall, Compose config validation, and `git diff --check`.
- [ ] Commit the implementation, back up the production SQLite database with online backup, sync backend/config files, rebuild the backend image, and recreate API only.

### Task 5: Guarded one-time live aggregate exit

**Files:**
- Create temporarily: `manual_take_profit_tmp.py`
- Delete after verified execution: `manual_take_profit_tmp.py`

- [ ] Dry-run against an online database copy while reading the live Gate snapshot. Require run 11, short side, local/Gate 14 contracts, zero open orders, executable aggregate quantity 7, and tail layer 1.
- [ ] Acquire the global execution lease while the worker remains stopped and re-check every precondition.
- [ ] Submit exactly one durable reduce-only ordinary `short_close` market IOC for 7 contracts with one-percent slippage and deterministic identity.
- [ ] Require full fill, ingest exact Gate fills, call the executable aggregate allocator through completed-order processing, record audit, and prove Gate/local short sizes both equal 7.
- [ ] Recreate the worker with `LIVE_POLL_INTERVAL_SECONDS=2`, observe it for at least two minutes, and verify restart count zero, observing phase, matched audit, no duplicate fill/allocation, no new execution-error notification, and database integrity.
- [ ] Remove all temporary diagnostics locally, from the server, and from containers; confirm a clean worktree.
