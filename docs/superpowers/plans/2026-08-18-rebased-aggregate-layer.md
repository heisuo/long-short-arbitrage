# Rebased Aggregate Layer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Calculate aggregate take-profit shares from the current relative layer after rolling-base promotion instead of the immutable historical replenishment layer.

**Architecture:** Add one pure effective-layer helper derived from the ordered active-batch count. Use it in engine monitoring, executable exit allocation, and post-fill handoff while preserving historical batch layers and replenishment `next_layer`.

**Tech Stack:** Python 3.12, Decimal domain math, SQLAlchemy/SQLite execution journal, pytest.

---

### Task 1: Reproduce stale historical-layer behavior

**Files:**
- Modify: `backend/tests/test_execution_engine_paths.py`
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] Add an engine test with active historical layers 1 and 2 represented by two active batch views, `next_layer=3`, and a seven-contract promoted base. Assert the aggregate uses effective `N=1`, plans four base contracts, and exits tail plus four.
- [ ] Add a repository handoff test where the old base is exhausted, the promoted base retains its post-deduction reference quantity, and the next aggregate receipt uses the active-batch relative layer.
- [ ] Run the two focused tests and verify they fail because current code uses the historical tail layer.

### Task 2: Introduce one effective aggregate layer helper

**Files:**
- Modify: `backend/app/domain/execution/ledger.py`
- Modify: `backend/tests/test_virtual_ledger.py`

- [ ] Add `effective_aggregate_tail_layer(batches)` that validates batches, counts active batches, requires at least two, and returns `active_count - 1` within 1..30.
- [ ] Add pure tests for historical offsets, holes, zero-remaining batches, one-batch rejection, and 31-batch maximum.
- [ ] Run `pytest -q backend/tests/test_virtual_ledger.py` and verify all ledger tests pass.

### Task 3: Use the effective layer everywhere aggregate state is calculated

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_engine_paths.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] In the engine, compute the aggregate `N` from active batches and use it both in `plan_rounded_aggregate_exit` and the take-profit action layer; leave replenishment `next_layer` unchanged.
- [ ] In executable exit allocation, recompute and require the same effective `N` instead of trusting historical tail layer.
- [ ] In post-exit handoff, recompute effective `N` from remaining batches; keep `cycle.next_layer = newest historical layer + 1`.
- [ ] Run the focused engine/runtime tests and verify the rebased quantities, virtual averages, receipts, and handoff state pass.

### Task 4: Verify, deploy, and synchronize

**Files:**
- Modify on server: the changed backend domain/service files.

- [ ] Run price/order, engine, virtual-ledger, runtime, and full backend suites; run compileall and diff-check.
- [ ] Commit the implementation, stop the worker, verify Gate/local positions and open orders, and back up the live database/application state.
- [ ] Deploy and rebuild API/worker, restart strategy 1 without modifying existing batches, and observe multiple worker lease windows.
- [ ] Verify current effective layers, desired/open orders, Gate/local quantities, unknown intents, notifications, and database health.
- [ ] Apply the equivalent source/test changes to the isolated GitHub checkout, test, commit, and push `main`.
