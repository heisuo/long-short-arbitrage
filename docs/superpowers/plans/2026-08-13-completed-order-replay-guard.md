# Completed Order Replay Guard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent previously audited take-profit fills from repeatedly canceling and recreating an unchanged replenishment price order.

**Architecture:** Treat the existing position-audit event fingerprint as the durable completion-consumption marker. Check it at the start of each filled-order iteration and skip the complete per-order side-effect path when it already exists; retain the current idempotent recovery sequence for unaudited fills.

**Tech Stack:** Python 3.12, SQLAlchemy, asyncio, pytest

---

### Task 1: Lock the production symptom with a regression test

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Write the failing test**

Create a filled take-profit order and its `take_profit_fill` position-audit event, then add an active same-side replenishment price order. Build a worker whose cancel method records calls and invoke `_process_completed_orders(run_id)`.

```python
asyncio.run(worker._process_completed_orders(run_id))
assert canceled == []
with database.session() as session:
    assert session.get(ManagedOrder, replenishment_id).status == "open"
```

- [ ] **Step 2: Run the focused test and verify RED**

Run:

```bash
cd backend && pytest -q tests/test_execution_live_runtime.py::test_already_audited_take_profit_does_not_cancel_current_replenishment
```

Expected: FAIL because the current implementation calls `_cancel_active_price_orders` for the historical take-profit.

### Task 2: Add the durable replay guard

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Implement the minimum guard**

At the beginning of each completed-order iteration, derive the same reason and event key used for recording. Skip the order before fill recovery, ledger allocation, cancellation, auditing, and notification when `self._audit.event_exists(...)` is true.

```python
reason = "initial_fill" if order.purpose == "initial" else "replenishment_fill"
event_key = f"order:{order.id}:ledger:{order.purpose}"
if self._audit.event_exists(run_id, reason=reason, event_key=event_key):
    continue
```

Apply the same mapping for `take_profit_fill` and handle emergency-close records using their existing `cycle_stopped` reason.

- [ ] **Step 2: Run the focused regression test and verify GREEN**

Run:

```bash
cd backend && pytest -q tests/test_execution_live_runtime.py::test_already_audited_take_profit_does_not_cancel_current_replenishment
```

Expected: `1 passed`.

- [ ] **Step 3: Run completed-order and audit regression suites**

Run:

```bash
cd backend && pytest -q tests/test_execution_live_runtime.py tests/test_position_audit_events.py
```

Expected: all tests pass.

### Task 3: Full verification and live deployment

**Files:**
- Modify: deployment copies under `/opt/gate-quant-console` only after local verification

- [ ] **Step 1: Run the full backend suite and compile check**

```bash
cd backend && pytest -q
python -m compileall -q app tests
```

Expected: zero failures and exit code 0.

- [ ] **Step 2: Commit the implementation**

```bash
git add backend/app/services/live_execution_worker.py backend/tests/test_execution_live_runtime.py
git commit -m "fix: skip replayed completed order side effects"
```

- [ ] **Step 3: Take a server database and application backup, deploy, and restart**

Stop the worker before replacing code. Verify the database backup with SQLite `quick_check`, deploy the verified application, rebuild/restart services, and wait for healthy status.

- [ ] **Step 4: Verify live invariants**

Confirm run 12 is running, the worker has no error, Gate SOXL positions match local virtual batches, no unchanged replenishment order is being repeatedly canceled, no new abnormal PushPlus event appears, and BTC remains untouched.
