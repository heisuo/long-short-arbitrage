# Recycle Depleted Replenishment Layer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Allow a cycle strategy to create the exact next attempt for a replenishment layer whose prior filled batch has been completely exited, without weakening unresolved-order protections.

**Architecture:** Extend the existing price-order business-slot predecessor predicate inside `ExecutionRepository`. The new path proves exact terminal fill identity and a zero remaining `VirtualBatch` for the same order/cycle/layer before permitting reuse; all Gate dispatch behavior remains unchanged.

**Tech Stack:** Python 3.12, SQLAlchemy 2, SQLite, pytest.

---

### Task 1: Reproduce the rejected legitimate cycle

**Files:**
- Modify: `backend/tests/test_gate_price_orders.py`

- [ ] **Step 1: Write a failing repository regression**

Create a filled layer-1 replenishment order through the existing price-order lifecycle, record its exact fill, set its source `VirtualBatch.remaining_quantity` to zero and return `SideCycle.next_layer` to 1. Preparing attempt 2 for layer 1 must return a new prepared order.

- [ ] **Step 2: Add fail-closed companion cases**

Keep the source batch nonzero and assert `StateConflict`; separately remove one piece of exact terminal fill evidence and assert `StateConflict`.

- [ ] **Step 3: Verify RED**

Run:

```bash
cd backend && pytest -q tests/test_gate_price_orders.py -k 'depleted_replenishment_layer'
```

Expected: the positive case fails with the current predecessor rejection, while the negative cases pass.

### Task 2: Add the narrow predecessor proof

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [ ] **Step 1: Load the predecessor source batch in the existing transaction**

For a filled replenishment predecessor, select the unique `VirtualBatch` by `source_order_id` and validate its cycle, layer, original quantity and zero remaining quantity.

- [ ] **Step 2: Extend the allowed predecessor predicate**

Add a `depleted_replenishment_predecessor` boolean requiring purpose `replenishment`, exact full terminal/local fill, bound Gate parent and child IDs, no cancel intent, exact batch identity/quantity, zero remaining quantity and `cycle.next_layer == layer_no`. Include it alongside the existing canceled and filled-take-profit paths. Keep exact next-attempt validation unchanged.

- [ ] **Step 3: Verify GREEN and focused regressions**

Run:

```bash
cd backend && pytest -q tests/test_gate_price_orders.py -k 'depleted_replenishment_layer or filled_layer or explicit_cancel or take_profit_stream'
```

Expected: all selected tests pass.

### Task 3: Verify, deploy and recover safely

**Files:**
- Modify: `.codex-memory/workspace-memory.md` outside the repository after deployment evidence is collected.

- [ ] **Step 1: Run repository and live-runtime suites**

```bash
cd backend && pytest -q tests/test_gate_price_orders.py tests/test_execution_live_runtime.py
```

- [ ] **Step 2: Run full backend verification**

```bash
cd backend && pytest -q
python -m compileall -q app tests
git diff --check
```

- [ ] **Step 3: Commit the implementation**

```bash
git add backend/app/services/execution_repository.py backend/tests/test_gate_price_orders.py
git commit -m "fix: recycle depleted replenishment layers"
```

- [ ] **Step 4: Back up and deploy**

Create an online SQLite backup and an application tar backup, verify `PRAGMA quick_check`, deploy the changed backend file, rebuild API/worker, and recreate API then worker.

- [ ] **Step 5: Restore only after exact reconciliation**

Read Gate positions and all ordinary/price-triggered open orders, compare them to local active batches/orders, validate the live strategy and authority, then set the existing errored strategy to `start_requested` with a system audit entry. Do not manually create a Gate order.

- [ ] **Step 6: Observe**

Verify strategy/run running, worker observing with no error, Gate/local long and short quantities equal, every new condition order has one matching local identity, PushPlus has no new execution error, public health succeeds, and live DB `quick_check` is `ok`.
