# Gate Unknown Price Parent Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Safely bind an explicitly identified Gate condition parent after an unknown create response, recover its real child fills without changing existing layer positions, and make the primary execution alert durable across transient PushPlus failures.

**Architecture:** Add a repository-owned recovery binding and atomic transition for an unknown price-create intent, then let `GatePriceOrderCoordinator` query the explicit parent ID and validate every immutable field plus its creation window before binding. Reuse the existing live worker parent/child/fill reconciliation after binding. Keep notification retry changes isolated in the outbox state machine and adjust only the deployed lease TTL configuration.

**Tech Stack:** Python 3.12, FastAPI service layer, SQLAlchemy/SQLite, httpx Gate client, pytest, Docker Compose.

---

### Task 1: Persist an explicitly proven unknown parent

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [ ] **Step 1: Write the failing repository tests**

Add tests that prepare and dispatch a price create, persist it as unknown, and call the wished-for API:

```python
binding = repository.inspect_unknown_price_parent_recovery(intent.id, order.id)
recovered = repository.complete_unknown_price_parent_recovery(
    binding,
    gate_price_order_id="2089594125333565440",
)
assert recovered.intent.status == "submitted"
assert recovered.order.status == "submitted"
assert recovered.order.gate_price_order_id == "2089594125333565440"
```

Add separate assertions for identical replay, conflicting ID, non-unknown status, pre-bound child, wrong intent error code, stale versions and reused parent ID.

- [ ] **Step 2: Run the new tests and verify RED**

Run:

```bash
python3 -m pytest backend/tests/test_gate_price_orders.py -k unknown_price_parent_recovery -q
```

Expected: FAIL because the inspection/completion methods and binding do not exist.

- [ ] **Step 3: Implement the minimal repository binding and transaction**

Add a frozen binding carrying intent/order IDs and versions, run/connection identity, payload, client tag and UTC creation window. `inspect_unknown_price_parent_recovery` accepts only the exact unknown create state. `complete_unknown_price_parent_recovery` revalidates every durable field in one immediate transaction, rejects parent reuse, writes the same parent ID to intent/order, clears the unknown error and advances both states to `submitted`.

- [ ] **Step 4: Run repository tests and verify GREEN**

Run:

```bash
python3 -m pytest backend/tests/test_gate_price_orders.py -k unknown_price_parent_recovery -q
```

Expected: all selected tests pass.

- [ ] **Step 5: Commit the repository boundary**

```bash
git add backend/app/services/execution_repository.py backend/tests/test_gate_price_orders.py
git commit -m "feat: bind proven unknown price parents"
```

### Task 2: Verify the explicit Gate parent before binding

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [ ] **Step 1: Write failing coordinator tests**

Create a Gate parent fixture with `create_time`, then call:

```python
observed = await coordinator.recover_unknown_price_parent(
    intent.id,
    order.id,
    "2089594125333565440",
)
assert observed.parent_id == "2089594125333565440"
```

Assert one authenticated GET, zero POST, and durable parent binding. Add independent negative tests for wrong quantity, trigger, rule, reduce-only, order type, contract, lifecycle identity, early/late `create_time` and already-used parent ID.

- [ ] **Step 2: Run coordinator tests and verify RED**

```bash
python3 -m pytest backend/tests/test_gate_price_orders.py -k recover_unknown_price_parent -q
```

Expected: FAIL because the DTO has no creation timestamp and the recovery method is absent.

- [ ] **Step 3: Implement exact query validation**

Extend `GatePriceTriggeredOrder` with a UTC `created_at` parsed from Gate `create_time`. Add `GatePriceOrderCoordinator.recover_unknown_price_parent` that parses the explicit positive int64 parent ID, loads the durable recovery binding, performs one GET by ID, compares all fields through the existing price-order identity validator plus the bounded creation window, and only then calls the repository completion method.

- [ ] **Step 4: Run price-order tests and verify GREEN**

```bash
python3 -m pytest backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py -q
```

Expected: both files pass with no failures.

- [ ] **Step 5: Commit Gate proof recovery**

```bash
git add backend/app/services/gate_trading_client.py backend/tests/test_gate_price_orders.py
git commit -m "feat: verify unknown Gate price parents"
```

### Task 3: Preserve critical execution alerts across transient failures

**Files:**
- Modify: `backend/app/services/notifications.py`
- Test: `backend/tests/test_notification_outbox.py`

- [ ] **Step 1: Write failing notification state tests**

Create a claimed `live_execution_*` notification, apply three retryable failures, and assert the third result becomes `retry`, resets `attempt_count` to zero and schedules `next_attempt_at` five minutes later. Verify an ordinary notification still becomes `failed`, and a later successful critical delivery becomes `accepted`.

- [ ] **Step 2: Run the focused tests and verify RED**

```bash
python3 -m pytest backend/tests/test_notification_outbox.py -k "mandatory_execution_error and retry" -q
```

Expected: FAIL because the third retryable result currently becomes `failed/retry_exhausted`.

- [ ] **Step 3: Implement low-frequency mandatory retry**

In `apply_delivery_result`, keep existing 10/30-second retry behavior for attempts one and two. On a retryable third failure for `is_mandatory_execution_error(event_code)`, set `status="retry"`, `attempt_count=0`, `next_attempt_at=now + timedelta(minutes=5)`, clear the claim and store a bounded retry error code. Preserve current terminal behavior for non-retryable and non-mandatory events.

- [ ] **Step 4: Run notification tests and verify GREEN**

```bash
python3 -m pytest backend/tests/test_notification_outbox.py backend/tests/test_notification_dispatcher.py -q
```

Expected: all tests pass.

- [ ] **Step 5: Commit notification durability**

```bash
git add backend/app/services/notifications.py backend/tests/test_notification_outbox.py
git commit -m "fix: retain critical execution alerts"
```

### Task 4: Verify the integrated recovery path

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Write the failing runtime regression**

Build a run with a 68-contract short ledger and an unknown 22-contract layer-5 take-profit. Bind a proven triggered parent and two exact child fills, then execute the normal reconciliation and completed-order processing. Assert the short ledger becomes 46, the 21-contract tail closes, one oldest-base contract closes, the next older active layer remains unchanged, and no create/cancel transport write occurs.

- [ ] **Step 2: Run the runtime regression and verify RED**

```bash
python3 -m pytest backend/tests/test_execution_live_runtime.py -k unknown_parent_triggered_take_profit -q
```

Expected: FAIL before the new recovery service is wired into the fixture.

- [ ] **Step 3: Wire the recovery service into the runtime test fixture**

Use the Task 2 coordinator method before `_reconcile_price_orders`, then invoke the existing worker processing methods without adding a special ledger shortcut.

- [ ] **Step 4: Run focused and full backend verification**

```bash
python3 -m pytest backend/tests/test_execution_live_runtime.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_notification_outbox.py backend/tests/test_notification_dispatcher.py -q
python3 -m pytest backend/tests -q
python3 -m compileall -q backend/app
git diff --check
```

Expected: all tests pass, compileall exits 0 and diff-check is empty.

- [ ] **Step 5: Commit integrated regression coverage**

```bash
git add backend/tests/test_execution_live_runtime.py
git commit -m "test: cover unknown parent fill recovery"
```

### Task 5: Deploy, recover the proven order, and resume without layer rebuild

**Files:**
- Modify on server: `/opt/gate-quant-console/backend/app/services/execution_repository.py`
- Modify on server: `/opt/gate-quant-console/backend/app/services/gate_trading_client.py`
- Modify on server: `/opt/gate-quant-console/backend/app/services/notifications.py`
- Modify on server: `/opt/gate-quant-console/.env`

- [ ] **Step 1: Stop Worker and re-check immutable incident evidence**

Confirm strategy 1 is `error`, run 12 remains running, Gate SOXL is long 78/short 46 with zero open ordinary/price orders, local is long 78/short 68, and order 1331/intent 2639 remain unknown with no Gate IDs.

- [ ] **Step 2: Create verified backups**

Use SQLite online backup into the Docker data volume, run `PRAGMA quick_check`, and archive the application directory under `/opt/gate-quant-console/backups/` with a UTC timestamp.

- [ ] **Step 3: Deploy code and set lease TTL**

Copy only the three changed service files, build the backend image, recreate the API while Worker remains stopped, and set `EXECUTION_WORKER_LEASE_TTL_SECONDS=30` while retaining a 3-second renewal interval. Verify the image contains the recovery method and API health is 200.

- [ ] **Step 4: Bind the proven parent without Gate writes**

Run a one-off backend command that constructs `GatePriceOrderCoordinator` and calls:

```python
await coordinator.recover_unknown_price_parent(
    2639,
    1331,
    "2089594125333565440",
)
```

Immediately re-query Gate to confirm no order count or position changed.

- [ ] **Step 5: Resume existing run and observe reconciliation**

Set strategy 1 from `error` to `start_requested` with a system recovery audit, recreate Worker, and let existing reconciliation bind child `350999297023254348`, ingest trades `6796771/6796770`, and allocate the 22-contract aggregate exit.

- [ ] **Step 6: Verify production invariants**

Require Gate/local long 78 and short 46; no active ordinary or price order left from the incident; order 1331 filled 22 at 143.95 with exact two fills; empty old base batch and layer-5 tail are absent from current layers; all other long/short batches retain their original quantities and prices except the single planned base decrement; strategy/run are running, Worker observing with restart count zero, no new execution error, public health 200 and SQLite quick-check `ok`.

- [ ] **Step 7: Sync the verified commits to GitHub**

Apply the service and test commits to `/home/heisuo/project/work/long-short-arbitrage-github`, run the focused tests there, push `main`, and verify `git ls-remote` equals the local HEAD.
