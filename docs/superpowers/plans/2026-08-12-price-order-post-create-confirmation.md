# Gate Price Order Post-create Confirmation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent a transient exact-GET failure immediately after a successful Gate price-order POST from unnecessarily stopping live execution, without ever repeating the POST.

**Architecture:** Keep the durable parent-ID journal as the authority. Add a bounded exact-parent confirmation loop inside `GatePriceOrderCoordinator`; retry only read failures, validate every successful response against the durable intent, and preserve fail-closed behavior when the bounded window is exhausted or a definite identity conflict appears.

**Tech Stack:** Python 3.12, asyncio, httpx, SQLAlchemy, pytest.

---

### Task 1: Reproduce transient post-create invisibility

**Files:**
- Modify: `backend/tests/test_gate_price_orders.py`

- [ ] Add a failing async test whose handler returns a successful POST parent ID, then a 404 on the first exact-parent GET and a matching open order on the second exact-parent GET.
- [ ] Inject a no-op async sleep into the coordinator so the test records the requested backoff without wall-clock delay.
- [ ] Assert one POST, two exact GETs to the same parent path, one `0.1` second backoff request, and durable `open` state.
- [ ] Run `pytest -q backend/tests/test_gate_price_orders.py -k post_create_confirmation` and confirm failure occurs because the current coordinator stops after the first 404.

### Task 2: Implement bounded exact-parent confirmation

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/tests/test_gate_price_orders.py`

- [ ] Allow `GatePriceOrderCoordinator` to receive an internal async sleep callback, defaulting to `asyncio.sleep`.
- [ ] Add a private confirmation helper with four total exact-parent reads and delays `0.1`, `0.2`, `0.4` seconds.
- [ ] Retry only read/protocol availability failures. Validate a returned order against the durable intent immediately; do not retry a definite binding mismatch.
- [ ] Replace the single post-create exact GET with the helper; leave POST dispatch, parent-ID persistence and snapshot application unchanged.
- [ ] Run the focused test and confirm it passes.

### Task 3: Prove fail-closed and no-duplicate boundaries

**Files:**
- Modify: `backend/tests/test_gate_price_orders.py`

- [ ] Add a test where every exact-parent GET fails; assert four confirmation rounds, one POST, the same parent path, retained parent ID, submitted local state and final `GateOutcomeUnknown`.
- [ ] Add a test where an exact GET returns a valid but conflicting order; assert immediate `GateOutcomeUnknown`, one GET and no retries.
- [ ] Run `pytest -q backend/tests/test_gate_price_orders.py` and confirm all price-order tests pass.

### Task 4: Verify and commit

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/tests/test_gate_price_orders.py`

- [ ] Run `python -m compileall -q backend/app`.
- [ ] Run the relevant coordinator, reconciler and worker test modules.
- [ ] Run the full backend test suite and `git diff --check`.
- [ ] Review the diff for the invariant that no retry path calls `_create_price_order`.
- [ ] Commit the tested hotfix.

### Task 5: Deploy and recover current SOXL state

**Files:**
- Deploy changed backend files/image to `/opt/gate-quant-console`.

- [ ] Back up the live database and application before deployment.
- [ ] Re-query the known Gate parent order and SOXL long/short positions without writes.
- [ ] Deploy the tested backend image while preserving the database and secrets.
- [ ] Reconcile the known submitted local order against its exact Gate parent ID, without creating or canceling an order.
- [ ] Resume the strategy through the existing control path.
- [ ] Verify worker observing/error-null, strategy/run running, Gate and local positions equal, and exactly one managed active price order.
- [ ] Observe at least two normal polling intervals and verify no new execution incident notification.
