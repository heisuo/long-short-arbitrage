# Gate Price-Trigger Child Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reliably observe Gate condition-parent triggers, strictly parse their exchange-generated child orders, ingest the exact fills once, and safely recover the stopped SOXL live run.

**Architecture:** Keep ordinary `t-...` identity rules unchanged. Refresh a durable open price parent by its numeric ID, bind its returned child ID, then read the child through a dedicated API that requires the exact `ao-<parent_id>` lineage plus contract, signed quantity, and reduce-only identity. Reuse existing idempotent fill and virtual-batch repositories.

**Tech Stack:** Python 3.12, FastAPI service layer, SQLAlchemy/SQLite WAL, httpx Gate transport, pytest, Docker Compose.

---

### Task 1: Refresh durable open condition parents

**Files:**
- Modify: `backend/app/services/order_reconciler.py`
- Test: `backend/tests/test_order_reconciler.py`

- [ ] **Step 1: Write a failing reconciler regression**

Create a durable `create_price_triggered` route with parent ID, intent `submitted`, order `open`, and no child ID. Make the Gate price coordinator return `triggered` with a child ID. Assert `reconcile_order()` calls the coordinator and returns the durable child-bound route instead of `already_completed`.

- [ ] **Step 2: Run the exact test and verify RED**

Run `pytest -q backend/tests/test_order_reconciler.py -k refreshes_open_price_parent` from `backend/`. Expected: the price coordinator is not called and the route remains open.

- [ ] **Step 3: Implement the narrow refresh rule**

In `reconcile_order()`, retain the completed-route fast path except when `kind == "create_price_triggered"`, `gate_price_order_id` exists, `gate_order_id` is absent, and `order_status` is `open` or `unknown`. Those states must call `reconcile_price_order()` by durable parent ID.

- [ ] **Step 4: Run focused reconciler tests and commit with Task 2**

Run `pytest -q backend/tests/test_order_reconciler.py`.

### Task 2: Strictly parse Gate-generated child orders

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_gate_futures_orders.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [ ] **Step 1: Write failing child-order protocol tests**

Use the redacted live response: numeric child ID, `text=ao-<parent_id>`, SOXL contract, signed size -7, left 0, IOC market order, non-reduce, finished/filled. Assert a dedicated child getter accepts it only with the matching parent ID, child ID, signed size, and reduce-only flag. Assert the ordinary getter still rejects it and mismatched lineage/identity fields fail.

- [ ] **Step 2: Run the exact tests and verify RED**

Run the new tests only. Expected: no dedicated getter exists and the existing parser rejects the `ao-...` text.

- [ ] **Step 3: Add a dedicated child getter**

Add `get_price_triggered_child_order(settle, contract, child_order_id, *, parent_order_id, expected_signed_size, expected_reduce_only)`. Fetch by numeric child ID and parse with a dedicated expected auto-order text. Require exact `ao-<canonical parent ID>` while preserving `_client_tag()` for all ordinary paths.

- [ ] **Step 4: Use the dedicated getter in the worker**

Modify `backend/app/services/live_execution_worker.py` to derive the expected signed quantity from cycle side and reduce-only direction, and pass the stored parent ID plus expected fields when reading a bound child.

- [ ] **Step 5: Run focused Gate and live-worker tests**

Run `pytest -q backend/tests/test_gate_futures_orders.py backend/tests/test_gate_price_orders.py backend/tests/test_order_reconciler.py backend/tests/test_execution_live_runtime.py backend/tests/test_position_audit_events.py`.

- [ ] **Step 6: Commit the implementation**

Commit only the reconciler, Gate client, live worker, and regression tests with `fix: recover triggered Gate child orders`.

### Task 3: Full offline verification

**Files:**
- No new production files

- [ ] **Step 1: Run full backend tests**

Run `pytest -q` from `backend/`; expected zero failures.

- [ ] **Step 2: Run structural checks**

Run `python3 -m compileall -q backend/app backend/alembic`, `docker compose --env-file .env.example config --quiet`, `git diff --check`, and verify the worktree contains no diagnostic files or credentials.

### Task 4: Controlled production recovery

**Files:**
- Deployment target: `/opt/gate-quant-console`

- [ ] **Step 1: Reconfirm stopped-state baseline**

Verify worker remains stopped, Gate is still long 7 / short 14, open ordinary and condition orders are zero, parent/child/fill IDs match the incident, and local ledger remains long 7 / short 7.

- [ ] **Step 2: Back up SQLite and deploy while worker is stopped**

Use `sqlite3.Connection.backup()` into `/data`, verify `PRAGMA quick_check`, synchronize tracked backend source, build the backend image, and recreate API only. Confirm migration head and health before worker start.

- [ ] **Step 3: Start one worker and verify idempotent recovery**

Start exactly one worker. Confirm order 46 binds the existing child ID, records trade 6240099 once, becomes filled, and creates one short layer-1 batch of 7 at 134.78. Confirm local and Gate quantities both become long 7 / short 14 before any normal strategy action proceeds.

- [ ] **Step 4: Observe and audit**

Confirm worker phase `observing`, RestartCount 0, advancing heartbeat, no traceback/database lock/protocol error, matched latest audit, and no duplicate historical fill or batch. Remove all temporary diagnostics.
