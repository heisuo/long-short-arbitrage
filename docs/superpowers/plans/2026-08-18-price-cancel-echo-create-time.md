# Gate Price Cancel Echo Create Time Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent successful Gate price-order cancellations from becoming local unknown state when the DELETE echo omits `create_time` or returns its live microsecond representation.

**Architecture:** Keep strict timestamp parsing as the default for authenticated GET/list recovery evidence. Ignore only the non-authoritative timestamp in the immediate DELETE echo, then retain the existing exact-parent GET as terminal proof.

**Tech Stack:** Python 3.12, FastAPI service layer, httpx MockTransport, pytest, SQLite journal.

---

### Task 1: Reproduce the production response shape

**Files:**
- Modify: `backend/tests/test_gate_price_orders.py`

- [x] Add `test_cancel_ignores_noncanonical_delete_echo_create_time` for both a missing timestamp and the observed microsecond value `1787046303075290`; the following GET returns a complete canceled body.
- [x] Run the focused test and verify the microsecond case fails with `GateOutcomeUnknown` before the GET.

### Task 2: Scope optional timestamp parsing to DELETE

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/tests/test_gate_price_orders.py`

- [x] Make `GatePriceTriggeredOrder.created_at` optional and add `_parse_price_order(..., parse_created_at=True)`.
- [x] Call the parser with `parse_created_at=False` only from `_cancel_price_order`; all GET/list/recovery paths retain strict parsing.
- [x] Keep `recover_unknown_price_parent` fail-closed when `created_at` is missing.
- [x] Run the focused and price-order suites; both observed DELETE shapes pass.

### Task 3: Verify, deploy, and recover

**Files:**
- Modify on server: `/opt/gate-quant-console/backend/app/services/gate_trading_client.py`

- [x] Run `python3 -m pytest backend/tests/test_gate_price_orders.py -q` (157 passed).
- [ ] Run `python3 -m pytest backend/tests -q`, `python3 -m compileall -q backend/app`, and `git diff --check`.
- [ ] Commit the implementation, back up the live DB/application/env, deploy and rebuild API/worker.
- [ ] Recover the latest unknown cancel by its exact parent ID, restart strategy 1, and verify Gate/local positions, active orders, layers, worker lease, notifications, and DB health.
- [ ] Sync the equivalent commit to GitHub `main`.
