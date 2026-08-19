# Crossed Price Trigger Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep the live strategy running when a Gate price trigger is crossed before POST by durably canceling the unsent price order and executing the same action as an idempotent ordinary market order.

**Architecture:** The Gate protocol distinguishes a crossed trigger from stale/clock failures. A preflight-only permit atomically proves the price order is still unsent before recording a local-canceled terminal state. The reconciler projects only that exact terminal state as a benign replacement signal, and the action executor submits a deterministic ordinary fallback through the existing durable order and fill-recovery path.

**Tech Stack:** Python 3.12, FastAPI services, SQLAlchemy/SQLite, httpx, pytest/pytest-asyncio, Docker Compose, Gate API v4.

---

### Task 1: Distinguish a crossed trigger from other pre-send failures

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_gate_price_orders.py`

- [x] **Step 1: Write the failing protocol tests**

Add focused tests that call the real price-create coordinator and assert that a latest price on the crossed side raises `GatePriceTriggerCrossed`, makes zero POST requests, and leaves stale/latest-time failures as `GatePreSendValidationError` rather than the new subtype.

```python
with pytest.raises(GatePriceTriggerCrossed, match="strictly beyond"):
    await coordinator.create_price_order(permit)
assert posts == 0

with pytest.raises(GatePreSendValidationError, match="stale") as caught:
    await stale_coordinator.create_price_order(stale_permit)
assert not isinstance(caught.value, GatePriceTriggerCrossed)
```

- [x] **Step 2: Run the new tests and verify RED**

Run:

```bash
cd backend
pytest -q tests/test_gate_price_orders.py -k 'crossed_trigger or stale_trigger_subtype'
```

Expected: collection/import or assertion failure because `GatePriceTriggerCrossed` and the subtype behavior do not exist.

- [x] **Step 3: Add the narrow exception and raise it only for crossed prices**

```python
class GatePriceTriggerCrossed(GatePreSendValidationError):
    """The latest Gate trade already satisfies the planned trigger."""

if (rule == 1 and trigger_price <= latest.price) or (
    rule == 2 and trigger_price >= latest.price
):
    raise GatePriceTriggerCrossed(
        "price trigger is not strictly beyond the latest trade"
    )
```

Apply the subtype consistently in both price validation helpers, without changing stale/future-time handling.

- [x] **Step 4: Run the focused protocol tests and verify GREEN**

Run the command from Step 2 and expect all selected tests to pass with zero POSTs in crossed and stale cases.

### Task 2: Add a durable unsent-price local-cancel terminal state

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_repository.py`

- [x] **Step 1: Write failing repository tests**

Cover all of these behaviors with real SQLite repository fixtures:

```python
result = repository.cancel_crossed_price_create_before_send(
    permit,
    expected_binding=binding,
)
assert result.order.status == "canceled"
assert result.order.terminal_fill_quantity == Decimal("0")
assert result.order.gate_price_order_id is None
assert result.intent.status == "failed"
assert result.intent.error_code == "price_trigger_crossed_before_send"
```

Also assert that a second use of the permit fails, a changed lease/version fails, the durable route remains replayable, and the next exact price-order attempt can be prepared from this predecessor.

- [x] **Step 2: Run the new repository tests and verify RED**

```bash
cd backend
pytest -q tests/test_execution_repository.py -k 'crossed_price_create'
```

Expected: failure because the repository method and allowed lifecycle do not exist.

- [x] **Step 3: Implement the one-shot permit transition**

Inside `_install_intent_dispatch_protocol`, add a method that pops the unconsumed permit, validates repository identity, exact binding, held lease, prepared intent/order, absent Gate IDs, and current run provenance. In one immediate transaction set:

```python
order.status = "canceled"
order.terminal_fill_quantity = ZERO
order.version += 1
order.updated_at = now
intent.status = "failed"
intent.error_code = "price_trigger_crossed_before_send"
intent.version += 1
intent.updated_at = now
```

Register it as `ExecutionRepository.cancel_crossed_price_create_before_send`.

- [x] **Step 4: Make the terminal state valid and replaceable only by exact evidence**

Extend `OrderReconcileRoute` with `intent_error_code`. Allow `("failed", "canceled")` for a price create only when both Gate IDs are absent and the error code is exactly `price_trigger_crossed_before_send`. In `prepare_price_order_create`, accept a predecessor only when it has zero fills, terminal cap zero, no cancel intent, no Gate IDs, and that exact create-intent terminal state. Do not relax ordinary failed or Gate-rejected price orders.

- [x] **Step 5: Run repository tests and verify GREEN**

Run the command from Step 2, followed by:

```bash
cd backend
pytest -q tests/test_execution_repository.py
```

Expected: all repository tests pass.

### Task 3: Project the crossed preflight as a replay-safe coordination result

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/app/services/order_reconciler.py`
- Test: `backend/tests/test_gate_price_orders.py`
- Test: `backend/tests/test_order_reconciler.py`

- [x] **Step 1: Write failing coordinator and reconciler tests**

Assert that the coordinator terminalizes the permit before re-raising the crossed subtype, that the reconciler returns the exact durable identity, and that replaying an already terminalized route returns the same result.

```python
assert result.status == "completed"
assert result.code == "price_trigger_crossed_before_send"
assert result.intent_id == prepared.intent.id
assert result.managed_order_id == prepared.order.id
```

Retain an explicit test that a stale latest trade returns `pause_required / price_preflight_blocked` and keeps the order prepared.

- [x] **Step 2: Run the selected tests and verify RED**

```bash
cd backend
pytest -q tests/test_gate_price_orders.py tests/test_order_reconciler.py -k 'crossed_before_send or stale_price_preflight'
```

Expected: the crossed case still pauses or lacks a durable route.

- [x] **Step 3: Terminalize before leaving the coordinator**

Wrap only the first latest-trade validation:

```python
try:
    self._client._validate_price_create_latest(binding, latest, now=now)
except GatePriceTriggerCrossed:
    self._repository.cancel_crossed_price_create_before_send(
        permit,
        expected_binding=binding,
    )
    raise
```

The permit must not be consumed and no POST path may be reached.

- [x] **Step 4: Add exact route projection**

Import the new subtype before its parent catch. On the crossed exception, reload the durable route and call `_project_durable_route`. In `_project_durable_route`, recognize only:

```python
route.kind == "create_price_triggered"
and route.intent_status == "failed"
and route.intent_error_code == "price_trigger_crossed_before_send"
and route.order_status == "canceled"
and route.gate_order_id is None
and route.gate_price_order_id is None
```

Return `completed / price_trigger_crossed_before_send`; all other failed routes stay `manual_recovery / durable_execution_failed`.

- [x] **Step 5: Run coordinator/reconciler tests and verify GREEN**

Run the Step 2 command, then the complete two files. Expect all tests to pass.

### Task 4: Execute an idempotent ordinary fallback

**Files:**
- Modify: `backend/app/services/execution_actions.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [x] **Step 1: Write failing action-executor tests**

For a take-profit action whose price create returns `completed / price_trigger_crossed_before_send`, assert a second call is made with:

```python
OrdinaryCreateRequest(
    operation="short_close",
    purpose="take_profit",
    requested_quantity=Decimal("30"),
    reduce_only=True,
    layer_no=1,
    market_order_slip_ratio=Decimal("0.01"),
)
```

For replenishment, assert `operation="long_open"`, `purpose="replenishment"`, `reduce_only=False`, and the same quantity/layer. Assert both use an idempotency key and client tag derived from the crossed managed price-order ID, invoke fill recovery, and do not run for any other result code.

- [x] **Step 2: Run the focused runtime tests and verify RED**

```bash
cd backend
pytest -q tests/test_execution_live_runtime.py -k 'crossed_price_fallback'
```

Expected: no ordinary fallback request is currently issued.

- [x] **Step 3: Add the fallback helper and strict action validation**

After a crossed price-create result, require non-null `managed_order_id`, reload that exact crossed order, and derive a deterministic tag `t-r{run}-{side_code}-x-{layer_no}-{attempt_no}` from its persisted layer and attempt. Submit:

```python
OrdinaryCreateRequest(
    run_id=loaded.state.run_id,
    side_cycle_id=cycle_id,
    expected_run_version=loaded.run_version,
    operation=(
        f"{action.side.value}_close"
        if action.reduce_only
        else f"{action.side.value}_open"
    ),
    purpose=action.purpose,
    client_tag=(
        f"t-r{loaded.state.run_id}-{side_code}-x-"
        f"{crossed_order.layer_no}-{crossed_order.attempt_no}"
    ),
    requested_quantity=action.quantity,
    reduce_only=action.reduce_only,
    idempotency_key=(
        f"run:{loaded.state.run_id}:crossed-price:"
        f"{result.managed_order_id}:ordinary"
    ),
    holder_id=holder_id,
    layer_no=action.layer_no,
    attempt_no=crossed_order.attempt_no,
    market_order_slip_ratio=Decimal("0.01"),
)
```

Read the persisted crossed price order to obtain its exact `attempt_no` rather than inventing a new sequence. Require the fallback result to be completed, then call existing `recover_fills`; any unknown or incomplete ordinary result remains fail closed.

- [x] **Step 4: Run focused and affected runtime tests and verify GREEN**

```bash
cd backend
pytest -q tests/test_execution_live_runtime.py -k 'crossed_price_fallback or action_executor'
```

Expected: all selected tests pass and ordinary fallback is emitted exactly once.

### Task 5: Full verification, deployment, incident recovery, and live observation

**Files:**
- Modify: `docs/superpowers/plans/2026-08-20-price-trigger-crossed-before-send.md` only to check completed boxes
- No production schema migration

- [x] **Step 1: Run affected suites**

```bash
cd backend
pytest -q \
  tests/test_gate_price_orders.py \
  tests/test_execution_repository.py \
  tests/test_order_reconciler.py \
  tests/test_execution_live_runtime.py
```

Expected: zero failures.

- [x] **Step 2: Run full backend verification**

```bash
cd backend
pytest -q
python -m compileall -q app tests
cd ..
git diff --check
```

Expected: zero test failures, successful compilation, and no whitespace errors.

- [x] **Step 3: Commit implementation**

```bash
git add backend/app/services/gate_trading_client.py \
  backend/app/services/execution_repository.py \
  backend/app/services/order_reconciler.py \
  backend/app/services/execution_actions.py \
  backend/tests/test_gate_price_orders.py \
  backend/tests/test_execution_repository.py \
  backend/tests/test_order_reconciler.py \
  backend/tests/test_execution_live_runtime.py
git commit -m "fix: recover crossed price triggers without stopping"
```

- [x] **Step 4: Stop writes and back up production**

Stop the worker, re-read Gate positions and all SOXL ordinary/price orders, compare local active batches, verify unknown intents, then back up the database, deployed application, and environment. Validate database `quick_check` and backup hashes before changing deployed files.

- [x] **Step 5: Deploy and recover only the proven incident records**

Deploy the verified files. Recheck order 1493 / intent 2963 and Gate absence, then atomically apply the exact local-cancel terminal state and an audit event. Do not create a compensating order during recovery and do not touch BTC.

- [x] **Step 6: Restart through the existing strategy command path**

Issue `strategy.restart.request` for strategy 1/run 12. Allow the corrected engine to decide from current Gate market data; any ordinary fallback or new condition order must be reconciled by its durable IDs.

- [x] **Step 7: Observe and verify live invariants**

Across multiple polling windows, verify strategy/run running, worker observing/error null, restart count stable, Gate/local SOXL quantities equal, active Gate orders match managed orders, unknown intents are zero, no new execution-error notification exists, and `PRAGMA quick_check` returns `ok`.

- [x] **Step 8: Record deployment evidence**

Append the exact backup paths, commit, test counts, incident transition, live order/fill IDs, final positions, worker state, and observation window to the deployment documentation and workspace memory without including credentials.

## Deployment evidence

- Source implementation commit: `7c9b37d` (`fix: recover crossed price triggers without stopping`).
- Verification: affected backend suites `312 passed`; full backend `1784 passed`; `python3 -m compileall -q app tests` and `git diff --check` succeeded. The single warning was the existing Starlette/httpx deprecation warning.
- Production database backup: `/data/backups/gate_quant-20260819T213552Z-crossed-trigger.db`, SHA-256 `17c68834587218c9ad90f44dfbb0bc0a9f4b6d2ce60f6c8dabdcfb4551c8328f`; source and backup `PRAGMA quick_check` both returned `ok`.
- Production application backup: `/opt/gate-quant-console/backups/deploy-20260819T213552Z-crossed-trigger/application.tar.gz`, SHA-256 `ef6625193aa9c6c215c8c13b2fb5bde793493e682a8048198df418eabc8d6b66`.
- Deployed backend image: `sha256:848b42874e2e043cb79a315ea3842670a2cbbd0f600f5687c6536acb30058b37`; all four changed service-file hashes matched the verified source inside API and Worker containers.
- Incident recovery: after stopping Worker and rechecking Gate/local SOXL long `162`, short `30`, zero Gate open ordinary/price orders, zero unknown intents, and the exact prepared records, managed order `1493` became `canceled` with terminal fill `0`; intent `2963` became `failed / price_trigger_crossed_before_send`; both Gate IDs remained absent. Audit event `price_trigger.crossed.recover` was recorded as ID `25`.
- Restart: the existing `strategy.restart.request` path restored strategy `1` and run `12`; no new run and no compensating order were created. BTC was not queried for mutation or modified.
- Live observation: strategy/run stayed `running`, Worker stayed `observing` with no error and container restart count `0`, REST failures remained `0`, unknown intents remained `0`, no notification appeared after outbox ID `126`, database quick-check stayed `ok`, and public HTTP plus readiness returned `200`.
- Final observed state at `2026-08-19 21:40 UTC`: Gate/local SOXL remained long `162`, short `30`; no ordinary order was open. Local managed price orders `1497` and `1498` exactly matched Gate parents `2090192098803322880` and `2090192099159838720`; they represented long layer-8 replenishment and short layer-1 aggregate take-profit after normal moving-trigger replacement.
