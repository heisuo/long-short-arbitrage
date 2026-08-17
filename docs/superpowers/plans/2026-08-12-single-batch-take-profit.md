# Single-Batch Trailing Take-Profit Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make each side use whole-position four-tier trailing take-profit while it has one remaining batch, then automatically switch to the existing tail-plus-rolling-base-10% aggregate take-profit after a replenishment.

**Architecture:** Extend the pure execution engine to derive the monitored price and executable quantity from the active-batch count while preserving one `take_profit` order stream. Extend the durable executable-exit allocator to authorize either one complete sole batch or the existing distinct base/tail aggregate, record the mode in its idempotency receipt, and hand off the tracker from aggregate mode to standalone mode at the prior exit fill. Keep Gate order identity, reconciliation, statistics, and audit paths unchanged.

**Tech Stack:** Python 3.12, FastAPI services, SQLAlchemy/SQLite durable execution state, exact `Decimal` domain math, Gate API v4 price-triggered market orders, pytest.

---

## File map

- Modify `backend/app/services/execution_engine.py`: choose standalone or aggregate monitoring and build the single allowed reduce-only take-profit action.
- Modify `backend/app/services/execution_repository.py`: allocate a proven take-profit fill in standalone or aggregate mode and perform the atomic tracker/cycle transition.
- Modify `backend/app/services/live_execution_worker.py`: label layer-zero fills as standalone first-position take-profit while retaining the common fill-processing path.
- Modify `backend/tests/test_execution_engine.py`: replace the obsolete “one batch never takes profit” contract with mirrored standalone trailing behavior.
- Modify `backend/tests/test_execution_engine_paths.py`: protect aggregate carry behavior and standalone full-quantity behavior.
- Modify `backend/tests/test_execution_live_runtime.py`: prove durable standalone allocation, replay, cycle-mode restart state, single-mode completion, and aggregate-to-standalone handoff.

### Task 1: Pure standalone take-profit decision

**Files:**
- Modify: `backend/tests/test_execution_engine.py`
- Modify: `backend/tests/test_execution_engine_paths.py`
- Modify: `backend/app/services/execution_engine.py`

- [ ] **Step 1: Replace the obsolete one-batch test with failing long/short and pre-activation tests**

Add assertions equivalent to:

```python
def test_one_long_batch_uses_full_quantity_for_trailing_take_profit() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("101.5").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )
    decision = ExecutionEngine().decide(state)
    assert decision.actions == (
        CreatePriceOrderAction(
            Side.LONG, D("7"), "take_profit", D("101.27"), "lte", True, 0
        ),
    )
    projection = decision.projection_for(Side.LONG)
    assert projection.take_profit_tracker.active_tier == 1
    assert projection.take_profit_tracker.peak_rate == D("1.50000000")


def test_one_short_batch_mirrors_standalone_trailing_take_profit() -> None:
    side = SideExecutionState(
        side=Side.SHORT,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(2, 1, "7", "7", "100"),),
    )
    state = empty_state("98.5").with_sides(
        SideExecutionState(side=Side.LONG, opening_pending=True), side
    )
    decision = ExecutionEngine().decide(state)
    assert decision.actions == (
        CreatePriceOrderAction(
            Side.SHORT, D("7"), "take_profit", D("98.73"), "gte", True, 0
        ),
    )


def test_one_batch_below_first_tier_has_no_take_profit_order() -> None:
    side = SideExecutionState(
        side=Side.LONG,
        next_layer=1,
        last_fill_price=D("100"),
        batches=(batch(1, 1, "7", "7", "100"),),
    )
    state = empty_state("101.49").with_sides(
        side, SideExecutionState(side=Side.SHORT, opening_pending=True)
    )
    decision = ExecutionEngine().decide(state)
    assert not any(
        isinstance(action, CreatePriceOrderAction)
        and action.purpose == "take_profit"
        for action in decision.actions
    )
```

Also add a path assertion that a sole batch with nonzero
`base_exit_entitlement_carry` still creates a take-profit for exactly its full
remaining quantity and does not add the carry.

- [ ] **Step 2: Run the focused tests and verify RED**

Run:

```bash
pytest -q \
  backend/tests/test_execution_engine.py \
  backend/tests/test_execution_engine_paths.py \
  -k 'one_batch or standalone'
```

Expected: the long and short action assertions fail because the current engine
only advances take-profit when `len(active_batches) >= 2`.

- [ ] **Step 3: Implement the minimum batch-count decision in the engine**

Refactor only the take-profit portion of `_decide_side` so that it derives:

```python
if len(active_batches) == 1:
    monitoring_price = active_batches[0].average_price
    exit_quantity = active_batches[0].remaining_quantity
    next_carry = None
    exit_layer = active_batches[0].sequence_no - 1
else:
    monitoring = select_aggregate_slice(active_batches, BASE_SHARE)
    executable, next_carry = select_executable_aggregate_slice(
        active_batches,
        BASE_SHARE,
        entitlement_carry=side_state.base_exit_entitlement_carry,
        size_step=state.contract_rules.size_step,
    )
    monitoring_price = monitoring.average_price
    exit_quantity = executable.quantity
    exit_layer = side_state.next_layer - 1
```

For either nonempty case, call the existing `profit_rate`,
`advance_take_profit`, `trigger_price`, `round_trigger_price`, and
`_price_order_action` functions. Pass `entitlement_carry_after_fill=None` for
standalone mode and the computed carry for aggregate mode. Do not alter tier
math, rounding direction, replenishment math, or action priority.

- [ ] **Step 4: Run the focused and complete engine suites and verify GREEN**

Run:

```bash
pytest -q backend/tests/test_execution_engine.py backend/tests/test_execution_engine_paths.py
```

Expected: all tests pass, including existing aggregate carry and order
replacement behavior.

- [ ] **Step 5: Commit the pure decision change**

```bash
git add backend/app/services/execution_engine.py \
  backend/tests/test_execution_engine.py \
  backend/tests/test_execution_engine_paths.py
git commit -m "feat: trail standalone side positions"
```

### Task 2: Durable standalone fill allocation and cycle transition

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`
- Modify: `backend/app/services/execution_repository.py`

- [ ] **Step 1: Add failing standalone allocation and replay tests**

Build a runtime fixture with one filled initial batch and one fully filled,
confirmed, reduce-only `take_profit` order whose requested/fill quantity equals
the batch remainder. Assert:

```python
first = repository.allocate_executable_batch_exit(
    cycles["long"], order_id, Decimal("7"), size_step=Decimal("1")
)
replayed = repository.allocate_executable_batch_exit(
    cycles["long"], order_id, Decimal("7"), size_step=Decimal("1")
)
assert first.batches[0].remaining_quantity == Decimal("0")
assert first.runtime.base_exit_entitlement_carry == Decimal("0")
assert first.cycle.status == "running"
assert first.cycle.last_fill_price is None
assert first.cycle.next_layer == 1
assert first.cycle.active_tier is None
assert replayed.runtime.version == first.runtime.version
```

Read the receipt and assert `payload["mode"] == "single_batch"`, the exact
batch ID/quantity/average price are recorded, and no base/tail pair is claimed.
Add atomic rejection cases for partial quantity, more than one remaining batch
with a standalone-sized order, and an order quantity different from the sole
batch remainder. Add a fixture with `cycle_mode="single"` and assert the cycle
becomes `complete`.

- [ ] **Step 2: Run the standalone allocator tests and verify RED**

Run:

```bash
pytest -q backend/tests/test_execution_live_runtime.py \
  -k 'standalone_take_profit or single_batch_exit'
```

Expected: allocation raises `AllocationConflict` because the existing
executable aggregate selector requires distinct base and tail batches.

- [ ] **Step 3: Extend the allocator without weakening Gate evidence checks**

Keep the existing common order/intent validation intact. After loading the
current batch views, branch on positive remaining batches:

```python
active = [item for item in batches if item.remaining_quantity > ZERO]
if len(active) == 1:
    sole = active[0]
    if order.requested_quantity != sole.remaining_quantity:
        raise AllocationConflict(
            "take-profit order does not match sole remaining batch"
        )
    carry_before = runtime.base_exit_entitlement_carry
    sole.remaining_quantity = ZERO
    next_carry = ZERO
    receipt_values = {
        "mode": "single_batch",
        "batch_id": sole.id,
        "quantity": str(order.requested_quantity),
        "average_price": str(sole.average_price),
    }
elif len(active) >= 2:
    # Retain the current executable aggregate authorization and deductions.
    receipt_values = {
        "mode": "aggregate",
        # existing base/tail/carry evidence
    }
else:
    raise AllocationConflict("take-profit exit has no remaining batch")
```

Set `runtime.base_exit_entitlement_carry` to zero only for standalone full
exit. Preserve existing aggregate carry behavior. Include `mode` in receipt
validation so a replay cannot change authorization type.

- [ ] **Step 4: Add failing aggregate-to-standalone handoff coverage**

Update/add a three-batch aggregate-exit test so the exit leaves one batch and
the exit average price places that batch above tier 1. Assert that the remaining
batch's own average price is used, `cycle.active_tier` is the highest reached
tier, `cycle.peak_profit_rate` equals the exact handoff observation, and
`runtime.take_profit_target_price` is non-null. Assert a later engine projection
can trail that one batch without inheriting the removed aggregate's peak.

- [ ] **Step 5: Run the handoff test and verify RED**

Run:

```bash
pytest -q backend/tests/test_execution_live_runtime.py \
  -k 'hands_off_to_standalone or sole_remaining'
```

Expected: the tracker is inactive because the existing allocator clears all
take-profit state whenever fewer than two batches remain.

- [ ] **Step 6: Implement the one-batch handoff at the prior fill observation**

When `remaining_batches` is nonempty, derive `monitoring_price` from the sole
batch average for length one or from `select_aggregate_slice` for length two or
more. Advance a new tracker from `None` using the completed order's exact
`average_fill_price`, persist tier/peak/target and the fill occurrence time, and
only clear tracker fields when there are no remaining batches. Keep the
existing replenishment cursor rebuild from the newest remaining batch.

- [ ] **Step 7: Run runtime/repository tests and verify GREEN**

Run:

```bash
pytest -q \
  backend/tests/test_execution_live_runtime.py \
  backend/tests/test_execution_repository.py
```

Expected: all standalone, aggregate, ordinary-recovery, replay, carry, and
cursor tests pass.

- [ ] **Step 8: Commit the durable allocation change**

```bash
git add backend/app/services/execution_repository.py \
  backend/tests/test_execution_live_runtime.py
git commit -m "feat: allocate standalone take-profit exits"
```

### Task 3: Notification semantics and integrated worker behavior

**Files:**
- Modify: `backend/tests/test_execution_live_runtime.py`
- Modify: `backend/app/services/live_execution_worker.py`

- [ ] **Step 1: Add a failing layer-zero notification test**

Create a filled `take_profit` order with `layer_no=0`, invoke
`_notify_position_change`, and assert:

```python
assert event.title == "仓位变动 · SOXL_USDT · 多仓首仓止盈"
assert "首仓止盈成交" in event.body
```

Retain the existing replenishment-tail case and assert it still says
`聚合止盈`.

- [ ] **Step 2: Run the focused notification test and verify RED**

Run:

```bash
pytest -q backend/tests/test_execution_live_runtime.py \
  -k 'first_position_take_profit_notification'
```

Expected: the title/body say `聚合止盈` because notification text currently
branches only on order purpose.

- [ ] **Step 3: Derive the display label from purpose and layer**

In `_notify_position_change`, choose `首仓止盈` when
`order.purpose == "take_profit" and order.layer_no == 0`; otherwise preserve
`聚合止盈` for take-profit. Do not change event codes, order-based idempotence,
PushPlus priority, or persisted trading purpose.

- [ ] **Step 4: Run all execution and notification tests and verify GREEN**

Run:

```bash
pytest -q \
  backend/tests/test_execution_engine.py \
  backend/tests/test_execution_engine_paths.py \
  backend/tests/test_execution_live_runtime.py \
  backend/tests/test_execution_repository.py \
  backend/tests/test_notification_outbox.py \
  backend/tests/test_notification_dispatcher.py
```

Expected: all selected tests pass.

- [ ] **Step 5: Commit notification semantics**

```bash
git add backend/app/services/live_execution_worker.py \
  backend/tests/test_execution_live_runtime.py
git commit -m "fix: label standalone take-profit fills"
```

### Task 4: Full verification and guarded live deployment

**Files:**
- Verify only: all backend sources and tests
- Deploy: `/opt/gate-quant-console/backend/app` on `p5-jp`

- [ ] **Step 1: Run source checks and the fresh full backend suite**

Run:

```bash
python3 -m compileall -q backend/app backend/alembic
git diff --check
pytest -q
git status --short
```

Expected: compile and diff checks exit zero; all tests pass; only intentional
plan/checklist changes, if any, remain.

- [ ] **Step 2: Capture the live pre-deployment safety snapshot**

On `p5-jp`, read strategy/run/worker state, SOXL local batches, active managed
orders, Gate SOXL dual positions, Gate ordinary orders, and Gate price orders.
Abort deployment if local long/short totals differ from Gate or any order has an
unresolved identity. Do not inspect, close, or alter BTC.

- [ ] **Step 3: Create verified application and SQLite backups**

Create timestamped root-only application and online SQLite backups under
`/opt/gate-quant-console/backups`, copy the database backup out of the Docker
volume, and require `PRAGMA quick_check == "ok"` before continuing.

- [ ] **Step 4: Build before stopping the live worker**

Copy the committed backend application source to the deployment directory and
run:

```bash
docker compose build api
```

Expected: `gate-quant-console-backend:local` builds successfully while the old
worker continues managing the live strategy.

- [ ] **Step 5: Stop the worker and repeat Gate/local/order equality**

Run `docker compose stop -t 30 worker`, then repeat the read-only SOXL ledger,
position, and open-order snapshot. Abort and leave the worker stopped if state
is not exactly reconcilable.

- [ ] **Step 6: Recreate API and worker on the new image**

Run:

```bash
docker compose up -d --no-deps --force-recreate api worker
```

Wait for `/api/health/live` to return 200 and for worker state to become
`observing` with `last_error_code IS NULL`.

- [ ] **Step 7: Verify live standalone tracker derivation without forcing a fill**

Read the current SOXL long batch and latest Gate trade. If it is above an
activation tier, require a persisted active tier/peak and exactly one local and
Gate long take-profit price order with full remaining long quantity. If it is
below tier 1, require an inactive tracker and no long take-profit order. In
either case, do not backdate a peak, move the market, manually trigger an order,
or place any diagnostic trade.

- [ ] **Step 8: Observe restart stability and final equality**

After multiple worker polls, require strategy/run `running`, worker
`observing`, no new execution error/outbox row, Gate/local SOXL quantities
equal, and all active managed orders exactly represented at Gate. Confirm the
public web and health endpoints return HTTP 200. Record backup paths and the
live tracker/order state in workspace memory.

---

## Plan self-review

- Spec coverage: standalone long/short math, full-quantity execution,
  standalone-to-aggregate reset, aggregate-to-standalone handoff, cycle/single
  terminal state, notification label, idempotence, recovery, and guarded
  deployment each have an explicit task.
- Scope: no schema, API, UI, Gate order type, tier, aggregate-share, statistics,
  or non-strategy-position change is included.
- Type consistency: the plan retains existing `TakeProfitTracker`,
  `CreatePriceOrderAction`, `take_profit` purpose, `Decimal` quantities,
  `allocate_executable_batch_exit`, and order/intent evidence types.
- Placeholder scan: no TBD, TODO, deferred implementation, or undefined helper
  is required.
