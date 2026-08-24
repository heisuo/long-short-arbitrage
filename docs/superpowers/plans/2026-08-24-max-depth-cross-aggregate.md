# Max-Depth Cross Aggregate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the unique maximum-layer side the only cross-aggregate base target while the other side exits only its current tail/base batch, and remove the live `base_refill` build barrier without weakening exact-fill recovery.

**Architecture:** Keep the durable two-leg `CrossAggregateGroup`, but redefine initiator as the profitable source batch and opposite as the unique maximum-layer target base. A pure planner computes `target_reference_quantity × 0.5 / target_total_layers`, while the engine chooses roles and the repository atomically snapshots exactly one source tail allocation plus one target base allocation. Existing base-refill parents are safely canceled before grouping, target ordinary take profit may coexist only when its base allocation plus the cross reservation fits, and existing Gate pair preparation/fill recovery remain unchanged.

**Tech Stack:** Python 3.12, SQLAlchemy 2, SQLite, FastAPI, pytest, React/TypeScript/Vitest.

**Spec:** `docs/superpowers/specs/2026-08-24-max-depth-cross-aggregate-design.md`

## Global Constraints

- Target layer count includes the rolling base: 10 active batches means `N=10` and a 5% share.
- Cross quantity is `target_reference_quantity × 0.5 / N`, half-up to `size_step`, minimum one contract.
- Only the unique maximum-layer side's rolling base may be allocated as the target leg.
- The profitable side allocates only its newest active batch; its rolling base is untouched while a replenishment tail exists.
- Existing triggered/unknown orders and confirmed fills always win over replanning.
- An unresolved base-refill binding never coexists with an active cross group; cancel/recover it first and restore refill maintenance after the group ends.
- No server deployment, restart, Gate create/cancel, or live database mutation is part of this implementation plan.

---

### Task 1: Pure max-depth cross planner

**Files:**
- Modify: `backend/app/domain/execution/cross_aggregate.py`
- Modify: `backend/app/domain/execution/types.py`
- Test: `backend/tests/test_cross_aggregate.py`

**Interfaces:**
- Consumes: `Side`, source quantity/price, target base reference quantity/price, target active-layer count, size step.
- Produces: `plan_cross_aggregate(..., opposite_reference_quantity: Decimal, target_layer_count: int, ...) -> CrossAggregatePlan`.

- [ ] **Step 1: Write failing planner tests**

```python
def test_nineteen_target_contracts_at_ten_layers_aggregates_one():
    plan = plan_cross_aggregate(
        initiator_side=Side.SHORT,
        initiator_reference_quantity=D("26"),
        initiator_reference_price=D("113"),
        opposite_reference_quantity=D("19"),
        opposite_reference_price=D("156"),
        target_layer_count=10,
        size_step=D("1"),
    )
    assert plan.selection_share == D("0.05")
    assert plan.raw_aggregate_quantity == D("0.95")
    assert plan.aggregate_quantity == D("1")
    assert plan.net_quantity == D("25")
```

Add literal cases proving source layer count is irrelevant, minimum1 applies, half-up rounding applies, `x >= S` is rejected, and target layer count accepts 2..31 only.

- [ ] **Step 2: Run RED**

Run: `pytest backend/tests/test_cross_aggregate.py -q`

Expected: failures because the planner lacks `opposite_reference_quantity`, `target_layer_count`, and still uses the old divided-by-`1+r` formula.

- [ ] **Step 3: Implement the minimum pure planner**

Use exact `Fraction` arithmetic:

```python
share_fraction = Fraction(1, 2 * target_layer_count)
raw_fraction = Fraction(target_reference) * share_fraction
rounded_steps = max(_half_up_steps(raw_fraction, step), _ceil_steps(ONE, step))
```

Compute virtual price from the source quantity and rounded target quantity; preserve canonical Decimal validation.

- [ ] **Step 4: Run GREEN**

Run: `pytest backend/tests/test_cross_aggregate.py -q`

- [ ] **Step 5: Commit**

```powershell
git add backend/app/domain/execution/cross_aggregate.py backend/app/domain/execution/types.py backend/tests/test_cross_aggregate.py
git commit -m "feat: calculate cross exits from max-depth base"
```

### Task 2: Engine role selection and live blocking regression

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Test: `backend/tests/test_execution_engine_paths.py`

**Interfaces:**
- Consumes: two `SideExecutionState` values and the Task 1 planner.
- Produces: prioritized `CreateCrossAggregateGroupAction(source_side, target_side)` or a source ordinary-TP cancellation barrier.

- [ ] **Step 1: Add RED decision tests**

Create real state fixtures covering:

```python
def test_ten_long_layers_make_short_tail_the_source_and_long_base_the_target(): ...
def test_target_base_refill_parent_is_canceled_before_cross_group_creation(): ...
def test_source_take_profit_parent_is_canceled_before_group_creation(): ...
def test_source_triggered_take_profit_is_not_preempted(): ...
def test_equal_depths_keep_both_sides_on_normal_take_profit(): ...
def test_target_side_keeps_normal_same_side_aggregate_take_profit_while_bound(): ...
```

Assert that a 10-long/2-short state creates `CreateCrossAggregateGroupAction(Side.SHORT, Side.LONG)`, that no ordinary short TP is created in the same decision, that an existing base-refill parent is canceled as a barrier on the preceding decision, and that the long decision still emits its normal `take_profit` when its tracker is active.

- [ ] **Step 2: Run RED**

Run: `pytest backend/tests/test_execution_engine_paths.py -q -k "cross or base_refill"`

Expected: role-selection and refill-barrier tests fail under the existing “initiator has exactly one batch and neither side has active price orders” rule.

- [ ] **Step 3: Implement a pure candidate selector and action priority**

Add a small immutable candidate value containing source side/tail and target side/base. Select only when one side has strictly more active batches. Before the main per-side loop, prioritize:

1. cancel an untriggered source ordinary TP;
2. wait for a triggered/unknown source TP;
3. create the durable cross group;
4. otherwise fall through to normal side decisions.

Prioritize cancellation/recovery of `base_refill` on either side and suppress new refill creation while a cross group exists. Allow replenishment and an untriggered target normal-TP parent to coexist. Change `bound_as_opposite` maintenance to retain target-side normal take profit subject to target-base reservation capacity.

- [ ] **Step 4: Run GREEN**

Run: `pytest backend/tests/test_execution_engine_paths.py -q`

- [ ] **Step 5: Commit**

```powershell
git add backend/app/services/execution_engine.py backend/tests/test_execution_engine_paths.py
git commit -m "fix: prioritize max-depth cross group creation"
```

### Task 3: Durable source-tail/target-base allocation and replanning

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/execution_actions.py`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_execution_live_runtime.py`

**Interfaces:**
- Consumes: existing cycle/runtime version maps and `CreateCrossAggregateGroupAction` roles.
- Produces: one initiator allocation bound to the source newest batch and one opposite allocation bound only to the target rolling base.

- [ ] **Step 1: Add RED repository tests**

Add literal database scenarios proving:

```python
def test_cross_group_reserves_short_tail_and_only_long_rolling_base(): ...
def test_cross_group_rejects_an_unresolved_target_base_refill_binding(): ...
def test_cross_group_allows_target_take_profit_when_combined_base_reservation_fits(): ...
def test_cross_group_rejects_target_take_profit_when_combined_base_reservation_exceeds_remaining(): ...
def test_cross_group_rejects_target_base_shortage_without_spilling_to_next_batch(): ...
def test_replan_cancels_group_when_depths_tie(): ...
def test_replan_cancels_group_when_the_target_role_reverses(): ...
```

For 10-long/2-short, assert initiator allocation batch ID is the short tail, opposite allocation contains only the long rolling-base ID, `opposite_layer_count == 9`, and `total_layer_count == 10`.

- [ ] **Step 2: Run RED**

Run: `pytest backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py -q -k "cross_aggregate"`

- [ ] **Step 3: Replace old eligibility/allocation logic**

In both create and apply-replan transactions:

```python
source_tail = source_batches[-1]
target_base = target_batches[0]
target_layer_count = len(target_batches)
```

Require `len(target_batches) > len(source_batches)`, bind target runtime to `target_base`, and reserve `plan.aggregate_quantity` only from `target_base`. Reject unresolved base-refill bindings, source ordinary TP, emergency close, unknown exit state, and any existing active cross group. Permit replenishment and an untriggered target ordinary TP only after reading its durable allocation payload and proving `cross reservation + ordinary base allocation <= target base remaining`.

When depths tie or roles reverse after both old parents are proven canceled and zero-fill, delete old allocations and mark the group canceled instead of mutating its roles.

- [ ] **Step 4: Run GREEN and exact-fill regression**

Run: `pytest backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py backend/tests/test_gate_price_orders.py -q`

- [ ] **Step 5: Commit**

```powershell
git add backend/app/services/execution_repository.py backend/app/services/execution_actions.py backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py
git commit -m "feat: persist source-tail target-base cross groups"
```

### Task 4: Projection, audit and statistics compatibility

**Files:**
- Modify: `backend/app/api/position_audit.py`
- Modify: `backend/app/schemas/position_audit.py` only if field descriptions/types require clarification
- Modify: `backend/app/services/arbitrage_statistics.py` only if old leg assumptions are encoded
- Test: `backend/tests/test_position_audit_api.py`
- Test: `backend/tests/test_statistics_api.py`

**Interfaces:**
- Consumes: persisted group roles from Task 3.
- Produces: audit output that identifies the profitable source, unique maximum-layer target and the target-only selection count.

- [ ] **Step 1: Add RED audit tests**

```python
def test_cross_preview_uses_unique_max_side_total_layers_and_target_reference(): ...
def test_active_cross_group_is_visible_on_source_and_target_base_rows(): ...
def test_equal_depth_cross_preview_is_not_applicable(): ...
```

Use literal expectation `selection_share == "0.05"` and `aggregate_quantity == "1"` for 10-long/2-short.

- [ ] **Step 2: Run RED**

Run: `pytest backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py -q`

- [ ] **Step 3: Update audit projection without changing display precision**

Index active groups by both cycle IDs for display, but keep a single source owner for execution. Preview only when a unique maximum side exists and call Task 1 planner with source-tail quantity and target-base reference quantity. Preserve all existing full-precision API strings and two-decimal frontend formatting.

- [ ] **Step 4: Run GREEN**

Run: `pytest backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py -q`

- [ ] **Step 5: Commit**

```powershell
git add backend/app/api/position_audit.py backend/app/schemas/position_audit.py backend/app/services/arbitrage_statistics.py backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py
git commit -m "fix: audit max-depth cross aggregate roles"
```

### Task 5: Full recovery and quality verification

**Files:**
- Modify tests or production files only for failures directly caused by the new specified semantics.
- No production deployment files.

**Interfaces:**
- Consumes: Tasks 1-4.
- Produces: a reviewable branch with fresh verification evidence.

- [ ] **Step 1: Run focused cross-feature suite**

Run:

```powershell
C:\heisuo\B22012108\ai_workspace\github_projects\long-short-arbitrage\backend\.venv\Scripts\python.exe -m pytest -q backend/tests/test_cross_aggregate.py backend/tests/test_execution_engine_paths.py backend/tests/test_execution_repository.py backend/tests/test_execution_live_runtime.py backend/tests/test_gate_price_orders.py backend/tests/test_position_audit_api.py backend/tests/test_statistics_api.py
```

- [ ] **Step 2: Run backend full suite**

Run: `python -m pytest -q` from `backend/`.

- [ ] **Step 3: Run frontend verification**

Run from `frontend/`: `npm test -- --run`, `npm run typecheck`, and `npm run build` using the existing installed dependencies.

- [ ] **Step 4: Run static and migration checks**

Run: `git diff --check`, `python -m compileall -q app`, and the existing migration test file.

- [ ] **Step 5: Read-only live-state compatibility check**

Confirm the live database still has no active cross group, identify active `base_refill`/take-profit parents, and verify the new code would select short as source and long as target for the current 11-long/1-short shape. Do not call Gate write endpoints or mutate the database.

- [ ] **Step 6: Request independent code review and resolve findings**

Review against this plan and the spec, with special attention to duplicate reservation, triggered-child races, target normal TP coexistence, and exact-fill idempotency.

- [ ] **Step 7: Final commit**

```powershell
git add -A
git commit -m "test: cover max-depth cross aggregate recovery"
```

- [ ] **Step 8: Present branch integration choices**

Keep production unchanged. Offer local merge, push/PR, or preserving the branch; deployment requires a separate explicit decision because the strategy is live.
