# Live Base Margin Update Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let an active strategy atomically change its effective `1B` margin and make every future initial and replenishment order use that value without altering existing positions.

**Architecture:** Add a narrow hot-update API that changes `StrategyConfig` and the active `StrategyRun` snapshot in one transaction and increments the run version. Bind order preparation to the projection's run version so stale decisions cannot create old-size orders, and derive replenishment `1B` from effective margin plus the side's last fill price. The active editor exposes only this field and calls the dedicated API.

**Tech Stack:** FastAPI, Pydantic v2, SQLAlchemy 2, SQLite, Python Decimal, React 19, TypeScript, Vitest, pytest.

---

### Task 1: Add active base-margin API contract

**Files:**
- Modify: `backend/app/schemas/strategies.py`
- Modify: `backend/app/api/strategies.py`
- Test: `backend/tests/test_strategies_api.py`

- [ ] **Step 1: Write failing API tests**

Add tests proving that an active strategy accepts only the dedicated payload, updates both strategy and active run snapshot, increments run version, preserves `running`, audits old/new values, and treats the same value as an idempotent no-op. Add negative tests for an unauthorized value and a transient create order.

- [ ] **Step 2: Verify RED**

```bash
cd backend && pytest -q tests/test_strategies_api.py -k 'live_base_margin'
```

Expected: 404 because the dedicated route does not exist.

- [ ] **Step 3: Implement the schema and atomic route**

Add:

```python
class LiveBaseMarginUpdate(BaseModel):
    base_margin_usdt: Decimal = Field(gt=0)
```

Implement `PATCH /{strategy_id}/base-margin` using `request.app.state.settings`, the existing live-control checks, a unique active run lookup, strict snapshot JSON parsing, active transient-create rejection across both managed-order and create-intent statuses, contract/minimum-order validation, and authority checks for the strategy, largest planned order and projected strategy margin. Atomically update strategy/snapshot/version and write the `strategy.base_margin.update` audit. Return the regular `StrategyResponse`.

- [ ] **Step 4: Verify GREEN and strategy regressions**

```bash
cd backend && pytest -q tests/test_strategies_api.py
```

- [ ] **Step 5: Commit**

```bash
git add backend/app/schemas/strategies.py backend/app/api/strategies.py backend/tests/test_strategies_api.py
git commit -m "feat: hot update active base margin"
```

### Task 2: Reject stale order decisions atomically

**Files:**
- Modify: `backend/app/services/order_reconciler.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `backend/app/services/execution_repository.py`
- Update direct callers/tests that construct `OrdinaryCreateRequest` or `PriceCreateRequest`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_gate_price_orders.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Write failing stale-version tests**

Create a projection at run version N, advance the durable run to N+1, and assert ordinary initial and price-triggered replenishment preparation reject N before creating a managed order or intent.

- [ ] **Step 2: Verify RED**

```bash
cd backend && pytest -q tests/test_execution_repository.py tests/test_gate_price_orders.py -k 'stale_run_version'
```

Expected: request preparation currently succeeds.

- [ ] **Step 3: Carry and validate `expected_run_version`**

Add a required positive `expected_run_version` to `OrdinaryCreateRequest` and `PriceCreateRequest`. `ExecutionActionExecutor` passes `loaded.run_version`. Repository ordinary and price prepare methods accept it and, in the same immediate transaction before any order insertion, require `run.version == expected_run_version`. Update bootstrap/smoke/tests to pass their freshly loaded run version.

- [ ] **Step 4: Verify GREEN and action regressions**

```bash
cd backend && pytest -q tests/test_execution_repository.py tests/test_gate_price_orders.py tests/test_order_reconciler.py tests/test_execution_live_runtime.py
```

- [ ] **Step 5: Commit**

```bash
git add backend/app/services backend/app/cli backend/tests
git commit -m "fix: reject stale sizing decisions"
```

### Task 3: Make future replenishments use effective margin

**Files:**
- Modify: `backend/app/services/execution_engine.py`
- Test: `backend/tests/test_execution_engine.py`

- [ ] **Step 1: Write failing engine tests**

Build an execution state with historical first batch quantity 7, effective base margin `1.5`, leverage 20, quanto `0.01`, last fill `150`, and an armed 1x layer. Assert replenishment quantity is 20 rather than 7. Add 2x=40, opening-double does not change replenishment, and changing current market price while `last_fill_price` stays fixed does not change quantity.

- [ ] **Step 2: Verify RED**

```bash
cd backend && pytest -q tests/test_execution_engine.py -k 'effective_base_margin'
```

Expected: existing engine uses historical batch quantity.

- [ ] **Step 3: Implement stable replenishment `1B`**

Inside the replenishment branch calculate:

```python
base_quantity = contracts_for_margin(
    state.base_margin_usdt,
    state.leverage,
    side_state.last_fill_price,
    state.contract_rules.quanto_multiplier,
    state.contract_rules.size_step,
    state.contract_rules.size_min,
    state.contract_rules.size_max,
)
quantity = round_half_up_to_step(
    base_quantity * rule.quantity_multiple,
    state.contract_rules.size_step,
)
```

Do not use `opening_double_enabled` for replenishment.

- [ ] **Step 4: Verify GREEN and engine suite**

```bash
cd backend && pytest -q tests/test_execution_engine.py
```

- [ ] **Step 5: Commit**

```bash
git add backend/app/services/execution_engine.py backend/tests/test_execution_engine.py
git commit -m "feat: size replenishments from effective margin"
```

### Task 4: Expose safe active editing in the webpage

**Files:**
- Modify: `frontend/src/pages/StrategyEditorPage.tsx`
- Test: `frontend/src/pages/strategy-pages.test.tsx`

- [ ] **Step 1: Write failing UI tests**

Load a running strategy and assert only the base-margin input is enabled, the scope warning and “应用到未来仓位” button appear, “保存并运行” is absent, and submit sends only `{base_margin_usdt}` to `/api/strategies/{id}/base-margin`. Keep the existing inactive full-edit PATCH test.

- [ ] **Step 2: Verify RED**

```bash
cd frontend && npm test -- --run src/pages/strategy-pages.test.tsx
```

- [ ] **Step 3: Implement active editor mode**

Include `status` in the loaded strategy type. For `start_requested` or `running`, render all non-margin controls disabled, render the scope notice, send the dedicated PATCH body, and hide the save-and-run action. Keep non-active editing unchanged; errored/closing strategies retain the existing fail-closed server behavior.

- [ ] **Step 4: Verify GREEN, full frontend tests and build**

```bash
cd frontend && npm test -- --run && npm run build
```

- [ ] **Step 5: Commit**

```bash
git add frontend/src/pages/StrategyEditorPage.tsx frontend/src/pages/strategy-pages.test.tsx
git commit -m "feat: edit active base margin in web console"
```

### Task 5: Full verification and production rollout

**Files:**
- Update: `/home/heisuo/project/work/.codex-memory/workspace-memory.md` after evidence is collected.

- [ ] **Step 1: Run fresh verification**

```bash
cd backend && pytest -q
python3 -m compileall -q app tests
cd ../frontend && npm test -- --run && npm run build
cd .. && git diff --check && git status --short
```

- [ ] **Step 2: Read-only production reconciliation**

Confirm current SOXL Gate positions/open ordinary/open price orders exactly match local batches/orders and capture worker/outbox status before changing anything.

- [ ] **Step 3: Calculate and apply the narrow authority values**

Using the current SOXL contract, 1.5U, 20x, configured maximum multiplier and 10% rolling-base executable ceiling, calculate the required order-contract cap with production helpers. Set only `LIVE_MAX_BASE_MARGIN_USDT`, `LIVE_MAX_ORDER_CONTRACTS`, and `LIVE_MAX_STRATEGY_MARGIN_USDT`; keep live contract allowlist and leverage unchanged.

- [ ] **Step 4: Back up and deploy**

Create an online SQLite backup with `PRAGMA quick_check=ok` and a verified application archive. Deploy backend and frontend changes, rebuild images, recreate API, worker and web in health-checked order.

- [ ] **Step 5: Apply 1.5U through the new API semantics**

Use the application service/transaction equivalent of the authenticated endpoint to set strategy 1 to `1.5`, preserving the running run and recording the same audit event. Do not create or resize an existing position manually.

- [ ] **Step 6: Observe and verify**

Confirm strategy config and run snapshot both read `1.5`, run version advanced exactly once, worker is observing with no error, Gate/local positions remain equal, any old-size replenishment condition is canceled before a new-size replacement, no duplicate order exists, PushPlus has no new execution error, public health succeeds, and live DB quick check is `ok`.
