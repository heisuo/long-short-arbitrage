# Active Position Layers Only Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the live position-audit layer table show only batches with current remaining position while preserving all historical audit and trade records.

**Architecture:** Filter closed `VirtualBatch` rows at the read-only `/position-audit/layers` query boundary so every consumer receives current holdings only. Narrow the response and frontend role unions by removing `closed`; leave database history, the event timeline, and position records unchanged.

**Tech Stack:** FastAPI, SQLAlchemy, Pydantic, React, TypeScript, Vitest, pytest

---

### Task 1: Prove the current layer API leaks closed batches

**Files:**
- Modify: `backend/tests/test_position_audit_api.py`

- [ ] **Step 1: Add an authenticated layer fixture with active and closed batches**

Create a running strategy run with long and short cycles. Add long batches with remaining quantities `0`, `3`, and `7`, and a short batch with remaining quantity `0`. Use distinct source orders to satisfy the virtual-batch provenance constraints.

- [ ] **Step 2: Assert the desired response**

```python
response = client.get("/api/position-audit/layers")
assert response.status_code == 200
long_side = next(side for side in response.json()[0]["sides"] if side["side"] == "long")
short_side = next(side for side in response.json()[0]["sides"] if side["side"] == "short")
assert [layer["remaining_quantity"] for layer in long_side["layers"]] == ["3", "7"]
assert [layer["role"] for layer in long_side["layers"]] == ["base", "tail"]
assert long_side["total_remaining"] == "10"
assert short_side["layers"] == []
assert short_side["total_remaining"] == "0"
```

- [ ] **Step 3: Run the focused test and verify RED**

```bash
cd backend && pytest -q tests/test_position_audit_api.py::test_layers_return_only_current_open_batches
```

Expected: FAIL because the existing endpoint includes rows whose remaining quantity is zero.

### Task 2: Filter the backend response at its source

**Files:**
- Modify: `backend/app/api/position_audit.py:182-222`
- Modify: `backend/app/schemas/position_audit.py:54-63`
- Test: `backend/tests/test_position_audit_api.py`

- [ ] **Step 1: Add the query condition**

```python
select(VirtualBatch).where(
    VirtualBatch.side_cycle_id == cycle.id,
    VirtualBatch.remaining_quantity > Decimal("0"),
)
```

Use the returned rows directly as current batches. Determine base/tail/middle roles from that list and sum that same list for `total_remaining`; remove the `closed` branch.

- [ ] **Step 2: Narrow the API schema**

```python
role: Literal["base", "tail", "base_tail", "middle"]
```

- [ ] **Step 3: Run focused and complete API tests**

```bash
cd backend && pytest -q tests/test_position_audit_api.py
```

Expected: all tests pass.

### Task 3: Remove closed-role rendering from the web page

**Files:**
- Modify: `frontend/src/pages/PositionAuditPage.tsx:36,192`
- Modify: `frontend/src/styles/global.css:299`
- Modify: `frontend/src/pages/position-audit.test.tsx`

- [ ] **Step 1: Strengthen the page fixture and assertion**

Add a current middle layer to the fixture and assert that the page renders “滚动首单”, “中间层”, and “当前尾单” while not rendering “已平”.

```typescript
expect(screen.getByText('滚动首单')).toBeInTheDocument()
expect(screen.getByText('中间层')).toBeInTheDocument()
expect(screen.getByText('当前尾单')).toBeInTheDocument()
expect(screen.queryByText('已平')).not.toBeInTheDocument()
```

- [ ] **Step 2: Narrow frontend types and rendering**

Remove `closed` from the `Layer.role` union, remove the closed role label, stop assigning `layer-closed`, and delete the unused `.layer-closed` CSS rule.

- [ ] **Step 3: Run focused frontend tests, TypeScript, and build**

```bash
cd frontend
npm test -- --run src/pages/position-audit.test.tsx
npm run typecheck
npm run build
```

Expected: all commands exit zero.

### Task 4: Full verification, commit, and safe deployment

**Files:**
- Verify all modified backend and frontend files
- Deploy verified application files to `/opt/gate-quant-console`

- [ ] **Step 1: Run fresh full verification**

```bash
cd backend && pytest -q && python3 -m compileall -q app tests
cd ../frontend && npm test -- --run && npm run typecheck && npm run build
git diff --check
```

Expected: zero failures and zero build/type errors.

- [ ] **Step 2: Commit implementation**

```bash
git add backend/app/api/position_audit.py backend/app/schemas/position_audit.py backend/tests/test_position_audit_api.py frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/position-audit.test.tsx frontend/src/styles/global.css
git commit -m "fix: hide closed batches from position audit"
```

- [ ] **Step 3: Back up and deploy**

Stop the worker, verify SOXL Gate positions match the local batch totals, create and `quick_check` a SQLite backup, archive the current application, deploy the verified backend and frontend sources, rebuild the affected services, and restart the worker.

- [ ] **Step 4: Verify live presentation and trading invariants**

Authenticate to the API and confirm `/api/position-audit/layers` contains no zero-remaining layer. Confirm the deployed page loads, the strategy and run remain `running`, worker remains `observing` with no error, SOXL positions remain ledger-matched, no new abnormal notification appears, and BTC is untouched.
