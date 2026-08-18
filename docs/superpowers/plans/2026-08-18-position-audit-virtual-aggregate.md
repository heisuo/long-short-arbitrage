# Position Audit Virtual Aggregate Column Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add one live position-audit table column that shows each replenishment batch's virtual aggregate average price followed by the planned rolling-base quantity in parentheses.

**Architecture:** The authenticated layers API will reuse `plan_rounded_aggregate_exit` with active-batch prefixes and the persisted rolling-base runtime binding. It will return two nullable exact-decimal fields per row; React only formats those fields into one cell and never reimplements strategy math.

**Tech Stack:** FastAPI, SQLAlchemy, Pydantic, Decimal ledger math, React, TypeScript, pytest, Vitest.

---

### Task 1: Define the API contract with failing tests

**Files:**
- Modify: `backend/tests/test_position_audit_api.py`
- Modify: `backend/app/schemas/position_audit.py`

- [ ] Extend the existing active-layer test fixture with an `ExecutionCycleRuntime` bound to the promoted long base batch and reference quantity `7`.
- [ ] Assert the promoted base row returns both virtual fields as `null`.
- [ ] Assert the historical layer-2 tail is treated as effective layer 1 and returns planned base quantity `4` plus virtual average `127.0909090909090909090909091`.
- [ ] Add a multiple-active-batch side without a valid runtime binding and assert its replenishment rows return `null` rather than breaking the entire audit response.
- [ ] Run `pytest -q backend/tests/test_position_audit_api.py::test_layers_return_only_current_open_batches` and verify the new assertions fail because the response fields do not exist.
- [ ] Add nullable string fields `virtual_aggregate_average_price` and `virtual_aggregate_base_quantity` to `PositionLayerResponse`.

### Task 2: Reuse the execution ledger in the layers endpoint

**Files:**
- Modify: `backend/app/api/position_audit.py`
- Test: `backend/tests/test_position_audit_api.py`

- [ ] Import `plan_rounded_aggregate_exit`, `VirtualBatchView`, and `ExecutionCycleRuntime`.
- [ ] Load the cycle runtime once per side and convert the active batches into ordered `VirtualBatchView` values.
- [ ] For row index zero return `null` virtual fields.
- [ ] For every later row call `plan_rounded_aggregate_exit` with `views[:index + 1]`, `tail_layer=index`, the persisted rolling-base binding/reference, and `size_step=Decimal("1")`.
- [ ] Render the plan's `virtual_average_price` and `planned_base_quantity` through `_plain`; catch only domain validation failures and return `null` fields without hiding the original layer.
- [ ] Run `pytest -q backend/tests/test_position_audit_api.py` and verify all position-audit API tests pass.

### Task 3: Add the single frontend column with failing and passing tests

**Files:**
- Modify: `frontend/src/pages/position-audit.test.tsx`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`

- [ ] Extend frontend layer fixtures with the two nullable API fields.
- [ ] Add assertions for the `虚拟聚合均价` heading, `127.0909090909090909090909091（聚合首单4张）`, the base-row `—`, and an invalid replenishment row's `不可计算` text.
- [ ] Run `npm test -- --run src/pages/position-audit.test.tsx` and verify the new assertions fail because the column is absent.
- [ ] Extend the `Layer` type with the nullable fields.
- [ ] Add one final table header and one cell: base/base-tail renders `—`; valid replenishment renders `<均价>（聚合首单<张数>张）`; missing replenishment fields render `不可计算`.
- [ ] Run the focused Vitest file and verify it passes.

### Task 4: Regression verification and commits

**Files:**
- Modify: `docs/superpowers/plans/2026-08-18-position-audit-virtual-aggregate.md`

- [ ] Run `pytest -q backend/tests/test_position_audit_api.py backend/tests/test_virtual_ledger.py`.
- [ ] Run the complete backend suite with `pytest -q backend/tests` and `python3 -m compileall -q backend/app`.
- [ ] Run `npm test -- --run`, `npx tsc --noEmit`, and `npm run build` in `frontend`.
- [ ] Run `git diff --check`, inspect the exact diff, mark this plan complete, and commit the implementation.

### Task 5: Safe live deployment and GitHub synchronization

**Files:**
- Deploy: backend API schema/route and frontend page bundle only; execution engine files are unchanged.

- [ ] Stop the live worker and verify Gate/local SOXL quantities, active ordinary/condition orders, unknown intents, and current batch layers.
- [ ] Create and validate a SQLite online backup plus application file backup.
- [ ] Deploy changed backend/frontend files, rebuild API/Web, and verify the live layers API returns the expected current effective values before restarting Worker.
- [ ] Restart Worker, observe multiple heartbeat windows, and verify Gate/local equality, no new unknown intents or execution errors, database `quick_check`, and HTTP health.
- [ ] Apply equivalent commits to `/home/heisuo/project/work/long-short-arbitrage-github`, run affected tests, push `main`, and verify the remote hash.
