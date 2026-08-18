# Virtual Aggregate Two-Decimal Display Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Round virtual aggregate average prices to exactly two decimal places in the position-audit UI without changing exact backend values or execution logic.

**Architecture:** A small frontend decimal-string formatter performs half-up rounding before `virtualAggregateText` composes the existing label. Tests exercise a normal round-up and an integer carry; deployment rebuilds only the Web service.

**Tech Stack:** React, TypeScript, Vitest, Vite, Docker Compose.

---

### Task 1: Specify rounding behavior with a failing test

**Files:**
- Modify: `frontend/src/pages/position-audit.test.tsx`

- [ ] Change the aggregate fixture to `127.096` and expect `127.10（聚合首单4张）`.
- [ ] Add a second calculable layer with aggregate price `9.995` and expect `10.00（聚合首单1张）`.
- [ ] Run `npm test -- --run src/pages/position-audit.test.tsx` and verify both expectations fail because the full backend strings are still displayed.

### Task 2: Implement exact decimal-string half-up formatting

**Files:**
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Test: `frontend/src/pages/position-audit.test.tsx`

- [ ] Add a private formatter that validates a non-negative decimal string, pads to three fractional digits, rounds the second fractional digit up when the third digit is at least five, carries into the integer part with `BigInt`, and returns exactly two fractional digits.
- [ ] Use the formatter only for `virtual_aggregate_average_price`; keep base quantity, `—`, and `不可计算` behavior unchanged.
- [ ] Run the focused test and verify it passes.

### Task 3: Verify, deploy, and synchronize

**Files:**
- Modify: `docs/superpowers/plans/2026-08-18-virtual-aggregate-two-decimal.md`

- [ ] Run `npm test -- --run`, `npx tsc --noEmit`, and `npm run build`.
- [ ] Run `git diff --check`, inspect the exact diff, mark implementation tasks complete, and commit.
- [ ] Back up the current frontend file, deploy it, rebuild/recreate Web only, and verify the bundle contains the new formatter behavior and HTTP readiness is 200.
- [ ] Verify Gate/local SOXL quantities remain equal, Worker remains observing without error or restart, unknown intents remain zero, and no new execution-error notification appears.
- [ ] Apply equivalent commits to the GitHub staging repository, push `main`, and verify the remote hash.
