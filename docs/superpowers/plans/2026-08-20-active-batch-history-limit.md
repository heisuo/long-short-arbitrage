# Active Batch History Limit Fix Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Allow retained depleted batch history to exceed 31 rows while keeping the hard limit of 31 simultaneously active batches.

**Architecture:** Keep every `VirtualBatch` row for audit and statistics, but centralize capacity validation on `remaining_quantity > 0`. Both single-fill and batch-fill paths continue to resequence all historical rows deterministically; only their safety checks change from total rows to active rows.

**Tech Stack:** Python 3.12, SQLAlchemy 2, SQLite, pytest, Docker Compose.

---

### Task 1: Reproduce retained-history failures

**Files:**
- Modify: `backend/tests/test_execution_repository.py`

- [x] **Step 1: Add a single-fill regression test**

Seed 31 `VirtualBatch` rows for one cycle, mark all but a small active suffix as depleted, then record a fill for a new replenishment order. Assert the new fill, order quantity and 32nd batch are committed, depleted rows remain present, and sequences are deterministic.

- [x] **Step 2: Add an active-capacity rollback test**

Seed 31 active batches and attempt a new first fill. Assert `FillConflict` contains `virtual batch safety limit`, while the new order remains at zero fill and neither `ExecutionFill` nor `VirtualBatch` is created for it.

- [x] **Step 3: Add a batch-ingest regression test**

Repeat the retained-history scenario through `ingest_fill_batch`, including watermark completion. Assert the 32nd historical batch and watermark commit successfully.

- [x] **Step 4: Run focused tests and verify RED**

```bash
cd backend
pytest -q tests/test_execution_repository.py -k 'depleted_batch_history or active_batch_capacity'
```

Expected: retained-history tests fail with `side cycle reached its virtual batch safety limit`; the 31-active rollback test already expresses the behavior that must remain.

### Task 2: Count only active batches

**Files:**
- Modify: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_repository.py`

- [x] **Step 1: Add one active-count helper**

Add a private helper that counts items whose `remaining_quantity > ZERO` and raises the existing safety-limit error only when that count exceeds the domain maximum. Use the repository’s existing `MAX_ACTIVE_BATCHES` constant and do not introduce a larger strategy limit.

- [x] **Step 2: Fix the single-fill creation check**

For the database-backed path, select `count(VirtualBatch.id)` with `remaining_quantity > ZERO`, but continue selecting `max(sequence_no)` across all history. For the preloaded batch path, count only active items before appending the new batch.

- [x] **Step 3: Fix both resequence safety checks**

In `_resequence_preloaded_batches` and `_resequence_batches`, validate active count rather than total list length. Continue sorting and resequencing the complete retained history.

- [x] **Step 4: Run focused tests and verify GREEN**

```bash
cd backend
pytest -q tests/test_execution_repository.py -k 'depleted_batch_history or active_batch_capacity or batch_sequence or out_of_order_actual_fills'
```

Expected: all selected tests pass.

### Task 3: Verify and commit

**Files:**
- Modify: `docs/superpowers/plans/2026-08-20-active-batch-history-limit.md` only to check completed steps and append evidence.

- [x] **Step 1: Run affected repository and runtime suites**

```bash
cd backend
pytest -q tests/test_execution_repository.py tests/test_gate_recovery_snapshot.py tests/test_execution_live_runtime.py
```

- [x] **Step 2: Run full backend verification**

```bash
cd backend
pytest -q
python3 -m compileall -q app tests
cd ..
git diff --check
```

- [x] **Step 3: Commit the implementation**

```bash
git add backend/app/services/execution_repository.py \
  backend/tests/test_execution_repository.py
git commit -m "fix: limit only active virtual batches"
```

### Task 4: Deploy and recover the proven fill

- [x] **Step 1: Recheck the stopped production state**

Require Gate/local SOXL to remain long `209/185`, short `25/25`, Gate open orders `0`, unknown intents `0`, and order 1585 to remain terminal-filled `24` with local filled quantity `0` and no trade 7197597 row.

- [x] **Step 2: Back up production**

Create verified database, application and environment backups. Record SHA-256 values and require source/backup `PRAGMA quick_check = ok`.

- [x] **Step 3: Deploy the verified repository file**

Build the shared API/Worker backend image, recreate API only, verify container file hash and readiness, and keep Worker stopped.

- [x] **Step 4: Restart through the existing strategy command path**

Use `strategy.restart.request` for strategy 1/run 12, then start Worker. Do not create a new run or submit a compensating order.

- [x] **Step 5: Verify automatic exact-fill recovery**

Require order 1585 to contain one local fill matching Gate trade 7197597, quantity 24, price 119.19 and fee 0.0143028; require a new long layer-9 batch and cycle progress to be applied exactly once.

- [x] **Step 6: Observe live invariants**

Across multiple polling windows require Gate/local SOXL long `209`, short `25`, unknown intents `0`, active Gate orders to match managed orders, Worker `observing` with no error/restart, no new execution-error notification, database quick-check `ok`, and public readiness `200`. Do not touch BTC.

- [x] **Step 7: Record and publish**

Append deployment evidence to this plan and workspace memory, mirror the verified files to the public GitHub repository, run affected tests there, commit, push main, and verify the remote hash.

## Verification and deployment evidence

- Regression tests reproduced the defect before the code change: the retained-history single-fill and batch-ingest cases failed with `side cycle reached its virtual batch safety limit`, while the real 31-active-batch rollback case passed.
- After the fix, all three boundary tests passed. The repository suite passed `85` tests, the affected repository/recovery/runtime suites passed `182` tests, and the complete backend passed `1787` tests in `261.76s`. `compileall` and `git diff --check` also passed.
- Implementation commit: `77c4f8fc0da4133e1e8cce9fadc6488ff3ca04e6` (`fix: limit only active virtual batches`).
- Stopped-state recheck at `2026-08-20 12:17 UTC`: Gate SOXL long `209`, short `25`; local active batches long `185`, short `25`; no Gate ordinary or price order; no active local managed order; zero unknown intent. Order `1585` remained terminal-filled for `24` at Gate but locally had zero fill, and trade `7197597` was absent. Live `PRAGMA quick_check` returned `ok`.
- Backups at stamp `20260820T121810Z`: database `/data/backups/gate_quant-20260820T121810Z-active-batch.db`, SHA-256 `68a0e86c829c4be85eeae6747041b3571d3926ff65152734f7ad5f4d25c94a95`, `quick_check=ok`; application `/opt/gate-quant-console/backups/app-20260820T121810Z-active-batch.tar.gz`, SHA-256 `8d1793d54c4099c3344574153469da0281a8b5e998eb0107c6ad03fd98a3c34a`; environment backup `/opt/gate-quant-console/backups/env-20260820T121810Z-active-batch`, SHA-256 `0451ad1e611ab21ce55de6e156567484cb5874242c8bf7f1c43cb6cb57213b97`.
- Deployed repository file SHA-256 was `a33deeaddd2d982be8004740ece09fc86531863cf2026209bb6439257c1c4d02` both locally and in the API container. API was recreated healthy while Worker stayed stopped.
- Audit event `27` recorded `strategy.restart.request` for the existing strategy `1` / run `12`; no new run or compensating order was created. Worker then recovered exact Gate trade `7197597` once for order `1585`: quantity `24`, price `119.19`, fee `0.0143028`. Long history advanced from `31` to `32`, active long quantity from `185` to `209`, and `next_layer` from `9` to `10`.
- Normal cycle execution immediately afterward closed and reopened the short base, so the stable observed short size became `26` rather than the pre-recovery `25`. This was represented by ordinary position-change events `144` and `145`, and Gate/local remained equal throughout.
- Final observation at `2026-08-20 12:23 UTC`: strategy/run both `running`, Worker `observing` with no error and Docker restart count `0`; Gate/local SOXL long `209`, short `26`; trade `7197597` count `1`; unknown intents `0`; no active Gate or local orders; no new `live_execution_*` notification after outbox `142`; database `quick_check=ok`; public readiness returned HTTP `200`. BTC was not mutated.
- Public GitHub `main` received the same repository/test change as commit `5ba661ce45b0a8b70d7c1b77cca27b11319dc507`; its repository suite passed `85` tests and `git ls-remote` confirmed the same remote hash.
