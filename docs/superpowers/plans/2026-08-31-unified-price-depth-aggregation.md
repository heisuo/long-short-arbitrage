# Unified Price-Depth Aggregation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Completed steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Ship one group-wide price-depth aggregation target, preserve the three agreed sizing/trigger modes, restore partial rolling bases with real Gate GTC limit orders, and repair the production snapshot race.

**Architecture:** Rust calculates theoretical price depth, selects the single group target, and evaluates hot-path trackers. Python validates and persists the same plan, owns Gate market/GTC dispatch and refill reconciliation, and projects one unified audit model to the web. The existing rolling-base ledger remains authoritative and is extended rather than replaced.

**Tech Stack:** Rust 1.89, Tokio, Python 3.12, FastAPI, SQLAlchemy/SQLite, pytest, React/Vite, Docker Compose, Gate USDT futures REST and WebSocket APIs.

**Spec:** `docs/superpowers/specs/2026-08-31-unified-price-depth-aggregation-design.md`

## Global Constraints

- Modes 1 and 2 retain virtual-price take-profit; only mode 3 uses combined USDT PnL.
- Target share is exactly `1 / (2 * current_price_depth)` with half-up step rounding and a minimum of one contract.
- Modes 1 and 2 size from the target rolling base frozen full reference quantity.
- Mode 3 sizes from source-tail fixed entry notional converted at the target frozen reference price and multiplier.
- A partial sole rolling base is calculated at its frozen full reference quantity.
- Only `base_refill` may create an ordinary opening GTC limit order; all other ordinary strategy orders remain market IOC.
- A fully consumed rolling base has its refill canceled, is not refilled, and promotes the next oldest batch.
- No production deployment proceeds without an online SQLite backup, Gate/local reconciliation, and fresh verification.

---

### Task 1: Repair the direct-fill snapshot race and recover the worker

**Files:**
- Modify: `backend/app/services/market_engine_snapshot.py`
- Test: `backend/tests/test_market_engine_snapshot.py`
- Test: `backend/tests/test_execution_repository.py`

**Interfaces:**
- Consumes: persisted `PositionAuditSnapshot` rows and `_superseded_stopped_run_ids(...)`.
- Produces: `_audit_proves_successor_ownership(audit) -> bool`, used to keep historically superseded stopped runs excluded during an in-transaction direct fill.

- [x] **Step 1: Write a failing snapshot regression test**

Create a stopped predecessor with a nonzero historical batch and no usable audit, plus one later running successor with a matched recorded audit.  Mutate the successor's current batch quantity after that audit, then build a snapshot and assert the predecessor remains excluded while the successor is retained.

- [x] **Step 2: Run the targeted test and verify RED**

Run: `python -m pytest backend/tests/test_market_engine_snapshot.py -k transient_direct_fill -q`

Expected: FAIL with `latest Gate position is unavailable for retained run`.

- [x] **Step 3: Implement permanent audit proof**

Replace the current-local comparison in predecessor supersession with a helper that requires:

```python
audit.consistency_status == "matched"
and audit.gate_long_size == audit.local_long_size
and audit.gate_short_size == audit.local_short_size
```

Keep unavailable/mismatched rows fail-closed.

- [x] **Step 4: Verify GREEN and direct-receipt coverage**

Run:

```text
python -m pytest backend/tests/test_market_engine_snapshot.py -q
python -m pytest backend/tests/test_execution_repository.py -k market_engine -q
```

Expected: both commands exit 0.

- [x] **Step 5: Build and deploy the backend recovery patch**

Build the backend image from the committed worktree, back up the live SQLite database online, stop the exited worker definition cleanly, synchronize tracked backend code to a new immutable release directory, recreate API and worker with the same redacted environment, then verify worker lease, run status, Gate/local audit, and absence of a repeated `live_group_stream_callback_failed` notification.

### Task 2: Add theoretical current-price depth to Python and Rust

**Files:**
- Create: `backend/app/domain/execution/price_depth.py`
- Modify: `backend/app/domain/execution/group_aggregation.py`
- Modify: `backend/app/services/group_cross_symbol_coordinator.py`
- Modify: `market-engine/src/domain/cross_symbol.rs`
- Modify: `market-engine/src/engine.rs`
- Test: `backend/tests/test_group_aggregation.py`
- Test: `backend/tests/test_cross_symbol_fixtures.py`
- Test: `market-engine/tests/domain_golden.rs`
- Test: `market-engine/tests/engine_sequence.rs`

**Interfaces:**
- Produces Python `current_price_depth(side, close_price, batches, last_fill_price, next_layer, rules, max_layers) -> int`.
- Produces Rust `current_price_depth(input: &PriceDepthInput) -> DomainResult<u8>`.
- Both implementations consume ordered `(layer_no, gap_rate)` rules and must remain golden-vector equivalent.

- [x] **Step 1: Write failing depth vectors**

Cover a short base at 100 reaching 106.2 through three unfilled 2% boundaries, a long mirror case, a rebound which reduces actual losing layers, mixed real and virtual layers, a missing future rule, and the 31-layer cap.

- [x] **Step 2: Verify RED in both languages**

Run:

```text
python -m pytest backend/tests/test_group_aggregation.py -k price_depth -q
cargo test --manifest-path market-engine/Cargo.toml price_depth --release
```

Expected: missing-function or wrong-depth failures.

- [x] **Step 3: Implement the pure depth functions**

Use executable close price, count currently losing real batches, then recursively cross future adverse boundaries from the latest real fill and `next_layer`.  Do not mutate replenishment trackers and do not require a callback fill.

- [x] **Step 4: Replace active-fill counts in both target selectors**

Feed the calculated depth into `TargetCandidate.loss_layers`, persisted target selection, cross-symbol sizing, audit evidence, and Rust `target_candidates`.  Preserve current seeded tie retention.

- [x] **Step 5: Verify Python/Rust parity**

Export the Python golden vectors and run the Rust golden suite.  Expected: identical depths, selected identities, shares, and transition fingerprints.

### Task 3: Enforce one global target and the three calculation modes

**Files:**
- Modify: `backend/app/domain/execution/ledger.py`
- Modify: `backend/app/domain/execution/cross_aggregate.py`
- Modify: `backend/app/domain/execution/group_aggregation.py`
- Modify: `backend/app/services/group_cross_symbol_coordinator.py`
- Modify: `backend/app/services/execution_engine.py`
- Modify: `market-engine/src/domain/ledger.rs`
- Modify: `market-engine/src/domain/cross_symbol.rs`
- Modify: `market-engine/src/engine.rs`
- Modify: `market-engine/src/protocol.rs`
- Test: `backend/tests/test_virtual_ledger.py`
- Test: `backend/tests/test_cross_aggregate.py`
- Test: `backend/tests/test_cross_symbol_executor.py`
- Test: `market-engine/tests/engine_sequence.rs`
- Test: `market-engine/tests/protocol.rs`

**Interfaces:**
- Produces `AggregationMode = same_direction | same_contract_cross_side | cross_contract`.
- Produces one target allocation plan with frozen `target_reference_quantity`, `target_reference_price`, `target_depth`, `share`, and oldest-first real allocations.
- Direct take-profit evaluation consumes the selected global target and suppresses independent ordinary aggregation on non-target sides.

- [x] **Step 1: Write failing mode and sizing tests**

Assert modes 1 and 2 use `round_step(Qt_ref / (2*N))`, mode 3 uses source notional conversion, a partial sole base still plans from `Qt_ref`, and non-target sides never aggregate their own base.

- [x] **Step 2: Verify RED**

Run the targeted Python and Rust tests and require failures showing fixed-share/local-target behavior.

- [x] **Step 3: Implement one mode classifier and target plan**

Reuse the persisted group selection for all sources.  Same-side direct plans use the target full reference and virtual weighted price.  Same-contract opposite-side plans retain the existing signed virtual price and require positive net quantity.  Cross-contract plans retain combined PnL.

- [x] **Step 4: Allocate planned target quantity oldest first**

Continue through fully consumed bases and stop before double-allocating the source tail.  Record planned versus real target quantity and per-batch allocations.  A sole partial base uses full reference quantity for its monitoring calculation but never submits more than real available inventory.

- [x] **Step 5: Give aggregate owners priority over direct exits**

Evaluate installed aggregate trackers before direct cycle take-profit and suppress direct take-profit whenever the current source tail belongs to a global-target plan of another mode.  Keep fail-closed locks when the transition is pending.

- [x] **Step 6: Verify all three trigger semantics**

Assert modes 1 and 2 expose virtual prices and never combined PnL; assert mode 3 exposes combined source/target USDT PnL and restarts the peak when target identity or depth changes.

### Task 4: Dispatch and reconcile real ordinary GTC base refills

**Files:**
- Modify: `backend/app/services/order_reconciler.py`
- Modify: `backend/app/services/execution_repository.py`
- Modify: `backend/app/services/gate_trading_client.py`
- Modify: `backend/app/services/market_engine_dispatcher.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify: `market-engine/src/engine.rs`
- Test: `backend/tests/test_gate_trading_client.py`
- Test: `backend/tests/test_order_reconciler.py`
- Test: `backend/tests/test_execution_repository.py`
- Test: `backend/tests/test_market_engine_dispatcher.py`
- Test: `market-engine/tests/engine_sequence.rs`

**Interfaces:**
- Extends `OrdinaryCreateRequest` with `limit_price: Decimal | None` and `time_in_force: Literal["ioc", "gtc"]`.
- Stores canonical `price` and `tif` in the create intent payload; `ManagedOrder.trigger_price` records the ordinary refill limit price for audit/recovery.
- Rust emits `base_refill` immediately for a positive partial deficit, with the frozen reference price in calculation evidence.

- [x] **Step 1: Write failing Gate request tests**

Assert a base-refill request sends `price=<reference>` and `tif=gtc`, while initial, replenishment, take-profit, and emergency orders still send `price=0` and `tif=ioc`.  Reject GTC for any purpose other than `base_refill`.

- [x] **Step 2: Verify RED**

Run the four targeted backend test files and require the current IOC payload or missing fields to fail.

- [x] **Step 3: Extend repository intent binding and recovery validation**

Persist canonical limit metadata, validate price tick and positive price, compare price/tif when recovering by client tag, and keep unknown outcomes under the existing manual-recovery fence.

- [x] **Step 4: Emit refill without waiting for a local price crossing**

Remove the Rust and Python local crossing condition.  For a partial base with no active refill binding, create the GTC candidate immediately for `reference_quantity - remaining_quantity`.  Bind its managed order before dispatch.

- [x] **Step 5: Preserve cancel/fill/promotion ordering**

Before a target reduction, cancel and fully reconcile the active GTC refill.  Apply confirmed partial refill fills first.  After the reduction, replace for the new deficit only if the base remains nonzero; otherwise clear the binding and promote without a refill.

- [x] **Step 6: Verify lifecycle tests**

Cover open, partial fill, cancel race, replacement, full-base retirement, multi-base cascade, and replay idempotency.  Expected: one active refill binding per cycle and no duplicated open quantity.

### Task 5: Persist and display the unified plan

**Files:**
- Modify: `backend/app/services/market_engine_protocol.py`
- Modify: `backend/app/services/market_engine_snapshot.py`
- Modify: `backend/app/api/position_audit.py`
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `frontend/src/*` files located by the existing position-audit component tests
- Test: `backend/tests/test_market_engine_protocol.py`
- Test: `backend/tests/test_market_engine_snapshot.py`
- Test: `backend/tests/test_position_audit_api.py`
- Test: existing frontend position-audit tests

**Interfaces:**
- Adds audit fields `aggregation_mode`, `current_price_depth`, `target_reference_quantity`, `target_remaining_quantity`, `refill_deficit`, `refill_limit_price`, and `refill_order_status`.
- Keeps one `group_target` object and mode-specific source previews.

- [x] **Step 1: Write failing protocol/API/UI tests**

Assert one global target is rendered for self, cross-side, and cross-contract sources; self-target is never labeled cross-contract; and partial-base refill state shows full reference, remaining, deficit, limit price, and order status.

- [x] **Step 2: Verify RED**

Run targeted protocol, API, and frontend tests and confirm missing fields/old labels fail.

- [x] **Step 3: Extend protocol and snapshot validation**

Carry target depth and mode through canonical decimal/integer validation.  Reject contradictory mode/contract/side combinations and stale target reference versions.

- [x] **Step 4: Update API and web presentation**

Render the three Chinese labels `同向聚合`, `同币种跨仓聚合`, and `跨币种聚合`; show only combined PnL for the third mode; show virtual price for the first two; and add the GTC refill line to the target rolling-base audit.

- [x] **Step 5: Verify focused UI/API suites**

Expected: all targeted suites exit 0 with no snapshot/schema mismatch.

### Task 6: Full verification, review, and guarded production deployment

**Files:**
- Modify: `README.md`
- Create: `docs/deployments/2026-08-31-unified-price-depth-aggregation.md`
- Modify: `docs/runbooks/rust-market-engine-rollout.md` only where the new GTC verification requires it

**Interfaces:**
- Produces one committed release SHA and three compatible backend/engine/web images.

- [x] **Step 1: Run format, lint, unit, integration, and build verification**

Run backend full pytest, Rust fmt/clippy/release tests, frontend tests/build, schema compatibility checks, and Docker Compose image builds.  Every command must exit 0.

- [x] **Step 2: Review the complete diff against the design**

Check every design rule, inspect for IOC/GTC authority expansion, confirm no secret or live artifact is tracked, and address all critical or important findings.  Subagent review is omitted only when prohibited by the active collaboration policy; in that case perform a fresh self-review from the committed diff.

- [x] **Step 3: Capture the live pre-deployment gate**

Read current Gate positions and ordinary/conditional orders, local batch totals, run/worker state, image IDs, restart counts, notification tail, disk availability, and database integrity.  Abort on an unmanaged order, unresolved intent, Gate/local mismatch, stale Gate read, or insufficient rollback space.

- [x] **Step 4: Back up and release atomically**

Stop worker writes, create and restore-test an online SQLite backup, preserve rollback image tags and the prior tracked application tree, deploy the committed release, build all three images, migrate/verify schema, then recreate engine, API/web, and worker in the documented order.

- [x] **Step 5: Observe production**

Require healthy containers, worker lease and heartbeat, running SOXL run, fresh public/private streams, matching Gate/local long and short totals, zero unmanaged orders, current-price depth evidence, one global target, correct refill audit, stable restart counts, bounded CPU/memory, and no new execution/service notification during the observation window.

- [x] **Step 6: Record evidence and push**

Write the release SHA, backup path, rollback image IDs, exact verification commands, health evidence, and residual risks to the deployment record.  Push the feature branch only after the production verification remains green.

## Self-review

- Spec coverage: current-price depth, single target, three formulas, partial full-reference calculation, cascade, GTC refill, web audit, snapshot race, and deployment gates each map to a task.
- Placeholder scan: the plan contains no deferred implementation item; every behavior has a named test or command family and an explicit expected result.
- Type consistency: Python/Rust depth returns an integer layer; target plans carry frozen reference quantity/price and mode; GTC metadata is confined to `OrdinaryCreateRequest` and base-refill intent payloads.
