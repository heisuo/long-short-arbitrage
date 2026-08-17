# Event Position Audit and Live Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix the two failures that stopped the live worker, add append-only event-driven long/short position audit records for every active run/contract, expose them in the authenticated web console, and safely recover the existing live SOXL run without duplicating its Gate condition order.

**Architecture:** Normalize Gate's optional condition-order fields at the strict protocol boundary and use explicit SQLite immediate write transactions for contested runtime updates. Persist one atomic audit row containing both Gate sides and both local-ledger sides after meaningful execution/recovery events, then provide cursor-paginated authenticated read APIs and a dedicated React audit page. Automated tests remain fully offline; real Gate access is read-only until the fixed worker performs durable-ID reconciliation during controlled recovery.

**Tech Stack:** FastAPI, SQLAlchemy 2, Alembic, SQLite WAL, Pydantic, pytest, React 19, TypeScript, React Router, Vitest, Testing Library, Docker Compose.

---

### Task 1: Gate condition-order parser regression

**Files:**
- Modify: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_gate_price_orders.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Add exact failing protocol fixture**

Add a redacted Gate price-order response matching the live shape: `order_type=""`,
`auto_size=""`, `reduce_only=null`, `is_reduce_only=false`, an open lifecycle, and a
non-zero signed initial size. Assert it parses as an ordinary non-reduce condition order
with `order_type is None`.

- [ ] **Step 2: Prove strictness is retained**

Add or retain a test showing that an unknown non-empty `order_type` still raises
`GateTradingProtocolError`.

- [ ] **Step 3: Run RED tests**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_gate_price_orders.py backend/tests/test_execution_live_runtime.py
```

Expected: the live-shaped fixture fails because the parser rejects the empty string.

- [ ] **Step 4: Normalize optional strings at the parser boundary**

Trim `order_type`; convert an empty result to `None`; validate known non-empty close
types exactly as before. Do not relax permanent ID, lifecycle, contract, size, trigger,
or reduce-only validation.

- [ ] **Step 5: Run GREEN focused tests and commit**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_gate_price_orders.py backend/tests/test_execution_live_runtime.py
git add backend/app/services/gate_trading_client.py backend/tests/test_gate_price_orders.py backend/tests/test_execution_live_runtime.py
git commit -m "fix: accept unset Gate condition order type"
```

### Task 2: SQLite runtime-write contention regression

**Files:**
- Modify: `backend/app/services/worker_runtime.py`
- Modify if shared helper is justified: `backend/app/core/database.py`
- Modify if high-frequency write is unnecessary: `backend/app/services/auth.py`
- Test: `backend/tests/test_worker_runtime.py`
- Test: `backend/tests/test_auth_api.py`
- Test: `backend/tests/test_database.py`

- [ ] **Step 1: Add a deterministic concurrency regression**

Use two database sessions/connections against a temporary WAL database. Reproduce a
concurrent API-style commit between runtime row lookup and heartbeat update, and assert
the public runtime write operation completes without a read-to-write upgrade failure.

- [ ] **Step 2: Add session polling write-frequency coverage**

Assert authenticated read polling does not update `last_seen_at` on every request while
session expiration and revoked-session rejection still work. Use a bounded touch interval
rather than disabling activity tracking.

- [ ] **Step 3: Run RED tests**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_worker_runtime.py backend/tests/test_auth_api.py backend/tests/test_database.py
```

Expected: the runtime concurrency case fails under the deferred transaction and the
polling test shows an unnecessary write.

- [ ] **Step 4: Implement immediate runtime writes and bounded session touches**

Run each WorkerRuntimeRepository read-modify-write operation inside an explicit
`BEGIN IMMEDIATE` transaction, following the repository's existing immediate-transaction
pattern. Update session `last_seen_at` only when the persisted timestamp is older than a
safe interval, without weakening absolute expiry, revocation, cookie, or CSRF checks.

- [ ] **Step 5: Run GREEN focused tests and commit**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_worker_runtime.py backend/tests/test_auth_api.py backend/tests/test_database.py
git add backend/app/services/worker_runtime.py backend/app/core/database.py backend/app/services/auth.py backend/tests/test_worker_runtime.py backend/tests/test_auth_api.py backend/tests/test_database.py
git commit -m "fix: serialize SQLite runtime status writes"
```

Only stage files actually changed.

### Task 3: Append-only position-audit persistence

**Files:**
- Modify: `backend/app/models.py`
- Create: `backend/alembic/versions/20260811_12_position_audit_snapshots.py`
- Create: `backend/app/services/position_audit.py`
- Create: `backend/tests/test_position_audit_models.py`
- Create: `backend/tests/test_position_audit_service.py`
- Modify: `backend/tests/test_execution_migrations.py`

- [ ] **Step 1: Write RED migration/model tests**

Assert upgrade from an empty database and the previous head creates
`position_audit_snapshots`, its uniqueness/index constraints, Decimal-compatible fields,
and foreign keys. Assert one row holds both long and short sides atomically and duplicate
event fingerprints are idempotent.

- [ ] **Step 2: Write RED service tests**

Test `matched`, `mismatch`, and `unavailable`; long/short sign normalization; local
weighted averages; safe bounded error codes; and rejection of non-finite or malformed
exchange values.

- [ ] **Step 3: Run RED tests**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_models.py backend/tests/test_position_audit_service.py backend/tests/test_execution_migrations.py
```

- [ ] **Step 4: Implement table, migration, and repository/service**

Persist immutable event snapshots keyed by a stable event fingerprint. Store run,
strategy, connection, environment, settle, contract, observation reason/time, both Gate
sides, both local sides, open order counts, consistency status, and safe error code.
Never store raw Gate responses or secrets.

- [ ] **Step 5: Run GREEN tests and commit**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_models.py backend/tests/test_position_audit_service.py backend/tests/test_execution_migrations.py
git add backend/app/models.py backend/alembic/versions/20260811_12_position_audit_snapshots.py backend/app/services/position_audit.py backend/tests/test_position_audit_models.py backend/tests/test_position_audit_service.py backend/tests/test_execution_migrations.py
git commit -m "feat: persist event position audit snapshots"
```

### Task 4: Capture execution and recovery events

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/app/services/execution_actions.py`
- Modify as needed: `backend/app/services/execution_repository.py`
- Modify as needed: `backend/app/services/gate_trading_client.py`
- Test: `backend/tests/test_execution_live_runtime.py`
- Create: `backend/tests/test_position_audit_events.py`

- [ ] **Step 1: Write RED event-boundary tests**

Assert snapshots after startup/recovery, initial fill, replenishment fill, aggregate
take-profit fill, cancellation/expiration/rejection reconciliation, cycle reset/stop,
and mismatch detection. Assert heartbeats, ticks, and unchanged polling do not create
snapshots.

- [ ] **Step 2: Write RED failure-ordering tests**

Before an execution error transition, attempt one bounded Gate snapshot. When it is
readable, persist its real values; when not readable, persist `unavailable` with a safe
code. Assert audit failure cannot cause a second Gate POST and instead pauses execution.

- [ ] **Step 3: Run RED tests**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_events.py backend/tests/test_execution_live_runtime.py
```

- [ ] **Step 4: Integrate event recorder**

Call the position-audit service only at confirmed domain state boundaries. Construct
stable fingerprints from run ID plus durable managed-order/fill/cycle event identity.
Keep all Gate reads bounded and preserve the existing action-intent idempotency rules.

- [ ] **Step 5: Run GREEN tests and commit**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_events.py backend/tests/test_execution_live_runtime.py
git add backend/app/services/live_execution_worker.py backend/app/services/execution_actions.py backend/app/services/execution_repository.py backend/app/services/gate_trading_client.py backend/tests/test_position_audit_events.py backend/tests/test_execution_live_runtime.py
git commit -m "feat: record audited live position events"
```

Only stage files actually changed.

### Task 5: Authenticated position-audit API

**Files:**
- Create: `backend/app/schemas/position_audit.py`
- Create: `backend/app/api/position_audit.py`
- Modify: `backend/app/main.py`
- Create: `backend/tests/test_position_audit_api.py`

- [ ] **Step 1: Write RED API tests**

Cover authentication, latest snapshot per active `run_id + contract`, contract/run/status
filters, stable cursor pagination, limit bounds, empty results, Decimal serialization, and
absence of secrets/raw errors/holder IDs.

- [ ] **Step 2: Run RED tests**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_api.py
```

- [ ] **Step 3: Implement schemas and read-only routes**

Add authenticated GET endpoints for latest active-contract summaries and descending
history. Cursor on `(observed_at, id)` so equal timestamps cannot skip or duplicate rows.

- [ ] **Step 4: Run GREEN tests and commit**

```bash
PYTHONPATH=backend pytest -q backend/tests/test_position_audit_api.py backend/tests/test_system_api.py
git add backend/app/schemas/position_audit.py backend/app/api/position_audit.py backend/app/main.py backend/tests/test_position_audit_api.py
git commit -m "feat: expose position audit history API"
```

### Task 6: Position Audit web page

**Files:**
- Create: `frontend/src/pages/PositionAuditPage.tsx`
- Create: `frontend/src/pages/position-audit.test.tsx`
- Modify: `frontend/src/App.tsx`
- Modify: `frontend/src/components/AppShell.tsx`
- Modify: `frontend/src/api/client.ts` if shared typing is needed
- Modify: `frontend/src/styles/global.css`

- [ ] **Step 1: Write RED UI tests**

Test navigation and route, one latest card per run/contract, distinct Gate/local long and
short values, “最后仓位事件” timestamp, `mismatch`/`unavailable` semantics, filters,
cursor “加载更多”, and empty/error states.

- [ ] **Step 2: Run RED test**

```bash
cd frontend && npm test -- --run src/pages/position-audit.test.tsx
```

- [ ] **Step 3: Implement the page**

Add `/position-audit` and a “仓位审计” sidebar item. Render compact latest cards and an
event timeline; never imply periodic sampling. Reuse existing responsive panels, badges,
tables, and authenticated request helpers.

- [ ] **Step 4: Run GREEN tests and commit**

```bash
cd frontend && npm test -- --run src/pages/position-audit.test.tsx src/App.test.tsx src/pages/operational-pages.test.tsx
git add frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/position-audit.test.tsx frontend/src/App.tsx frontend/src/components/AppShell.tsx frontend/src/api/client.ts frontend/src/styles/global.css
git commit -m "feat: add position audit console page"
```

Only stage files actually changed.

### Task 7: Full offline verification

**Files:**
- No production files beyond Tasks 1–6

- [ ] **Step 1: Run backend full suite**

```bash
PYTHONPATH=backend pytest -q backend/tests
```

- [ ] **Step 2: Run frontend full suite and build**

```bash
cd frontend
npm test -- --run
npm run build
```

- [ ] **Step 3: Run structural and security checks**

```bash
python -m compileall -q backend/app backend/alembic
docker compose config --quiet
git diff --check
git status --short
```

Scan tracked source for the previously supplied Gate, server, administrator, and
PushPlus secret values without printing matching contents. Expected: zero tracked-source
matches. Remove the two untracked diagnostic scripts via `apply_patch` after their last
read-only use.

### Task 8: Controlled live deployment and recovery

**Files:**
- Deployment target: `/opt/gate-quant-console`

- [ ] **Step 1: Capture a fresh read-only production baseline**

Record database backup/checksum, migration head, API/web health, worker stopped state,
run/cycle/order/intent IDs, Gate long and short positions, and every open ordinary and
condition order. Abort recovery if a new unexplained order or position appears.

- [ ] **Step 2: Build and deploy immutable application images**

Synchronize only tracked source/config needed by the deployment, back up the SQLite
database, build backend and web images, run the Alembic migration once, and recreate API
and web. Do not expose secret environment values in command output or logs.

- [ ] **Step 3: Verify the read-only web/API surface**

Confirm health endpoints, authentication, position-audit latest/history routes, migration
head, and web page assets before starting the worker.

- [ ] **Step 4: Start exactly one worker and verify durable-ID recovery**

Start one lease owner. Confirm it queries the existing Gate condition order by permanent
ID and does not create a duplicate. If Gate filled it during downtime, confirm the worker
imports the terminal fill and updates the local virtual batch exactly once.

- [ ] **Step 5: Observe post-recovery stability**

For a meaningful interval, verify heartbeat advances, runtime remains healthy, container
restart count does not grow, SQLite reports `quick_check=ok`, Gate/local position counts
match, open condition-order count is expected, and a recovery position-audit event is
visible. Confirm PushPlus delivery state without printing its token.

- [ ] **Step 6: Final cleanup and evidence**

Remove remote diagnostic temporary files, confirm repository status contains no accidental
secrets or artifacts, update workspace memory with the fixes and production state, and
report exact tests, deployment status, Gate/local positions, audit result, and any residual
risk to the user.
