# Aggregation audit fixes and event-driven default

## Authorized scope

Repair the first four findings from the 2026-09-05 program audit and make the
existing event-driven Rust evaluator the default. No trading parameter, symbol,
leverage, initial size, refill order type, v1.0 tag, or frontend change is included.
The audit's tie-retention, stale queued-health version, and UI findings remain
outside this release.

## Changes

1. Same-direction aggregation uses the current executable-price depth for the
   selected target's sizing, virtual entry price, and candidate layer evidence.
   Long and short replay: a stored depth of two but current depth one now produces
   a 30-contract exit (20 tail plus 10 base), rather than 25. Changes in calculation
   basis invalidate the incompatible profit peak.
2. Account REST 408/429/500/502/503/504 read failures enter the existing same-run,
   fail-closed recovery loop. A short recovered outage is quiet; persistent outages
   retain the existing 60-second alert and 15-second stable-recovery behavior.
   Authentication failures, invalid responses, identity conflicts, and unrelated
   exceptions remain fatal. No write retry or unknown-order safety check is relaxed.
3. A sole partial rolling base beyond its frozen reference on the profitable side
   uses ordinary take-profit on its real remainder, not a cross-symbol source leg.
   Both coordinator planning and Rust execution enforce this. Distinct tails and
   already prepared/submitted/partially filled work retain their ownership guards.
4. Cross-symbol target allocation uses only the unfilled remainder. Existing
   allocation bindings are rebuilt as applied plus remaining, without counting the
   remainder twice. Fully filled target batches remain in calculation evidence.
   An unresolved partially filled child still prevents duplicate submission.
5. Binary defaults, Compose defaults, `.env.example`, and the live `.env` now select
   `event_driven`. `micro_batch` remains an explicit 100ms rollback option; there is
   no automatic fallback to Python or another decision mode.

### Recovery compatibility

The new `take_profit_basis_layer` health field carries the actual calculation
layer, not the observed `dynamic_layer`. This distinction matters when adverse
depth returns to zero or multiple reconnects occur. A matching config/state
checkpoint restores this basis only in the in-memory snapshot; the DB target
identity and version are not rewritten. Old health frames remain accepted.

Both client and queued audit-service validators accept the old exact field set or
the new set with the nullable, strict integer 1..31 field. Initial quote seeding
can clear an incompatible peak but cannot advance a peak or create an order.
No database migration or StateSnapshot wire-schema change was made. Upgrade and
rollback the worker/backend and Rust image together.

## Verification

- Nine added Rust regression tests were exercised RED before their fixes. Review
  caught distinct-tail ownership, initialized-quote, and zero-depth reconnect
  interactions; each received a regression and a narrow correction.
- Final release/offline Rust library and all 11 tracked integration targets:
  **209 passed**. Release binary build and stripping completed successfully.
- Four runtime/recovery modules: **141 passed**. Broader dispatcher, cross-symbol
  executor, domain golden, pricing and refill modules: **273 passed**.
- Combined runtime/snapshot/coordinator verification before the final explicit
  health-field refinement: **225 passed, 2 deselected**. Final explicit-basis
  reconnect tests: **17 passed**. Final client plus audit service/API verification:
  **114 passed**. These runs overlap and are not a single full-backend total.
- The two excluded `revision19_seed_backfill` cases are existing migration-test
  fixtures that stop at revision 20260829_21 while current ORM expects `removed_at`.
  Both also fail with the unchanged baseline coordinator loaded from fa009bb2.
  They were not changed or represented as passing.
- Read-only local integration: DB target depth two plus Rust candidate depth one
  passes prepare, dispatch authorization and allocation, leaving base 10 / tail 0.
  A sole partial source with an old tracking group exits its one real contract;
  tracking has no frozen quantity lock. No exchange writes were used in tests.
- Independent final review found no remaining introduced Critical/Important issue.
  Existing Starlette/httpx deprecation warnings remain.

## Deployment

- Controlled worker stop completed with exit code zero at 17:46:41 Asia/Shanghai;
  Rust was then stopped. API/web remained available during this preparation.
- Pre-stop and stopped SQLite backups both passed `integrity_check`:
  `/data/backups/gate_quant-20260905-audit-fixes-pre.db` and
  `/data/backups/gate_quant-20260905-audit-fixes-stopped.db`.
- Source, environment, test/build context and candidate images are retained under
  `/opt/gate-quant-console/.rollback/audit-fixes-20260905`.
- The old live `.env` omitted an explicit evaluation key and inherited the old
  Compose default. Deployment added an explicit `event_driven` value in addition
  to changing the new Compose default.
- API/Rust were recreated, then worker started after dependency health checks.
  The existing web proxy was reloaded; frontend assets were unchanged.
- Backend image: `sha256:e57c06d77e9869824e3c0988b8f13be4e44985c00c38eb293940400f5624e2d3`.
- Rust image: `sha256:352fd6ba6537d2e6b3fbf3cf1270de09d2f3392ee1b7fd0acd77d63c51a95c68`.
- Rust binary SHA-256: `fed7b2efecb07337013ca016fee7a295a22dff97b2cfbedca956cb763ccb3fa6`.

At 17:48:21 Asia/Shanghai, run 12 SOXL was running without a current error.
Rust reported event_driven, ready, execution fence open, no faults or resnapshot,
market/evaluation counts 1/1 and queue depth zero. The new actual-basis field was
successfully persisted through the live audit service. Worker and Rust restart
counts were both zero. HTTP readiness returned 200. Gate and local inventory were
long 234 and short 137, with zero ordinary orders and one existing 3-contract base
refill condition. No manual exchange order was submitted, canceled or closed.
This checkpoint does not claim a new natural fill or a live multi-symbol test.

At 17:50:04 the fresh private heartbeat and persisted health still had no current
error. Market/evaluation counts advanced to 31/31, queue depth remained zero, and
the 234/137 inventory plus existing refill remained matched. The 31-event sample
had evaluation p99 161 microseconds and queue p99 33 microseconds; this is a short
deployment observation, not a load benchmark or latency guarantee.

## Rollback

Stop the worker first. Restore both saved image tags before recreating services:

- `gate-quant-console-backend:rollback-audit-fixes-20260905`
  (`sha256:54a6c218ba3469d75e14ba1357446b4655e2a865b0a2c0bb9de237dc384ba71d`).
- `gate-quant-market-engine:rollback-audit-fixes-20260905`
  (`sha256:0ab825efa10d22161e98ce53fbf13df5ff3793a2254d342f20f5e569fb6fd2bd`).

Restore the matching source/environment backup if required and reconcile current
Gate fills/positions before resuming. Do not overwrite later fills with an older
database backup. The saved images still contain the audited defects.
