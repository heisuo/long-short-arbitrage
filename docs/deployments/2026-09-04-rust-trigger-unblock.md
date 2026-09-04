# Rust simultaneous-trigger and rolling-base refill unblock

## Incident and scope

At 20:31–20:34 Asia/Shanghai, SOXL public quotes continued updating, but Rust
repeatedly requested `candidate_conflict` resnapshots and emitted no candidates.
Long take-profit and short replenishment were both armed. The displayed historical
112.51 tick cannot be reconstructed exactly: the health checkpoint is overwritten.
This repair changes Rust execution sequencing only, not strategy parameters,
aggregation formulas, symbol configuration, frontend, or Python decision ownership.

## Changes

- Partition reduction/refill coordination by conflict key. Independent long/short
  cycles and aggregate groups do not have to share the same inventory scope.
- When an overlapping refill is resting, emit its cancellation before a triggered
  reduction even if the current price is still below the long base reference (or
  above the short reference). Retain Python's terminal-order and race-fill checks.
- Deduplicate cancellation candidates and fence already-pending conflict keys.
- Evaluate triggered take-profit before recreating a missing refill.
- Preserve trackers across the narrow, same-generation authoritative no-fill
  cancellation delta. Require unchanged inventory, references, prices and strategy
  fields; new generations or changed inventory do not inherit the old peak.

## Verification

- RED: simultaneous profit/add raised `CandidateConflict`; profit below the base
  anchor returned no candidate; after cancellation the old code recreated a refill.
- GREEN: 53 Rust sequence tests and 16 version/identity tests passed.
- Python existing cancel-dispatch/repository tests: 3 passed (one existing external
  Starlette deprecation warning).
- Corrected one stale test fixture from exactly 100 to 99: it tests aggregate/refill
  independence, while the existing strict-anchor boundary test still checks that a
  new refill is not armed at the exact reference price.
- Independent read-only code review found no critical or important issues.
- Real inventory backup replay passed: synthetic 113.56 -> 112.51 quotes produce
  cancellation of refill 2036 plus a 28-contract short add; after the real repository
  clears the no-fill terminal binding in an isolated DB copy, 112.50 produces a
  27-contract long aggregate close (26 tail + 1 base), not a recreated refill.
  This is an offline engine replay, not an exchange fill or exact historical tick
  reconstruction. The general replay-report CLI does not classify refill-cancel
  candidates, so the verification uses a dedicated Rust integration harness.
- Gate preflight: local/Gate long 262, short 56; no ordinary orders; one managed
  base-refill condition at 156.33 for one contract. No exchange writes were used in
  testing. The current production order type is preserved by this hotfix.

## Backup and deployment

- Database: `/data/backups/gate_quant-20260904-trigger-unblock-pre.db`; integrity OK.
- Server rollback directory: `/opt/gate-quant-console/.rollback/trigger-unblock-20260904`.
- Old Rust image retained as `gate-quant-market-engine:rollback-trigger-unblock-20260904`.
- Worker and Rust were stopped before replay/build. API/web remain available.
- Build in an isolated directory, with no trading credentials or production data
  volume mounted. Reuse the prior runtime image and replace only the compiled Rust
  executable. Do not rebuild/restart API or web or change the database schema.

Rollback: stop worker and engine, retag the saved Rust image to
`gate-quant-market-engine:local`, recreate the engine, then start the worker only
after reconciliation. Do not restore an old database over later live fills.

## Deployed result

- Fix commit: `ddf33de`; deployment completed 2026-09-04 21:15:40 Asia/Shanghai.
- Rust runtime image: `sha256:0ab825efa10d22161e98ce53fbf13df5ff3793a2254d342f20f5e569fb6fd2bd`.
- Running executable SHA-256 matches the isolated tested build:
  `3499459cbb48838c62e89180c3f3e7d915703ef9cb73a6c4bf2c4bf81b893c09`.
- At 21:16:12, run 12 was running with no error. Modes remained
  `live / group_websocket / rust`; API and web were not restarted.
- Fresh Rust health: ready, execution fence open, no resnapshot reason/fault,
  plan epoch 1. Long profit tracking and short replenishment tracking were active.
- This fault-stop restart initializes from current quotes; it does not backfill
  historical missed trades. No new real fill was required to validate the repair.
