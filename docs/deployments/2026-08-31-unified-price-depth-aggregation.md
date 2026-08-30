# Unified price-depth aggregation rollout

The unified aggregation implementation was promoted to the live SOXL strategy on
2026-08-31 (Asia/Shanghai).  The existing `v1.0` tag was not changed.  Production
kept `MARKET_ENGINE_EVALUATION_MODE=micro_batch`; this release changes aggregation,
refill, audit, and recovery semantics without changing the evaluation cadence.

## Release identity

- Application commit: `404b832688fe440d9f2604ebdcbb705e44c0efaa`
- Immutable source: `/opt/gate-quant-releases/404b832688fe440d9f2604ebdcbb705e44c0efaa`
- Source archive SHA-256: `94a17a10667ce7d0058c896adf375eb6209d3690a5fb2465e21e7f38b0fd7a82`
- Backend image: `sha256:1745a94c602b7a501c99cfdcc3f289db2de54b00b9fc2eddc53c1b7cb1ffa78a`
- Rust image: `sha256:a63556eed830b57974801358be89f069e80041bc31558ebc0d115e5387582255`
- Web image: `sha256:a09b885bd680c33147a0eccf24775b940377a29d8e75d72afebb38dedcbfb74d`
- Database revision: `20260831_24`

The rollback application is in
`/opt/gate-quant-backups/unified-aggregation-20260830T220520Z/application.tgz`
(SHA-256 `a123dcf18b668a37177b6d7a57a79d3ee6cedc89b46cffa5d3a6b472a67692b0`).
The online pre-migration database backup is
`/data/backups/gate_quant-20260830T220520Z-pre-unified.db` inside the data volume
(SHA-256 `771f19f4f358f7069e9a718df841fda43e62e58ffadd9c166dd678e3fdf453b0`).

Rollback tags and verified image IDs:

- `gate-quant-console-backend:rollback-7e63a2d` -> `sha256:96aba85b73cd7e67577a1a0bbde0716e4169296c8ad7f662ac1065cbe75bbf72`
- `gate-quant-market-engine:rollback-7e63a2d` -> `sha256:825a2fd27c22320091a850ada58789320f93b510046fdf1702911b5bed30a197`
- `gate-quant-console-web:rollback-7e63a2d` -> `sha256:b500a24ef87e1a225c5a725a51fefc8ab0413ffcdc0419f9012b11797d94e09c`

## Verification

- Backend: `2588 passed` in 21 minutes 10 seconds.
- Rust: `cargo fmt --check`, release Clippy with `-D warnings`, and all release
  targets passed.
- The unchanged frontend had already passed 32 tests and its production build;
  the deployed web image is the image produced by that verified tree.
- Python compilation, `git diff --check`, Compose configuration validation, and
  backend/Rust Docker builds exited zero.
- SQLite `quick_check` returned `ok` before and after promotion.
- A production-snapshot, observation-only control session ran for 60 seconds and
  received 61 health frames: `ready=true`, execution fence open, no resnapshot,
  no candidate, and no domain fault.

The observation-only session constructs no Gate client or dispatcher.  Closing it
caused the Rust server's documented control-disconnect exit and exactly one Docker
restart.  The replacement generation became healthy before the real worker was
started, and its restart count remained at one throughout the live observation.

## Fault found during staged promotion

The first guarded worker start failed closed before any order or fill and created
notifications 512 and 513 (`live_group_stream_disconnected`).  It exposed two
independent faults:

1. The live long rolling base (frozen 19 contracts at 156.33) and 26-contract tail
   at 111.33 produce virtual price `112.996666666666...`.  The new rounded Rust
   planner incorrectly reused the legacy exact-only weighted-average function and
   rejected this recurring rational as non-representable.  The rounded protocol now
   rounds once to Fixed18 using half-even; the exact legacy path remains unchanged.
2. After Rust accepted a requested full snapshot it correctly cleared
   `resnapshot_reason` while remaining fenced until fresh BBO evidence.  Python
   treated that closed, pre-ready transition as `MARKET_ENGINE_RUST_FAULT`.  The
   client now accepts a cleared reason only after snapshot installation has started,
   only while `ready=false`, and only while the execution fence remains closed.

Both production-shaped regressions were added before the fixes and are included in
the full passing suites.

## Live evidence

After more than five minutes of live observation:

- Worker phase was `observing`, with one active run and one active contract,
  continuously advancing heartbeat and WebSocket timestamps, zero consecutive REST
  failures, no error code, and zero container restarts.
- API, web, and Rust health checks were healthy; `/`, `/api/health/live`, and
  `/api/health/ready` returned HTTP 200.
- Gate position was SOXL long 251 and short 40 contracts.  The local authoritative
  ledger was long 251 and short 40, so reconciliation matched exactly.
- Gate had zero ordinary orders and zero price-triggered orders; the local ledger
  had zero unresolved managed orders.
- No execution or service notification was created after notification 513.
- The unified audit selected `SOXL_USDT long` at current-price depth 11.  Its frozen
  rolling-base reference was 19 contracts at 156.33, real remainder 7, refill
  deficit 12, and refill status `pending_create`.  The market was quiet during the
  window, so no post-ready BBO produced a refill candidate or Gate order.
- One resource sample showed worker 3.11% CPU / 125.2 MiB, Rust 2.55% CPU /
  1.684 MiB, and API 0.67% CPU / 114.3 MiB.
- The server retained 7.0 GiB free (76% used).

## Exact rollback

Rollback is destructive to post-release database changes.  Recheck Gate positions
and orders first, stop all writers, preserve a new copy of the current database, and
only then run the following from the current immutable release directory.  The pre-release
database backup is required because the rollback application ends at revision 23.

```bash
cd /opt/gate-quant-releases/404b832688fe440d9f2604ebdcbb705e44c0efaa
docker compose -p gate-quant-console stop -t 30 worker api web market-engine
docker run --rm -v gate-quant-console_gate_quant_data:/data \
  gate-quant-console-backend:local python -c \
  "import sqlite3; s=sqlite3.connect('/data/gate_quant.db'); d=sqlite3.connect('/data/backups/gate_quant-before-unified-rollback.db'); s.backup(d); d.close(); s.close()"
docker run --rm -v gate-quant-console_gate_quant_data:/data \
  gate-quant-console-backend:local python -c \
  "import sqlite3; s=sqlite3.connect('/data/backups/gate_quant-20260830T220520Z-pre-unified.db'); assert s.execute('pragma quick_check').fetchone()[0]=='ok'; d=sqlite3.connect('/data/gate_quant.db'); s.backup(d); d.close(); s.close()"
test "$(docker image inspect -f '{{.Id}}' gate-quant-console-backend:rollback-7e63a2d)" = "sha256:96aba85b73cd7e67577a1a0bbde0716e4169296c8ad7f662ac1065cbe75bbf72"
test "$(docker image inspect -f '{{.Id}}' gate-quant-market-engine:rollback-7e63a2d)" = "sha256:825a2fd27c22320091a850ada58789320f93b510046fdf1702911b5bed30a197"
test "$(docker image inspect -f '{{.Id}}' gate-quant-console-web:rollback-7e63a2d)" = "sha256:b500a24ef87e1a225c5a725a51fefc8ab0413ffcdc0419f9012b11797d94e09c"
docker tag gate-quant-console-backend:rollback-7e63a2d gate-quant-console-backend:local
docker tag gate-quant-market-engine:rollback-7e63a2d gate-quant-market-engine:local
docker tag gate-quant-console-web:rollback-7e63a2d gate-quant-console-web:latest
docker compose -p gate-quant-console up -d --no-build --force-recreate api market-engine web
docker compose -p gate-quant-console up -d --no-build --force-recreate worker
```

After rollback, require healthy API/Rust/web containers, a fresh worker heartbeat and
WebSocket timestamp, Gate/local quantity equality, no unmanaged order, SQLite
`quick_check=ok`, and database revision 23 before restoring write authority.
