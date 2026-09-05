# Strategy-group deletion repair — 2026-09-05

## Cause and bounded fix

- Deleting group 5 (BNB) returned 409 because historical `set_leverage` action 21
  remained `dispatching`. Groups 2/3/4 had the same problem (actions 15/17/19).
- `ensure_dual_cross_leverage` validated the post-write snapshot but did not
  finalize the durable action. It now reuses the existing query-only reconciliation
  path, which validates the same strict snapshot and issues a bound confirmation.
  The exchange POST remains one-shot; mismatches/errors never confirm the action.
- Separate page-loading errors from action errors so the 2-second list refresh
  cannot erase a deletion refusal. A new confirmed user action clears the old error.
- No removal safety checks, Rust calculations, strategy settings or trading rules changed.

## Verification

- Red: leverage success still left `dispatching`; deletion alert disappeared on polling.
- Green: 111 backend tests across preflight, symbol removal and group management.
  Existing Starlette/httpx deprecation warning remains.
- 41 frontend tests passed, including alert persistence and successful retry; TypeScript
  and Vite production build passed.
- Independent read-only review found no Critical/Important issues. A repair-script
  reporting caveat was addressed by checking idempotence before the repair commits.

## Historical reconciliation

The incident-scoped GET-only repair verified all four exact account/contract bindings,
matching later confirmed bootstrap preflights (16/18/20/22), stopped runs, fresh Gate
identity, empty dual positions, exact leverage (75/50/75/75), and no target orders.
It then confirmed only actions 15/17/19/21 in one `BEGIN IMMEDIATE` transaction,
recorded audits, reran the unchanged removal guards, and proved idempotence.
Trading and group-configuration ledger digests remained unchanged.

Default backup-copy rehearsal passed. Eleven copy-only controls covered success,
wrong account, unconfirmed/mismatched preflight, wrong bootstrap, Gate exposure,
wrong leverage, pending local intent, running run, and stale evidence; failures rolled back.

- Production repair: 19:44:36 CST, four action rows confirmed; no exchange writes.
- Backup: `/data/backups/group-delete-20260905T114436909804Z.db` (0600, integrity OK).
- Audit event: `account_action.legacy_leverage_completion_repair`.
- No strategy group was deleted in production. A fresh database-copy execution of
  the actual deletion handler returned 204 for groups 2/3/4/5; group 1 was untouched.

## Deployment and live checks

- Backend image: `sha256:aefcf3521b70b545b253a595788ede8aad589bde255037fd0cf8e0eafabf1c0b`.
- Web image: `sha256:f6314d4c518f7fcd49ef3ebc9738a294b98c78f817566fc353997622fc72a850`.
- Backend module SHA256: `618941295d271474cdbef27a11696907b2d35cff83fd3628ecbd102d0526fc3c`;
  both API and worker match the local tested file.
- Served JS `index-DgMNxbH2.js` SHA256:
  `db673dcd41819aa45a366487657949b6f7233330aa026191a91f89b0542135cd` matches local build.
- Worker gracefully reloaded; Rust image unchanged. Its existing lifecycle restarted
  once on `Python control client disconnected` (exit 0, no OOM), then became ready.
- 19:46–19:47 CST: HTTP ready, worker observing with fresh private heartbeat/no error;
  Rust `event_driven`, ready, fence open, queue 0, faults empty.
- SOXL run 12 remained running; local/Gate long 234, short 137; ordinary orders 0,
  original condition order count 1. No manual trade, cancel or close was submitted.
- Groups 2/3/4/5 remain present and validated; group 1 remains running and protected.

## Rollback

Source/image artifacts: `/opt/gate-quant-console/.rollback/group-delete-20260905/`.
Old tags: `gate-quant-console-backend:rollback-group-delete-20260905` and
`gate-quant-console-web:rollback-group-delete-20260905`. Stop worker before restoring
matching images/source and reconcile before resuming. Never overwrite later real fills
with an older database backup. No GitHub push or version-tag change was performed.
