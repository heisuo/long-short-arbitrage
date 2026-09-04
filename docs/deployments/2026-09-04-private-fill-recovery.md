# Private fill recovery order-type compatibility

## Proven cause

Following real SOXL fills, the private event lane repeatedly raised
`private_fill_recovery_pause_required`. A read-only Gate recovery replay against
a stopped database backup reproduced `StateConflict: fill recovery order identity
conflicts` in `inspect_fill_recovery`: its order-purpose allowlist omitted
`base_refill`. Live order 2046 was an open, untriggered base-refill parent at 156.33.

After correcting that guard, replay exposed a second blocker: the account fill
watermark was still at 2026-08-30 17:29 UTC, older than the private lane's default
one-day lookback. Restarts could recover individual fills without advancing that
account-wide watermark, so a subsequent private event failed again.

## Repair

- Recognize existing `base_refill` and `cross_take_profit` order purposes during
  recovery inspection. The latter is also produced by Rust same-symbol aggregation
  and would hit the identical missing-type guard.
- Use the existing bootstrap maximum of 30 days for private-event recovery.
  Reads still begin at the saved watermark minus overlap, not always 30 days ago.
- Preserve request/item bounds, exact identity/direction/quantity validation,
  snapshot authority permits, and atomic ingestion. No blind cursor reset,
  alert suppression, strategy parameter change, or Rust replacement.

## Verification

- Regression tests first reproduced both missing-order-type failures and the
  multi-day idle failure, then passed with the fix. Duplicate base-refill recovery
  records one exact fill and creates no extra virtual layer.
- 75 targeted recovery/lifecycle tests passed before the additional cross-close
  guard; 11 private-lane/regression tests and a fresh run of all 3 new regressions
  passed with the final code. One pre-existing Starlette deprecation warning.
- Independent read-only review found no introduced critical/important issue and
  identified the additional cross-close guard, verified and fixed above.
- Stopped-backup replay of actual Gate history: 35 validated fills, zero snapshot
  discrepancies, zero new fills. Cursor advanced only through a complete snapshot.
- Live repair used a GET-only transport, required every recovered fill already to
  exist locally, and checked local/Gate inventory before atomic ingestion. At
  22:33:02 Asia/Shanghai the verified watermark advanced; long 234, short 111.

## Deployment and rollback

- Deployed 2026-09-04 22:33:34 Asia/Shanghai.
- Backend image: `sha256:54a6c218ba3469d75e14ba1357446b4655e2a865b0a2c0bb9de237dc384ba71d`.
- Saved backend tag: `gate-quant-console-backend:rollback-private-recovery-20260904`.
- Source archive and candidate: `/opt/gate-quant-console/.rollback/private-recovery-20260904`.
- Database backups: `/data/backups/gate_quant-20260904-private-recovery-pre.db`
  and `/data/backups/gate_quant-20260904-private-recovery-stopped.db`.
- API and worker recreated; Rust restarted with its unchanged image
  `sha256:0ab825efa10d22161e98ce53fbf13df5ff3793a2254d342f20f5e569fb6fd2bd`.
  Web proxy reloaded, frontend unchanged. No schema migration.
- At 22:35:52: `live / group_websocket / rust`, run 12 running without error,
  fresh Rust quotes, ready, execution fence open, no faults/resnapshot request.
  No new orders or failure notifications since deployment at that checkpoint;
  this is not yet evidence of a post-deployment natural fill.

Rollback requires stopping the worker first, retagging the saved backend image,
and reconciling before resuming. The old image retains this recovery defect.
Never restore a stale database over later exchange fills.
