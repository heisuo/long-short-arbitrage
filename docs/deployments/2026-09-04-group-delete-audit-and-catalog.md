# Group deletion, scoped audit, and catalog refresh — 2026-09-04

## Changes

- Fixed the reproduced catalog-refresh `database is locked` error: the request's read snapshot is released before fetching Gate metadata; catalog replacement and audit logging use one fresh immediate transaction. Bulk inserts shorten the write phase, which runs off the async event loop. Failed refreshes preserve the previous catalog.
- Whole-group deletion is soft archival. All members, including previously removed ones, must pass the existing stopped/local-ledger/exchange exposure checks. A final group/member version and local-state recheck prevents partial removal during concurrent changes. Group and member records, strategy IDs, runs, fills, and historical audits remain intact; all later group mutation commands are rejected.
- Both strategy list and editor expose a labeled delete button. Running groups cannot be deleted, and the dialog explicitly states deletion does not liquidate positions.
- `/position-audit` is now a group directory. `/position-audit/groups/:groupId` scopes layers, latest snapshots, and paginated/filterable history at the backend. Archived groups remain accessible for history. `/position-audit/legacy` separately scopes ungrouped strategies with `ungrouped=true`; it never includes grouped rows.
- Rust code and trading calculations were not changed. Read-only reviewer probe verified that an archived configured group causes no account/lane execution.

## Evidence

- Reproduced the original cache failure with a real second SQLite connection committing during a simulated external Gate response, then verified successful refresh.
- Relevant backend suite: 70 passed. Additional scoped legacy regression passed after the audit compatibility fix. Frontend group/strategy/audit suite: 21 passed before the additional legacy test; final audit/group suite: 16 passed. TypeScript and production build passed.
- Desktop 1440px and mobile 390px browser checks passed without document overflow. Preview API calls were mocked; no account orders were submitted.
- Consistent production database copy upgraded twice; fingerprints of all original columns in 39 business tables stayed identical. Foreign keys and quick check passed.
- Deployment around 18:21 Asia/Shanghai: migration `20260904_26` adds nullable `strategy_groups.removed_at`. Production upgrade also preserved all 39 business-table fingerprints. No user groups were deleted by deployment.
- With the live worker running, invoked the real catalog refresh route implementation twice on the server: 975 contracts cached each time; SOXL search returned one fresh match. Live audit group 1 returned SOXL run 12, while stopped group 2 returned no active rows. Public health returned `ok`; worker heartbeat was fresh, error null, modes `live / group_websocket / rust`.

## Recovery assets

Server deployment directory contains `.rollback/group-followup-20260904/source-pre.tgz` and pre-upgrade DB copy. The named data volume contains `/data/backups/gate_quant-20260904-group-followup-stopped.db`, captured with worker/API stopped. Backend/web image tags `rollback-group-followup-20260904` retain previous images.

Do not restore a whole pre-upgrade database over later live fills. Review new activity before rollback; schema downgrade refuses if archived groups exist.
