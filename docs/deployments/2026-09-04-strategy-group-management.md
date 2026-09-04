# Strategy group management — 2026-09-04

## Behavior

- One group editor manages shared replenishment/TP rules and per-symbol leverage, base margin, roles, and lifecycle actions. Group-owned compatibility strategies no longer appear as duplicate legacy cards and cannot be mutated through legacy endpoints.
- Search covers the entire cached Gate USDT perpetual catalog, including stock-type contracts. Refresh uses public GET pagination with an explicit page size of 100 (the live API rejects larger limits). The 50-result UI display cap does not limit search coverage.
- Saving a new symbol does not start it. Saving an unchanged running group sends no redundant shared-parameter updates. Start requires its relevant edits to be saved first.
- Removal is soft archival, not liquidation: the symbol must be stopped, with no local or Gate positions, ordinary/conditional orders, pending actions, or unresolved execution state. Recheck local ownership/version under the serialized write lock after the exchange queries. History and IDs survive removal/re-add.
- Existing group ownership is preserved. No historical groups were merged and no trading formulas or Rust code were changed.

## Verification

- Selected backend API/removal/client suite: 176 passed. After live discovery of the 100-row page-size limit, the client/catalog suite was rerun: 131 passed.
- Frontend group and strategy-page suites: 10 passed; TypeScript and production build succeeded.
- Browser checks at desktop 1440px and mobile 390px: no document overflow; API calls mocked, no live trading actions.
- Database-copy migration run twice: fingerprints for 39 existing business tables unchanged; foreign keys and quick check passed.
- Server public catalog read: 975 contracts, including BNB, BTC, CRCLX, RKLB, SNDK, and SOXL.

## Deployment and recovery

- Deployed API, worker, and web on 2026-09-04 around 17:15 Asia/Shanghai. Database revision: `20260904_25`; adds nullable `strategy_group_symbols.removed_at` only.
- Migration preserved 16 runs, 2,037 managed orders, 356 fills, 125 virtual batches, and 5 group symbols. No symbols were archived or automatically started by deployment.
- Post-deploy: public health returned `ok`; SOXL run 12 was running; worker heartbeat was fresh with no error; runtime modes remained `live / group_websocket / rust`.
- Server source backup: `.rollback/group-management-20260904/source-pre.tgz` under the deployment directory. Consistent stopped-worker SQLite backup: `/data/backups/gate_quant-20260904-group-management-stopped.db` inside the data volume. Backend/web rollback image tags: `rollback-group-management-20260904`.
- Do not restore the whole backup over later live fills. Stop the worker and assess post-deploy activity before rollback. A schema downgrade deliberately refuses if archived symbols exist.
