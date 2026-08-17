# Web-Controlled Long/Short Strategy Design

## Goal

Make the existing single-owner Gate live executor operable from the authenticated web console while preserving fail-closed order ownership. The release must also correct aggregate-take-profit accounting and execution-state defects, provide fill-only position records, expose current virtual layers, and restart the configured SOXL strategy only after production reconciliation.

## Safety boundary

- The web API never sends a Gate order directly. It only changes the selected strategy's durable status to `start_requested` or `close_requested`.
- The single live worker remains the only Gate writer and the only owner of the execution/account leases.
- A start request is accepted only for the deployment-authorized `LIVE_STRATEGY_ID`, a valid live trading connection, a validated configuration, and a flat/no-conflict execution boundary.
- A close request applies only to the selected strategy run and contract. It must not inspect, cancel, or close another contract.
- A one-click close first cancels all managed condition orders, then submits exact reduce-only market IOC closes for the verified long and short quantities, ingests fills, clears the virtual ledger, and marks the run stopped. Unknown outcomes remain fail-closed.

## Web lifecycle

`StrategyConfig.status` is the durable control state, avoiding a second command store:

- `draft`: editable, not runnable until validation succeeds.
- `validated`: ready and idle.
- `start_requested`: accepted start request, waiting for the worker.
- `running`: worker has bootstrapped/recovered the exact run.
- `close_requested`: accepted one-click-close request, waiting for the worker.
- `error`: operator-visible failure; no blind retry.
- `disabled`: unavailable.

The worker stays online while the authorized strategy is idle. It renews only its global single-owner lease while idle. On `start_requested`, it runs preflight and either resumes the single protected run or creates the dual initial pair. On `close_requested`, it performs the bounded close workflow. Successful close returns the strategy to `validated`, ready for a new run.

## Aggregate take profit

Each side tracks only the newest remaining tail aggregate:

1. Monitoring cost is the exact conceptual quantity-weighted cost of newest tail plus 10% of the current rolling base's original quantity (bounded by remaining base).
2. Actual Gate close quantity is newest tail plus whole-size base entitlement accumulated through carry.
3. The four configured tiers from the immutable run snapshot, not hard-coded defaults, drive activation and callback.
4. After a tail closes, the newest remaining batch becomes the next tail and the oldest remaining batch remains/promotes to rolling base.
5. Previous peak history is discarded. The completed exit fill price/time seeds the new aggregate tracker. If that price already qualifies for a tier, it becomes the new peak and cannot cause an immediate second exit on the same event.
6. The replenishment cursor is rebuilt in the same allocation transaction from the newest remaining batch: `last_fill_price`, `next_layer`, unarmed state, and cleared extremum/target.
7. Any now-stale replenishment condition order is canceled immediately after the allocation is committed.
8. If one side has no batch left, cycle mode reopens only that side; single mode completes it.

## Statistics and records

- Arbitrage statistics return exactly one long+short combined row per existing strategy/symbol.
- Only confirmed `take_profit` allocations contribute realized price-difference PnL and their own exit fees. Initial fills, replenishment fills, emergency/manual closes, unrealized PnL, and unrelated account symbols do not contribute.
- Current-cycle, today, and all-time filters operate on the take-profit exit occurrence time.
- Position records are a fill-only projection of `ExecutionFill + ManagedOrder`: initial open, replenishment open, aggregate close, and one-click close. Order submissions, cancellations, reconciliation snapshots, tracker updates, and errors never appear as position records.

## Realtime layer audit

An authenticated read endpoint projects each current protected run into long/short virtual layers. Each row includes sequence, configured layer, original quantity, remaining quantity, average fill price, opened time, and current base/tail/middle role. The page polls this projection every two seconds and keeps the existing event-history audit below it.

## PushPlus

- Existing `transaction_enabled` becomes the web-facing “position change push” switch.
- Initial, replenishment, aggregate-close, and one-click-close ledger changes enqueue idempotent position notifications only when that switch is enabled.
- `live_execution_*` error notifications bypass the position-change switch both when enqueued and when dispatched. Global PushPlus enablement/token remains required.
- Notification delivery remains isolated from order execution.

## Existing externally closed run

Before the new worker starts, production reconciliation uses the already observed Gate evidence: SOXL long and short are both zero, there are no ordinary/condition orders, and two reduce-only App fills of seven contracts exactly cover the old local long and short ledgers. The old run is closed as an externally-flat reconciliation, without adding either fill to aggregate-arbitrage profit. A database backup and audit log precede the change.

## Verification and release gate

- Domain/repository/API/frontend changes are test-driven.
- Focused executor sequences cover conceptual versus executable base share, tier snapshot use, sequential handoff, cursor rewind, stale-order cancellation, independent side restart, and idempotent replay.
- Backend full test suite, frontend full test suite, production build, Python compilation, Alembic/schema checks, and clean diff checks must pass.
- Production deploy order: backup, stop worker, migrate if needed, deploy API/web, externally-flat reconcile old run, start idle worker, submit SOXL start from the same durable web path, then observe Gate/local long-short equality, no unmanaged orders, healthy runtime, and PushPlus/outbox state.
