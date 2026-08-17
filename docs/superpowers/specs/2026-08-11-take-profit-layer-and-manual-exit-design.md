# Take-Profit Layer Validation and Manual Exit Design

## Problem

The live SOXL worker polls once per second. At 2026-08-11 06:32 UTC the short-side aggregate take-profit became active. The engine correctly produced a take-profit order for the current tail layer (`layer_no=1`) while the side's next replenishment layer was 2. `prepare_price_order_create` incorrectly required every new price order layer to equal `cycle.next_layer`, so the durable prepare failed with `CREATE_PRICE_TRIGGERED:LOCAL_VALIDATION_FAILED`. Gate and the local ledger remained matched and no order was created.

## Required behavior

- A new replenishment price order must use `cycle.next_layer`.
- A new aggregate take-profit price order must use the current tail layer, `cycle.next_layer - 1`, and therefore requires `cycle.next_layer >= 2`.
- Existing exact-attempt, active-slot, cancel/replacement, identity, and Gate dispatch checks remain unchanged.
- A fully filled ordinary reduce-only take-profit order may use the same executable tail-plus-base-share allocator as a price-triggered take-profit, but only when its exact confirmed `create_ordinary` intent and Gate ordinary order ID are proven.
- The live strategy poll interval becomes two seconds. Lease TTL remains ten seconds.

## One-time live exit

Keep the worker stopped. Back up SQLite and prove Gate/local positions match. Derive the executable short aggregate from the durable batches with the production allocator; require run 11, short side, quantity 7, Gate short position 14, no open Gate orders, and no unresolved local order. Submit one durable reduce-only `short_close` market IOC with a one-percent slippage cap and a deterministic idempotency key. Ingest the exact Gate fill, allocate it once to the tail/base ledger, write the position audit, and prove Gate/local positions match again before restarting the worker.

If the ordinary order is not fully filled, do not restart the worker or fabricate ledger state. Preserve all durable evidence and stop for reconciliation.

## Verification

- Regression tests reproduce the rejected layer-1 short take-profit when `next_layer=2` and verify wrong take-profit/replenishment layers remain rejected.
- Repository tests prove ordinary take-profit evidence is accepted only for a fully filled, confirmed ordinary close and remains idempotent.
- Run focused and full backend suites, compileall, Compose validation, and diff checks.
- After deployment and the one-time exit, verify exactly one new Gate order/fill/allocation, matched audit sizes, worker restart count zero, no new execution error, and SQLite `quick_check=ok`.
