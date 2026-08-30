# Unified Price-Depth Aggregation and Resting Base Refill Design

## 1. Goal

Replace the three independently selected aggregation paths with one strategy-group-wide
target selection while preserving the three previously agreed calculation modes.  The
release also replaces local-trigger market base refill with a real Gate ordinary GTC
limit order and fixes the production snapshot race that currently leaves the worker
stopped after a direct Rust fill.

The strategy group has exactly one aggregation target at a time: the enabled contract
and side whose current executable close price is at the deepest adverse grid layer.
Same-direction, same-contract cross-side, and cross-contract aggregation are execution
forms of that one target selection, not independent target selectors.

## 2. Current-price grid depth

For every enabled contract and side, use the executable close price: bid for a long and
ask for a short.  Count active batches whose entry price is currently losing.  Then,
starting from the latest real fill price and the cycle's `next_layer`, recursively derive
unfilled adverse activation boundaries from the configured group replenishment rules:

- long boundary `i`: `anchor(i - 1) * (1 - gap(i) / 100)`;
- short boundary `i`: `anchor(i - 1) * (1 + gap(i) / 100)`.

Every crossed boundary increases the current-price depth even when no callback and no
real replenishment fill occurred.  The next virtual boundary uses the preceding virtual
boundary as its anchor.  The result is capped by the configured maximum layer and the
protocol maximum of 31.  A direction which is not currently adverse has depth zero.

Example: a short base at 100 with three consecutive 2% gaps and no callback has virtual
boundaries 102, 104.04, and 106.1208.  At an ask of 106.2 its current-price depth is four:
the losing base plus three crossed unfilled boundaries.

Target ties retain the current persisted target while it remains in the maximum-depth
tie set.  When no retained target is eligible, use the existing deterministic seeded tie
selection.  A target identity or depth change invalidates the old tracker peak and starts
the applicable calculation again from the current quotes.

## 3. Shared target sizing inputs

Let:

- `S` be the complete profitable source tail batch;
- `T` be the selected target side's rolling-base reference;
- `N` be the selected target's current-price depth;
- `R = 1 / (2 * N)`;
- `Qs` be the source tail quantity;
- `Qt_ref` be the target rolling base's frozen full reference quantity;
- `Pt_ref` be the target rolling base's frozen reference price.

The rolling-base reference quantity is authoritative for planning even when the current
real base batch is partial.  This includes the one-batch case: if a side contains only a
partial rolling base, calculations use its frozen full quantity because its resting GTC
order restores the deficit when price returns to the base price.  Execution never invents
Gate inventory: confirmed target reductions allocate only over real remaining batches.

All quantity rounding is half-up to the target contract quantity step, with a minimum of
one contract.  A planned target reduction consumes eligible target batches oldest first.
Fully consumed bases are retired; any remaining planned quantity continues into the next
oldest batch.  A source tail cannot be allocated a second time as target inventory in the
same execution.

## 4. Three calculation modes

### 4.1 Same contract and same side

Target quantity:

`Qa = max(1 contract, round_step(Qt_ref * R))`.

Use the existing same-direction virtual aggregate calculation:

`Pvirtual = (Qs * Ps + Qa * Pt_ref) / (Qs + Qa)`.

Take-profit activation, peak, and callback use the virtual price in the source direction;
they do not use the cross-contract combined-PnL calculation.  The real Gate reduction is
one reduce-only market order for the full source tail plus the real target allocations.
The durable ledger still distinguishes source and target allocations.

If source and target are the same sole rolling-base batch, use the frozen full reference
quantity and price for take-profit calculation, but submit no more than the confirmed
real position available at dispatch.

### 4.2 Same contract and opposite sides

Target quantity is identical to mode 4.1:

`Qa = max(1 contract, round_step(Qt_ref * R))`.

Use the existing same-contract cross-side virtual calculation:

`Qnet = Qs - Qa`

`Pcross = (Qs * Ps - Qa * Pt_ref) / Qnet`.

The plan is eligible only when `Qnet > 0` and the virtual price is positive.  Take-profit
activation, peak, and callback use `Pcross` in the source direction; they do not use the
cross-contract combined-PnL calculation.  Execute two reduce-only market orders, one for
the full source tail and one for the real target allocations.

### 4.3 Different contracts

Only this mode uses combined two-leg USDT PnL.  Target quantity is value-normalized:

`Vs = Qs * source_multiplier * Ps`

`Va = Vs * R`

`Qa = max(1 contract, round_step(Va / (target_multiplier * Pt_ref)))`.

Calculate each leg's projected USDT PnL with its own contract multiplier and executable
close price.  The tracking rate is:

`(source_pnl_usdt + target_pnl_usdt) / Vs * 100`.

Execute two reduce-only market orders under the source executor's aggregate identity.
Changing the target identity or depth discards the old combined peak and restarts the
rate calculation immediately with the new target.

## 5. Rolling-base GTC refill

After confirmed aggregation is applied, derive the selected rolling base's deficit from
its frozen full reference quantity minus its real remaining quantity.

- A positive partial deficit creates an ordinary Gate opening limit order at the frozen
  rolling-base reference price with `tif=gtc`.  It is not a Gate price-triggered order and
  it is not a local trigger followed by a market order.
- A refill fill increases the same rolling base batch and never creates a new grid layer.
- Before another target reduction, the existing refill order is canceled and reconciled;
  confirmed partial fills are applied before a replacement plan is sized.
- If the base remains partial after the reduction, create one replacement GTC order for
  the full current deficit.
- If the base becomes empty, cancel any residual refill order, permanently retire that
  base reference, promote the next oldest real batch, and continue any unallocated target
  reduction into it.  Do not create a refill for a fully consumed base.
- A cancel/fill race is resolved from Gate's final ordinary-order and fill records before
  promotion or replacement.  Unknown outcomes stop writes and enter existing recovery.

The ordinary-order intent payload records the explicit limit price and `gtc` time in force.
Only `base_refill` may use this opening-limit path; all existing entry, replenishment, and
exit ordinary orders remain market IOC.

## 6. Runtime ownership and web audit

Rust owns quote-hot-path depth calculation, target comparison, trackers, and candidate
generation.  Python remains the sole Gate credential holder and validates versions,
quantity availability, reduce-only direction, limit price/tick alignment, idempotency,
and fill allocation before dispatch.

The web audit exposes one group target with contract, side, current-price depth, share,
reference quantity/price, and target version.  Each source preview shows exactly one of:
`same_direction`, `same_contract_cross_side`, or `cross_contract`.  It displays the
corresponding planned target quantity and trigger method.  The target side also displays
the rolling-base full reference quantity, real remaining quantity, refill deficit, Gate
limit price, and ordinary-order lifecycle state.

When source and target are the same contract, the page must not label the plan as
cross-contract aggregation.  It must still show the group-wide target and the applicable
same-direction or cross-side mode.

## 7. Production snapshot race fix

A stopped predecessor run can contain historical nonzero virtual batches even after a
later run has authoritatively owned and matched the Gate position.  Once a later protected
run has a matched audit whose recorded Gate and local sizes agree, that audit permanently
proves the older stopped run is superseded.  A new direct fill may temporarily make the
successor's current local ledger differ from its last audit while the post-fill audit is
being recorded; this transient must not resurrect the old run.

Snapshot supersession therefore uses the audit's recorded local sizes versus its recorded
Gate sizes, not the successor's newly mutated in-transaction local ledger.  Unavailable or
mismatched audits never prove supersession.  The current protected run remains in the
snapshot with its normal mismatch evidence until the new audit arrives.

## 8. Safety, migration, and deployment

- No historical peak or callback is invented during deployment.
- Existing active aggregate groups are reconciled or drained before the new planner is
  allowed to submit a differently shaped plan.
- No unmanaged Gate ordinary or price-triggered order may exist at the release gate.
- Back up SQLite online and verify the backup with `PRAGMA quick_check` before replacing
  images.
- Stop the worker before release synchronization and image replacement.  Verify Gate and
  local long/short totals and open orders before restarting writes.
- Deploy backend, Rust engine, and web as one protocol-compatible release.  Roll back all
  three images together if snapshot installation, protocol validation, or live audit fails.
- After restart, require healthy API/web/engine, a running worker lease, fresh BBO and audit
  timestamps, no new service/error notification, and matched Gate/local positions.
