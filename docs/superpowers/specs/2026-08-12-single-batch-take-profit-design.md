# Single-Batch and Aggregate Take-Profit Design

## Decision

Each long and short side always has one take-profit mode selected from its
current durable batch ledger:

- with exactly one remaining batch, track that entire batch as a standalone
  position and apply the configured four-tier trailing take-profit;
- with two or more remaining batches, keep the existing sequential aggregate
  behavior: the newest remaining tail plus the rolling base's conceptual 10%
  share;
- with no remaining batches, hold no take-profit tracker or exit order.

The mode is derived from the ledger and is not a user-facing configuration.
Long and short sides continue to run independently.

## Single-batch monitoring and execution

For one remaining batch with price `p` and remaining quantity `q`, the
monitored price is `p`, and the reduce-only exit quantity is the entire `q`.
The unleveraged profit rate is:

```text
long_profit_rate  = (market_price - p) / p * 100
short_profit_rate = (p - market_price) / p * 100
```

The existing frozen tiers apply without modification:

| Tier | Activation profit | Drawdown from peak profit |
| --- | ---: | ---: |
| 1 | 1.5% | 15% |
| 2 | 2.2% | 10% |
| 3 | 3.5% | 10% |
| 4 | 4.0% | 10% |

After activation, the engine tracks the best profit rate and maintains one
Gate reduce-only price-triggered market order at the corresponding trailing
trigger. A fill closes the complete remaining batch; no rolling-base 10%
entitlement is added because this is not an aggregate exit.

The same `take_profit` execution stream remains in use so Gate identity,
reconciliation, statistics, audit, and fill recovery keep one strict path. The
ledger allocation receipt records whether the authorized exit was
`single_batch` or `aggregate`. A single-batch order cannot be replayed as an
aggregate order, and vice versa.

## Mode transitions

### Initial or sole remaining batch to aggregate

When a replenishment fills, entry completion already resets the persisted
take-profit tier, peak, and target. On the next observation the side derives a
new aggregate from the now-current rolling base and newest tail. The old
single-batch peak is deliberately discarded because the monitored cost basis
has changed.

### Aggregate to one remaining batch

When an aggregate exit leaves exactly one batch, that batch becomes the sole
standalone position. Its tracker starts fresh at the completed exit's exact
average fill price and time, using that batch's own average price. Historical
peaks from the removed aggregate are ignored. If the standalone batch is
already above a tier at handoff, it starts at the highest reached tier with the
handoff profit as its new peak; the handoff itself cannot immediately trigger
another exit because drawdown is zero.

### Single-batch exit to empty side

A proven full single-batch take-profit fill reduces that batch to zero,
clears the take-profit and replenishment trackers, clears fractional
rolling-base entitlement carry, and resets the side cursor. In cycle mode the
side stays runnable and opens a new initial order on a later worker step. In
single mode the side becomes complete. The other side is untouched.

## Existing live position on deployment

The system does not invent or reconstruct market peaks from before deployment.
After the upgraded worker resumes, its first fresh market observation advances
the current single-batch tracker from the persisted inactive state. If the
current profit already reaches a tier, that observation becomes the initial
peak and the trailing order is placed below it for a long or above it for a
short. No order is triggered merely because an unknown historical peak may
have existed.

For the current SOXL long batch, the relevant durable entry is 8 contracts at
131.35. The exact live price at deployment is not part of this specification;
it must be read again during the deployment safety check.

## Notification and reporting semantics

A take-profit order on layer 0 is presented as `首仓止盈`; a take-profit order
on a replenishment tail remains `聚合止盈`. Both count toward the strategy's
realized take-profit statistics only after a proven Gate fill. Position audit
continues to record only the resulting real position change.

## Failure and recovery behavior

- The decision engine may authorize only one take-profit order per side.
- A single-batch exit must match the sole remaining batch and its full
  remaining quantity at allocation time.
- An aggregate exit must continue to match distinct base and tail batches and
  the executable rolling-base entitlement.
- Unknown, partial, stale, mismatched, or unproven Gate outcomes remain
  fail-closed and cannot mutate the batch ledger.
- Allocation and cycle reset are idempotent; worker restart cannot close the
  same batch twice or reopen twice from one fill.
- SOXL ledger-versus-Gate checks remain strict. Other account positions,
  including the user's BTC position, remain outside strategy scope and are not
  touched.

## Verification

Tests must prove:

1. One long batch activates and trails at each configured tier using its own
   average price.
2. One short batch mirrors the long calculation.
3. Before tier 1, no take-profit order is created.
4. The single-batch exit quantity is the complete remaining batch and is not
   affected by rolling-base entitlement carry.
5. A replenishment fill discards the standalone peak and switches to the
   existing tail-plus-base-share aggregate calculation.
6. A fully proven single-batch fill allocates once, empties the side, clears
   trackers and carry, and is replay-idempotent.
7. Cycle mode reopens only that side; single mode marks it complete.
8. An aggregate handoff to one batch starts a fresh standalone tracker at the
   prior exit fill rather than carrying the removed aggregate peak.
9. Automatic price-triggered and recovered ordinary take-profit fills preserve
   the same evidence checks.
10. Notifications distinguish `首仓止盈` from `聚合止盈`.
11. Existing aggregate allocation, sequential handoff, Gate reconciliation,
    position audit, statistics, and live authority tests remain green.

Deployment requires a fresh full backend regression, an online SQLite backup,
a stopped-worker Gate/local SOXL position and open-order match, a monitored
worker restart, and a post-deployment check of the newly derived long-side
tracker/order. Deployment must not manually trigger or backdate a take-profit.
