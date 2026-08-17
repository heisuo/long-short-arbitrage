# Sequential Tail Aggregate Take-Profit Design

## Decision

Each long or short side tracks exactly one aggregate take-profit at a time: the newest remaining replenishment batch (the current tail) plus the rolling-base share. Older replenishment batches do not keep shadow take-profit trackers, historical peaks, or live exchange exit orders.

When the current tail aggregate closes, the next-newest remaining batch becomes the new tail. Its take-profit lifecycle starts at the completed exit's fill price and time. Any favorable excursion or peak that this new aggregate experienced before that handoff is deliberately ignored.

## Aggregate identity and profit rate

For the currently tracked aggregate:

- the rolling base is the oldest batch with positive remaining quantity;
- the tail is the newest distinct batch with positive remaining quantity;
- the conceptual base share is 10% of the rolling base's original quantity, capped by its remaining quantity;
- the aggregate entry price is the exact quantity-weighted price of the full remaining tail and that conceptual base share;
- fractional conceptual quantities are retained exactly for price and profit calculations;
- exchange-size rounding is applied only when constructing the reduce-only exit quantity, using the existing accumulated base entitlement carry.

For tail quantity `q_t`, tail price `p_t`, conceptual base quantity `q_b`, and base price `p_b`:

```text
aggregate_price = (q_t * p_t + q_b * p_b) / (q_t + q_b)

long_profit_rate  = (market_price - aggregate_price) / aggregate_price * 100
short_profit_rate = (aggregate_price - market_price) / aggregate_price * 100
```

The four activation tiers and their trailing drawdowns are applied to this unleveraged aggregate price-return percentage. They must never use the tail-only price, the exchange's whole-side average entry, margin ROE, or leverage-multiplied return.

The frozen tier table remains:

| Tier | Activation profit | Drawdown from peak profit |
| --- | ---: | ---: |
| 1 | 1.5% | 15% |
| 2 | 2.2% | 10% |
| 3 | 3.5% | 10% |
| 4 | 4.0% | 10% |

For example, a 2.2% peak in tier 2 produces a profit-rate trigger of `2.2% * (1 - 10%) = 1.98%`.

## Sequential tracker lifecycle

Only the current aggregate identity owns the side's persisted take-profit tracker and the single allowed reduce-only take-profit order.

1. While the aggregate identity is unchanged, update its tier, peak profit rate, trailing trigger, and exchange trigger order normally.
2. A take-profit fill must be fully proven and allocated idempotently to the current tail and the executable rolling-base entitlement.
3. In the same durable transition, find the newest and oldest batches that still have positive remaining quantity.
4. If fewer than two active batches remain, remove the take-profit tracker and order. Rebuild the replenishment cursor from the sole remaining batch.
5. If at least two active batches remain, create a new aggregate identity from the new tail and current rolling base. Discard the previous aggregate's peak and tier completely.
6. Evaluate the new aggregate at the completed prior exit's exact average fill price and occurrence time.
7. If that profit rate is below tier 1, start an inactive tracker and wait for a future favorable move.
8. If it already reaches one or more tiers, select the highest reached tier and set the new peak to that current profit rate. Start trailing from this point only.
9. The handoff itself cannot immediately close the new aggregate: at the starting observation, current profit equals the new peak and drawdown is zero. A later market observation must produce the configured drawdown before another exit can trigger.

This means a next-tail aggregate that was historically at 4% profit but is at 2.3% when the prior tail closes starts fresh at 2.3%, in tier 2. Its old 4% peak and the drawdown from that old peak have no effect.

## Replenishment cursor after an exit

Every completed aggregate exit must rebuild replenishment state from the newest remaining batch in the same idempotent transaction:

```text
last_fill_price = newest_remaining_batch.average_price
next_layer      = newest_remaining_batch.layer_no + 1
armed           = false
extremum_price  = null
replenishment_target_price = null
```

This closes the production defect where a removed tail at 134.78 remained the short-side replenishment baseline even though the only remaining batch was the base at 130.64.

If the rolling base is exhausted, the oldest remaining replenishment batch becomes the new rolling base before the new tail aggregate is calculated, matching the existing rolling-base rule.

## Execution and rounding

The monitoring calculation and executable quantity have separate responsibilities:

- monitoring uses the exact conceptual 10% base share so the tail's profit must cover its assigned share of rolling-base PnL;
- execution adds that 10% entitlement to the persisted carry only after a completed aggregate exit;
- only whole exchange size steps are added to the reduce-only order;
- unexecutable fractional entitlement remains in carry for a later aggregate exit;
- one completed aggregate earns exactly one 10% entitlement; retries and replay cannot earn it twice.

There is never more than one take-profit write stream per side. No concurrent older-tail orders are permitted.

## Recovery and failure behavior

- The aggregate identity, tracker handoff, batch allocation, base carry, and replenishment cursor rebuild must commit atomically with one idempotency receipt.
- A partial fill, unknown Gate outcome, unproven child order, mismatched quantity, or stale aggregate identity must stop the transition and preserve reconciliation evidence.
- Restart recovery must reproduce the same current aggregate and fresh handoff tracker without consulting discarded historical market peaks.
- Manual ordinary take-profit and automatic price-triggered take-profit fills must use the same state transition.
- Non-strategy contracts remain ignored and untouched; SOXL position-versus-ledger checks remain strict.

## Verification

Tests must prove:

1. With base, tail 1, and tail 2 active, only tail 2 owns a tracker and exchange take-profit order.
2. Historical profit peaks for tail 1 are not recorded while tail 2 remains current.
3. After tail 2 closes, tail 1 starts at tail 2's exact exit fill price, not an earlier market peak or a later poll price.
4. If tail 1 is already above an activation tier at handoff, it starts in the highest reached tier with peak equal to the handoff profit rate and does not exit immediately.
5. A later qualifying drawdown exits tail 1; a non-qualifying drawdown does not.
6. If tail 1 is below tier 1 at handoff, it waits for a new favorable move.
7. Integer-contract carry remains exact across repeated exits and idempotent replay.
8. Closing a tail atomically rewinds `last_fill_price`, `next_layer`, and replenishment trackers to the newest remaining batch.
9. Exhausting the rolling base promotes the next oldest batch and rebuilds the aggregate identity safely.
10. Ordinary manual and automatic price-triggered exits produce identical ledger and tracker state.
11. Existing Gate identity, reduce-only, position-audit, and live authority tests remain green.

Deployment requires a database backup, a read-only Gate/local position and open-order match, full backend regression, container health checks, and a monitored worker restart. No missed historical take-profit is retroactively executed during deployment.
