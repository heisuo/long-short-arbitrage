# Layer-Decaying Aggregate Share Design

## Strategy rule

All replenishment layers use one base unit (`1B`). There is no replenishment martingale. When at least two batches remain, only the newest remaining tail is tracked and the aggregate is:

```text
base_share(N) = 0.50 / N
aggregate = complete current tail + rolling base × base_share(tail layer N)
```

Examples are layer 1 = 50%, layer 2 = 25%, layer 3 ≈ 16.6667%, layer 5 = 10%, layer 10 = 5%, layer 15 ≈ 3.3333%, layer 20 = 2.5%, layer 25 = 2%, and layer 30 ≈ 1.6667%.

The unrounded high-precision Decimal share is used for monitoring and entitlement accounting. Gate execution remains integer-contract sized: fractional base entitlement accumulates in the existing carry and is executed only when it reaches whole contracts. A sole remaining batch still uses whole-batch trailing take profit.

## Tail handoff

The current tail layer determines the share. After an aggregate exit, the newest remaining batch becomes the next tail; the new aggregate discards the prior peak and uses that batch's own layer number in the formula. If the rolling base is exhausted and promoted, the formula remains based on the current tail, not on the promoted base's layer.

## Configuration and UI

Backend defaults and validation require every configured replenishment `quantity_multiple` to equal 1. The web table renders the multiplier as fixed `1×` and adds a calculated aggregate-share column. Risk totals change from 105B replenishment to 30B; per-side maximum becomes 31B normally or 32B with opening double.

`StrategyConfig.first_order_share` remains a legacy stored compatibility field and is not used by the new fixed formula. No database migration is needed.

## Running-strategy transition

Existing batches and Gate positions are immutable. During controlled deployment, stop the worker, verify Gate/local equality, then atomically change all 30 strategy rule multipliers and the active run snapshot multipliers to `1`, increment the run version, and add a system audit record. Future replenishments use 1B. Existing larger historic batches remain at their actual quantities and participate as full tails when selected.

Any active take-profit or replenishment condition order whose desired quantity/trigger changes is replaced by the existing cancel-confirm-create protocol after restart. No historical extremum is synthesized.

## Safety

Engine monitoring, executable entitlement, repository fill allocation, handoff monitoring, preview, and live order authority must use the same shared layer formula. A stale or mismatched fill still fails closed. Deployment requires database/application backups, full tests, Gate/local reconciliation, multiple renewal-window observation, and no BTC operations.

