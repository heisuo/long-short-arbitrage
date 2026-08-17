# Cycle Entry Exact Fill Recovery Design

## Problem

After a side closes, cycle mode opens a new initial market IOC order. The durable Gate create response can already prove one terminal filled order, but `ExecutionActionExecutor` immediately invokes account-wide fill recovery. That recovery refuses any watermark gap greater than 24 hours. Because the live worker does not advance the account watermark continuously, an otherwise valid cycle entry can stop with `recover_fills:fill_snapshot_incomplete`. Account-wide recovery also spans unrelated manual fills in the same settlement account.

The incident order is local managed order 1102 / Gate order `350999296997290021`: Gate proves one 20-contract long fill at 151.5 while the local order is terminal-filled with zero ingested quantity. Gate is long 20 / short 60; the local ledger is long 0 / short 60, and the strategy is safely stopped.

## Selected design

For cycle-mode initial re-entry only, inject a known-order recovery callback into `ExecutionActionExecutor`. After the ordinary create coordinator returns a completed result with a durable managed-order ID, production calls that callback instead of account-wide recovery.

The live worker callback reloads the managed order and run, proves it is the requested ordinary `initial` order, requires terminal `filled`, a unique Gate order ID, and terminal quantity equal to requested quantity, then reuses the existing `_ingest_exact_fills` path. That path polls only the exact Gate order ID, validates each fill against its durable binding, requires the exact requested total, and records fills idempotently. The next normal completed-order pass creates the virtual batch and audit event.

Tests without the production callback retain the existing generic recovery behavior. Bootstrap dual-open and one-click emergency-close semantics are unchanged in this focused fix.

## Failure behavior

Missing managed-order identity, an unproven terminal state, conflicting order binding, incomplete/overfilled exact fills, or Gate query failure still raises and stops the worker. The fix never retries the create POST and never guesses by account-wide order lists.

## Recovery

Deploy while the strategy remains `error`. Stop the worker, back up the database/application, confirm Gate/local evidence and zero active orders, then restart the worker and request audited strategy recovery. The first completed-order pass must ingest order 1102 by its exact Gate ID, create one 20-contract long batch, and restore Gate/local equality before the engine creates any new condition order.

