# Task 7 report: Versioned Rust strategy engine and order candidates

## Outcome

- Added a strict, secret-free Rust mirror of the Task 4 `StateSnapshot`, including persisted cross-symbol selection seeds and composite aggregate dependencies.
- Added atomic snapshot installation, strictly contiguous config/state/position version transitions, full-snapshot-only gap recovery, and fail-closed generation/candidate/intent checks.
- Added globally ordered BBO advancement, path-dependent replenishment and trailing take-profit state, affected-only aggregate evaluation, deterministic trigger/candidate identities, and conflict fences through dispatch/fill resolution.
- Added direct, same-symbol, and cross-symbol candidate generation using the Task 5/6 checked domain functions. Cross-symbol target quantity and batch evidence are recomputed from the executable-price real loss layer and allocated through the active virtual ledger.
- No Python production source, live service, database, container, or order state was changed.

## TDD evidence

### RED

The following failures were observed in the isolated Rust 1.89 builder before their implementations:

- `engine_sequence` / `engine_versions` initially failed to compile because `market_engine::engine` and `market_engine::state` did not exist.
- A typed protocol regression accepted a nested `api_key` in `state_snapshot` instead of rejecting the frame.
- The first cross-symbol test reported persisted layer `1` instead of executable-price layer `2`.
- A full terminal fill left the closed cycle able to emit another candidate.
- A snapshot with a missing run tracker installed successfully instead of failing atomically.
- The two legs of one aggregate trigger received different `trigger_identity` values.
- A target leg retained its persisted quantity `50` after the real loss layer changed; the expected Task 6 dynamic quantity was `25`.

Representative commands:

```text
cargo test --test engine_sequence --test engine_versions
cargo test --test engine_versions snapshot_rejects_incomplete_or_invalid_run_tracker_state_atomically
cargo test --test engine_sequence cross_symbol_trigger_emits_both_legs_with_complete_fixed_evidence
```

### GREEN

Final verification used the repository-relative sibling Python golden fixture and an isolated server `/tmp` copy:

```text
rustup component add rustfmt clippy
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

All commands exited `0`. The final Rust test run passed 60 tests:

- 9 cross-symbol/dependency tests
- 2 Python/Rust domain golden tests
- 9 engine sequence tests
- 9 engine version/lifecycle tests
- 6 Fixed18 tests
- 12 Gate tests
- 9 micro-batch tests
- 4 protocol tests

`git diff --check` also exited `0`.

## Coverage

- Strict snapshot schema: exact top-level/nested fields, `deny_unknown_fields`, canonical `Fixed18`, bounded enums/integers, deterministic ordering, complete run/cycle tracker and position coverage, relationship validation, and no credential fields.
- Atomicity and versions: rejected snapshot leaves prior state installed; config and fill updates accept only the exact next versions; rollback, gaps, stale generation, unknown candidates, and wrong intents fail closed; only a full snapshot clears the gap latch.
- Ordered paths: peak then retrace fires while retrace then peak does not; interleaved contracts advance by the single global `receive_sequence`; exact duplicate quotes do not reevaluate.
- Candidate lifecycle: same conflict stays frozen from candidate through prepared/submitted/unknown until a definitive rejection/failure or matching fill; unrelated cycles can still emit independently; completed fill state replaces cycles, trackers, and batches before releasing its fence.
- Stop behavior: stopped flat symbols cannot open, while stopped symbols with positions remain exit-only.
- Dependency routing: only the changed contract and the reverse-indexed composite `{kind, id}` aggregate identities are evaluated.
- Identity: trigger identity binds generation, group/config/state versions, all conflict position versions, aggregate version, first qualifying receive sequence, purpose, layer, and conflict scope. Multi-leg aggregate candidates share that trigger and retain distinct candidate IDs. Restarting from the same snapshot and quote sequence reproduces the same IDs.
- Cross-symbol behavior: persisted `selection_seed` is passed as the exact sorted index without modulo; current executable BBO recomputes the maximum floating-loss layer, share, source fixed-fill notional, target raw/rounded quantity, combined PnL, active allocation batch IDs, and complete calculation evidence. A same-contract selection falls back to normal same-symbol/cross-direction handling and creates no cross-symbol evidence.

## Approved BBO-only adapter decision

Gate `futures.book_ticker` supplies bid/ask but no trustworthy `last` for this engine. The adapter therefore uses the operation-specific executable reference and does not invent a last price:

- long open buy: ask
- short open sell: bid
- long close sell: bid
- short close buy: ask

All four paths are explicit in `engine_sequence`. Python mode was not changed.

## Assumptions and handoff notes

- Task 4 builder output remains the source of truth for complete run/cycle trackers, positions, pending locks, aggregate records, and target selections. Rust validates the installed representation before mutation.
- A fill update carrying full position/cycle/tracker/batch state can immediately release its candidate fence after atomic installation. A version-only terminal update retains a durable scope lock, requiring a later authoritative full snapshot before that scope can generate again.
- Aggregate state machines are evaluated only when their persisted composite dependency contains the changed contract. Cross-symbol plans also require both source and target BBOs before evaluation.
- The server was used only as an ephemeral Rust 1.89 builder under `/tmp/rust-market-engine-task7-red.kD5zpf`; no live paths or production containers were mounted or modified. The verified 593 MiB temporary tree was removed afterward.

## Files changed

- `market-engine/src/engine.rs`
- `market-engine/src/state.rs`
- `market-engine/src/protocol.rs`
- `market-engine/src/lib.rs`
- `market-engine/tests/engine_sequence.rs`
- `market-engine/tests/engine_versions.rs`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`

## Review fix round 1 (2026-08-29)

### Outcome

- Same-symbol aggregate quantities now use only unapplied allocation inventory. Direct exits, same-symbol aggregates, cross-symbol aggregates, pending reduce orders, and durable quantity locks share bidirectional cycle/batch conflict scopes, so overlapping inventory cannot be submitted twice while unrelated work remains eligible.
- Any aggregate-leg fill or terminal dispatch failure now freezes the complete trigger scope and latches `resnapshot_required`. Only an authoritative full snapshot advancing the aggregate, legs, allocations, locks, and involved positions can recover the engine.
- Active aggregate dependencies must be complete and exact: one matching `{kind, id}` record with the current aggregate version and the precise source/target contract set. Missing, extra, duplicate, or stale dependencies reject atomically.
- Cross-symbol target selection now reevaluates Task 6 selection against fresh local BBO receipts, retains the exact persisted seed for an unchanged tie, deterministically derives and retains an in-range seed for a new tie, and restarts PnL tracking on retarget. A same-contract target falls through to normal same-symbol handling without cross-symbol evidence.
- Configuration replacement removes quotes and trackers for removed contracts; re-adding a contract requires a newly received BBO. Every cross-symbol quote consumed must have local receive age at most 200 ms; exchange timestamps are never used as a local freshness clock.
- Dispatch transitions now require exact candidate/intent identity after preparation. Rejection is accepted only before POST; submitted/unknown work and all aggregate terminal outcomes remain frozen for reconciliation.
- Opening, replenishment, and rolling-base refill require normal running controls and respect `max_layers`; pause, `stop_adds`, and critical risk controls block new exposure while reduce-only exits continue.
- Direct fill replacement validates every nested run/cycle/tracker/position version as exact unchanged or contiguous `+1`, validates purpose-specific batch transitions, and recomputes the authoritative position quantity and weighted average from the active batch ledger before committing atomically.
- Internal `Fixed18` serde accepts only canonical exactly-18-decimal strings. The external Gate BBO adapter keeps a separate permissive decimal parser. `state_snapshot` payload generation/group identity must match its frame headers.
- Batch processing is transactional across quotes, trackers, sequences, selections, pending candidates, fences, and recovery latches.

### RED

Focused regression tests first demonstrated that the previous engine:

- accepted noncanonical `Fixed18` wire strings and mismatched snapshot frame identities;
- installed a snapshot with an omitted active aggregate dependency;
- emitted replenishment under stopped controls and beyond `max_layers`, but emitted no rolling-base refill;
- released a submitted candidate after a delayed rejection;
- retained partial batch mutations when a later event in the same batch failed;
- could reuse applied same-symbol inventory and could release one aggregate leg independently;
- retained stale quotes across remove/re-add and did not enforce local peer-quote age;
- accepted incomplete nested fill transitions and ledger-inconsistent positions.

### GREEN

Final verification ran in an isolated `/tmp/rust-task7-fix1-final2` copy using the official Rust 1.89 container:

```text
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features --no-fail-fast
git diff --check
```

All commands exited `0`. The full run passed 71 tests:

- 9 cross-symbol/dependency tests
- 2 Python/Rust domain golden tests
- 15 engine sequence/control/aggregate tests
- 13 engine version/lifecycle tests
- 6 Fixed18 tests
- 12 Gate tests
- 9 micro-batch tests
- 5 protocol tests

### Assumptions and handoff notes

- Task 4 `VirtualBatchSnapshot` has no independent version field. Fill validation therefore enforces immutable batch identity/purpose, purpose-specific quantity and price transitions, contiguous owning-state versions, and exact reconstructed position ledger equality rather than inventing a batch version.
- The approved BBO-only operation prices remain unchanged: buy uses ask and sell uses bid. No synthetic last price was added.
- Ordinary direct fills require complete validated nested replacement before their fence can release. Ordinary aggregate leg fills cannot safely express aggregate allocation/lock reconciliation and therefore always require a later full snapshot.
- No Python production code, live service, live configuration, or production data was changed.

### Files changed in review fix round 1

- `market-engine/src/engine.rs`
- `market-engine/src/state.rs`
- `market-engine/src/fixed.rs`
- `market-engine/src/gate.rs`
- `market-engine/src/protocol.rs`
- `market-engine/tests/domain_golden.rs`
- `market-engine/tests/engine_sequence.rs`
- `market-engine/tests/engine_versions.rs`
- `market-engine/tests/protocol.rs`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`

## Review fix round 2 (2026-08-29)

### Outcome

- Conflict scopes are now bidirectional across add/order and reduce/inventory work on the same cycle, including batch-specific inventory. Pending or unknown work blocks the opposite operation on the same cycle without blocking unrelated cycles.
- A failed multi-event batch rolls back quotes, trackers, candidates, and fences, but commits a fail-closed structured resnapshot request to the live engine for sequence rollback, unknown contract, invalid BBO/domain, candidate conflict, or version fault. Configuration/fill version-counter overflow follows the same path.
- Aggregate recovery is keyed by the exact composite `{kind, id}` root and its baseline version/status. A valid full snapshot can recover from no-fill failure when that exact root advances or disappears, and from an asymmetric fill when only the filled leg/allocation/lock/position advances. Unchanged peer resources are accepted; active remaining locks are reinstalled.
- Cross-symbol allocations now require exact group, leg, role, cycle, and batch ownership. Allocation keys are unique, per-leg allocation sums equal filled quantity, unapplied quantity cannot exceed authoritative active inventory, and quantity locks exactly match their leg plan/fill state. `error` legs and locks remain durable unresolved fences across restart.
- Dynamic retarget and same-contract fallback no longer emit orders from an in-memory target. They latch one bounded typed `ResnapshotRequest`, freeze the overlapping source/old/new cycles, and require a matching authoritative full snapshot before PnL tracking restarts. The request contains exact config/state/root/selection/reference/position baselines, source and target identities, digest, exact sorted-index seed, real layer, complete sizing/formula fingerprint, and local quote sequence/time.
- A genuinely new tie receives a deterministic in-range exact sorted index without modulo reduction. An unchanged authoritative tie retains its persisted exact index.
- The cross-symbol runtime fingerprint covers target identity/side, real loss layer, selection seed/digest/share, source quantity/multiplier/fill price/notional, target reference quantity/price/multiplier, and raw/rounded target quantity. Any difference, including a same-target layer change, resets the tracker and requests persistence before another order.
- Rust and Python protocol mirrors now carry the strict typed resnapshot payload. Python can encode/decode the request directly for Task 8 without recomputing strategy state; header generation/group identity remains bound to the payload.
- Candidate quote timestamps use the local `BboEvent.received_at` clock. Removed-contract quotes are pruned, re-added contracts need a new BBO, and every cross-symbol peer quote must be no more than 200 ms old on that local clock.

### RED

Focused tests first demonstrated the remaining defects:

- a later batch error rolled back data but did not leave the live engine latched;
- pending add and reduce work on the same cycle did not fence each other;
- no-fill aggregate recovery incorrectly required every leg/allocation/lock/position version to advance;
- cross-symbol source allocations could point at a target batch, and duplicate allocations could exceed the leg plan;
- `error` legs/locks did not survive restart as durable unresolved inventory;
- dynamic retarget and same-contract fallback could act on an unpersisted in-memory target;
- a typed Python `resnapshot_required` frame had no encoding factory;
- config and position version-counter overflow returned `VersionGap` without committing the fail-closed request.

Representative RED commands:

```text
cargo test --test engine_versions a_late_batch_error_rolls_back_data_but_commits_the_fail_closed_latch
cargo test --test engine_sequence unresolved_add_and_reduce_locks_fence_each_other_on_the_same_cycle_only
cargo test --test engine_sequence cross_symbol_trigger_rejects_stale_peer_and_retargets_to_unique_sol_with_complete_evidence
cargo test --test engine_versions exhausted_config_and_position_version_counters_latch_resnapshot
PYTHONPATH=. pytest -q tests/test_market_engine_protocol.py
```

### GREEN and coverage

The final suite covers:

- path ordering, interleaved global receive sequences, duplicate quotes, and transactional failure latches;
- candidate freeze, unrelated-cycle concurrency, delayed rejection after submit, full dispatch/fill lifecycle, and exact intent identity;
- stopped/paused/critical/`stop_adds` controls, max layer, rolling-base refill, and safe reduce-only exits;
- partial same-symbol allocations, no simultaneous normal/aggregate inventory use, one aggregate leg fill followed by peer failure, no-fill recovery, and durable error locks;
- exact active dependency coverage, composite kind/id routing, source/target allocation ownership, and partial aggregate recovery;
- stale generation, version gaps/rollback/overflow, nested fill versions, ledger mismatch, and atomic snapshot rejection;
- remove/re-add quote invalidation, stale peer rejection, deterministic retarget/fallback requests, same-target fingerprint change, exact tie index, restart identity, local candidate timestamps, and complete cross-symbol evidence;
- strict canonical Fixed18 and typed Rust/Python resnapshot protocol validation.

Final verification used the isolated server copy at `/tmp/rust-task7-fix2` and the official Rust 1.89 / Python 3.13 containers:

```text
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features --no-fail-fast
PYTHONPATH=. pytest -q tests/test_market_engine_protocol.py
git diff --check
```

All commands exited `0`. Rust passed 76 tests (9 cross-symbol, 2 domain golden, 17 engine sequence, 15 engine version/lifecycle, 6 Fixed18, 12 Gate, 9 micro-batch, and 6 protocol); the focused Python protocol suite passed 11 tests.

### Assumptions and handoff notes

- The active snapshot collections contain only nonterminal aggregate roots; therefore an authoritative terminal aggregate is represented by absence of that exact composite root. A root version advance represents continued/replanned work.
- A cross-symbol transition request is intentionally bounded to one pending request per engine. It blocks only its overlapping aggregate/cycles; unrelated direct or aggregate work remains eligible.
- Aggregate `FillUpdate` cannot express aggregate leg/allocation/quantity-lock reconciliation. It therefore only latches recovery; the following full snapshot is the authoritative state transition.
- The remaining quantity of every aggregate leg is `planned - filled/applied`; an already filled source leg is never resubmitted after asymmetric recovery.
- Python trading mode, live services, databases, containers, orders, and configuration were not changed. The only Python production edit is the strict IPC protocol mirror/factory needed by Task 8.

### Files changed in review fix round 2

- `market-engine/src/engine.rs`
- `market-engine/src/protocol.rs`
- `market-engine/src/state.rs`
- `market-engine/tests/engine_sequence.rs`
- `market-engine/tests/engine_versions.rs`
- `market-engine/tests/protocol.rs`
- `backend/app/services/market_engine_protocol.py`
- `backend/tests/test_market_engine_protocol.py`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`

## Review fix round 3 (2026-08-29)

### Outcome

- Aggregate reconciliation now distinguishes a pre-POST no-fill rejection from an observed fill. No-fill recovery accepts an internally valid snapshot only after the exact composite root advances or disappears. Observed-fill recovery additionally binds the exact candidate, leg, and position; records the committed top/position versions and validated post-fill nested aggregate state; and requires the affected leg, allocation/lock consumption, and position proof before clearing the fence. A root-only snapshot cannot clear an observed asymmetric fill.
- Cross-symbol target selection now persists the complete canonical sorted tie material (`CONTRACT:side|...`) in addition to the SHA-256 digest and exact sorted index. Python and Rust both reject unsorted, duplicate, malformed, digest-mismatched, out-of-range, or selected-identity-mismatched material. A `BTC_USDT:long|SOL_USDT:long` selection at index `1` survives snapshot reinstall exactly.
- Alembic revision `20260829_21` adds nullable legacy storage for `candidate_material`. The coordinator deliberately treats legacy `NULL` as repair-required, recomputes through the shared selection helper, and publishes a new version before the strict Rust snapshot builder can emit the row.
- `BboEvent.received_at` and `OrderCandidate.quote_received_at` are Unix epoch milliseconds. The engine rejects zero or globally decreasing receive epochs, compares peer freshness on that shared receive clock, and never substitutes exchange time.
- Every unapplied same-symbol allocation installs a durable batch reservation for its full lifetime. Cross-symbol lock requirements are status-exact (`tracking`: none; `prepared`/`submitting`/`draining`: one source plus one target), source backing batches are unique, and exact batch reservations plus broad cycle reservations plus pending reduce orders are globally checked against authoritative remaining inventory.
- Retarget requests are deferred while any source/old-target/new-target cycle or backing batch overlaps pending work or durable reservations. The reverse routing index contains the source and every target-eligible contract, so a quote received only for a newly unique target (including SOL) immediately reevaluates selection without first receiving a source/old-target quote.
- A cross-symbol transition request carries the full canonical candidate material and all version, identity, sizing, formula, layer, quote sequence, and receive-time evidence required for Python persistence without strategy recomputation. Its exact index remains bounded by the Python database-safe maximum.
- Any invalid decimal, overflow, snapshot relation, or version fault while validating an authoritative fill leaves installed data and fences unchanged and commits the fail-closed resnapshot latch.

### RED

The round began with focused regressions that exposed the remaining gaps:

- an observed partial aggregate fill could be cleared by a root-only version advance;
- a target tie could not be reconstructed from digest and index alone after restart;
- local elapsed/instant-style timestamps were not a cross-process freshness contract;
- a same-symbol allocation did not reserve its backing batch before the aggregate trigger;
- a quote for a newly unique SOL target was absent from reverse dependency routing;
- prepared cross-symbol state could omit one lock, and multiple roots could reserve the same backing inventory;
- the migration head assertions still ended at revision `20260828_20` after adding revision 21;
- strict Clippy identified one non-idiomatic error propagation branch after the recovery implementation.

### GREEN and coverage

Final verification used only isolated `/tmp/rust-task7-fix3` and `/tmp/rust-task7-backend` test copies on the server. No live application path, service, database, configuration, or order flow was touched.

```text
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
PYTHONPATH=. pytest -q \
  tests/test_group_aggregation.py \
  tests/test_group_aggregation_repository.py \
  tests/test_group_cross_symbol_coordinator.py \
  tests/test_market_engine_snapshot.py \
  tests/test_market_engine_protocol.py \
  tests/test_execution_migrations.py
git diff --check
```

All Rust commands exited `0`; the full Rust run passed 77 tests (9 cross-symbol, 2 domain golden, 17 engine sequence, 16 engine version/lifecycle, 6 Fixed18, 12 Gate, 9 micro-batch, and 6 protocol). The six focused Python files passed all 263 tests. The first combined Python run produced 257 passes and six failures: five stale revision-20 head assertions and one isolated-mount README lookup. After updating the assertions, the five affected head tests plus the revision-21 repair regression passed 6/6; the documentation test passed separately with the repository README mounted, accounting for the same 263 unique tests.

Coverage added in this round includes stale-root versus true asymmetric partial-fill recovery, canonical material validation and seed-1 restart, coordinator legacy repair, epoch-clock rollback, SOL-only retarget routing, fill-versus-transition race deferral, same-allocation durable reservation, missing/partial prepared locks, shared backing rejection, and fill-fault latching.

### Assumptions and handoff notes

- `candidate_material` is nullable only at the storage/migration boundary so legacy rows can be upgraded safely. The coordinator must repair such a row before Task 4's strict snapshot builder will serialize it; Rust never installs an empty or legacy material value.
- A later authoritative snapshot may contain state beyond the immediately observed fill, so recovery compares the proven affected nested quantities/versions as lower bounds while still requiring the exact composite kind/id, an advanced root, and the committed position/state versions.
- Active cross-symbol roots use status-specific locks exactly as modeled. Terminal roots are absent from the active snapshot; unresolved `error` locks remain durable and continue to fence inventory.
- Python strategy execution behavior was not switched or deployed. The Python changes are persistence, migration, shared selection validation, snapshot construction, and IPC schema support required for the Rust transition handoff.

### Files changed in review fix round 3

- `backend/alembic/versions/20260829_21_target_selection_material.py`
- `backend/app/core/schema_compat.py`
- `backend/app/domain/execution/group_aggregation.py`
- `backend/app/domain/execution/types.py`
- `backend/app/models.py`
- `backend/app/services/group_aggregation_repository.py`
- `backend/app/services/group_cross_symbol_coordinator.py`
- `backend/app/services/market_engine_protocol.py`
- `backend/app/services/market_engine_snapshot.py`
- `backend/tests/cross_symbol_fixtures.py`
- `backend/tests/test_execution_migrations.py`
- `backend/tests/test_group_aggregation.py`
- `backend/tests/test_group_aggregation_repository.py`
- `backend/tests/test_group_cross_symbol_coordinator.py`
- `backend/tests/test_market_engine_protocol.py`
- `backend/tests/test_market_engine_snapshot.py`
- `market-engine/src/domain/cross_symbol.rs`
- `market-engine/src/engine.rs`
- `market-engine/src/gate.rs`
- `market-engine/src/market.rs`
- `market-engine/src/protocol.rs`
- `market-engine/src/state.rs`
- `market-engine/tests/cross_symbol_golden.rs`
- `market-engine/tests/engine_sequence.rs`
- `market-engine/tests/engine_versions.rs`
- `market-engine/tests/gate.rs`
- `market-engine/tests/micro_batch.rs`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`

## Review fix round 4 (2026-08-29)

### Outcome

- Pending order snapshots now carry an optional strict aggregate owner: composite kind/id plus exact same-symbol role or cross-symbol leg role. Same-symbol ownership comes from the durable managed-order relation; cross-symbol ownership is resolved only by one exact attempt-tag match against a persisted leg. Rust validates the owner against run, cycle, contract, side, purpose, role, tag, and active aggregate state.
- Aggregate-owned pending orders fence their aggregate and inventory cycle but do not reserve quantity a second time. The aggregate allocation or quantity lock remains the sole capacity reservation; unrelated direct pending orders remain independent reservations.
- Every generated aggregate candidate retains an exact immutable binding to its composite aggregate, role, cycle, inventory side, allocation IDs, and cross-symbol leg ID. A fill that advances the opposite same-symbol role or a different cross-symbol leg is rejected and latches resnapshot recovery.
- Aggregate `FillUpdate` now requires a typed transition proof with the old root version, active/terminal outcome, exact role, cycle/position versions, and actual fill quantity. An aggregate fill always becomes an observed-fill recovery, even when terminal aggregate collections are empty.
- A terminal aggregate tombstone removes only the exact composite root and its children, dependency, locks, and owned pending orders in the staged fill state. Recovery still requires a full authoritative snapshot proving that exact root absent, all owned children/orders absent, and the affected cycle/position ledger at the committed version and quantity. A root-only snapshot cannot clear the fence.
- A submitted or unknown aggregate candidate can receive only the explicit `ReconciledNoFill` outcome with its exact intent. This outcome never releases directly; it latches a candidate-bound recovery that requires an advanced/replanned or removed exact root and terminal/absent owned order state in a full snapshot. Missing identity or a generic delayed rejection leaves the existing fence intact.
- Legacy target selections whose canonical candidate material is still `NULL` are repaired before the no-eligible-target return. When current loss cannot safely reconstruct the former tie, the coordinator persists a safe singleton selected identity, SHA-256 digest, and seed zero with a version bump; later eligible selection remains free to reselect normally.

### RED

The round-4 tests were written first and failed on the absent protocol and lifecycle types:

```text
cargo test --test engine_sequence --no-run
```

The compiler reported missing `AggregateFillTransitionProof`, `AggregateOrderOwnerSnapshot`, `PendingOrderLockSnapshot.aggregate_owner`, `FillUpdate.aggregate_transition`, and `DispatchOutcome::ReconciledNoFill`. Focused Python tests then showed two behavioral failures: a revision-19/20 legacy row with no current loss retained `candidate_material = NULL`, and a cross-symbol pending order had no aggregate owner.

### GREEN and coverage

Coverage added in this round includes:

- same- and cross-symbol aggregate-owned pending orders installed at exact inventory capacity, proving fencing without double reservation;
- one aggregate leg filled while its peer remains unresolved, plus terminal final-fill/root-disappearance recovery with empty aggregate replacement collections;
- exact same-symbol initiator/opposite binding and rejection of an opposite-role-only allocation delta;
- submitted aggregate reconciliation with a missing intent, an unchanged snapshot, and a valid root replan;
- legacy selection repair both with a reconstructable loss tie and with no current loss;
- strict cross-symbol pending-order ownership from the durable leg attempt tag.

Final Rust verification used the isolated server copy at `/tmp/rust-task7-round4`, the committed golden fixture mounted separately, and official Rust 1.89:

```text
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

All commands exited `0`. The full Rust run passed 81 tests: 9 cross-symbol golden, 2 domain golden, 21 engine sequence, 16 engine version/lifecycle, 6 Fixed18, 12 Gate, 9 micro-batch, and 6 protocol tests.

The focused backend migration/model/repository/coordinator/snapshot/protocol run passed 242 tests before one environment-only README lookup failed because the isolated backend directory had been mounted as the filesystem root. Re-running that documentation assertion with the repository README mounted passed 1/1, accounting for all 243 selected tests. The three new legacy/owner regressions passed 3/3 independently. `git diff --check` reported no whitespace errors.

### Assumptions and handoff notes

- Cross-symbol managed-order attempt tags are generated as the persisted leg tag followed by `-a<positive version>`; the snapshot matcher and Rust validator both require that exact positive, non-zero-padded numeric suffix and reject ambiguous matches.
- Aggregate quantity is reserved by allocations/quantity locks. An aggregate-owned pending order is execution ownership evidence and a durable fence, not a second inventory reservation.
- A terminal transition proof is authoritative for removing the exact aggregate's staged children, but it cannot clear execution by itself. Only a subsequent internally valid full snapshot matching the observed position/ledger proof clears the fail-closed latch.
- Python execution behavior and live services were not switched or deployed. This round changed only coordinator repair, snapshot/protocol construction, Rust state/strategy logic, and tests in the isolated worktree.

### Files changed in review fix round 4

- `backend/app/services/group_cross_symbol_coordinator.py`
- `backend/app/services/market_engine_protocol.py`
- `backend/app/services/market_engine_snapshot.py`
- `backend/tests/test_group_cross_symbol_coordinator.py`
- `backend/tests/test_market_engine_snapshot.py`
- `market-engine/src/engine.rs`
- `market-engine/src/protocol.rs`
- `market-engine/src/state.rs`
- `market-engine/tests/engine_sequence.rs`
- `market-engine/tests/engine_versions.rs`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`

## Review fix round 5 (2026-08-29)

### Outcome

- The first observed aggregate fill now captures one immutable recovery baseline for both roles. It binds the candidate/trigger set, role/cycle/side, planned and already-applied quantities, allocation IDs and authoritative batch order, cross leg ID/version, quantity-lock ID/version/quantity/consumption, position version/size/average, and the complete pre-fill snapshot ledger.
- Aggregate fill transition proofs are now exact typed Rust/Python structures. They carry pre/post cycle and position versions, pre/post position size and average, exact allocation and batch deltas, and, for cross-symbol fills, exact leg and quantity-lock deltas. The protocol rejects missing, duplicate, unbalanced, noncanonical, stale, or cross-role proof material.
- Active asymmetric recovery proves only the candidate-bound role changed by the committed quantity; the peer leg and ledger must remain unchanged. The full snapshot may then retain the unfilled peer's durable lock and candidate eligibility exactly as represented by that new snapshot.
- Terminal recovery is no longer tied only to the initially observed active outcome. A later authoritative terminal snapshot may clear the latch after the peer fills while the engine is fail-closed, but only when the exact composite root, children, dependency, locks, and owned orders are absent and both roles' entire remaining authorized ledgers were consumed.
- Terminal proof reconstructs every affected position quantity and half-even weighted average from the baseline virtual batches and exact authorized reductions. The same total position obtained by consuming a different batch is rejected. A tombstone with an incomplete peer is rejected even when the root is absent.
- Aggregate fill validation remains atomic: any forged role, allocation, lock, batch, cycle, position, or terminal proof leaves the installed snapshot and pending fence unchanged and latches resnapshot recovery.

### RED

The final regressions were written before the proof implementation. The focused `engine_sequence` run first produced two behavioral failures and then the intentionally wished protocol types failed compilation:

- an active source fill followed by a valid terminal snapshot for the peer returned `InvalidSnapshot` instead of recovering;
- a same-symbol fill with the correct total position delta but consumption from an unrelated batch returned `Ok(())`;
- Rust initially lacked `AggregateLegFillProof`, `AggregateAllocationFillProof`, `AggregateQuantityLockFillProof`, and `AggregateBatchFillProof`;
- terminal tombstone and strict cross-symbol proof regressions had no way to express the required peer/ledger evidence.

Coverage A-F now explicitly includes active-fill-to-terminal recovery, stale root-only rejection, wrong-batch rejection, incomplete-peer tombstone rejection, missing cross leg/lock/allocation proof rejection, and correct active partial recovery with the remaining role governed only by the installed authoritative snapshot.

### GREEN and verification

Final verification used the isolated `/tmp/rust-task7-round5`, `/tmp/backend`, and `/tmp/rust-task7-backend` copies. No live service, database, order, configuration, or deployment path was changed.

```text
cargo fmt
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
PYTHONPATH=. pytest -q tests/test_market_engine_protocol.py
git diff --check
```

All final commands exited `0`. Rust passed all 84 tests: 9 cross-symbol golden, 2 domain golden, 24 engine sequence/aggregate, 16 engine version/lifecycle, 6 Fixed18, 12 Gate, 9 micro-batch, and 6 protocol tests. The focused Python protocol suite passed 12/12 tests. Strict Clippy completed with warnings denied, and `git diff --check` reported no whitespace errors.

### Assumptions and handoff notes

- A full terminal snapshot is the authoritative tombstone because active snapshot collections contain only nonterminal aggregates. Its absence proof is accepted only together with exact two-role baseline-to-ledger consumption; root disappearance alone is insufficient.
- For a cross-symbol allocation not yet persisted at candidate creation, the candidate baseline binds its authoritative role, batch, planned quantity, and order. The committed transition supplies the new positive allocation ID for the observed role; a later terminal snapshot must still prove the peer's exact batch-ledger consumption even though terminal child rows are absent.
- Weighted-average verification uses checked `I256` arithmetic and the same half-even rule as `StateSnapshot` ledger validation. No float, saturation, modulo selection, or panic path was introduced.
- Python trading mode was not changed. The Python production edit is limited to the strict protocol dataclasses and validator needed for Task 10 to serialize committed aggregate transition rows without strategy recomputation.

### Files changed in review fix round 5

- `backend/app/services/market_engine_protocol.py`
- `backend/tests/test_market_engine_protocol.py`
- `market-engine/src/engine.rs`
- `market-engine/src/protocol.rs`
- `market-engine/tests/engine_sequence.rs`
- `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-7-report.md`
