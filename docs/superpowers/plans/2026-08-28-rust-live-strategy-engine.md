# Rust Live Strategy Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and deploy a Rust sidecar that receives dynamic Gate BBO subscriptions, processes globally ordered 100 ms market batches, owns all live strategy calculations, and sends versioned order candidates to the existing Python safety and execution control plane.

**Architecture:** A new `market-engine` Rust process owns the public `futures.book_ticker` WebSocket, exact fixed-point calculations, trigger state, cross-symbol dependencies, and candidate generation. Python remains authoritative for SQLite, recovery, private account events, idempotent order preparation, and Gate REST writes; the two processes exchange low-frequency, versioned frames over a Unix domain socket. Deployment progresses through deterministic replay, live shadow comparison, and explicit SOXL activation with fail-closed rollback.

**Tech Stack:** Rust 2024, Tokio, tokio-tungstenite, serde/serde_json, ethnum I256, Python 3.12, asyncio, SQLAlchemy, SQLite WAL, pytest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-08-28-rust-live-strategy-engine-design.md`

## Global Constraints

- Rust receives no API key, API secret, master key, private account stream, database mount, or Gate write permission.
- Rust subscribes only to `futures.book_ticker`; buys use ask and sells use bid.
- Public events are drained every 100 ms in the single WS connection's global receive order.
- Public event buffers are bounded and never overwrite an unprocessed price change; overflow fails closed.
- All protocol decimal fields are strings; all strategy math uses checked 18-place fixed-point values and at least I256 intermediates.
- Python does not re-run strategy math in Rust-active mode; it validates authority, versions, freshness, hard quantity bounds, and reduce-only safety.
- Private events remain strict FIFO in Python, and only committed fills advance Rust position state.
- Gate POST requests retain the existing database-first idempotent intent boundary.
- Rust or IPC failure closes the execution fence; there is no automatic live fallback to Python calculations.
- Candidate quote age is at most 200 ms when Python prepares an intent.
- Existing trading rules and Python-mode behavior remain unchanged.
- Deployment cannot promote beyond shadow while any differential, version, backlog, recovery, or health check fails.

---

### Task 1: Scaffold the Rust crate and checked Fixed18 arithmetic

**Files:**
- Create: `market-engine/Cargo.toml`
- Create: `market-engine/src/lib.rs`
- Create: `market-engine/src/fixed.rs`
- Create: `market-engine/tests/fixed.rs`
- Modify: `.gitignore`

**Interfaces:**
- Produces: `Fixed18::parse(&str) -> Result<Fixed18, FixedError>`.
- Produces: `Fixed18::{checked_add, checked_sub, checked_mul, checked_div, quantize}(...)`.
- Produces: canonical `Display` and serde string encoding used by every later protocol and strategy task.

- [ ] **Step 1: Add failing fixed-point parsing and arithmetic tests**

```rust
#[test]
fn fixed18_round_trips_and_uses_wide_multiplication() {
    let a = Fixed18::parse("100000000000.000000000000000001").unwrap();
    let b = Fixed18::parse("0.100000000000000000").unwrap();
    assert_eq!(a.checked_mul(b).unwrap().to_string(), "10000000000.000000000000000000");
}

#[test]
fn fixed18_rejects_excess_scale_and_overflow() {
    assert!(Fixed18::parse("1.0000000000000000001").is_err());
    assert!(Fixed18::parse("999999999999999999999999999999999999999").is_err());
}
```

- [ ] **Step 2: Run the focused test and confirm the crate or type is missing**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test fixed`

Expected: FAIL because `Cargo.toml` or `Fixed18` does not exist.

- [ ] **Step 3: Create the crate and implement checked fixed-point operations**

```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Fixed18(i128);

impl Fixed18 {
    pub const SCALE: i128 = 1_000_000_000_000_000_000;
    pub fn parse(raw: &str) -> Result<Self, FixedError> {
        let (negative, unsigned) = match raw.strip_prefix('-') {
            Some(value) => (true, value),
            None => (false, raw),
        };
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if whole.is_empty()
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
            || fraction.len() > 18
        {
            return Err(FixedError::InvalidSyntax);
        }
        let whole: i128 = whole.parse().map_err(|_| FixedError::Overflow)?;
        let padded = format!("{fraction:0<18}");
        let fraction: i128 = padded.parse().map_err(|_| FixedError::Overflow)?;
        let magnitude = whole.checked_mul(Self::SCALE)
            .and_then(|value| value.checked_add(fraction))
            .ok_or(FixedError::Overflow)?;
        Ok(Self(if negative { magnitude.checked_neg().ok_or(FixedError::Overflow)? } else { magnitude }))
    }
    pub fn checked_mul(self, rhs: Self) -> Result<Self, FixedError> {
        let wide = I256::from(self.0) * I256::from(rhs.0);
        Self::from_wide(wide / I256::from(Self::SCALE))
    }
}
```

Implement half-even, floor, and ceil quantization as explicit `Rounding` enum values. Serialize `Fixed18` as a canonical decimal string and reject JSON numbers.

- [ ] **Step 4: Run formatting, lint, and arithmetic tests**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 sh -lc "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --test fixed"`

Expected: PASS.

- [ ] **Step 5: Commit the arithmetic foundation**

```bash
git add .gitignore market-engine/Cargo.toml market-engine/src/lib.rs market-engine/src/fixed.rs market-engine/tests/fixed.rs
git commit -m "feat: add checked rust execution decimals"
```

### Task 2: Define and frame the versioned Rust/Python IPC protocol

**Files:**
- Create: `market-engine/src/protocol.rs`
- Create: `market-engine/tests/protocol.rs`
- Create: `backend/app/services/market_engine_protocol.py`
- Create: `backend/tests/test_market_engine_protocol.py`

**Interfaces:**
- Produces Rust: `ClientFrame`, `EngineFrame`, `FrameHeader`, `OrderCandidate`, and `CalculationEvidence` serde types.
- Produces Rust: `encode_frame<T: Serialize>(&T) -> Result<Bytes, ProtocolError>` and `decode_frame<T: DeserializeOwned>(&[u8]) -> Result<T, ProtocolError>`.
- Produces Python: frozen dataclasses with `encode_frame(message) -> bytes` and `decode_engine_frame(payload: bytes) -> EngineFrame`.
- Consumes: `Fixed18` decimal string encoding from Task 1.

- [ ] **Step 1: Write matching golden-frame tests in both languages**

```python
def test_order_candidate_golden_frame_is_length_prefixed_and_decimal_safe():
    encoded = encode_frame(order_candidate(quantity="1.250000000000000000"))
    assert int.from_bytes(encoded[:4], "big") == len(encoded) - 4
    assert b'"quantity":"1.250000000000000000"' in encoded
    assert decode_engine_frame(encoded[4:]).candidate_id == "cand-7"
```

```rust
#[test]
fn python_order_candidate_fixture_decodes_exactly() {
    let frame: EngineFrame = decode_frame(include_bytes!("fixtures/order_candidate.json")).unwrap();
    assert_eq!(frame.order_candidate().quantity.to_string(), "1.250000000000000000");
}
```

- [ ] **Step 2: Run tests and confirm protocol modules are missing**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_protocol.py -q`

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test protocol`

Expected: both FAIL on missing modules.

- [ ] **Step 3: Implement strict headers, message variants, and size bounds**

Use protocol version `1`, a four-byte big-endian body length, a 1 MiB control-frame maximum, and tagged JSON message types:

```text
hello, state_snapshot, replace_config, apply_fill, candidate_prepared,
candidate_rejected, order_dispatch_result, engine_ready, order_candidate,
engine_health, resnapshot_required
```

Reject unknown message types, duplicate JSON keys, floats in decimal fields, invalid UUID-like identifiers, non-monotonic versions, and trailing bytes.

- [ ] **Step 4: Run cross-language protocol tests**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_protocol.py -q && docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test protocol`

Expected: PASS with identical golden JSON bodies.

- [ ] **Step 5: Commit the protocol**

```bash
git add market-engine/src/protocol.rs market-engine/tests/protocol.rs backend/app/services/market_engine_protocol.py backend/tests/test_market_engine_protocol.py
git commit -m "feat: define rust market engine protocol"
```

### Task 3: Implement Gate BBO decoding, dynamic subscriptions, and global micro-batches

**Files:**
- Create: `market-engine/src/gate.rs`
- Create: `market-engine/src/market.rs`
- Create: `market-engine/tests/gate.rs`
- Create: `market-engine/tests/micro_batch.rs`

**Interfaces:**
- Produces: `BboEvent { receive_sequence, contract, bid, ask, exchange_time_ms, received_at }`.
- Produces: `GatePublicStream::replace_contracts(BTreeSet<Contract>)`.
- Produces: `MicroBatchBuffer::push(BboEvent) -> Result<(), MarketFault>` and `swap() -> Vec<BboEvent>`.
- Consumes: `Fixed18` from Task 1.

- [ ] **Step 1: Write decoder, ordering, and overflow tests**

```rust
#[tokio::test(start_paused = true)]
async fn batch_preserves_cross_contract_receive_order() {
    let buffer = MicroBatchBuffer::new(4);
    buffer.push(bbo(1, "ETH_USDT", "100", "101")).unwrap();
    buffer.push(bbo(2, "BTC_USDT", "200", "201")).unwrap();
    assert_eq!(buffer.swap().iter().map(|e| e.receive_sequence).collect::<Vec<_>>(), vec![1, 2]);
}

#[test]
fn changed_quote_overflow_fails_closed() {
    let buffer = MicroBatchBuffer::new(1);
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    assert_eq!(buffer.push(bbo(2, "SOXL_USDT", "101", "102")), Err(MarketFault::BufferOverflow));
}
```

- [ ] **Step 2: Run tests and confirm market modules are missing**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test gate --test micro_batch`

Expected: FAIL on missing modules.

- [ ] **Step 3: Implement strict Gate decoding and subscription replacement**

Connect to `wss://fx-ws.gateio.ws/v4/ws/usdt` with `X-Gate-Size-Decimal: 1`. Subscribe only to `futures.book_ticker`, send added contracts and unsubscribe removed contracts, and require success acknowledgements. Assign a local monotonic `receive_sequence` before entering the buffer.

Socket Ping/Pong determines connection liveness. A quiet symbol is not a disconnect. Reject invalid BBOs and single-contract exchange timestamps that move backwards.

- [ ] **Step 4: Implement a 100 ms swap loop with skipped missed ticks**

```rust
let mut interval = tokio::time::interval(Duration::from_millis(100));
interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
loop {
    interval.tick().await;
    let batch = buffer.swap();
    if !batch.is_empty() { processor.process(batch)?; }
}
```

- [ ] **Step 5: Run Rust market tests and commit**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 sh -lc "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --test gate --test micro_batch"`

```bash
git add market-engine/src/gate.rs market-engine/src/market.rs market-engine/tests/gate.rs market-engine/tests/micro_batch.rs
git commit -m "feat: add ordered gate bbo micro batches"
```

### Task 4: Export authoritative Python state snapshots

**Files:**
- Create: `backend/app/services/market_engine_snapshot.py`
- Create: `backend/tests/test_market_engine_snapshot.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Modify: `backend/app/services/strategy_groups.py`

**Interfaces:**
- Produces: `MarketEngineSnapshotBuilder.build(group_id: int, generation: str) -> StateSnapshot`.
- Produces: complete configuration, contract metadata, runs, cycles, virtual batches, trackers, aggregate groups, and pending order locks.
- Consumes: Python protocol dataclasses from Task 2.

- [ ] **Step 1: Write a fixture test covering active, stopped-with-position, and cross-dependent symbols**

```python
def test_snapshot_contains_every_symbol_required_for_execution(session, seeded_group):
    snapshot = MarketEngineSnapshotBuilder(database).build(seeded_group.id, "gen-1")
    assert snapshot.desired_contracts == (
        "BTC_USDT", "ETH_USDT", "SOXL_USDT"
    )
    assert all(value == str(Decimal(value)) for value in snapshot.decimal_values())
    assert snapshot.config_version == seeded_group.config_version
```

- [ ] **Step 2: Run the snapshot test and verify the builder is missing**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_snapshot.py -q`

Expected: FAIL on import.

- [ ] **Step 3: Implement one-transaction snapshot construction**

Load all required rows using explicit eager loading in one read transaction. Sort every collection by stable database identity. Include a contract if it is running, has a non-zero local/Gate position, has an unresolved managed order, or is referenced by an active aggregate group. Do not decrypt or serialize account credentials.

- [ ] **Step 4: Add version and secret-exclusion assertions**

Assert that no snapshot field or encoded frame contains `api_key`, `api_secret`, encrypted credentials, user ID, session cookie, or master key. Reject missing contract multipliers, quantity steps, price steps, or non-canonical decimal strings.

- [ ] **Step 5: Run snapshot and strategy-group tests, then commit**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_snapshot.py backend/tests/test_strategy_groups_api.py backend/tests/test_live_group_runtime.py -q`

```bash
git add backend/app/services/market_engine_snapshot.py backend/tests/test_market_engine_snapshot.py backend/app/services/live_group_runtime.py backend/app/services/strategy_groups.py
git commit -m "feat: export rust engine state snapshots"
```

### Task 5: Port pricing, replenishment, trailing-profit, and ledger primitives

**Files:**
- Create: `market-engine/src/domain/mod.rs`
- Create: `market-engine/src/domain/pricing.rs`
- Create: `market-engine/src/domain/replenishment.rs`
- Create: `market-engine/src/domain/take_profit.rs`
- Create: `market-engine/src/domain/ledger.rs`
- Create: `market-engine/tests/domain_golden.rs`
- Create: `backend/app/cli/export_market_engine_golden.py`
- Create: `backend/tests/fixtures/market_engine_domain_golden.json`

**Interfaces:**
- Produces Rust equivalents of Python execution pricing, dynamic layer, local trigger, take-profit advancement, aggregate-slice selection, and fill allocation.
- Produces a committed Python-generated golden fixture consumed by Rust tests.
- Consumes: `Fixed18` and snapshot domain types.

- [ ] **Step 1: Export deterministic Python golden vectors**

The exporter must call the existing Python functions rather than duplicate formulas. Include long/short sides, all four profit tiers, reconnect recross, 0/1/30 layers, consumed base batches, partial fills, 18-place values, and invalid inputs.

Run: `backend/.venv/Scripts/python.exe -m app.cli.export_market_engine_golden --output backend/tests/fixtures/market_engine_domain_golden.json`

Expected: a stable JSON fixture with decimal strings and named cases.

- [ ] **Step 2: Write a failing Rust golden test**

```rust
#[test]
fn rust_domain_matches_python_golden_vectors() {
    for case in golden_cases() {
        assert_eq!(evaluate_case(&case.input).unwrap(), case.expected, "{}", case.name);
    }
}
```

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test domain_golden`

Expected: FAIL because domain functions are missing.

- [ ] **Step 3: Port the pure functions without changing formulas**

Implement small immutable types and pure functions. Keep rounding only at the same boundaries as Python. Use side-aware executable BBO prices and return explicit errors for invalid state rather than saturating values.

- [ ] **Step 4: Run Python source tests and Rust golden tests together**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_execution_pricing.py backend/tests/test_take_profit_state.py backend/tests/test_virtual_ledger.py backend/tests/test_local_trigger_engine.py -q`

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test domain_golden`

Expected: PASS with exact string equality.

- [ ] **Step 5: Commit the first strategy domain slice**

```bash
git add market-engine/src/domain backend/app/cli/export_market_engine_golden.py backend/tests/fixtures/market_engine_domain_golden.json market-engine/tests/domain_golden.rs
git commit -m "feat: port live strategy primitives to rust"
```

### Task 6: Port cross-symbol target, value, PnL, and dependency calculations

**Files:**
- Create: `market-engine/src/domain/cross_symbol.rs`
- Create: `market-engine/src/dependency.rs`
- Create: `market-engine/tests/cross_symbol_golden.rs`
- Modify: `backend/app/cli/export_market_engine_golden.py`
- Modify: `backend/tests/fixtures/market_engine_domain_golden.json`

**Interfaces:**
- Produces: `DependencyIndex::affected(contract) -> &[AggregateId]`.
- Produces: `select_target`, `aggregate_share`, `source_notional_value`, `target_contracts`, and `combined_pnl` exact functions.
- Preserves the rule that the aggregated target's real dynamic layer determines the share while source tail fill price determines source value.

- [ ] **Step 1: Add Python golden vectors for every cross-symbol rule**

Include unequal base notionals, different contract multipliers, source tail fixed fill prices, minimum-one rounding, insufficient target virtual base with next-layer carry, same-symbol fallback, dynamic price layers, and deterministic ties.

- [ ] **Step 2: Write failing Rust dependency and golden tests**

```rust
#[test]
fn only_groups_depending_on_changed_contract_are_recalculated() {
    let index = DependencyIndex::from_groups(groups()).unwrap();
    assert_eq!(index.affected("SOXL_USDT"), &[AggregateId(1), AggregateId(2)]);
    assert!(index.affected("UNRELATED_USDT").is_empty());
}
```

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test cross_symbol_golden`

Expected: FAIL on missing module.

- [ ] **Step 3: Implement affine PnL and target planning with checked values**

Precompute source and target coefficients on snapshot installation. On a BBO update, evaluate only affected aggregate IDs. Record source PnL, target PnL, combined PnL, percentage, real target layer, share, unrounded contracts, rounded contracts, and selection seed in evidence.

- [ ] **Step 4: Run existing Python cross-symbol tests and Rust golden tests**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_cross_symbol_price_index.py backend/tests/test_group_cross_symbol_coordinator.py backend/tests/test_cross_symbol_executor.py -q`

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test cross_symbol_golden`

Expected: PASS.

- [ ] **Step 5: Commit cross-symbol calculations**

```bash
git add market-engine/src/domain/cross_symbol.rs market-engine/src/dependency.rs market-engine/tests/cross_symbol_golden.rs backend/app/cli/export_market_engine_golden.py backend/tests/fixtures/market_engine_domain_golden.json
git commit -m "feat: port cross-symbol planning to rust"
```

### Task 7: Build the versioned Rust strategy state machine and candidates

**Files:**
- Create: `market-engine/src/engine.rs`
- Create: `market-engine/src/state.rs`
- Create: `market-engine/tests/engine_sequence.rs`
- Create: `market-engine/tests/engine_versions.rs`

**Interfaces:**
- Produces: `StrategyEngine::install_snapshot(StateSnapshot)`.
- Produces: `StrategyEngine::process_batch(Vec<BboEvent>) -> Result<Vec<OrderCandidate>, EngineFault>`.
- Produces: `StrategyEngine::{replace_config, apply_fill, apply_dispatch_result}`.
- Consumes: Tasks 1-6 domain, protocol, market, and dependency types.

- [ ] **Step 1: Write path-order and candidate-freeze tests**

```rust
#[test]
fn peak_then_retrace_fires_but_retrace_then_peak_does_not() {
    assert_eq!(run_prices(["100", "105", "102"]).candidates().len(), 1);
    assert_eq!(run_prices(["100", "102", "105"]).candidates().len(), 0);
}

#[test]
fn candidate_freezes_identity_until_python_result_or_fill() {
    let mut engine = seeded_engine();
    assert_eq!(engine.process_batch(trigger_batch()).unwrap().len(), 1);
    assert!(engine.process_batch(trigger_batch()).unwrap().is_empty());
}
```

- [ ] **Step 2: Write version-gap and stale-generation tests**

Reject skipped config/position versions, old engine generations, conflicting pending candidates, and fills whose intent identity is unknown. A full snapshot is the only recovery from a gap.

- [ ] **Step 3: Implement immutable snapshot installation and sequential batch advancement**

Apply each BBO in global receive order. Update the changed symbol and dependency IDs only. Generate deterministic candidate IDs from engine generation, trigger identity, state versions, and first qualifying receive sequence. Stop conflicting candidate generation while awaiting Python.

- [ ] **Step 4: Run engine, golden, and market tests**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test`

Expected: PASS.

- [ ] **Step 5: Commit the strategy engine**

```bash
git add market-engine/src/engine.rs market-engine/src/state.rs market-engine/tests/engine_sequence.rs market-engine/tests/engine_versions.rs
git commit -m "feat: generate versioned rust order candidates"
```

### Task 7R: Redesign terminal aggregate proof against authoritative rows

**Reason:** The five bounded Task 7 review rounds exposed a terminal-only early-return path that validated proof arithmetic but skipped exact comparison with the authoritative aggregate leg and quantity-lock rows. Task 8 remains blocked until this replacement proof path is independently clean.

**Files:**
- Modify: `market-engine/src/engine.rs`
- Modify: `market-engine/src/protocol.rs`
- Modify: `market-engine/tests/engine_sequence.rs`
- Modify: `backend/app/services/market_engine_protocol.py`
- Modify: `backend/tests/test_market_engine_protocol.py`

**Acceptance:**
- Terminal cross-symbol proof leg ID/version/planned/filled fields must equal the installed authoritative leg before applying the committed delta.
- Terminal quantity-lock ID/version/quantity/consumed fields must equal the installed authoritative lock before applying the committed delta.
- `average_price_after` is required and must equal the mandatory post-fill batch average; no ignored proof field remains.
- Forged but internally consistent leg or lock evidence fails closed; exact authoritative evidence recovers active-to-terminal state.
- Rust/Python proof schemas remain strict and symmetric.

- [ ] **Step 1:** Add failing forged-leg, forged-lock, and missing/mismatched post-average tests.
- [ ] **Step 2:** Replace the terminal early return with shared authoritative pre/post row validation.
- [ ] **Step 3:** Run focused Python protocol tests plus Rust fmt, Clippy, and the full test suite.
- [ ] **Step 4:** Commit and obtain a fresh independent clean review before Task 8.

### Task 8: Run the Rust daemon and expose health over the socket

**Files:**
- Create: `market-engine/src/server.rs`
- Create: `market-engine/src/main.rs`
- Create: `market-engine/tests/server.rs`

**Interfaces:**
- Produces the `market-engine` binary.
- Listens on `/run/gate-quant/market-engine.sock`.
- Emits `EngineReady`, `OrderCandidate`, `EngineHealth`, and `ResnapshotRequired` frames.

- [ ] **Step 1: Write an integration test for handshake, snapshot, readiness, and disconnect**

Start the server with a fake Gate stream, connect a Unix client, send `Hello` and `StateSnapshot`, inject one valid BBO for each desired contract, and assert `EngineReady`. Close the control client and assert candidate production stops.

- [ ] **Step 2: Run the server test and confirm the daemon is missing**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 cargo test --test server`

Expected: FAIL.

- [ ] **Step 3: Implement supervised receive, batch, control, and health tasks**

Use a shared cancellation token. Any task failure cancels all peers, stops candidates, removes the stale socket path owned by the current process, and exits non-zero. Health includes WS generation, subscription count, last socket frame, batch events, batch duration, buffer depth/high-water mark, candidate count, and faults.

- [ ] **Step 4: Run all Rust tests, Clippy, and a release build**

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 sh -lc "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test && cargo build --release"`

Expected: PASS.

- [ ] **Step 5: Commit the daemon**

```bash
git add market-engine/src/server.rs market-engine/src/main.rs market-engine/tests/server.rs
git commit -m "feat: run supervised rust market engine"
```

### Task 9: Integrate the Python control client and fail-closed execution fence

**Files:**
- Create: `backend/app/services/market_engine_client.py`
- Create: `backend/tests/test_market_engine_client.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Modify: `backend/app/services/live_group_worker.py`
- Modify: `backend/app/core/config.py`
- Modify: `compose.yaml`

**Interfaces:**
- Produces: `MarketEngineClient.connect()`, `install_snapshot()`, `replace_config()`, `apply_fill()`, and `events()`.
- Produces settings: `MARKET_ENGINE_MODE=python|shadow|rust`, socket path, handshake timeout, candidate freshness, and health timeout.
- Consumes: protocol and snapshot modules from Tasks 2 and 4.

- [ ] **Step 1: Write Python client framing, timeout, and disconnect tests**

```python
@pytest.mark.asyncio
async def test_disconnect_closes_execution_fence_before_worker_reports_failure():
    client, fence = connected_fake_client()
    await client.fake_disconnect()
    with pytest.raises(ExecutionFenceClosed):
        fence.assert_open()
```

- [ ] **Step 2: Run the client test and verify the module is missing**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_client.py -q`

Expected: FAIL.

- [ ] **Step 3: Implement one reader, serialized writes, and strict supervision**

The reader must close the execution fence before propagating EOF, malformed frames, health timeout, generation mismatch, or Rust fault. Do not retry inside the same execution generation. Reconnection requires normal worker teardown, database/Gate recovery, a new generation, and a full snapshot.

- [ ] **Step 4: Add mode wiring without altering Python mode**

`python` preserves the current runtime. `shadow` starts the Rust client but never forwards Rust candidates to Gate. `rust` disables Python public strategy decisions and consumes Rust candidates. All modes retain Python private events and recovery.

- [ ] **Step 5: Run runtime/client tests and commit**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_client.py backend/tests/test_live_group_worker.py backend/tests/test_live_group_runtime.py -q`

```bash
git add backend/app/services/market_engine_client.py backend/tests/test_market_engine_client.py backend/app/services/live_group_runtime.py backend/app/services/live_group_worker.py backend/app/core/config.py compose.yaml
git commit -m "feat: connect python worker to rust engine"
```

### Task 10: Validate candidates, prepare orders, and return committed fills

**Files:**
- Create: `backend/app/services/market_engine_dispatcher.py`
- Create: `backend/tests/test_market_engine_dispatcher.py`
- Modify: `backend/app/services/live_execution_worker.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Modify: `backend/app/services/worker_runtime.py`

**Interfaces:**
- Produces: `MarketEngineDispatcher.handle(candidate) -> DispatchOutcome`.
- Produces: `MarketEngineDispatcher.apply_committed_fill(fill) -> None`.
- Reuses existing idempotent `ExecutionIntent` preparation and Gate dispatcher.

- [ ] **Step 1: Write rejection tests for every Python safety check**

Cover >200 ms quotes, old configuration, old position, old aggregate group, duplicate candidate, disallowed purpose, quantity above live authority, non-reduce-only close, insufficient Gate position, and a closed fence. Assert no Gate POST and no prepared intent for every rejection.

- [ ] **Step 2: Write success and unknown-result tests**

Assert Python prepares the `ExecutionIntent` and, for aggregate candidates, persists or resolves every positive allocation row ID in the same database transaction before any Gate POST. After that transaction commits, Python sends typed `CandidatePrepared` with the exact frozen candidate/group/trigger/role/batch/intent binding and waits for Rust to accept it before transport. A successful response later sends `ApplyFill`; an unknown result sends `OrderDispatchResult(status="unknown")`, freezes the identity, and never retries automatically. Missing, mismatched, or reused aggregate allocation identities must leave the dispatch fence closed and produce no Gate POST. Direct candidates send `CandidatePrepared` with no aggregate allocation bindings.

- [ ] **Step 3: Implement validation without strategy recomputation**

Read only the versioned local state needed for hard safety checks. Use the Rust-provided purpose, side, quantity, layer, frozen aggregate role/batch plan, and evidence. During intent preparation, reserve or resolve the authoritative aggregate allocation rows and bind their persisted IDs back to Rust through `CandidatePrepared`; Rust must not invent database row IDs. Do not call Python take-profit, replenishment, aggregation, or target-selection functions in Rust mode.

- [ ] **Step 4: Send state to Rust only after database commit**

Hook the existing private fill ingestion transaction. Build `ApplyFill` from committed rows and current versions. If socket delivery fails, close the fence and rebuild via a full snapshot on the next worker generation.

- [ ] **Step 5: Run execution and recovery tests, then commit**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_engine_dispatcher.py backend/tests/test_execution_live_runtime.py backend/tests/test_live_group_runtime.py backend/tests/test_trading_connection_foundation.py -q`

```bash
git add backend/app/services/market_engine_dispatcher.py backend/tests/test_market_engine_dispatcher.py backend/app/services/live_execution_worker.py backend/app/services/live_group_runtime.py backend/app/services/worker_runtime.py
git commit -m "feat: execute validated rust candidates"
```

### Task 11: Add live shadow comparison and replay performance gates

**Files:**
- Create: `backend/app/services/market_engine_shadow.py`
- Create: `backend/tests/test_market_engine_shadow.py`
- Create: `backend/app/cli/market_engine_replay.py`
- Create: `backend/tests/test_market_engine_replay.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Modify: `market-engine/src/server.rs`

**Interfaces:**
- Produces canonical `DecisionTrace` records from both Python and Rust.
- Produces CLI JSON metrics: event count, candidate count, mismatches, p50/p99 latency, CPU time, max batch, and buffer high-water mark.

- [x] **Step 1: Write shadow comparator tests**

Match traces by trigger identity and state versions, not wall-clock candidate arrival. Decimal values, batch allocations, target identity, and candidate purpose must be exact. Record both sides of every mismatch and close promotion eligibility without stopping the currently active Python engine.

- [x] **Step 2: Write a replay test for global cross-symbol ordering**

Replay a fixture where ETH reaches profit before BTC changes and a second fixture with the reverse order. Assert different evidence and deterministic repeated output.

- [x] **Step 3: Implement replay and live shadow metrics**

Shadow Rust receives the same active configuration and public BBOs but has no execution dispatch path. Persist only one-second health/checkpoint summaries and mismatch events, never every quote.

- [x] **Step 4: Run 1x, 2x, and burst replay gates**

Run: `backend/.venv/Scripts/python.exe -m app.cli.market_engine_replay --fixture backend/tests/fixtures/live_group_market_replay.ndjson --snapshot backend/tests/fixtures/live_group_market_replay.scenario.json --performance-fixture backend/tests/fixtures/live_group_market_capture.ndjson --performance-snapshot backend/tests/fixtures/live_group_market_capture.snapshot.json --speeds 1,2,burst --json-output artifacts/market-engine-replay.json`

Expected: zero mismatches; 2x p50 <= 60 ms; p99 <= 120 ms; zero overflow.

The five-stage parity fixture gates exact initial, take-profit, replenishment,
same-symbol, and cross-symbol evidence (including dual-side nonzero-spread BBO
pricing). The 2x latency limits apply only to the separate 3001-row performance
capture, not to the short correctness scenario's deliberately spaced events.
Production shadow mode uses BBO as its sole decision/freshness source (trade
frames remain diagnostic only), and cross-symbol candidates are revalidated
after shadow observation before any metric write or Gate dispatch.

Verification evidence (2026-08-29):

- Real Rust `1x`, `2x`, and `burst` parity produced 11 candidates in each run:
  initial 5, take-profit 1, replenishment 1, same-symbol 2, cross-symbol source
  1, and cross-symbol target 1; every run had zero mismatches and zero overflow.
- The separate full 3001-row/1500-BBO performance replay kept the strict 2x
  gate: p50 `50.112 ms`, p99 `90.112 ms`, buffer high-water `5`, zero overflow.
- Remote Rust verification passed `cargo fmt --check`, Clippy with warnings
  denied, and all 147 release tests. Local focused Python replay tests passed
  35/35; the final nine-file BBO/runtime/shadow/execution set passed 290/290.

- [x] **Step 5: Commit shadow and replay tooling**

```bash
git add backend/app/services/market_engine_shadow.py backend/tests/test_market_engine_shadow.py backend/app/cli/market_engine_replay.py backend/tests/test_market_engine_replay.py backend/app/services/live_group_runtime.py market-engine/src/server.rs
git commit -m "test: gate rust activation on shadow parity"
```

### Task 12: Expose Rust health and calculation evidence in position audit

**Files:**
- Modify: `backend/app/services/position_audit.py`
- Modify: `backend/app/api/position_audit.py`
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `backend/tests/test_position_audit_api.py`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Modify: `frontend/src/pages/position-audit.test.tsx`

**Interfaces:**
- Produces API fields for engine mode/status, WS generation, subscriptions, last batch, batch events/duration, buffer high-water mark, bid/ask, dynamic layer, trigger zone, peak, pullback price, cross target/share/PnL, and latest candidate evidence.

- [x] **Step 1: Write API schema tests for healthy, shadow mismatch, and failed engine states**

Assert unavailable fields are `null`, decimal fields remain strings, timestamps are UTC, and stale engine health is explicitly marked unhealthy rather than presented as current.

- [x] **Step 2: Write frontend rendering tests**

Assert the audit page renders `Rust Shadow`, `Rust Active`, last 100 ms batch, current bid/ask, buffer high-water mark, and candidate calculation evidence without polling faster than the existing audit interval.

- [x] **Step 3: Implement a coalesced health checkpoint**

Keep per-second Rust health in Python memory and persist/rebuildable audit snapshots every 2 to 5 seconds. State transitions and mismatches remain immediate durable audit events.

- [x] **Step 4: Update the page without adding a high-frequency browser stream**

Reuse the current fixed-frequency audit request. Keep engine details compact and separate from actual order/fill records.

- [x] **Step 5: Run API and frontend tests, then commit**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_position_audit_api.py backend/tests/test_position_audit_service.py -q`

Run: `cd frontend && npm test -- --run src/pages/position-audit.test.tsx`

```bash
git add backend/app/services/position_audit.py backend/app/api/position_audit.py backend/app/schemas/position_audit.py backend/tests/test_position_audit_api.py frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/position-audit.test.tsx
git commit -m "feat: show rust engine health in position audit"
```

### Task 13: Containerize, verify, deploy shadow, and promote SOXL safely

**Files:**
- Create: `market-engine/Dockerfile`
- Modify: `compose.yaml`
- Modify: `.env.example`
- Modify: `README.md`
- Create: `docs/runbooks/rust-market-engine-rollout.md`

**Interfaces:**
- Produces a non-root, release-only `gate-quant-market-engine` image.
- Produces explicit `python`, `shadow`, and `rust` deployment modes and rollback commands.

- [x] **Step 1: Add a multi-stage image and shared runtime socket volume**

Build with a pinned Rust image, copy only the release binary and CA certificates into a slim non-root runtime, mount no database or secrets, and share only `/run/gate-quant` with the worker.

- [x] **Step 2: Run the complete local verification suite**

Run: `docker compose build market-engine api worker web`

Run: `docker run --rm -v "${PWD}:/work" -w /work/market-engine rust:1.89 sh -lc "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --release"`

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests -q`

Run: `cd frontend && npm test -- --run && npm run build`

Expected: every command exits 0.

Verification evidence (2026-08-29): the final backend suite passed 2565/2565,
the frontend suite passed 31/31 and its production build completed, and the
Rust release suite passed all 152 tests after `cargo fmt --check` and strict
Clippy. The exact `85c0469` image also completed a real Gate TLS connection,
accepted the production SOXL subscription, and completed `EngineReady` for an
idle real-database snapshot. SOXL itself correctly remained not-ready during
the weekend because Gate emitted no fresh BBO after subscription.

The verified image was installed on the server as a healthy standby sidecar
while the unchanged Worker remained in `MARKET_ENGINE_MODE=python`. Shadow and
promotion stay deliberately unchecked until SOXL resumes emitting fresh BBOs;
entering shadow during the closed session would fail the required fresh-quote
handshake and unnecessarily pause the live group.

- [ ] **Step 3: Deploy shadow mode without changing live order ownership**

On the server, resolve and back up the current compose config and image IDs, deploy the new images, set `MARKET_ENGINE_MODE=shadow`, and restart in dependency order. Confirm Python remains the only order source, Rust has no secret environment variables or database mount, containers have zero restarts, and health/audit shows fresh batches.

- [ ] **Step 4: Observe the shadow gate for at least 30 minutes**

Collect CPU, memory, WS reconnects, batch p50/p99, buffer high-water mark, protocol faults, version gaps, and decision mismatches. Promotion requires zero mismatches, zero overflows, zero generation errors, no service notifications, and healthy live position reconciliation.

- [ ] **Step 5: Promote SOXL to Rust active and verify one controlled lifecycle**

Close the execution fence, perform Gate/SQLite reconciliation, set the explicit Rust engine generation, start Rust active for SOXL, and reopen the fence only after `EngineReady`. Verify dynamic config refresh, a controlled worker restart, and either a natural order lifecycle or a non-writing diagnostic candidate. Keep every other symbol stopped or shadow until SOXL passes.

- [ ] **Step 6: Roll back on any failed gate**

Close the fence, restore the previous image/config, run Gate/SQLite recovery, and return to Python mode. Never automatically replay a candidate whose transport result is unknown.

- [ ] **Step 7: Commit documentation and push the verified branch**

```bash
git add market-engine/Dockerfile compose.yaml .env.example README.md docs/runbooks/rust-market-engine-rollout.md
git commit -m "deploy: add rust market engine rollout"
git push origin HEAD
```

Record the deployed commit, image digests, shadow start/end timestamps, SOXL activation timestamp, verification output, and rollback target in the runbook and final handoff.
