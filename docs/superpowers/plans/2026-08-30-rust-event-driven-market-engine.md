# Rust Event-Driven Market Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the Rust engine's fixed 100 ms live decision wait with a bounded, globally ordered, immediately consumed event queue while preserving strategy semantics, Python execution safety, and one-second cold audit visibility.

**Architecture:** Keep Gate public WebSocket receipt and strategy evaluation in separate Rust tasks. The receiver validates and enqueues BBOs into a bounded FIFO; one sequential evaluator consumes each event immediately and calls the existing contract-scoped strategy engine, while the existing latest-only health channel remains the cold path. A `micro_batch|event_driven` startup flag provides explicit rollback without permitting automatic runtime fallback.

**Tech Stack:** Rust 2024, Tokio, serde/serde_json, Python 3.12, asyncio, Pydantic, SQLAlchemy/SQLite, React/TypeScript, Vitest, pytest, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-08-30-rust-event-driven-market-engine-design.md`

## Global Constraints

- Preserve one public WebSocket generation's global `receive_sequence` order across contracts.
- Use a bounded market-event queue with default capacity 16,384; never overwrite or drop a changed BBO.
- Queue overflow, receive-sequence failure, candidate backpressure, protocol failure, or state mismatch must close the execution fence.
- Keep one sequential strategy-state writer; do not evaluate a strategy group concurrently.
- Do not change strategy calculations, candidate identities, order quantities, Gate execution, private streams, SQLite authority, or PushPlus semantics.
- Long closes use bid, short closes use ask, long adds use ask, and short adds use bid.
- Only the changed contract and its established same-symbol/cross-symbol dependencies are evaluated; the existing `StrategyEngine::process_batch` event order remains authoritative.
- Keep audit generation outside the per-BBO socket write path; publish coalescing health at one-second cadence.
- Keep critical candidates on the bounded critical channel; health remains latest-only on `watch`.
- Default deployment mode remains `micro_batch` until replay and shadow gates pass; promotion to `event_driven` is explicit.
- No automatic fallback from `event_driven` to `micro_batch` after a live fault.
- Retain legacy `batch_*` and `buffer_*` health fields during migration, with documented compatibility semantics.
- During the rollout window, the Python client accepts exactly either the legacy health field set or the event-driven field set. Legacy frames are normalized to `micro_batch` telemetry; arbitrary partial/mixed schemas still fail closed. Upgrade Python before Rust, and roll back with the previous complete image or the old Rust binary behind the dual-schema Python client.
- Tag every queued BBO with a buffer generation. The evaluator must recheck that generation while holding the runtime execution lock, so a frame popped before a config/resnapshot transition cannot execute against the new state.
- Copy only the engine's mutable hot state for transactional rollback. Authoritative snapshots and dependency indexes are shared immutable data and must not be cloned per BBO.
- Capture a compact audit snapshot under the runtime lock, then calculate percentiles, audit rows, and JSON outside it. A cold-path audit failure is recorded in health fault history but does not terminate the hot evaluator.

---

### Task 1: Add an explicit evaluation-mode configuration boundary

**Files:**
- Modify: `market-engine/src/server.rs`
- Modify: `market-engine/src/main.rs`
- Modify: `market-engine/tests/server.rs`
- Modify: `.env.example`
- Modify: `compose.yaml`

**Interfaces:**
- Produces: `pub enum EvaluationMode { MicroBatch, EventDriven }`.
- Produces: `EvaluationMode::parse(&str) -> Result<EvaluationMode, ServerFault>`.
- Produces: `ServerConfig.evaluation_mode: EvaluationMode`.
- Consumes: environment variable `MARKET_ENGINE_EVALUATION_MODE=micro_batch|event_driven`.

- [ ] **Step 1: Write failing Rust configuration tests**

Add tests that prove the default is safe and invalid values fail closed:

```rust
#[test]
fn evaluation_mode_is_explicit_and_defaults_to_micro_batch() {
    assert_eq!(ServerConfig::default().evaluation_mode, EvaluationMode::MicroBatch);
    assert_eq!(EvaluationMode::parse("event_driven"), Ok(EvaluationMode::EventDriven));
    assert_eq!(EvaluationMode::parse("micro_batch"), Ok(EvaluationMode::MicroBatch));
    assert_eq!(EvaluationMode::parse("EVENT_DRIVEN"), Err(ServerFault::InvalidConfig));
}
```

- [ ] **Step 2: Run the targeted test and confirm it fails**

Run: `cargo test --manifest-path market-engine/Cargo.toml evaluation_mode_is_explicit_and_defaults_to_micro_batch -- --exact`

Expected: compilation failure because `EvaluationMode` and `ServerConfig.evaluation_mode` do not exist.

- [ ] **Step 3: Implement the startup-only enum and environment parsing**

Add the enum without runtime mutation:

```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvaluationMode {
    MicroBatch,
    EventDriven,
}

impl EvaluationMode {
    pub fn parse(raw: &str) -> Result<Self, ServerFault> {
        match raw {
            "micro_batch" => Ok(Self::MicroBatch),
            "event_driven" => Ok(Self::EventDriven),
            _ => Err(ServerFault::InvalidConfig),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MicroBatch => "micro_batch",
            Self::EventDriven => "event_driven",
        }
    }
}
```

In `main.rs`, parse `MARKET_ENGINE_EVALUATION_MODE` before binding the socket and exit nonzero on invalid input. Add the variable to both the `market-engine` service environment and `.env.example` with value `micro_batch`.

- [ ] **Step 4: Run configuration and compose checks**

Run:

```bash
cargo test --manifest-path market-engine/Cargo.toml evaluation_mode
docker compose config --quiet
```

Expected: all matching Rust tests pass and Compose configuration is valid.

- [ ] **Step 5: Commit the configuration boundary**

```bash
git add market-engine/src/server.rs market-engine/src/main.rs market-engine/tests/server.rs .env.example compose.yaml
git commit -m "feat: configure rust evaluation mode"
```

---

### Task 2: Turn the market buffer into an immediately wakeable bounded FIFO

**Files:**
- Modify: `market-engine/src/market.rs`
- Modify: `market-engine/tests/micro_batch.rs`

**Interfaces:**
- Produces: `pub struct QueuedBbo { pub event: BboEvent, pub queued_for: Duration }`.
- Produces: `MicroBatchBuffer::next_event(&self) -> Result<QueuedBbo, MarketFault>` as an async method.
- Produces: `run_event_driven_loop(buffer, processor, shutdown)` for focused queue tests.
- Preserves: `push`, `take_batch`, `clear_active`, `reset_generation`, `depth`, `high_water_mark`, and exact-duplicate coalescing for micro-batch rollback.

- [ ] **Step 1: Write failing immediate-delivery and FIFO tests**

Add tests that do not advance the 100 ms clock:

```rust
#[tokio::test(start_paused = true)]
async fn event_driven_loop_delivers_without_waiting_for_a_timer() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_event_driven_loop(task_buffer, move |queued| {
            seen_tx.send(queued.event.receive_sequence).unwrap();
            Ok(())
        }, shutdown_rx).await
    });

    buffer.push(bbo(1, "ETH_USDT", "100", "101")).unwrap();
    buffer.push(bbo(2, "BTC_USDT", "200", "201")).unwrap();
    tokio::task::yield_now().await;

    assert_eq!(seen_rx.try_recv().unwrap(), 1);
    assert_eq!(seen_rx.try_recv().unwrap(), 2);
    shutdown_tx.send(true).unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
}
```

Also add `event_driven_overflow_latches_before_any_later_event_is_evaluated` and `clear_active_wakes_no_spurious_processor`.

- [ ] **Step 2: Run the new queue tests and confirm they fail**

Run: `cargo test --manifest-path market-engine/Cargo.toml --test micro_batch event_driven -- --nocapture`

Expected: compilation failure because `QueuedBbo` and `run_event_driven_loop` do not exist.

- [ ] **Step 3: Implement `VecDeque` plus single-consumer notification**

Store enqueue time with each event and wake one consumer after a successful changed quote:

```rust
struct QueuedEvent {
    event: BboEvent,
    enqueued_at: Instant,
}

pub struct MicroBatchBuffer {
    capacity: usize,
    state: Mutex<BufferState>,
    ready: Notify,
}

pub async fn next_event(&self) -> Result<QueuedBbo, MarketFault> {
    loop {
        if let Some(item) = self.pop_event()? {
            return Ok(QueuedBbo {
                event: item.event,
                queued_for: item.enqueued_at.elapsed(),
            });
        }
        self.ready.notified().await;
    }
}
```

`push` must validate/fault while holding the mutex, append with `Instant::now()`, release the mutex, and then call `notify_one()`. `take_batch` drains the same deque in FIFO order so rollback mode still behaves exactly as before.

- [ ] **Step 4: Run all market queue tests**

Run: `cargo test --manifest-path market-engine/Cargo.toml --test micro_batch`

Expected: original micro-batch tests and new event-driven tests all pass.

- [ ] **Step 5: Commit the bounded immediate queue**

```bash
git add market-engine/src/market.rs market-engine/tests/micro_batch.rs
git commit -m "feat: add immediate rust market event queue"
```

---

### Task 3: Integrate sequential event-driven evaluation and latency metrics

**Files:**
- Modify: `market-engine/src/server.rs`
- Modify: `market-engine/tests/server.rs`
- Modify: `market-engine/src/engine.rs` only if a failing contract-scoped regression proves a missing dependency index.
- Modify: `market-engine/tests/engine_sequence.rs` only for such a regression.

**Interfaces:**
- Produces: `evaluation_loop(...)` selected once from `ServerConfig.evaluation_mode`.
- Produces: `EvaluationMetrics::observe(events, queue_latency, evaluation_elapsed, sequence, observed_at)`.
- Preserves: `StrategyEngine::process_batch(Vec<BboEvent>) -> Result<Vec<OrderCandidate>, EngineFault>`.
- Preserves: existing `ControlOutbound` critical/health isolation and pending-candidate locks.

- [ ] **Step 1: Write failing server integration tests**

Add a test with `server_config.evaluation_mode = EvaluationMode::EventDriven` that sends a trigger quote and receives a candidate under a 50 ms wall-clock timeout, proving no 100 ms tick is involved:

```rust
let candidate = tokio::time::timeout(
    Duration::from_millis(50),
    next_message(&mut control, "order_candidate"),
).await.expect("event-driven candidate waited for a micro-batch timer");
assert_eq!(candidate.order_candidate().quote_sequence, 2);
```

Add tests for cross-contract receive order, both-leg cross-symbol re-evaluation, no duplicate candidate while awaiting execution, and event-queue overflow returning the existing fatal service result.

- [ ] **Step 2: Run the targeted server tests and confirm failure**

Run: `cargo test --manifest-path market-engine/Cargo.toml --test server event_driven -- --nocapture`

Expected: failure because `supervise` always starts `batch_loop`.

- [ ] **Step 3: Implement mode-selected evaluation**

At startup spawn exactly one evaluator without attempting to store two different future types in one variable:

```rust
match config.evaluation_mode {
    EvaluationMode::MicroBatch => tasks.spawn(supervised_task(
        batch_loop(...), Arc::clone(&runtime), latch.clone(),
    )),
    EvaluationMode::EventDriven => tasks.spawn(supervised_task(
        event_loop(...), Arc::clone(&runtime), latch.clone(),
    )),
};
```

`event_loop` awaits `buffer.next_event()`, locks `Runtime`, rechecks the execution fence and active generation, then calls `engine.process_batch(vec![queued.event])`. Reuse `finish_batch` for candidate publication, but record queue latency and sequence before publishing. A queue fault propagates through `supervised_task`, which trips the shared latch and cancels all tasks.

- [ ] **Step 4: Prove the existing engine is already contract-scoped**

Run the existing direct/same-symbol/cross-symbol sequence tests and inspect `StrategyEngine::process_batch_inner`. Only edit `engine.rs` if a new regression demonstrates it evaluates an unrelated contract. The required regression shape is:

```rust
engine.process_batch(vec![bbo(3, "UNRELATED_USDT", "1", "1")]).unwrap();
assert_eq!(engine.debug_evaluation_counts(), counts_before);
```

Do not add a debug API or restructure `engine.rs` when the existing reverse dependency index already satisfies the requirement.

- [ ] **Step 5: Run Rust integration and deterministic sequence tests**

Run:

```bash
cargo test --manifest-path market-engine/Cargo.toml --test server
cargo test --manifest-path market-engine/Cargo.toml --test engine_sequence
cargo test --manifest-path market-engine/Cargo.toml --test engine_versions
```

Expected: all tests pass in both startup modes; candidate identities and quantities are unchanged.

- [ ] **Step 6: Commit event-driven evaluation**

```bash
git add market-engine/src/server.rs market-engine/tests/server.rs market-engine/src/engine.rs market-engine/tests/engine_sequence.rs
git commit -m "feat: evaluate rust market events immediately"
```

---

### Task 4: Publish one-second cold-path health and update the web audit

**Files:**
- Modify: `market-engine/src/server.rs`
- Modify: `market-engine/tests/server.rs`
- Modify: `backend/app/services/market_engine_client.py`
- Modify: `backend/app/services/position_audit.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Modify: `backend/app/schemas/position_audit.py`
- Modify: `backend/app/api/position_audit.py`
- Modify: `backend/tests/test_market_engine_client.py`
- Modify: `backend/tests/test_position_audit_service.py`
- Modify: `backend/tests/test_position_audit_api.py`
- Modify: `backend/tests/test_live_group_runtime.py`
- Modify: `frontend/src/pages/PositionAuditPage.tsx`
- Modify: `frontend/src/pages/position-audit.test.tsx`

**Interfaces:**
- Adds required health fields: `evaluation_mode`, `market_event_count`, `evaluation_count`, `market_queue_depth`, `market_queue_high_water`, `market_queue_capacity`, `queue_latency_us_p50`, `queue_latency_us_p99`, `queue_latency_us_max`, `evaluation_duration_us_p50`, `evaluation_duration_us_p99`, `evaluation_duration_us_max`, `last_evaluation_at`, `last_evaluated_sequence`, and `execution_fence_open`.
- Preserves legacy `batch_*` and `buffer_*` fields for protocol compatibility.
- Changes the existing asynchronous, coalescing audit checkpoint interval from two seconds to one second; SQLite remains off the trading loop.
- Changes only the browser's latest/layers polling interval from 2,000 ms to 1,000 ms; history remains manual/initial.

- [ ] **Step 1: Write failing Rust health-frame assertions**

Extend `health_reports_batch_and_buffer_counters_without_tick_level_socket_writes`:

```rust
assert_eq!(payload["evaluation_mode"], "event_driven");
assert_eq!(payload["market_event_count"], 1);
assert_eq!(payload["evaluation_count"], 1);
assert_eq!(payload["market_queue_capacity"], 16);
assert!(payload["last_evaluated_sequence"].as_u64().unwrap() >= 2);
assert_eq!(payload["execution_fence_open"], true);
```

- [ ] **Step 2: Write failing Python strict-protocol and API tests**

Update the canonical health fixture with every new field and assert they round-trip through the checkpoint and `MarketEngineAuditResponse`. Add an invalid fixture with a negative queue latency and expect `MARKET_ENGINE_PROTOCOL`. Change the checkpoint service boundary to accept `1 <= interval_seconds <= 5`, then assert the live group constructs it with `interval_seconds=1.0`.

- [ ] **Step 3: Write the failing frontend one-second polling and label tests**

Rename the polling test and assert no request at 999 ms and exactly one refresh at 1,000 ms. Replace the fixed text `100ms 批次` with mode-aware `即时求值` for `event_driven`, while keeping `100ms 批次` for rollback mode.

- [ ] **Step 4: Run all three targeted test groups and confirm failure**

Run:

```bash
cargo test --manifest-path market-engine/Cargo.toml health_reports
pytest -q backend/tests/test_market_engine_client.py backend/tests/test_position_audit_service.py backend/tests/test_position_audit_api.py backend/tests/test_live_group_runtime.py
npm --prefix frontend test -- --run src/pages/position-audit.test.tsx
```

Expected: failures identify missing health fields, response schema fields, and the old 2,000 ms polling interval.

- [ ] **Step 5: Implement health metrics and compatibility aliases**

Extend the Rust metrics ring buffers to retain at most 1,024 queue/evaluation durations. In `health_frame`, emit the new canonical fields plus aliases:

```rust
"batch_count": self.evaluations.count,
"batch_events": self.evaluations.events,
"buffer_depth": buffer.depth(),
"buffer_high_water": buffer.high_water_mark(),
"evaluation_mode": self.evaluation_mode.as_str(),
"market_queue_capacity": buffer.capacity(),
```

Health stays on the existing `watch::channel`, so a slow Python consumer receives only the latest snapshot and cannot consume candidate capacity.

- [ ] **Step 6: Implement strict Python/API propagation and one-second UI polling**

Add the fields to both strict Python health field sets and validate all counters as nonnegative integers. Expose them on `MarketEngineAuditResponse`, pass them through `_market_engine_audit`, update the TypeScript `EngineAudit`, change the queued audit checkpoint to one second, and change the latest/layers timer to `1_000`.

- [ ] **Step 7: Run targeted backend/frontend tests**

Run the same commands from Step 4.

Expected: all targeted tests pass; slow health delivery still cannot fill the candidate queue.

- [ ] **Step 8: Commit cold-path observability**

```bash
git add market-engine/src/server.rs market-engine/tests/server.rs backend/app/services/market_engine_client.py backend/app/services/position_audit.py backend/app/services/live_group_runtime.py backend/app/schemas/position_audit.py backend/app/api/position_audit.py backend/tests/test_market_engine_client.py backend/tests/test_position_audit_service.py backend/tests/test_position_audit_api.py backend/tests/test_live_group_runtime.py frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/position-audit.test.tsx
git commit -m "feat: expose event driven engine health"
```

---

### Task 5: Replay, load verification, staged deployment, and rollback proof

**Files:**
- Modify: `market-engine/src/server.rs`
- Modify: `market-engine/tests/server.rs`
- Modify: `backend/app/cli/market_engine_replay.py`
- Modify: `backend/tests/test_market_engine_replay.py`
- Modify: `README.md`
- Create: `docs/deployments/2026-08-30-rust-event-driven-market-engine.md`

**Interfaces:**
- Preserves: existing replay scenario JSON and candidate comparison format.
- Adds: replay summary fields for `evaluation_mode`, queue latency, evaluation latency, queue capacity, and high water.
- Produces: a deployment record containing image digest, pre/post Gate/local position evidence, CPU samples, health metrics, and exact rollback command.

- [ ] **Step 1: Write failing replay-summary validation tests**

Use a canonical summary containing:

```python
{
    "evaluation_mode": "event_driven",
    "market_event_count": 5000,
    "evaluation_count": 5000,
    "market_queue_high_water": 37,
    "market_queue_capacity": 16384,
    "queue_latency_us_p99": 5000,
    "evaluation_duration_us_p99": 1000,
}
```

Reject a summary where event counts differ, the high-water mark exceeds capacity, or either p99 threshold is exceeded.

- [ ] **Step 2: Run replay tests and confirm failure**

Run: `pytest -q backend/tests/test_market_engine_replay.py`

Expected: failure because replay validation does not know event-driven metrics.

- [ ] **Step 3: Update replay reporting and add a deterministic burst test**

Extend replay output without changing candidate comparison. The Rust replay must run the production `next_event` evaluator with the runtime mutex, bounded critical candidate channel, generation checks, and cold health task; synchronous push-and-immediate-drain is not valid performance evidence. Add a Rust integration test that queues 5,000 alternating-contract nonduplicate events, drains all events in sequence, and asserts high water never exceeds capacity and no event is missing.

- [ ] **Step 4: Run the full local verification suite**

Run:

```bash
cargo fmt --manifest-path market-engine/Cargo.toml -- --check
cargo clippy --manifest-path market-engine/Cargo.toml --all-targets -- -D warnings
cargo test --manifest-path market-engine/Cargo.toml
pytest -q backend/tests
npm --prefix frontend test -- --run
npm --prefix frontend run build
docker compose config --quiet
git diff --check
```

Expected: every command exits zero.

- [ ] **Step 5: Build a fixed image and run server-side offline/shadow gates**

Build and identify the exact image digest. Deploy first with `MARKET_ENGINE_EVALUATION_MODE=micro_batch`, verify the process, socket, private stream, local/Gate position equality, and zero unexpected open orders. Then run event-driven shadow/replay against captured live BBOs; require zero candidate/state mismatches, zero queue overflow, and p99 thresholds from the spec.

- [ ] **Step 6: Promote live through a closed execution fence**

Stop only the strategy execution worker through the existing controlled service lifecycle, set `MARKET_ENGINE_EVALUATION_MODE=event_driven`, recreate the Rust service and worker, and wait for startup Gate/SQLite reconciliation plus fresh BBO readiness before execution resumes. Do not manually submit, cancel, or close any Gate order during deployment.

- [ ] **Step 7: Verify live behavior and rollback readiness**

Capture:

- container/image digest and process restart counts;
- Rust/Python CPU and memory samples over at least five minutes;
- `evaluation_mode`, queue depth/high water, p50/p99/max latency, latest BBO, and execution fence state;
- Gate versus local long/short sizes and ordinary/price-order counts;
- private stream health, PushPlus dispatcher health, and position-audit freshness;
- rollback command and previous image digest.

If any safety check fails, close the execution fence and restore `MARKET_ENGINE_EVALUATION_MODE=micro_batch` or the prior image before restarting reconciliation.

- [ ] **Step 8: Record, commit, and push the verified release**

```bash
git add market-engine/src/server.rs market-engine/tests/server.rs backend/app/cli/market_engine_replay.py backend/tests/test_market_engine_replay.py README.md docs/deployments/2026-08-30-rust-event-driven-market-engine.md
git commit -m "docs: record event driven engine rollout"
git push origin feature/rust-market-engine
```

Merge/push to `main` only after the feature branch's full suite and live evidence pass, preserving the existing v1.0 tag and prior stable image.
