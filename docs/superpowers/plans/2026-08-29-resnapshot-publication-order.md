# Atomic Resnapshot Publication Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ensure Rust health never exposes a pending resnapshot until the exact typed request has entered the bounded critical outbound queue.

**Architecture:** Keep the existing critical `mpsc` queue and coalesced health `watch` channel. Build and `try_send` each typed resnapshot while holding the Runtime mutex, then publish its request ID; health derives `resnapshot_reason` only from a request whose ID matches that publication latch. Control, batch, and public-reconnect paths all use the same non-awaiting publication helper.

**Tech Stack:** Rust 1.89, Tokio bounded `mpsc`/`watch`, Unix fake-Gate integration tests, Python pytest regression.

**Spec:** `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-9-brief.md`

## Global Constraints

- Do not access live/server paths, credentials, Gate order APIs, databases, or production WebSockets.
- Do not spawn subagents.
- Preserve 4-byte framed protocol, bounded critical queue fail-closed behavior, critical writer priority, FrameTracker semantics, and exact request-ID deduplication.
- Do not mark a request emitted until its `try_send` succeeds.
- Python code remains unchanged unless a Rust protocol incompatibility is proven.

---

### Task 1: RED tests for publication ordering

**Files:**
- Modify: `market-engine/tests/server.rs`
- Modify: `market-engine/src/server.rs` test module

**Interfaces:**
- Consumes: existing `Runtime::health_frame`, `Runtime::latch_public_resnapshot`, `Runtime::resnapshot_frame`, full Unix server/fake-Gate harness.
- Produces: deterministic regressions for control update, market batch, public reconnect, and bounded enqueue failure.

- [ ] **Step 1: Add a literal order assertion for socket-visible frames**

```rust
async fn typed_resnapshot_before_reason_health(
    stream: &mut UnixStream,
    expected_reason: &str,
) -> ResnapshotRequest {
    loop {
        match read_frame(stream).await.message {
            EngineMessage::ResnapshotRequired(request) => return *request,
            EngineMessage::EngineHealth(payload)
                if payload["resnapshot_reason"] == expected_reason =>
            {
                panic!("health exposed resnapshot before the typed request")
            }
            _ => {}
        }
    }
}
```

- [ ] **Step 2: Exercise all three real producers with a 1 ms health interval**

Use the existing prepared-candidate/ApplyFill version gap for the control path, a valid high-price BBO whose next changed quote makes the opening quantity fall below the contract minimum for the batch path, and the existing ping-timeout reconnect harness for the public path. In each test, read the actual Unix stream and reject any non-null matching health reason before the typed frame.

- [ ] **Step 3: Prove unpublished/failed requests are invisible**

Construct a Runtime with a literal typed request, fill a capacity-one critical channel, build the typed frame, observe `CandidateQueueOverflow`, and assert both the emitted request-ID latch and health reason remain absent. Repeat the health assertion for literal control (`version_gap`), batch (`domain_fault`), and generated public reconnect state.

- [ ] **Step 4: Run RED against commit `61f686c`**

Run in official Rust 1.89 disposable `/tmp` Docker:

```bash
cargo test --test server resnapshot -- --nocapture
cargo test health_hides_unpublished -- --nocapture
```

Expected: at least the unpublished-health and failed-enqueue assertions fail because `resnapshot_reason` is visible and `emitted_resnapshot_id` is set before queue success.

### Task 2: Atomically publish typed resnapshots

**Files:**
- Modify: `market-engine/src/server.rs`
- Test: `market-engine/tests/server.rs`

**Interfaces:**
- Consumes: `Runtime.resnapshot`, `Runtime.emitted_resnapshot_id`, bounded `mpsc::Sender<EngineFrame>`, existing `emit` error mapping.
- Produces: `Runtime::publish_resnapshot(&mpsc::Sender<EngineFrame>) -> Result<bool, ServerFault>`.

- [ ] **Step 1: Make frame construction side-effect free**

Keep exact-ID dedup in `resnapshot_frame`, but do not mutate `emitted_resnapshot_id` while merely building the frame.

- [ ] **Step 2: Add the non-awaiting publication helper**

```rust
fn publish_resnapshot(
    &mut self,
    outbound: &mpsc::Sender<EngineFrame>,
) -> Result<bool, ServerFault> {
    let Some(request) = self.resnapshot.clone() else { return Ok(false) };
    let request_id = request.request_id.clone();
    let Some(frame) = self.resnapshot_frame(request)? else { return Ok(false) };
    emit(outbound, frame)?;
    self.emitted_resnapshot_id = Some(request_id);
    Ok(true)
}
```

- [ ] **Step 3: Gate health on the exact published request ID**

Derive `resnapshot_reason` only when `self.resnapshot.request_id` equals `self.emitted_resnapshot_id`; an enqueue error therefore cannot leak unpublished recovery state.

- [ ] **Step 4: Route all producers through the helper while locked**

Control update branches and batch processing call capture plus publish before releasing their Runtime guard. Public reconnect records the fault, latches the request, and publishes it in one Runtime lock acquisition. Remove post-unlock resnapshot frame vectors/emits only; leave plan publication and FrameTracker commit decisions unchanged.

- [ ] **Step 5: Run GREEN targeted tests**

```bash
cargo test --test server resnapshot -- --nocapture
cargo test health_hides_unpublished -- --nocapture
```

Expected: all new tests pass; queue overflow remains `CandidateQueueOverflow`, marker remains absent, and typed request IDs are emitted once.

### Task 3: Regression, report, and commit

**Files:**
- Modify: `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-9-report.md` (ignored evidence file)

**Interfaces:**
- Consumes: frozen Rust implementation and unchanged Python Task 9 client/runtime.
- Produces: final verification evidence and one scoped commit.

- [ ] **Step 1: Run official Rust gates**

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

- [ ] **Step 2: Run unchanged Python focused regression**

```powershell
$env:PYTHONPATH='backend'
& 'C:\heisuo\B22012108\ai_workspace\github_projects\long-short-arbitrage\backend\.venv\Scripts\python.exe' -m pytest backend/tests/test_market_engine_client.py backend/tests/test_worker_runtime.py backend/tests/test_market_engine_protocol.py backend/tests/test_market_engine_snapshot.py -q
```

- [ ] **Step 3: Run final static checks**

```powershell
python -m compileall -q backend/app backend/tests
git diff --check
```

- [ ] **Step 4: Update the Task 9 report and commit**

Record exact RED/GREEN commands, counts, Rust 1.89 evidence, and unchanged handoffs. Commit only after official remote evidence is green.
