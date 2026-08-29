# Health And Critical Frame Ordering Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent a health frame captured before a Runtime transition from appearing on the control socket after the transition's critical frame.

**Architecture:** Pair the bounded critical `mpsc` sender and coalesced health `watch` sender in one cloneable `ControlOutbound`. While holding the Runtime mutex, health publication writes `Some(frame)` and every critical publication first replaces health with `None`, then performs the bounded non-awaiting critical enqueue. The existing biased writer remains the only socket writer.

**Tech Stack:** Rust 1.89, Tokio `mpsc`/`watch`, Unix control-socket tests, Python protocol regression.

**Spec:** `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-9-brief.md` and Task 9 review round 4.

## Global Constraints

- Work only in the existing `feature/rust-market-engine` worktree.
- Do not access live/server paths, credentials, Gate APIs, databases, or production WebSockets.
- Do not spawn subagents; execute inline because the review task explicitly requires it.
- Preserve bounded critical capacity, critical writer priority, health coalescing, exact resnapshot deduplication, and FrameTracker semantics.
- Write tests first and obtain remote Rust 1.89 RED evidence before changing production code.

---

### Task 1: Reproduce stale health after critical publication

**Files:**
- Modify: `market-engine/src/server.rs` test module
- Modify: `market-engine/tests/server.rs`

**Interfaces:**
- Consumes: `control_writer`, `Runtime::health_frame`, `Runtime::ready_frame`, `Runtime::resnapshot_frame`, `emit`, Unix fake-Gate integration helpers.
- Produces: deterministic wire-order tests for resnapshot, Ready, OrderCandidate, delayed health publication, and critical queue overflow.

- [x] **Step 1: Add the deterministic writer regression**

Create a Unix stream pair, preload `watch` with old ready/reason-null health, enqueue a same-`sent_at` typed resnapshot, start the real biased `control_writer`, and assert that no old health is decoded after the typed request.

- [x] **Step 2: Cover every Runtime critical frame kind**

Repeat the same preloaded-watch boundary with `EngineReady` and `OrderCandidate`; each critical frame must invalidate the old watch value before its bounded enqueue.

- [x] **Step 3: Strengthen real producer tests**

Change `reason_health_after_typed_without_duplicate` so the first health after a typed request must contain the matching current reason. Keep the 1 ms, four-worker control, batch-domain, and public-reconnect tests.

- [x] **Step 4: Reproduce delayed health publication**

Capture an old health snapshot under Runtime lock, delay its watch publication, perform a critical transition, then release the delayed publisher. The desired serialized publisher must prevent the old frame from repopulating the watch after invalidation.

- [x] **Step 5: Verify RED remotely**

Run the new focused tests against `ef346eb` with Rust 1.89. Expected failures are stale health appearing after typed resnapshot/Ready/OrderCandidate and delayed old health repopulating the watch; the existing queue-full marker test remains green.

### Task 2: Serialize health and critical publication

**Files:**
- Modify: `market-engine/src/server.rs`
- Test: `market-engine/src/server.rs`
- Test: `market-engine/tests/server.rs`

**Interfaces:**
- Produces: `ControlOutbound::publish_critical(EngineFrame) -> Result<(), ServerFault>` and `ControlOutbound::publish_health(EngineFrame)`.
- Consumes: bounded `mpsc::Sender<EngineFrame>` and coalesced `watch::Sender<Option<EngineFrame>>`.

- [x] **Step 1: Introduce `ControlOutbound`**

Store both senders. `publish_critical` executes `health.send_replace(None)` before `emit(&critical, frame)`; `publish_health` executes `health.send_replace(Some(frame))`.

- [x] **Step 2: Route every critical Runtime frame through it**

Pass `ControlOutbound` to control handling, Gate Ready/reconnect, and batch processing. Use `publish_critical` for `ResnapshotRequired`, `EngineReady`, and every `OrderCandidate` while their existing Runtime guard is held.

- [x] **Step 3: Publish health while holding Runtime lock**

In `health_loop`, create the health frame and call `publish_health` before dropping the Runtime guard. This prevents a frame captured before a transition from being sent after that transition invalidates the watch.

- [x] **Step 4: Preserve overflow semantics**

If the bounded critical enqueue fails, leave `emitted_resnapshot_id` absent and return the existing fail-closed error. The old health value remains invalidated and cannot leak stale ready/reason state.

- [x] **Step 5: Verify focused GREEN remotely**

Run all new writer/order tests plus the control, batch, reconnect, queue-full, Ready, and candidate paths with Rust 1.89.

### Task 3: Regression, report, and commit

**Files:**
- Modify: `.superpowers/sdd/2026-08-28-rust-live-strategy-engine/task-9-report.md` (ignored evidence file)

**Interfaces:**
- Consumes: frozen round-4 implementation.
- Produces: official verification evidence and one scoped commit.

- [x] **Step 1: Run official Rust gates**

Run `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, and `cargo build --release` in the disposable Rust 1.89 environment.

- [x] **Step 2: Run unchanged Python regressions**

Use the explicit backend virtualenv to run the Task 9 client/protocol/snapshot and worker-runtime slices.

- [x] **Step 3: Run static gates**

Run backend `compileall`, parse `compose.yaml` with PyYAML, and run `git diff --check`.

- [x] **Step 4: Record and commit**

Append exact round-4 RED/GREEN evidence to the ignored Task 9 report, stage only scoped source/tests/plan changes, and commit after every verification gate is green.
