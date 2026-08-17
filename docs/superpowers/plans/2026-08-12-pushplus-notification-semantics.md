# PushPlus Notification Semantics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make position fills normal position-change messages, preserve critical execution errors, format trading decimals readably, and suppress duplicate error bursts without delayed catch-up notifications.

**Architecture:** Keep the durable outbox schema. Add an explicit in-memory notification type and validated presentation profile at enqueue, then specialize deduplication for immutable position-order events and 10-minute execution-error incidents. Enrich the live worker's producers with compact values and strategy/run identity; leave the dispatcher unchanged.

**Tech Stack:** Python 3.12, SQLAlchemy 2, pytest, SQLite, Docker Compose, Gate API v4, PushPlus.

---

### Task 1: Explicit notification presentation semantics

**Files:**
- Modify: `backend/app/services/notifications.py`
- Modify: `backend/app/api/notifications.py`
- Modify: `backend/app/worker.py`
- Test: `backend/tests/test_notification_outbox.py`
- Test: `backend/tests/test_notification_dispatcher.py`

- [ ] **Step 1: Write failing presentation tests**

Add tests which enqueue `position_change` and `execution_error` events and assert:

```python
assert position.title == "仓位变动 · SOXL_USDT · 空仓补仓"
assert position.priority == "normal"
assert error.title == "交易异常 · SOXL_USDT · 执行器已停写"
assert error.priority == "critical"
```

Update the shared event fixture and direct `NotificationEvent` constructions to require one of `position_change`, `execution_error`, `network`, `risk`, or `service`.

- [ ] **Step 2: Run tests and verify RED**

Run:

```bash
pytest -q backend/tests/test_notification_outbox.py -k 'position_change or execution_error'
```

Expected: failures because `NotificationEvent` has no type/headline contract and transaction events still use the global abnormal profile.

- [ ] **Step 3: Implement the validated presentation profile**

Add required `notification_type`, optional `headline`, and optional `incident_scope` to `NotificationEvent`. Validate type/category pairs using:

```python
_NOTIFICATION_PROFILE = {
    "position_change": ("transaction", "仓位变动", "normal"),
    "execution_error": ("transaction", "交易异常", "critical"),
    "network": ("network", "网络与恢复", "high"),
    "risk": ("risk", "风险告警", "critical"),
    "service": ("service", "服务故障", "high"),
}
```

Build titles as `label · symbol · headline` when symbol/headline exist, otherwise retain the stable event-code fallback. Persist priority from the type profile, not from category.

- [ ] **Step 4: Run notification tests**

```bash
pytest -q backend/tests/test_notification_outbox.py backend/tests/test_notification_dispatcher.py
```

Expected: all notification tests pass.

- [ ] **Step 5: Commit Task 1**

```bash
git add backend/app/services/notifications.py backend/app/api/notifications.py \
  backend/app/worker.py backend/tests/test_notification_outbox.py \
  backend/tests/test_notification_dispatcher.py
git commit -m "fix: distinguish position and error notifications"
```

### Task 2: Type-specific deduplication

**Files:**
- Modify: `backend/app/services/notifications.py`
- Test: `backend/tests/test_notification_outbox.py`

- [ ] **Step 1: Write failing incident tests**

Add these tests (the shared `_event` helper supplies the unchanged risk fields):

```python
def _execution_error(scope="run-12", code="live_execution_stale_market_data"):
    return _event(
        notification_type="execution_error",
        category="transaction",
        event_code=code,
        headline="执行器已停写",
        incident_scope=scope,
    )


def test_accepted_execution_error_is_suppressed_for_ten_minutes(tmp_path):
    database = _database(tmp_path, quiet_minutes=1)
    with database.session() as session:
        first = enqueue_notification(session, _execution_error(), now=NOW)
        first.status = "accepted"
        first.pushplus_message_id = "message-1"
        session.commit()
        first_id = first.id
    with database.session() as session:
        repeated = enqueue_notification(
            session, _execution_error(), now=NOW + timedelta(minutes=1)
        )
        session.commit()
        assert repeated.id == first_id
        assert repeated.repeat_count == 2
        assert len(session.scalars(select(NotificationOutbox)).all()) == 1


def test_execution_error_can_remind_after_ten_minutes(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        first = enqueue_notification(session, _execution_error(), now=NOW)
        first.status = "accepted"
        first.pushplus_message_id = "message-1"
        session.commit()
    reminder_at = NOW + timedelta(minutes=10, seconds=1)
    with database.session() as session:
        reminder = enqueue_notification(session, _execution_error(), now=reminder_at)
        session.commit()
        assert reminder.id != first.id
        assert reminder.status == "pending"
        assert reminder.next_attempt_at == reminder_at


def test_position_order_is_idempotent_without_time_limit(tmp_path):
    database = _database(tmp_path)
    event = _event(
        notification_type="position_change",
        category="transaction",
        event_code="position_change_order_48",
        headline="多仓首单",
    )
    with database.session() as session:
        first = enqueue_notification(session, event, now=NOW)
        first.status = "accepted"
        first.pushplus_message_id = "position-message"
        session.commit()
        first_id = first.id
    with database.session() as session:
        replay = enqueue_notification(session, event, now=NOW + timedelta(days=1))
        session.commit()
        assert replay.id == first_id
        assert len(session.scalars(select(NotificationOutbox)).all()) == 1


def test_different_run_or_error_code_sends_immediately(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        first = enqueue_notification(session, _execution_error(), now=NOW)
        second = enqueue_notification(
            session, _execution_error(scope="run-13"), now=NOW
        )
        third = enqueue_notification(
            session,
            _execution_error(code="live_execution_position_ledger_mismatch"),
            now=NOW,
        )
        session.commit()
        assert len({first.id, second.id, third.id}) == 3
        assert {first.next_attempt_at, second.next_attempt_at, third.next_attempt_at} == {NOW}
```

The first test must seed an accepted error, repeat it one minute later, and assert the same row ID, `repeat_count == 2`, and only one outbox row. The second must repeat after ten minutes plus one second and assert a second row due immediately. The third must replay one managed-order position event a day later and still find one row. The fourth must vary run scope and error code and get distinct immediate rows.

- [ ] **Step 2: Run tests and verify RED**

```bash
pytest -q backend/tests/test_notification_outbox.py -k 'execution_error or position_order'
```

Expected: accepted repeats create delayed rows under the old generic quiet-window behavior.

- [ ] **Step 3: Implement specialized deduplication**

For `execution_error`, use strategy + `incident_scope` + code as identity and a fixed 10-minute search window. Pending/retry rows update body and count; accepted rows update only the local count; dispatching rows return unchanged so repeats cannot refresh a stale claim. Never create a deferred row inside the window. After the window, create a new immediately due row.

For `position_change`, search all history for its unique managed-order event code and always return the existing row. Keep configurable quiet-window behavior for network, risk, and service.

- [ ] **Step 4: Run notification tests**

```bash
pytest -q backend/tests/test_notification_outbox.py backend/tests/test_notification_dispatcher.py
```

Expected: all pass; delivery retries and claim recovery remain unchanged.

- [ ] **Step 5: Commit Task 2**

```bash
git add backend/app/services/notifications.py backend/tests/test_notification_outbox.py
git commit -m "fix: suppress duplicate execution incidents"
```

### Task 3: Enrich live position and error messages

**Files:**
- Modify: `backend/app/services/live_execution_worker.py`
- Test: `backend/tests/test_execution_live_runtime.py`

- [ ] **Step 1: Write failing live-producer tests**

Add a test proving that a filled replenishment with canonical `Decimal("8.000000000000000000")` at `Decimal("136.110000000000000000")` creates a `position_change` whose title says `空仓补仓`, whose body contains `8 张` and `136.11`, and whose body does not contain `[已脱敏]`.

Add a test which seeds strategy 1/run 12, calls the live error sink, and asserts an `execution_error` with incident scope `run-12`, strategy/symbol context, critical title, and stable error code in the body.

- [ ] **Step 2: Run tests and verify RED**

```bash
pytest -q backend/tests/test_execution_live_runtime.py -k 'compact_values or strategy_run_context'
```

Expected: old messages are transaction-critical, numeric tails are redacted, and errors have no strategy/run context.

- [ ] **Step 3: Implement enriched producers**

Add a private compact finite-Decimal formatter. In `_notify_position_change`, create `notification_type="position_change"`, use `多仓`/`空仓` plus action as the headline, format quantity/price compactly, and include run/order IDs in the action.

Change `LiveExecutionNotificationSink.error` to accept strategy ID and optional run ID, load strategy/run context, select `incident_scope=f"run-{run_id}"` or `startup`, create `notification_type="execution_error"`, and include the stable error code in the summary. Pass current strategy/run identity from the worker exception handler.

- [ ] **Step 4: Run focused regression tests**

```bash
pytest -q backend/tests/test_execution_live_runtime.py \
  backend/tests/test_notification_outbox.py \
  backend/tests/test_notification_dispatcher.py
```

Expected: all pass.

- [ ] **Step 5: Commit Task 3**

```bash
git add backend/app/services/live_execution_worker.py \
  backend/tests/test_execution_live_runtime.py
git commit -m "fix: enrich live execution notifications"
```

### Task 4: Full verification and controlled deployment

**Files:**
- Verify: complete backend suite and production server.

- [ ] **Step 1: Run fresh local verification**

```bash
pytest -q backend/tests
python3 -m compileall -q backend/app
git diff --check
git status --short
```

Expected: all tests pass, compilation/diff checks exit 0, and the worktree is clean after commits.

- [ ] **Step 2: Back up and capture pre-deploy evidence**

On `p5-jp`, create timestamped SQLite and application backups, run `PRAGMA quick_check`, and record strategy/run state, Gate SOXL positions, local layers, and active ordinary/price orders. Abort if Gate/local quantities differ or an execution write is unresolved.

- [ ] **Step 3: Deploy without strategy control changes**

Stop only Worker, copy changed backend application files, rebuild API/Worker, recreate API and wait for health, then recreate Worker. Do not call start/close routes and do not create or close any Gate order.

- [ ] **Step 4: Verify recovery and semantics**

Confirm run remains `running`, Gate/local layers remain identical, no new initial order exists, Worker has no new error, outbox has no deployment-induced position/error event, and API/Web are healthy. Verify title/dedup through automated tests rather than generating a fake production execution error.

- [ ] **Step 5: Record evidence**

Update workspace memory with commits, test count, backup paths, run/Gate/local quantities, outbox state, and observation time. Never record credentials or tokens.
