from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from app.core.database import Database
from app.models import NotificationOutbox, NotificationSetting
from app.services.notifications import (
    NotificationEvent,
    apply_delivery_result,
    enqueue_notification,
)
from app.services.pushplus_client import PushPlusSendResult
from app.worker import ObserverNotificationSink


NOW = datetime(2026, 8, 9, 9, 0, tzinfo=timezone.utc)


def test_observer_notification_sink_uses_durable_deduplicated_outbox(tmp_path):
    database = _database(tmp_path, quiet_minutes=5)
    sink = ObserverNotificationSink(database, clock=lambda: NOW)

    sink.emit("observer_stream_disconnected")
    sink.emit("observer_stream_disconnected")

    with database.session() as session:
        events = session.scalars(select(NotificationOutbox)).all()
    assert len(events) == 1
    assert events[0].category == "network"
    assert events[0].event_code == "observer_stream_disconnected"
    assert events[0].repeat_count == 2


def _database(tmp_path, **setting_values):
    database = Database(f"sqlite:///{tmp_path / 'notification-outbox.db'}")
    database.migrate()
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted="encrypted-fixture",
                token_masked="••••ture",
                **setting_values,
            )
        )
        session.commit()
    return database


def _event(**changes):
    values = {
        "category": "risk",
        "notification_type": "risk",
        "environment": "testnet",
        "strategy_id": 7,
        "strategy_name": "SOXL 双向策略",
        "symbol": "SOXL_USDT",
        "side": "long",
        "event_code": "mmr_150",
        "summary": "MMR 进入 150% 风险区间",
        "action": "暂停该方向补仓",
    }
    values.update(changes)
    return NotificationEvent(**values)


def _execution_error(
    *,
    scope: str = "run-12",
    code: str = "live_execution_stale_market_data",
) -> NotificationEvent:
    return _event(
        notification_type="execution_error",
        category="transaction",
        event_code=code,
        headline="执行器已停写",
        incident_scope=scope,
    )


def test_enqueue_persists_safe_plaintext_event_with_category_priority(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        stored = enqueue_notification(session, _event(), now=NOW)
        session.commit()

    assert stored is not None
    assert stored.priority == "critical"
    assert stored.dedup_key == "7:long:mmr_150"
    assert "TestNet" in stored.body
    assert "SOXL 双向策略" in stored.body
    assert "SOXL_USDT" in stored.body
    assert "long" not in stored.body
    assert "多" in stored.body
    assert stored.status == "pending"
    assert stored.repeat_count == 1


def test_position_change_uses_normal_position_title(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        stored = enqueue_notification(
            session,
            _event(
                notification_type="position_change",
                category="transaction",
                event_code="position_change_order_48",
                headline="空仓补仓",
            ),
            now=NOW,
        )
        session.commit()

    assert stored.title == "仓位变动 · SOXL_USDT · 空仓补仓"
    assert stored.priority == "normal"


def test_execution_error_uses_critical_error_title(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        stored = enqueue_notification(
            session,
            _event(
                notification_type="execution_error",
                category="transaction",
                event_code="live_execution_stale_market_data",
                headline="执行器已停写",
                incident_scope="run-12",
            ),
            now=NOW,
        )
        session.commit()

    assert stored.title == "交易异常 · SOXL_USDT · 执行器已停写"
    assert stored.priority == "critical"


def test_enqueue_deduplicates_inside_quiet_window_and_creates_after_window(tmp_path):
    database = _database(tmp_path, quiet_minutes=5)
    with database.session() as session:
        first = enqueue_notification(session, _event(), now=NOW)
        first.status = "accepted"
        first.pushplus_message_id = "immutable-message"
        session.commit()
        first_id = first.id
        first_body = first.body
    with database.session() as session:
        repeated = enqueue_notification(
            session, _event(summary="同类风险仍存在"), now=NOW + timedelta(minutes=4)
        )
        session.commit()
        assert repeated.id != first_id
        assert repeated.repeat_count == 2
        assert repeated.occurred_at == NOW + timedelta(minutes=4)
        assert repeated.next_attempt_at == NOW + timedelta(minutes=5)
        assert "重复次数：2" in repeated.body
    with database.session() as session:
        repeated_again = enqueue_notification(
            session, _event(), now=NOW + timedelta(minutes=4, seconds=30)
        )
        session.commit()
        assert repeated_again.id == repeated.id
        assert repeated_again.repeat_count == 3
        assert "重复次数：3" in repeated_again.body
        original = session.get(NotificationOutbox, first_id)
        assert original.body == first_body
        assert original.repeat_count == 1
        assert original.pushplus_message_id == "immutable-message"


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
            session,
            _execution_error(),
            now=NOW + timedelta(minutes=1),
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
        first_id = first.id

    reminder_at = NOW + timedelta(minutes=10, seconds=1)
    with database.session() as session:
        reminder = enqueue_notification(
            session,
            _execution_error(),
            now=reminder_at,
        )
        session.commit()
        assert reminder.id != first_id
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
        replay = enqueue_notification(
            session,
            event,
            now=NOW + timedelta(days=1),
        )
        session.commit()
        assert replay.id == first_id
        assert len(session.scalars(select(NotificationOutbox)).all()) == 1


def test_different_run_or_error_code_sends_immediately(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        first = enqueue_notification(session, _execution_error(), now=NOW)
        second = enqueue_notification(
            session,
            _execution_error(scope="run-13"),
            now=NOW,
        )
        third = enqueue_notification(
            session,
            _execution_error(code="live_execution_position_ledger_mismatch"),
            now=NOW,
        )
        session.commit()

        assert len({first.id, second.id, third.id}) == 3
        assert {
            first.next_attempt_at,
            second.next_attempt_at,
            third.next_attempt_at,
        } == {NOW}


@pytest.mark.parametrize(
    ("category", "switch_name"),
    [
        ("transaction", "transaction_enabled"),
        ("network", "network_enabled"),
        ("risk", "risk_enabled"),
        ("service", "service_enabled"),
    ],
)
def test_enqueue_respects_each_category_switch(tmp_path, category, switch_name):
    database = _database(tmp_path, **{switch_name: False})
    with database.session() as session:
        assert enqueue_notification(
            session,
            _event(
                category=category,
                notification_type=(
                    "position_change" if category == "transaction" else category
                ),
            ),
            now=NOW,
        ) is None
        session.commit()
    with database.session() as session:
        assert session.scalar(select(NotificationOutbox.id)) is None


def test_enqueue_disabled_global_setting_never_creates_event(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'disabled.db'}")
    database.migrate()
    with database.session() as session:
        session.add(NotificationSetting(id=1, enabled=False))
        session.commit()
    with database.session() as session:
        assert enqueue_notification(session, _event(), now=NOW) is None


def test_enqueue_redacts_long_secret_like_values_from_title_and_body(tmp_path):
    database = _database(tmp_path)
    secret = "fixtureSecretValueThatMustNeverAppear123"
    with database.session() as session:
        stored = enqueue_notification(
            session,
            _event(strategy_name=secret, summary=f"请求失败 {secret}"),
            now=NOW,
        )
        session.commit()
    rendered = f"{stored.title}\n{stored.body}"
    assert secret not in rendered
    assert "[已脱敏]" in rendered


def test_enqueue_redacts_shortest_valid_secret_like_value(tmp_path):
    database = _database(tmp_path)
    secret = "Abcdef1234567890"
    with database.session() as session:
        stored = enqueue_notification(
            session,
            _event(summary=f"请求失败 {secret}"),
            now=NOW,
        )
        session.commit()

    assert secret not in stored.body
    assert "[已脱敏]" in stored.body


def test_outbox_capacity_evicts_noncritical_unsent_before_critical(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        enqueue_notification(
            session, _event(event_code="critical_a"), now=NOW, capacity=2
        )
        enqueue_notification(
            session,
            _event(
                category="network",
                notification_type="network",
                event_code="network_a",
                side=None,
                strategy_id=None,
                evictable=True,
            ),
            now=NOW + timedelta(seconds=1),
            capacity=2,
        )
        inserted = enqueue_notification(
            session,
            _event(event_code="critical_b"),
            now=NOW + timedelta(seconds=2),
            capacity=2,
        )
        session.commit()

        assert inserted is not None
        events = list(session.scalars(select(NotificationOutbox)))
        assert {event.event_code for event in events} == {"critical_a", "critical_b"}
        assert session.get(NotificationSetting, 1).dropped_count == 1


def test_outbox_capacity_evicts_service_test_before_new_risk_event(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        for index in range(2):
            enqueue_notification(
                session,
                _event(
                    category="service",
                    notification_type="service",
                    event_code=f"test_message_{index}",
                    strategy_id=None,
                    side=None,
                    evictable=True,
                ),
                now=NOW + timedelta(seconds=index),
                deduplicate=False,
                capacity=2,
            )
        critical = enqueue_notification(
            session,
            _event(event_code="risk_must_win"),
            now=NOW + timedelta(seconds=3),
            capacity=2,
        )
        session.commit()

        assert critical is not None
        events = list(session.scalars(select(NotificationOutbox)))
        assert len(events) == 2
        assert any(event.event_code == "risk_must_win" for event in events)
        assert sum(event.evictable for event in events) == 1
        assert session.get(NotificationSetting, 1).dropped_count == 1


def test_critical_notification_cannot_be_marked_evictable(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        with pytest.raises(ValueError, match="evictable"):
            enqueue_notification(
                session,
                _event(evictable=True),
                now=NOW,
            )


def test_outbox_capacity_drops_new_noncritical_when_only_critical_is_retained(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        for index in range(2):
            enqueue_notification(
                session,
                _event(event_code=f"critical_{index}"),
                now=NOW + timedelta(seconds=index),
                capacity=2,
            )
        dropped = enqueue_notification(
            session,
            _event(
                category="service",
                notification_type="service",
                event_code="noncritical_overflow",
                side=None,
                strategy_id=None,
            ),
            now=NOW + timedelta(seconds=3),
            capacity=2,
        )
        session.commit()

        assert dropped is None
        assert session.scalar(select(NotificationSetting.dropped_count)) == 1
        assert session.scalar(select(NotificationOutbox).where(
            NotificationOutbox.event_code == "noncritical_overflow"
        )) is None


def test_outbox_capacity_never_evicts_existing_critical_events(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        for index in range(2):
            enqueue_notification(
                session,
                _event(event_code=f"retained_critical_{index}"),
                now=NOW + timedelta(seconds=index),
                capacity=2,
            )
        overflow = enqueue_notification(
            session,
            _event(event_code="critical_overflow"),
            now=NOW + timedelta(seconds=3),
            capacity=2,
        )
        session.commit()

        assert overflow is None
        assert {
            event.event_code for event in session.scalars(select(NotificationOutbox))
        } == {"retained_critical_0", "retained_critical_1"}
        assert session.get(NotificationSetting, 1).dropped_count == 1


def test_enqueue_rejects_invalid_identity_before_database_write(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        with pytest.raises(ValueError):
            enqueue_notification(session, _event(side="both"), now=NOW)
        with pytest.raises(ValueError):
            enqueue_notification(session, _event(event_code="bad code"), now=NOW)
        assert session.scalar(select(NotificationOutbox.id)) is None


def test_delivery_result_accepts_message_and_clears_claim(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        event = enqueue_notification(session, _event(), now=NOW)
        event.status = "dispatching"
        event.claim_token = "claim-a"
        session.commit()
        event_id = event.id
    with database.session() as session:
        stored = apply_delivery_result(
            session,
            event_id,
            "claim-a",
            PushPlusSendResult(True, False, message_id="message-1", business_code=200),
            now=NOW + timedelta(seconds=1),
        )
        session.commit()
        assert stored.status == "accepted"
        assert stored.attempt_count == 1
        assert stored.claim_token is None
        assert stored.pushplus_message_id == "message-1"
        assert stored.error_code is None


def test_delivery_retry_uses_bounded_backoff_and_third_failure_is_terminal(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        event = enqueue_notification(session, _event(), now=NOW)
        event.status = "dispatching"
        event.claim_token = "claim-1"
        session.commit()
        event_id = event.id

    expected_delays = (10, 30)
    for attempt, delay in enumerate(expected_delays, start=1):
        clock = NOW + timedelta(minutes=attempt)
        with database.session() as session:
            stored = apply_delivery_result(
                session,
                event_id,
                f"claim-{attempt}",
                PushPlusSendResult(False, True, error_code="transport_error"),
                now=clock,
            )
            session.commit()
            assert stored.status == "retry"
            assert stored.attempt_count == attempt
            assert stored.next_attempt_at == clock + timedelta(seconds=delay)
            stored.status = "dispatching"
            stored.claim_token = f"claim-{attempt + 1}"
            session.commit()

    with database.session() as session:
        stored = apply_delivery_result(
            session,
            event_id,
            "claim-3",
            PushPlusSendResult(False, True, error_code="transport_error"),
            now=NOW + timedelta(minutes=3),
        )
        session.commit()
        assert stored.status == "failed"
        assert stored.attempt_count == 3
        assert stored.claim_token is None
        assert stored.error_code == "retry_exhausted"


def test_mandatory_execution_error_enters_slow_retry_after_fast_attempts(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        event = enqueue_notification(session, _execution_error(), now=NOW)
        event.status = "dispatching"
        event.claim_token = "claim-1"
        session.commit()
        event_id = event.id

    for attempt in range(1, 4):
        clock = NOW + timedelta(minutes=attempt)
        with database.session() as session:
            stored = apply_delivery_result(
                session,
                event_id,
                f"claim-{attempt}",
                PushPlusSendResult(False, True, error_code="transport_error"),
                now=clock,
            )
            session.commit()
            if attempt < 3:
                stored.status = "dispatching"
                stored.claim_token = f"claim-{attempt + 1}"
                session.commit()

    with database.session() as session:
        stored = session.get(NotificationOutbox, event_id)
        assert stored.status == "retry"
        assert stored.attempt_count == 0
        assert stored.next_attempt_at == NOW + timedelta(minutes=8)
        assert stored.error_code == "extended_retry"


def test_delivery_result_rejects_stale_claim_and_nonretryable_is_terminal(tmp_path):
    database = _database(tmp_path)
    with database.session() as session:
        event = enqueue_notification(session, _event(), now=NOW)
        event.status = "dispatching"
        event.claim_token = "right-claim"
        session.commit()
        event_id = event.id
    with database.session() as session:
        with pytest.raises(ValueError):
            apply_delivery_result(
                session,
                event_id,
                "wrong-claim",
                PushPlusSendResult(False, False, error_code="business_rejected"),
                now=NOW,
            )
        session.rollback()
    with database.session() as session:
        stored = apply_delivery_result(
            session,
            event_id,
            "right-claim",
            PushPlusSendResult(False, False, error_code="business_rejected"),
            now=NOW,
        )
        session.commit()
        assert stored.status == "failed"
        assert stored.attempt_count == 1
        assert stored.error_code == "business_rejected"
