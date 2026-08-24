from datetime import datetime, timezone

import pytest
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.models import NotificationOutbox, NotificationSetting


def test_notification_head_creates_settings_and_outbox_tables(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'notifications.db'}")

    database.migrate()

    assert {"notification_settings", "notification_outbox"} <= set(
        inspect(database.engine).get_table_names()
    )
    with database.engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT version_num FROM alembic_version"
        ).scalar_one() == "20260825_17"


def test_notification_settings_defaults_are_safe_and_global(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'settings.db'}")
    database.migrate()

    with database.session() as session:
        setting = NotificationSetting(id=1)
        session.add(setting)
        session.commit()
        session.refresh(setting)

        assert setting.enabled is False
        assert setting.token_encrypted is None
        assert setting.token_masked is None
        assert setting.transaction_enabled is True
        assert setting.network_enabled is True
        assert setting.risk_enabled is True
        assert setting.service_enabled is True
        assert setting.quiet_minutes == 5
        assert setting.dropped_count == 0
        assert setting.version == 1

    with database.session() as session:
        session.add(NotificationSetting(id=2))
        with pytest.raises(IntegrityError):
            session.commit()


@pytest.mark.parametrize(
    "setting",
    [
        NotificationSetting(id=1, enabled=True),
        NotificationSetting(id=1, token_encrypted="cipher", token_masked=None),
        NotificationSetting(id=1, token_encrypted=None, token_masked="••••abcd"),
        NotificationSetting(id=1, quiet_minutes=0),
        NotificationSetting(id=1, quiet_minutes=61),
        NotificationSetting(id=1, dropped_count=-1),
    ],
)
def test_notification_settings_reject_unsafe_state(tmp_path, setting):
    database = Database(f"sqlite:///{tmp_path / f'bad-setting-{id(setting)}.db'}")
    database.migrate()

    with database.session() as session:
        session.add(setting)
        with pytest.raises(IntegrityError):
            session.commit()


def test_notification_outbox_enforces_bounded_delivery_state(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'outbox.db'}")
    database.migrate()
    occurred_at = datetime(2026, 8, 9, 8, 0, tzinfo=timezone.utc)

    with database.session() as session:
        event = NotificationOutbox(
            category="risk",
            priority="critical",
            dedup_key="strategy:1:long:mmr_150",
            environment="testnet",
            strategy_id=1,
            side="long",
            event_code="mmr_150",
            title="风险阈值告警",
            body="策略已暂停补仓",
            occurred_at=occurred_at,
            next_attempt_at=occurred_at,
        )
        session.add(event)
        session.commit()
        session.refresh(event)
        assert event.status == "pending"
        assert event.attempt_count == 0
        assert event.repeat_count == 1
        assert event.evictable is False

    invalid = (
        {"category": "unknown"},
        {"priority": "unknown"},
        {"status": "unknown"},
        {"attempt_count": 4},
        {"repeat_count": 0},
        {"side": "both"},
        {"category": "risk", "priority": "critical", "evictable": True},
    )
    for index, change in enumerate(invalid):
        values = {
            "category": "service",
            "priority": "high",
            "dedup_key": f"system:none:none:bad-{index}",
            "environment": "system",
            "strategy_id": None,
            "side": None,
            "event_code": f"bad_{index}",
            "title": "服务告警",
            "body": "安全摘要",
            "occurred_at": occurred_at,
            "next_attempt_at": occurred_at,
            **change,
        }
        with database.session() as session:
            session.add(NotificationOutbox(**values))
            with pytest.raises(IntegrityError):
                session.commit()
