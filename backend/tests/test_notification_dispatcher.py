import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from app.core.database import Database
from app.core.security import SecretBox
from app.models import NotificationOutbox, NotificationSetting
from app.services.notification_dispatcher import (
    NotificationDispatcher,
    claim_next_notification,
    recover_stale_notification_claims,
)
from app.services.notifications import NotificationEvent, enqueue_notification
from app.services.pushplus_client import PushPlusSendResult


NOW = datetime(2026, 8, 9, 10, 0, tzinfo=timezone.utc)
TOKEN = "fixture_pushplus_token_1234567890"


def _seed(database, secret_box):
    with database.session() as session:
        session.add(
            NotificationSetting(
                id=1,
                enabled=True,
                token_encrypted=secret_box.encrypt(TOKEN),
                token_masked="••••7890",
            )
        )
        session.flush()
        for category, event_code in (("network", "ws_down"), ("risk", "mmr_150")):
            enqueue_notification(
                session,
                NotificationEvent(
                    category=category,
                    notification_type=category,
                    environment="testnet",
                    event_code=event_code,
                    summary="安全摘要",
                    action="安全动作",
                ),
                now=NOW,
            )
        session.commit()


def test_claim_next_is_priority_ordered_and_single_use_under_concurrency(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'claim.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda claim: claim_next_notification(database, claim, now=NOW),
                ("claim-a", "claim-b"),
            )
        )

    claimed = [item for item in results if item is not None]
    assert len(claimed) == 2
    assert {item.id for item in claimed} == {1, 2}
    assert {item.claim_token for item in claimed} == {"claim-a", "claim-b"}
    assert {item.priority for item in claimed} == {"critical", "high"}


class FakePushPlusClient:
    def __init__(self, result):
        self.result = result
        self.calls = []

    async def send(self, token, title, content):
        self.calls.append((token, title, content))
        return self.result


def test_dispatch_once_decrypts_locally_and_persists_accepted_result(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'accepted.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    client = FakePushPlusClient(
        PushPlusSendResult(True, False, message_id="message-accepted", business_code=200)
    )
    dispatcher = NotificationDispatcher(database, secret_box, client, clock=lambda: NOW)

    assert asyncio.run(dispatcher.dispatch_once()) is True

    assert len(client.calls) == 1
    assert client.calls[0][0] == TOKEN
    with database.session() as session:
        risk = session.get(NotificationOutbox, 2)
        assert risk.status == "accepted"
        assert risk.pushplus_message_id == "message-accepted"
        assert session.get(NotificationSetting, 1).last_request_status == "accepted"


def test_dispatch_once_reloads_disabled_config_and_skips_without_network(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'disabled-dispatch.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    with database.session() as session:
        setting = session.get(NotificationSetting, 1)
        setting.enabled = False
        session.commit()
    client = FakePushPlusClient(PushPlusSendResult(True, False, message_id="unused"))
    dispatcher = NotificationDispatcher(database, secret_box, client, clock=lambda: NOW)

    assert asyncio.run(dispatcher.dispatch_once()) is True

    assert client.calls == []
    with database.session() as session:
        event = session.get(NotificationOutbox, 2)
        assert event.status == "skipped"
        assert event.claim_token is None


def test_dispatch_once_failure_requeues_and_respects_due_time(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'retry-dispatch.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    client = FakePushPlusClient(
        PushPlusSendResult(False, True, error_code="transport_error")
    )
    clock_value = [NOW]
    dispatcher = NotificationDispatcher(
        database, secret_box, client, clock=lambda: clock_value[0]
    )

    assert asyncio.run(dispatcher.dispatch_once()) is True
    assert asyncio.run(dispatcher.dispatch_once()) is True  # second, lower-priority event
    assert asyncio.run(dispatcher.dispatch_once()) is False
    clock_value[0] = NOW + timedelta(seconds=10)
    assert asyncio.run(dispatcher.dispatch_once()) is True

    with database.session() as session:
        assert session.get(NotificationOutbox, 2).attempt_count == 2


def test_dispatch_retry_delay_starts_after_network_attempt_finishes(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'completion-clock.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    clock_value = [NOW]

    class AdvancingClient(FakePushPlusClient):
        async def send(self, token, title, content):
            clock_value[0] = NOW + timedelta(seconds=20)
            return await super().send(token, title, content)

    client = AdvancingClient(
        PushPlusSendResult(False, True, error_code="transport_error")
    )
    dispatcher = NotificationDispatcher(
        database, secret_box, client, clock=lambda: clock_value[0]
    )

    assert asyncio.run(dispatcher.dispatch_once()) is True

    with database.session() as session:
        event = session.get(NotificationOutbox, 2)
        assert event.next_attempt_at == NOW + timedelta(seconds=30)
        assert session.get(NotificationSetting, 1).last_request_at == (
            NOW + timedelta(seconds=20)
        )


def test_dispatch_network_call_runs_after_database_claim_transaction_closed(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'no-held-transaction.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)

    class WritingClient(FakePushPlusClient):
        async def send(self, token, title, content):
            with database.engine.begin() as connection:
                connection.exec_driver_sql(
                    "UPDATE notification_settings SET version=version+1 WHERE id=1"
                )
            return await super().send(token, title, content)

    client = WritingClient(PushPlusSendResult(True, False, message_id="message"))
    dispatcher = NotificationDispatcher(database, secret_box, client, clock=lambda: NOW)

    assert asyncio.run(dispatcher.dispatch_once()) is True
    assert len(client.calls) == 1


def test_recover_stale_notification_claims_requeues_interrupted_work(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'stale-claim.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    claimed = claim_next_notification(database, "interrupted-worker", now=NOW)
    assert claimed is not None
    with database.session() as session:
        event = session.get(NotificationOutbox, claimed.id)
        event.updated_at = NOW - timedelta(seconds=61)
        session.commit()

    assert recover_stale_notification_claims(database, now=NOW) == 1

    with database.session() as session:
        event = session.get(NotificationOutbox, claimed.id)
        assert event.status == "retry"
        assert event.claim_token is None
        assert event.next_attempt_at == NOW
        assert event.error_code == "dispatcher_restarted"
        assert event.attempt_count == 0


def test_dispatch_once_converts_unexpected_client_error_to_retry(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'client-exception.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)

    class ExplodingClient:
        async def send(self, token, title, content):
            raise RuntimeError("fixture exception that must not escape")

    dispatcher = NotificationDispatcher(
        database, secret_box, ExplodingClient(), clock=lambda: NOW
    )

    assert asyncio.run(dispatcher.dispatch_once()) is True

    with database.session() as session:
        event = session.get(NotificationOutbox, 2)
        assert event.status == "retry"
        assert event.claim_token is None
        assert event.error_code == "unexpected_client_error"
        assert event.attempt_count == 1


def test_run_recovers_claim_that_becomes_stale_after_startup(tmp_path):
    from cryptography.fernet import Fernet

    database = Database(f"sqlite:///{tmp_path / 'runtime-stale.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    _seed(database, secret_box)
    client = FakePushPlusClient(
        PushPlusSendResult(True, False, message_id="runtime-recovered")
    )
    dispatcher = NotificationDispatcher(
        database,
        secret_box,
        client,
        clock=lambda: NOW,
        interval_seconds=0.1,
    )

    async def scenario():
        task = asyncio.create_task(dispatcher.run())
        await asyncio.sleep(0.05)
        with database.session() as session:
            event = enqueue_notification(
                session,
                NotificationEvent(
                    category="service",
                    notification_type="service",
                    environment="system",
                    event_code="runtime_stale",
                    summary="运行中断发送",
                    action="等待后台恢复",
                ),
                now=NOW,
            )
            event.status = "dispatching"
            event.claim_token = "orphaned-runtime-claim"
            event.updated_at = NOW - timedelta(seconds=61)
            session.commit()
            event_id = event.id
        await asyncio.sleep(0.2)
        dispatcher.stop()
        await task
        return event_id

    event_id = asyncio.run(scenario())

    with database.session() as session:
        event = session.get(NotificationOutbox, event_id)
        assert event.status == "accepted"
        assert event.pushplus_message_id == "runtime-recovered"
