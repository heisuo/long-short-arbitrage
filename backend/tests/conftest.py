from collections.abc import Generator
import os

import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient

os.environ.setdefault("APP_MASTER_KEY", Fernet.generate_key().decode())
os.environ.setdefault("DATABASE_URL", "sqlite:////tmp/gate-quant-console-tests.db")

from app.core.config import Settings
from app.core.database import Database
from app.main import create_app


@pytest.fixture
def test_context(tmp_path) -> Generator[tuple[TestClient, Database, Settings], None, None]:
    settings = Settings(
        app_master_key=Fernet.generate_key().decode(),
        database_url=f"sqlite:///{tmp_path / 'api.db'}",
        session_secure=False,
        notification_dispatch_enabled=False,
    )
    database = Database(settings.database_url)
    app = create_app(settings=settings, database=database)
    with TestClient(app) as client:
        yield client, database, settings


@pytest.fixture
def client(test_context) -> TestClient:
    return test_context[0]
