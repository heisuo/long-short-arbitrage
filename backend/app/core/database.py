from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from alembic.util.exc import CommandError
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.engine import Connection, Engine, make_url
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.schema_compat import (
    REVISION_SCHEMA_VALIDATORS,
    readonly_baseline_legacy_schema_mismatch,
)


BASELINE_REVISION = "20260806_00"


def _alembic_config(url: str) -> Config:
    backend_root = Path(__file__).resolve().parents[2]
    config = Config(str(backend_root / "alembic.ini"))
    config.set_main_option("script_location", str(backend_root / "alembic"))
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return config


def _stored_revision(connection: Connection) -> str:
    # This deployment supports one Alembic version row; branch merges are fail-closed.
    try:
        revisions = connection.exec_driver_sql("SELECT version_num FROM alembic_version").scalars().all()
    except SQLAlchemyError as error:
        raise RuntimeError("database Alembic version state is invalid") from error
    if len(revisions) != 1 or not revisions[0]:
        raise RuntimeError("database Alembic version state is invalid")
    return revisions[0]


def _registered_validator(script_directory, revision: str, validators=None):
    validators = REVISION_SCHEMA_VALIDATORS if validators is None else validators
    # This deployment supports one Alembic head; multiple heads are converted to a safe error.
    head_revision = script_directory.get_current_head()
    ancestor_revisions = {
        migration.revision
        for migration in script_directory.iterate_revisions(head_revision, "base")
    }
    if revision not in ancestor_revisions:
        raise RuntimeError("database Alembic revision is unsupported")
    if not ancestor_revisions <= validators.keys():
        raise RuntimeError("database Alembic revision has no registered schema validator")
    try:
        return validators[revision]
    except KeyError as error:
        raise RuntimeError("database Alembic revision has no registered schema validator") from error


def _current_schema_matches_application_metadata(connection: Connection) -> bool:
    from app.models import Base

    migration_context = MigrationContext.configure(
        connection,
        opts={"compare_type": True, "compare_server_default": True},
    )
    return not compare_metadata(migration_context, Base.metadata)


class Database:
    def __init__(self, url: str) -> None:
        database_url = make_url(url)
        is_sqlite = database_url.get_backend_name() == "sqlite"
        is_in_memory_sqlite = is_sqlite and (
            database_url.database in {None, "", ":memory:", "file::memory:"}
            or database_url.query.get("mode") == "memory"
        )
        connect_args = {"check_same_thread": False, "isolation_level": None} if is_sqlite else {}
        engine_options = {"poolclass": StaticPool} if is_in_memory_sqlite else {}
        self.engine = create_engine(url, connect_args=connect_args, future=True, **engine_options)
        if is_sqlite:
            event.listen(self.engine, "connect", self._enable_sqlite_foreign_keys)
            event.listen(self.engine, "begin", self._begin_sqlite_transaction)
        self._session_factory = sessionmaker(
            bind=self.engine,
            class_=Session,
            expire_on_commit=False,
            autoflush=False,
        )

    @staticmethod
    def _enable_sqlite_foreign_keys(dbapi_connection, _connection_record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    @staticmethod
    def _begin_sqlite_transaction(connection) -> None:
        migration_transaction = connection.info.pop("migration_transaction", False)
        immediate_transaction = connection.info.pop("immediate_transaction", False)
        mode = "BEGIN IMMEDIATE" if migration_transaction or immediate_transaction else "BEGIN"
        connection.exec_driver_sql(mode)

    def create_all(self) -> None:
        from app.models import Base

        Base.metadata.create_all(self.engine)

    def migrate(self) -> None:
        config = _alembic_config(str(self.engine.url))
        try:
            self._migrate(config)
        except CommandError as error:
            raise RuntimeError("database registered revision schema is invalid") from error

    def _migrate(self, config: Config) -> None:
        script_directory = ScriptDirectory.from_config(config)
        head_revision = script_directory.get_current_head()
        head_validator = _registered_validator(script_directory, head_revision)
        with self.engine.connect() as connection:
            connection.info["migration_transaction"] = True
            with connection.begin():
                self._migrate_connection(config, script_directory, head_validator, connection)

    def _migrate_connection(self, config, script_directory, head_validator, connection) -> None:
            config.attributes["connection"] = connection
            table_names = set(inspect(connection).get_table_names())

            if "alembic_version" not in table_names:
                if not table_names:
                    command.upgrade(config, "head")
                else:
                    mismatch = readonly_baseline_legacy_schema_mismatch(connection)
                    if mismatch is not None:
                        raise RuntimeError(
                            "database schema is neither empty nor a supported readonly "
                            f"baseline ({mismatch})"
                        )
                    command.stamp(config, BASELINE_REVISION)
            else:
                revision = _stored_revision(connection)
                validator = _registered_validator(script_directory, revision)
                mismatch = validator(connection)
                if mismatch is not None:
                    raise RuntimeError(
                        "versioned database schema is incompatible with registered revision "
                        f"validator ({mismatch})"
                    )

            command.upgrade(config, "head")
            head_mismatch = head_validator(connection)
            if head_mismatch is not None:
                raise RuntimeError(
                    "upgraded database schema is incompatible with registered head "
                    f"validator ({head_mismatch})"
                )
            if not _current_schema_matches_application_metadata(connection):
                raise RuntimeError("database schema does not match current application metadata")

    @contextmanager
    def session(self) -> Generator[Session, None, None]:
        session = self._session_factory()
        try:
            yield session
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    @contextmanager
    def immediate_session(self) -> Generator[Session, None, None]:
        connection = self.engine.connect()
        transaction = None
        session = None
        try:
            if connection.dialect.name == "sqlite":
                connection.info["immediate_transaction"] = True
            transaction = connection.begin()
            session = Session(
                bind=connection,
                expire_on_commit=False,
                autoflush=False,
            )
            yield session
            session.flush()
            transaction.commit()
        except Exception:
            if transaction is not None and transaction.is_active:
                transaction.rollback()
            raise
        finally:
            if session is not None:
                session.close()
            connection.close()


def check_database(engine: Engine) -> None:
    with engine.connect() as connection:
        connection.exec_driver_sql("SELECT 1")
