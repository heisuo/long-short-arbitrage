from __future__ import annotations

from collections.abc import Callable
import re

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    UniqueConstraint,
    inspect,
    text,
)
from sqlalchemy.engine import Connection


READONLY_BASELINE_METADATA = MetaData()
UTC_SERVER_DEFAULT_SQL = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"

users = Table(
    "users",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column("password_hash", String(512), nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    ],
)
api_connections = Table(
    "api_connections",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column("name", String(120), nullable=False, unique=True),
        Column("environment", String(16), nullable=False),
        Column("api_key_masked", String(64), nullable=False),
        Column("api_key_encrypted", Text(), nullable=False),
        Column("api_secret_encrypted", Text(), nullable=False),
        Column("status", String(16), nullable=False),
        Column("permission_summary", Text(), nullable=True),
        Column("last_tested_at", DateTime(timezone=True), nullable=True),
        Column("last_error_code", String(120), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    ],
)
contract_cache = Table(
    "contract_cache",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column("environment", String(16), nullable=False),
        Column("settle", String(16), nullable=False),
        Column("symbol", String(80), nullable=False),
        Column("status", String(32), nullable=False),
        Column("mark_price", Numeric(36, 18), nullable=True),
        Column("funding_rate", Numeric(36, 18), nullable=True),
        Column("quanto_multiplier", Numeric(36, 18), nullable=False),
        Column("order_size_min", Numeric(36, 18), nullable=False),
        Column("order_size_max", Numeric(36, 18), nullable=True),
        Column("order_size_step", Numeric(36, 18), nullable=False),
        Column("price_precision", Integer(), nullable=False),
        Column("leverage_max", Numeric(18, 8), nullable=False),
        Column("raw_version", String(64), nullable=True),
        Column("synced_at", DateTime(timezone=True), nullable=False),
        UniqueConstraint("environment", "settle", "symbol", name="uq_contract_environment"),
    ],
)
Index("ix_contract_cache_environment", contract_cache.c.environment)
Index("ix_contract_cache_symbol", contract_cache.c.symbol)
sessions = Table(
    "sessions",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column(
            "user_id", ForeignKey("users.id", ondelete="CASCADE"), nullable=False
        ),
        Column("token_hash", String(64), nullable=False),
        Column("csrf_token_hash", String(64), nullable=False),
        Column("expires_at", DateTime(timezone=True), nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("last_seen_at", DateTime(timezone=True), nullable=False),
    ],
)
Index("ix_sessions_token_hash", sessions.c.token_hash, unique=True)
strategy_configs = Table(
    "strategy_configs",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column("name", String(160), nullable=False),
        Column(
            "api_connection_id", ForeignKey("api_connections.id", ondelete="RESTRICT"), nullable=False
        ),
        Column("symbol", String(80), nullable=False),
        Column("settle", String(16), nullable=False),
        Column("direction", String(16), nullable=False),
        Column("cycle_mode", String(16), nullable=False),
        Column("leverage", Numeric(18, 8), nullable=False),
        Column("base_margin_usdt", Numeric(24, 8), nullable=False),
        Column("opening_double_enabled", Boolean(), nullable=False),
        Column("first_order_share", Numeric(8, 6), nullable=False),
        Column("max_layers", Integer(), nullable=False),
        Column("risk_warning_layer", Integer(), nullable=False),
        Column("status", String(16), nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    ],
)
replenishment_rules = Table(
    "replenishment_rules",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column(
            "strategy_id", ForeignKey("strategy_configs.id", ondelete="CASCADE"), nullable=False
        ),
        Column("layer_no", Integer(), nullable=False),
        Column("quantity_multiple", Numeric(18, 8), nullable=False),
        Column("price_gap_rate", Numeric(18, 8), nullable=False),
        Column("callback_rate", Numeric(18, 8), nullable=False),
        UniqueConstraint("strategy_id", "layer_no", name="uq_strategy_layer"),
    ],
)
Index("ix_replenishment_rules_strategy_id", replenishment_rules.c.strategy_id)
take_profit_tiers = Table(
    "take_profit_tiers",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column(
            "strategy_id", ForeignKey("strategy_configs.id", ondelete="CASCADE"), nullable=False
        ),
        Column("tier_no", Integer(), nullable=False),
        Column("activation_profit_rate", Numeric(18, 8), nullable=False),
        Column("peak_drawdown_rate", Numeric(18, 8), nullable=False),
        UniqueConstraint("strategy_id", "tier_no", name="uq_strategy_tier"),
    ],
)
Index("ix_take_profit_tiers_strategy_id", take_profit_tiers.c.strategy_id)
audit_logs = Table(
    "audit_logs",
    READONLY_BASELINE_METADATA,
    *[
        Column("id", Integer(), primary_key=True),
        Column("event_type", String(80), nullable=False),
        Column("result", String(24), nullable=False),
        Column(
            "actor_user_id", ForeignKey("users.id", ondelete="SET NULL"), nullable=True
        ),
        Column("resource_type", String(80), nullable=True),
        Column("resource_id", String(80), nullable=True),
        Column("redacted_detail", Text(), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    ],
)
Index("ix_audit_logs_event_type", audit_logs.c.event_type)

READONLY_BASELINE_TABLES = frozenset(READONLY_BASELINE_METADATA.tables)


def _type_fingerprint(column_type) -> tuple[type, int | None, int | None, int | None]:
    return (
        column_type._type_affinity,
        getattr(column_type, "length", None),
        getattr(column_type, "precision", None),
        getattr(column_type, "scale", None),
    )


def _expression_fingerprint(value) -> str:
    return " ".join(str(value).split())


def _strip_outer_parentheses(value: str) -> str:
    normalized = value.strip()
    while normalized.startswith("(") and normalized.endswith(")"):
        depth = 0
        enclosed = True
        for index, character in enumerate(normalized):
            if character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
                if depth == 0 and index != len(normalized) - 1:
                    enclosed = False
                    break
        if not enclosed or depth != 0:
            break
        normalized = normalized[1:-1].strip()
    return normalized


def _server_default_fingerprint(value, column_type) -> str | None:
    if value is None:
        return None
    normalized = _strip_outer_parentheses(_expression_fingerprint(value))
    if len(normalized) >= 2 and normalized[0] in {"'", '"'} and normalized[-1] == normalized[0]:
        quote = normalized[0]
        return f"string:{normalized[1:-1].replace(quote * 2, quote)}"

    keyword = normalized.upper()
    if keyword == "CURRENT_TIMESTAMP":
        return "current-timestamp"
    if column_type._type_affinity is Boolean:
        if keyword in {"TRUE", "1"}:
            return "boolean:true"
        if keyword in {"FALSE", "0"}:
            return "boolean:false"
    return f"expression:{normalized}"


def _fk_action(value: str | None) -> str | None:
    return None if value is None or value.upper() == "NO ACTION" else value.upper()


def _expected_foreign_keys(table: Table) -> set[tuple[tuple[str, ...], str, tuple[str, ...], str | None, str | None, bool, str | None]]:
    return {
        (
            tuple(element.parent.name for element in constraint.elements),
            constraint.elements[0].column.table.name,
            tuple(element.column.name for element in constraint.elements),
            _fk_action(constraint.ondelete),
            _fk_action(constraint.onupdate),
            bool(constraint.deferrable),
            (constraint.initially or "").upper() or None,
        )
        for constraint in table.foreign_key_constraints
    }


def _sqlite_fk_timing_options(connection: Connection, table_name: str) -> dict[tuple[str, ...], tuple[bool, str | None]]:
    """SQLite reflection omits FK timing, so parse each top-level FK clause."""
    if connection.dialect.name != "sqlite":
        return {}
    sql = _sqlite_table_sql(connection, table_name)
    start = sql.find("(")
    depth = 0
    items: list[str] = []
    item_start = start + 1
    for index, character in enumerate(sql[start + 1 :], start + 1):
        if character == "(":
            depth += 1
        elif character == ")":
            if depth == 0:
                items.append(sql[item_start:index])
                break
            depth -= 1
        elif character == "," and depth == 0:
            items.append(sql[item_start:index])
            item_start = index + 1
    timings: dict[tuple[str, ...], tuple[bool, str | None]] = {}
    for item in items:
        match = re.match(r"\s*FOREIGN\s+KEY\s*\(([^)]*)\)", item, re.IGNORECASE)
        if match is None:
            continue
        columns = tuple(part.strip().strip('"') for part in match.group(1).split(","))
        upper_item = item.upper()
        timings[columns] = (
            re.search(r"\bDEFERRABLE\b", upper_item) is not None
            and re.search(r"\bNOT\s+DEFERRABLE\b", upper_item) is None,
            "DEFERRED" if re.search(r"\bINITIALLY\s+DEFERRED\b", upper_item) else "IMMEDIATE" if re.search(r"\bINITIALLY\s+IMMEDIATE\b", upper_item) else None,
        )
    return timings


def _actual_foreign_keys(inspector, table_name: str, connection: Connection) -> set[tuple[tuple[str, ...], str, tuple[str, ...], str | None, str | None, bool, str | None]]:
    sqlite_timings = _sqlite_fk_timing_options(connection, table_name)
    return {
        (
            tuple(foreign_key["constrained_columns"]),
            foreign_key["referred_table"],
            tuple(foreign_key["referred_columns"]),
            _fk_action(foreign_key.get("options", {}).get("ondelete")),
            _fk_action(foreign_key.get("options", {}).get("onupdate")),
            bool(foreign_key.get("options", {}).get("deferrable", sqlite_timings.get(tuple(foreign_key["constrained_columns"]), (False, None))[0])),
            (foreign_key.get("options", {}).get("initially") or sqlite_timings.get(tuple(foreign_key["constrained_columns"]), (False, None))[1] or "").upper() or None,
        )
        for foreign_key in inspector.get_foreign_keys(table_name)
    }


def _expected_unique_constraints(table: Table) -> set[tuple[str | None, tuple[str, ...]]]:
    return {
        (constraint.name, tuple(column.name for column in constraint.columns))
        for constraint in table.constraints
        if isinstance(constraint, UniqueConstraint)
    }


def _actual_unique_constraints(inspector, table_name: str) -> set[tuple[str | None, tuple[str, ...]]]:
    return {
        (constraint["name"], tuple(constraint["column_names"]))
        for constraint in inspector.get_unique_constraints(table_name)
    }


def _expected_indexes(table: Table) -> set[tuple[str, tuple[str, ...], bool, tuple[tuple[str, str], ...]]]:
    return {
        (
            index.name,
            tuple(column.name for column in index.columns),
            index.unique,
            tuple(
                sorted(
                    (f"{dialect}_{key}", _expression_fingerprint(value))
                    for dialect in index.dialect_options
                    for key, value in index.dialect_options[dialect].items()
                    if value is not None
                )
            ),
        )
        for index in table.indexes
    }


def _actual_indexes(inspector, table_name: str) -> set[tuple[str, tuple[str, ...], bool, tuple[tuple[str, str], ...]]]:
    return {
        (
            index["name"],
            tuple(index["column_names"]),
            bool(index["unique"]),
            tuple(
                sorted(
                    (key, _expression_fingerprint(value))
                    for key, value in index.get("dialect_options", {}).items()
                    if value is not None
                )
            ),
        )
        for index in inspector.get_indexes(table_name)
    }


def _expected_checks(table: Table) -> set[tuple[str | None, str]]:
    return {
        (constraint.name, _expression_fingerprint(constraint.sqltext))
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    }


def _actual_checks(inspector, table_name: str) -> set[tuple[str | None, str]]:
    return {
        (constraint["name"], _expression_fingerprint(constraint["sqltext"]))
        for constraint in inspector.get_check_constraints(table_name)
    }


def _alembic_version_table_mismatch(inspector) -> str | None:
    columns = inspector.get_columns("alembic_version")
    if [column["name"] for column in columns] != ["version_num"]:
        return "version-table"
    column = columns[0]
    if (
        column["nullable"]
        or _type_fingerprint(column["type"]) != _type_fingerprint(String(32))
        or column["default"] is not None
    ):
        return "version-table"
    primary_key = inspector.get_pk_constraint("alembic_version")
    if (
        tuple(primary_key["constrained_columns"]) != ("version_num",)
        or primary_key["name"] != "alembic_version_pkc"
    ):
        return "version-table"
    if inspector.get_unique_constraints("alembic_version"):
        return "version-table"
    if inspector.get_indexes("alembic_version"):
        return "version-table"
    if inspector.get_check_constraints("alembic_version"):
        return "version-table"
    return None


def _sqlite_schema_object_fingerprint(sql: str) -> str:
    return _expression_fingerprint(sql).removesuffix(";")


def _sqlite_schema_objects_mismatch(
    connection: Connection,
    expected: frozenset[tuple[str, str, str, str]],
) -> bool:
    if connection.dialect.name != "sqlite":
        return False
    actual = {
        (
            row.type,
            row.name,
            row.tbl_name,
            _sqlite_schema_object_fingerprint(row.sql or ""),
        )
        for row in connection.exec_driver_sql(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE type IN ('trigger', 'view')"
        )
    }
    return actual != expected


def _sqlite_table_sql(connection: Connection, table_name: str) -> str:
    return connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", (table_name,)
    ).scalar_one()


def _sqlite_sql_has_comment_outside_string_literal(sql: str) -> bool:
    """Detect SQLite comments without treating quoted DEFAULT/CHECK text as syntax."""
    in_string_literal = False
    index = 0
    while index < len(sql):
        character = sql[index]
        if character == "'":
            if in_string_literal and index + 1 < len(sql) and sql[index + 1] == "'":
                index += 2
                continue
            in_string_literal = not in_string_literal
            index += 1
            continue
        if not in_string_literal and sql.startswith(("/*", "--"), index):
            return True
        index += 1
    return False


def _sqlite_schema_property_mismatch(connection: Connection, table: Table) -> str | None:
    """Validate SQLite-only DDL that SQLAlchemy reflection omits."""
    if connection.dialect.name != "sqlite":
        return None
    sql = _sqlite_table_sql(connection, table.name)
    uppercase_sql = sql.upper()
    expected_with_rowid = table.dialect_options["sqlite"].get("with_rowid", True)
    expected_autoincrement = table.dialect_options["sqlite"].get("autoincrement", False)
    if ("WITHOUT ROWID" in uppercase_sql) != (not expected_with_rowid) or (
        ("AUTOINCREMENT" in uppercase_sql) != expected_autoincrement
    ):
        return "table-options"
    for column in table.columns:
        expected_collation = getattr(column.type, "collation", None) or "BINARY"
        match = re.search(
            rf'(?:"{re.escape(column.name)}"|\b{re.escape(column.name)}\b)\s+[^,]*?'
            r"\s+COLLATE\s+([A-Za-z0-9_]+)",
            sql,
            re.IGNORECASE,
        )
        actual_collation = match.group(1).upper() if match else "BINARY"
        if actual_collation != expected_collation.upper():
            return "column-properties"
    for index in table.indexes:
        expected_collations = {column.name: (getattr(column.type, "collation", None) or "BINARY").upper() for column in index.columns}
        rows = connection.exec_driver_sql(f'PRAGMA index_xinfo("{index.name}")').mappings()
        for row in rows:
            if row["key"] and row["name"] in expected_collations and row["coll"].upper() != expected_collations[row["name"]]:
                return "indexes"
    return None


def _frozen_schema_mismatch(
    connection: Connection,
    metadata: MetaData,
    *,
    versioned: bool,
    sqlite_schema_objects: frozenset[tuple[str, str, str, str]] = frozenset(),
) -> str | None:
    if _sqlite_schema_objects_mismatch(connection, sqlite_schema_objects):
        return "schema-objects"
    inspector = inspect(connection)
    expected_table_names = set(metadata.tables)
    if versioned:
        expected_table_names.add("alembic_version")
    if set(inspector.get_table_names()) != expected_table_names:
        return "table-set"
    if versioned:
        version_table_mismatch = _alembic_version_table_mismatch(inspector)
        if version_table_mismatch is not None:
            return version_table_mismatch
    if connection.dialect.name == "sqlite" and any(
        _sqlite_sql_has_comment_outside_string_literal(
            _sqlite_table_sql(connection, table_name)
        )
        for table_name in metadata.tables
    ):
        return "schema-comments"

    for table_name in metadata.tables:
        table = metadata.tables[table_name]
        sqlite_property_mismatch = _sqlite_schema_property_mismatch(connection, table)
        if sqlite_property_mismatch is not None:
            return sqlite_property_mismatch
        actual_columns = inspector.get_columns(table_name)
        expected_columns = list(table.columns)
        if [column["name"] for column in actual_columns] != [column.name for column in expected_columns]:
            return "columns"
        if any(
            actual["nullable"] != expected.nullable
            or _type_fingerprint(actual["type"]) != _type_fingerprint(expected.type)
            or _server_default_fingerprint(actual["default"], expected.type)
            != _server_default_fingerprint(
                expected.server_default.arg if expected.server_default is not None else None,
                expected.type,
            )
            for actual, expected in zip(actual_columns, expected_columns)
        ):
            return "column-properties"
        if tuple(inspector.get_pk_constraint(table_name)["constrained_columns"]) != tuple(
            column.name for column in table.primary_key.columns
        ):
            return "primary-key"
        if _actual_foreign_keys(inspector, table_name, connection) != _expected_foreign_keys(table):
            return "foreign-keys"
        if _actual_unique_constraints(inspector, table_name) != _expected_unique_constraints(table):
            return "unique-constraints"
        if _actual_indexes(inspector, table_name) != _expected_indexes(table):
            return "indexes"
        if _actual_checks(inspector, table_name) != _expected_checks(table):
            return "check-constraints"

    return None


def _readonly_baseline_schema_mismatch(connection: Connection, *, versioned: bool) -> str | None:
    return _frozen_schema_mismatch(
        connection, READONLY_BASELINE_METADATA, versioned=versioned
    )


def readonly_baseline_legacy_schema_mismatch(connection: Connection) -> str | None:
    return _readonly_baseline_schema_mismatch(connection, versioned=False)


def readonly_baseline_schema_mismatch(connection: Connection) -> str | None:
    return _readonly_baseline_schema_mismatch(connection, versioned=True)


EXECUTION_FOUNDATION_METADATA = MetaData()
for _baseline_table in READONLY_BASELINE_METADATA.tables.values():
    _baseline_table.to_metadata(EXECUTION_FOUNDATION_METADATA)
Index(
    "uq_api_connections_id_environment",
    EXECUTION_FOUNDATION_METADATA.tables["api_connections"].c.id,
    EXECUTION_FOUNDATION_METADATA.tables["api_connections"].c.environment,
    unique=True,
)


def _canonical_execution_decimal_sql(
    column: str, *, precision: int = 36, scale: int = 18
) -> str:
    integer_digits = precision - scale
    negative_zero_payload = "9" * integer_digits + "." + "9" * scale
    return (
        f"length({column}) = {1 + integer_digits + 1 + scale} "
        f"AND substr({column}, 1, 1) IN ('0', '1') "
        f"AND substr({column}, {integer_digits + 2}, 1) = '.' "
        f"AND substr({column}, 2, {integer_digits}) NOT GLOB '*[^0-9]*' "
        f"AND substr({column}, {integer_digits + 3}, {scale}) NOT GLOB '*[^0-9]*' "
        f"AND (substr({column}, 1, 1) = '1' OR substr({column}, 2) <> '{negative_zero_payload}')"
    )


def _canonical_execution_decimal_zero(precision: int = 36, scale: int = 18) -> str:
    return "1" + "0" * (precision - scale) + "." + "0" * scale


def _positive_execution_decimal_sql(column: str, *, precision: int = 36, scale: int = 18) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_canonical_execution_decimal_zero(precision, scale)}'"


def _nonnegative_execution_decimal_sql(column: str) -> str:
    return f"substr({column}, 1, 1) = '1'"


def _utc_timestamp_sql(column: str) -> str:
    return (
        f"(length({column}) = 26 AND substr({column}, 5, 1) = '-' "
        f"AND substr({column}, 8, 1) = '-' AND substr({column}, 11, 1) = ' ' "
        f"AND substr({column}, 1, 4) BETWEEN '0001' AND '9999' "
        f"AND substr({column}, 14, 1) = ':' AND substr({column}, 17, 1) = ':' "
        f"AND substr({column}, 12, 2) BETWEEN '00' AND '23' "
        f"AND substr({column}, 15, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 18, 2) BETWEEN '00' AND '59' "
        f"AND substr({column}, 20, 1) = '.' "
        f"AND substr({column}, 21, 6) NOT GLOB '*[^0-9]*' "
        f"AND {column} NOT GLOB '*[^0-9 .:-]*' "
        f"AND julianday(substr({column}, 1, 19)) IS NOT NULL "
        f"AND strftime('%Y-%m-%d %H:%M:%S', julianday(substr({column}, 1, 19))) = substr({column}, 1, 19))"
    )
Index(
    "uq_strategy_configs_id_connection",
    EXECUTION_FOUNDATION_METADATA.tables["strategy_configs"].c.id,
    EXECUTION_FOUNDATION_METADATA.tables["strategy_configs"].c.api_connection_id,
    unique=True,
)

strategy_runs = Table(
    "strategy_runs",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("strategy_id", Integer(), nullable=False),
    Column("api_connection_id", Integer(), nullable=False),
    Column("environment", String(16), nullable=False),
    Column("source_namespace", String(80), nullable=False),
    Column("status", String(24), nullable=False, server_default=text("'starting'")),
    Column("desired_state", String(24), nullable=False, server_default=text("'running'")),
    Column("config_snapshot_json", Text(), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("stopped_at", DateTime(timezone=True), nullable=True),
    Column("last_error_code", String(120), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("status IN ('starting', 'running', 'paused', 'stopped', 'reconciling', 'error')", name="ck_strategy_runs_status"),
    CheckConstraint("desired_state IN ('running', 'paused', 'stopped')", name="ck_strategy_runs_desired_state"),
    CheckConstraint("version >= 1", name="ck_strategy_runs_version"),
    CheckConstraint("length(source_namespace) BETWEEN 1 AND 80 AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'", name="ck_strategy_runs_source_namespace"),
    CheckConstraint(_utc_timestamp_sql("started_at"), name="ck_strategy_runs_started_at_utc"),
    CheckConstraint("stopped_at IS NULL OR " + _utc_timestamp_sql("stopped_at"), name="ck_strategy_runs_stopped_at_utc"),
    UniqueConstraint("id", "source_namespace", name="uq_strategy_runs_id_namespace"),
    ForeignKeyConstraint(["strategy_id", "api_connection_id"], ["strategy_configs.id", "strategy_configs.api_connection_id"], ondelete="RESTRICT"),
    ForeignKeyConstraint(["api_connection_id", "environment"], ["api_connections.id", "api_connections.environment"], ondelete="RESTRICT"),
)
Index("ix_strategy_runs_strategy_id", strategy_runs.c.strategy_id)
Index("ix_strategy_runs_api_connection_id", strategy_runs.c.api_connection_id)

side_cycles = Table(
    "side_cycles",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("run_id", ForeignKey("strategy_runs.id", ondelete="CASCADE"), nullable=False),
    Column("side", String(8), nullable=False),
    Column("cycle_no", Integer(), nullable=False),
    Column("status", String(24), nullable=False, server_default=text("'opening'")),
    Column("next_layer", Integer(), nullable=False, server_default=text("1")),
    Column("last_fill_price", String(38), nullable=True),
    Column("armed", Boolean(), nullable=False, server_default=text("false")),
    Column("extremum_price", String(38), nullable=True),
    Column("peak_profit_rate", String(20), nullable=False, server_default=text("'10000000000.00000000'")),
    Column("active_tier", Integer(), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("run_id", "side", "cycle_no", name="uq_run_side_cycle"),
    UniqueConstraint("id", "run_id", "side", name="uq_side_cycles_id_run_side"),
    CheckConstraint("side IN ('long', 'short')", name="ck_side_cycles_side"),
    CheckConstraint("status IN ('opening', 'running', 'paused', 'complete', 'error')", name="ck_side_cycles_status"),
    CheckConstraint("cycle_no >= 1", name="ck_side_cycles_cycle_no"),
    CheckConstraint("next_layer >= 1", name="ck_side_cycles_next_layer"),
    CheckConstraint("version >= 1", name="ck_side_cycles_version"),
    CheckConstraint("last_fill_price IS NULL OR " + _positive_execution_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_price"),
    CheckConstraint("extremum_price IS NULL OR " + _positive_execution_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_price"),
    CheckConstraint("last_fill_price IS NULL OR " + _canonical_execution_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_canonical"),
    CheckConstraint("extremum_price IS NULL OR " + _canonical_execution_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_canonical"),
    CheckConstraint(
        _canonical_execution_decimal_sql("peak_profit_rate", precision=18, scale=8),
        name="ck_side_cycles_peak_canonical",
    ),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_side_cycles_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_side_cycles_updated_at_utc"),
)

managed_orders = Table(
    "managed_orders",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("run_id", Integer(), nullable=False),
    Column("side_cycle_id", Integer(), nullable=False),
    Column("side", String(8), nullable=False),
    Column("source_namespace", String(80), nullable=False),
    Column("purpose", String(32), nullable=False),
    Column("client_tag", String(30), nullable=False),
    Column("gate_order_id", String(80), nullable=True),
    Column("status", String(24), nullable=False, server_default=text("'prepared'")),
    Column("requested_quantity", String(38), nullable=False),
    Column("filled_quantity", String(38), nullable=False, server_default=text("'1000000000000000000.000000000000000000'")),
    Column("average_fill_price", String(38), nullable=True),
    Column("trigger_price", String(38), nullable=True),
    Column("reduce_only", Boolean(), nullable=False, server_default=text("false")),
    Column("layer_no", Integer(), nullable=True),
    Column("attempt_no", Integer(), nullable=False, server_default=text("1")),
    Column("gate_update_id", String(80), nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("client_tag", name="uq_managed_orders_client_tag"),
    UniqueConstraint("id", "side_cycle_id", name="uq_managed_orders_id_cycle"),
    UniqueConstraint("id", "source_namespace", name="uq_managed_orders_id_namespace"),
    ForeignKeyConstraint(["run_id", "source_namespace"], ["strategy_runs.id", "strategy_runs.source_namespace"], ondelete="CASCADE"),
    ForeignKeyConstraint(["side_cycle_id", "run_id", "side"], ["side_cycles.id", "side_cycles.run_id", "side_cycles.side"], ondelete="CASCADE"),
    CheckConstraint("side IN ('long', 'short')", name="ck_managed_orders_side"),
    CheckConstraint("purpose IN ('initial', 'replenishment', 'take_profit', 'emergency_close')", name="ck_managed_orders_purpose"),
    CheckConstraint("status IN ('prepared', 'submitted', 'open', 'partially_filled', 'filled', 'cancel_pending', 'canceled', 'failed', 'unknown')", name="ck_managed_orders_status"),
    CheckConstraint(_positive_execution_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_quantity"),
    CheckConstraint(_nonnegative_execution_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_quantity_nonnegative"),
    CheckConstraint("filled_quantity <= requested_quantity", name="ck_managed_orders_filled_quantity_bound"),
    CheckConstraint("attempt_no >= 1", name="ck_managed_orders_attempt_no"),
    CheckConstraint("layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 30)", name="ck_managed_orders_layer_no"),
    CheckConstraint("average_fill_price IS NULL OR " + _positive_execution_decimal_sql("average_fill_price"), name="ck_managed_orders_average_fill_price"),
    CheckConstraint("trigger_price IS NULL OR " + _positive_execution_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_price"),
    CheckConstraint("(filled_quantity = '1000000000000000000.000000000000000000' AND average_fill_price IS NULL) OR (filled_quantity <> '1000000000000000000.000000000000000000' AND average_fill_price IS NOT NULL)", name="ck_managed_orders_filled_average_pair"),
    CheckConstraint("length(client_tag) BETWEEN 3 AND 30 AND substr(client_tag, 1, 2) = 't-' AND substr(client_tag, 3) NOT GLOB '*[^A-Za-z0-9_.-]*'", name="ck_managed_orders_client_tag"),
    CheckConstraint(_canonical_execution_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_canonical"),
    CheckConstraint(_canonical_execution_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_canonical"),
    CheckConstraint("average_fill_price IS NULL OR " + _canonical_execution_decimal_sql("average_fill_price"), name="ck_managed_orders_average_canonical"),
    CheckConstraint("trigger_price IS NULL OR " + _canonical_execution_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_canonical"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_managed_orders_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_managed_orders_updated_at_utc"),
)
Index("ix_managed_orders_run_id", managed_orders.c.run_id)
Index("ix_managed_orders_side_cycle_id", managed_orders.c.side_cycle_id)
Index("ix_managed_orders_gate_order_id", managed_orders.c.gate_order_id)

virtual_batches = Table(
    "virtual_batches",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("side_cycle_id", ForeignKey("side_cycles.id", ondelete="CASCADE"), nullable=False),
    Column("sequence_no", Integer(), nullable=False),
    Column("layer_no", Integer(), nullable=False),
    Column("source_order_id", Integer(), nullable=False),
    Column("original_quantity", String(38), nullable=False),
    Column("remaining_quantity", String(38), nullable=False),
    Column("average_price", String(38), nullable=False),
    Column("opened_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("side_cycle_id", "sequence_no", name="uq_cycle_batch_sequence"),
    UniqueConstraint("source_order_id", name="uq_virtual_batches_source_order"),
    ForeignKeyConstraint(["source_order_id", "side_cycle_id"], ["managed_orders.id", "managed_orders.side_cycle_id"], ondelete="NO ACTION", deferrable=True, initially="DEFERRED"),
    CheckConstraint("sequence_no >= 1", name="ck_virtual_batches_sequence_no"),
    CheckConstraint("layer_no >= 0 AND layer_no <= 30", name="ck_virtual_batches_layer_no"),
    CheckConstraint(_positive_execution_decimal_sql("original_quantity"), name="ck_virtual_batches_original_quantity"),
    CheckConstraint(_nonnegative_execution_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_quantity_nonnegative"),
    CheckConstraint("remaining_quantity <= original_quantity", name="ck_virtual_batches_remaining_quantity_bound"),
    CheckConstraint(_positive_execution_decimal_sql("average_price"), name="ck_virtual_batches_average_price"),
    CheckConstraint(_canonical_execution_decimal_sql("original_quantity"), name="ck_virtual_batches_original_canonical"),
    CheckConstraint(_canonical_execution_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_canonical"),
    CheckConstraint(_canonical_execution_decimal_sql("average_price"), name="ck_virtual_batches_average_canonical"),
    CheckConstraint(_utc_timestamp_sql("opened_at"), name="ck_virtual_batches_opened_at_utc"),
)

execution_fills = Table(
    "execution_fills",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("managed_order_id", Integer(), nullable=False),
    Column("source_namespace", String(80), nullable=False),
    Column("gate_trade_id", String(96), nullable=False),
    Column("quantity", String(38), nullable=False),
    Column("price", String(38), nullable=False),
    Column("fee", String(38), nullable=False, server_default=text("'1000000000000000000.000000000000000000'")),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("source_namespace", "gate_trade_id", name="uq_execution_fills_namespace_trade"),
    ForeignKeyConstraint(["managed_order_id", "source_namespace"], ["managed_orders.id", "managed_orders.source_namespace"], ondelete="CASCADE"),
    CheckConstraint(_positive_execution_decimal_sql("quantity"), name="ck_execution_fills_quantity"),
    CheckConstraint(_positive_execution_decimal_sql("price"), name="ck_execution_fills_price"),
    CheckConstraint("length(gate_trade_id) BETWEEN 1 AND 19 AND gate_trade_id <> '0' AND gate_trade_id NOT LIKE '0%' AND gate_trade_id NOT GLOB '*[^0-9]*' AND (length(gate_trade_id) < 19 OR gate_trade_id <= '9223372036854775807')", name="ck_execution_fills_gate_trade_id"),
    CheckConstraint(_canonical_execution_decimal_sql("quantity"), name="ck_execution_fills_quantity_canonical"),
    CheckConstraint(_canonical_execution_decimal_sql("price"), name="ck_execution_fills_price_canonical"),
    CheckConstraint(_canonical_execution_decimal_sql("fee"), name="ck_execution_fills_fee_canonical"),
    CheckConstraint(_utc_timestamp_sql("occurred_at"), name="ck_execution_fills_occurred_at_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_fills_created_at_utc"),
)
Index("ix_execution_fills_managed_order_id", execution_fills.c.managed_order_id)

execution_intents = Table(
    "execution_intents",
    EXECUTION_FOUNDATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("run_id", ForeignKey("strategy_runs.id", ondelete="CASCADE"), nullable=False),
    Column("side", String(8), nullable=False),
    Column("kind", String(48), nullable=False),
    Column("idempotency_key", String(160), nullable=False),
    Column("payload_json", Text(), nullable=False),
    Column("status", String(24), nullable=False, server_default=text("'prepared'")),
    Column("gate_order_id", String(80), nullable=True),
    Column("error_code", String(120), nullable=True),
    Column("attempt_no", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("idempotency_key", name="uq_execution_intents_idempotency_key"),
    CheckConstraint("side IN ('long', 'short')", name="ck_execution_intents_side"),
    CheckConstraint("status IN ('prepared', 'submitted', 'confirmed', 'failed')", name="ck_execution_intents_status"),
    CheckConstraint("attempt_no >= 1", name="ck_execution_intents_attempt_no"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_intents_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_intents_updated_at_utc"),
)
Index("ix_execution_intents_run_id", execution_intents.c.run_id)

Table(
    "worker_leases",
    EXECUTION_FOUNDATION_METADATA,
    Column("name", String(80), primary_key=True),
    Column("holder_id", String(120), nullable=False),
    Column("heartbeat_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("expires_at > heartbeat_at", name="ck_worker_leases_expiry"),
    CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_worker_leases_heartbeat_utc"),
    CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_worker_leases_expiry_utc"),
)

EXECUTION_FOUNDATION_TABLES = frozenset(EXECUTION_FOUNDATION_METADATA.tables)


def execution_foundation_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(connection, EXECUTION_FOUNDATION_METADATA, versioned=True)


def _positive_gate_id_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 1 AND 19 AND {column} <> '0' "
        f"AND {column} NOT LIKE '0%' AND {column} NOT GLOB '*[^0-9]*' "
        f"AND (length({column}) < 19 OR {column} <= '9223372036854775807')"
    )


def _legacy_gate_id_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 1 AND 80 "
        f"AND {column} NOT GLOB '*[^!-~]*'"
    )


def _identity_hash_sql(column: str) -> str:
    return (
        f"length({column}) = 64 AND {column} NOT GLOB '*[^0-9a-f]*' "
        f"AND {column} <> '{'0' * 64}'"
    )


def _contract_sql(column: str) -> str:
    return (
        f"length({column}) BETWEEN 5 AND 41 "
        f"AND instr({column}, '_') BETWEEN 3 AND 21 "
        f"AND length({column}) - instr({column}, '_') BETWEEN 2 AND 20 "
        f"AND instr(substr({column}, instr({column}, '_') + 1), '_') = 0 "
        f"AND {column} NOT GLOB '*[^A-Z0-9_]*'"
    )


TRADING_CONNECTION_METADATA = MetaData()
for _foundation_table in EXECUTION_FOUNDATION_METADATA.tables.values():
    _foundation_table.to_metadata(TRADING_CONNECTION_METADATA)

_trading_connections = TRADING_CONNECTION_METADATA.tables["api_connections"]
_trading_connections.append_column(
    Column("purpose", String(16), nullable=False, server_default=text("'read_only'"))
)
_trading_connections.append_column(Column("account_identity", String(64), nullable=True))
_trading_connections.append_column(
    Column(
        "allowed_contracts_json",
        Text(),
        nullable=False,
        server_default=text("'[]'"),
    )
)
_trading_connections.append_constraint(
    CheckConstraint("purpose IN ('read_only', 'trading')", name="ck_api_connections_purpose")
)
_trading_connections.append_constraint(
    CheckConstraint(
        "length(allowed_contracts_json) BETWEEN 2 AND 1600",
        name="ck_api_connections_allowed_contracts_length",
    )
)
_trading_connections.append_constraint(
    CheckConstraint(
        "purpose <> 'trading' OR allowed_contracts_json <> '[]'",
        name="ck_api_connections_trading_contracts",
    )
)
_trading_connections.append_constraint(
    CheckConstraint(
        "account_identity IS NULL OR " + _identity_hash_sql("account_identity"),
        name="ck_api_connections_account_identity",
    )
)
_trading_connections.append_constraint(
    CheckConstraint(
        "purpose <> 'trading' OR account_identity IS NOT NULL",
        name="ck_api_connections_trading_identity",
    )
)

_trading_orders = TRADING_CONNECTION_METADATA.tables["managed_orders"]
_trading_orders.append_column(
    Column("kind", String(24), nullable=False, server_default=text("'ordinary'"))
)
_trading_orders.append_column(Column("gate_price_order_id", String(80), nullable=True))
_trading_orders.append_column(
    Column("version", Integer(), nullable=False, server_default=text("1"))
)
_trading_orders.append_column(
    Column(
        "gate_order_id_format_version",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_trading_orders.append_column(
    Column(
        "gate_order_id_format_guard",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
Index(
    "uq_managed_orders_namespace_gate_order",
    _trading_orders.c.source_namespace,
    _trading_orders.c.gate_order_id,
    unique=True,
)
Index(
    "uq_managed_orders_namespace_gate_price_order",
    _trading_orders.c.source_namespace,
    _trading_orders.c.gate_price_order_id,
    unique=True,
)
_trading_orders.append_constraint(
    CheckConstraint("kind IN ('ordinary', 'price_triggered')", name="ck_managed_orders_kind")
)
_trading_orders.append_constraint(
    CheckConstraint("version >= 1", name="ck_managed_orders_version")
)
_trading_orders.append_constraint(
    CheckConstraint(
        "gate_order_id_format_version IN (0, 1)",
        name="ck_managed_orders_gate_order_id_format_version",
    )
)
_trading_orders.append_constraint(
    CheckConstraint(
        "gate_order_id_format_guard = 1",
        name="ck_managed_orders_gate_order_id_format_guard",
    )
)
_trading_orders.append_constraint(
    CheckConstraint(
        "(gate_order_id IS NULL AND gate_order_id_format_version = 1) OR "
        "(gate_order_id_format_version = 0 AND "
        + _legacy_gate_id_sql("gate_order_id")
        + ") OR (gate_order_id_format_version = 1 AND "
        + _positive_gate_id_sql("gate_order_id")
        + ")",
        name="ck_managed_orders_gate_order_id_format",
    )
)
_trading_orders.append_constraint(
    CheckConstraint(
        "gate_price_order_id IS NULL OR " + _positive_gate_id_sql("gate_price_order_id"),
        name="ck_managed_orders_gate_price_order_id",
    )
)
_trading_orders.append_constraint(
    CheckConstraint(
        "(kind = 'ordinary' AND gate_price_order_id IS NULL) OR kind = 'price_triggered'",
        name="ck_managed_orders_kind_parent",
    )
)
Index("ix_managed_orders_gate_price_order_id", _trading_orders.c.gate_price_order_id)

_trading_intents = TRADING_CONNECTION_METADATA.tables["execution_intents"]
for _constraint in tuple(_trading_intents.constraints):
    if isinstance(_constraint, CheckConstraint) and _constraint.name == "ck_execution_intents_status":
        _trading_intents.constraints.remove(_constraint)
_trading_intents.append_column(
    Column(
        "gate_order_id_format_version",
        Integer(),
        nullable=True,
    )
)
_trading_intents.append_column(
    Column("version", Integer(), nullable=False, server_default=text("1"))
)
_trading_intents.append_column(
    Column(
        "gate_order_id_format_guard",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_trading_intents.append_constraint(
    CheckConstraint(
        "status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')",
        name="ck_execution_intents_status",
    )
)
_trading_intents.append_constraint(
    CheckConstraint("version >= 1", name="ck_execution_intents_version")
)
_trading_intents.append_constraint(
    CheckConstraint(
        "status <> 'prepared' OR (gate_order_id IS NULL AND "
        "gate_order_id_format_version IS NULL AND error_code IS NULL)",
        name="ck_execution_intents_prepared_metadata",
    )
)
_trading_intents.append_constraint(
    CheckConstraint(
        "gate_order_id_format_version IS NULL OR "
        "gate_order_id_format_version IN (0, 1)",
        name="ck_execution_intents_gate_order_id_format_version",
    )
)
_trading_intents.append_constraint(
    CheckConstraint(
        "gate_order_id_format_guard = 1",
        name="ck_execution_intents_gate_order_id_format_guard",
    )
)
_trading_intents.append_constraint(
    CheckConstraint(
        "(gate_order_id IS NULL AND gate_order_id_format_version IS NULL) OR "
        "(gate_order_id IS NOT NULL AND "
        "gate_order_id_format_version IS NOT NULL AND (("
        "gate_order_id_format_version = 0 AND "
        + _legacy_gate_id_sql("gate_order_id")
        + ") OR (gate_order_id_format_version = 1 AND "
        + _positive_gate_id_sql("gate_order_id")
        + ")))",
        name="ck_execution_intents_gate_order_id_format",
    )
)

account_action_journal = Table(
    "account_action_journal",
    TRADING_CONNECTION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("api_connection_id", Integer(), nullable=False),
    Column("environment", String(16), nullable=False),
    Column("account_identity", String(64), nullable=False),
    Column("settle", String(16), nullable=False),
    Column("contract", String(48), nullable=False),
    Column("kind", String(48), nullable=False),
    Column("idempotency_key", String(160), nullable=False),
    Column("payload_json", Text(), nullable=False),
    Column("status", String(24), nullable=False, server_default=text("'prepared'")),
    Column("gate_result_id", String(80), nullable=True),
    Column("error_code", String(120), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("environment", "account_identity", "settle", "idempotency_key", name="uq_account_action_scope_key"),
    ForeignKeyConstraint(["api_connection_id", "environment"], ["api_connections.id", "api_connections.environment"], ondelete="RESTRICT"),
    CheckConstraint("environment IN ('testnet', 'live')", name="ck_account_action_environment"),
    CheckConstraint(_identity_hash_sql("account_identity"), name="ck_account_action_identity"),
    CheckConstraint("settle = 'usdt'", name="ck_account_action_settle"),
    CheckConstraint(_contract_sql("contract"), name="ck_account_action_contract"),
    CheckConstraint("kind IN ('set_position_mode', 'set_leverage', 'preflight')", name="ck_account_action_kind"),
    CheckConstraint("status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')", name="ck_account_action_status"),
    CheckConstraint("version >= 1", name="ck_account_action_version"),
    CheckConstraint("status <> 'prepared' OR (gate_result_id IS NULL AND error_code IS NULL)", name="ck_account_action_prepared_metadata"),
    CheckConstraint("gate_result_id IS NULL OR " + _positive_gate_id_sql("gate_result_id"), name="ck_account_action_gate_result_id"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_account_action_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_account_action_updated_at_utc"),
)
Index("ix_account_action_journal_api_connection_id", account_action_journal.c.api_connection_id)
Index("ix_account_action_journal_account_identity", account_action_journal.c.account_identity)

Table(
    "fill_watermarks",
    TRADING_CONNECTION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("source_namespace", String(80), nullable=False),
    Column("settle", String(16), nullable=False),
    Column("last_gate_time", DateTime(timezone=True), nullable=False),
    Column("last_gate_trade_id", String(80), nullable=True),
    Column("overlap_window_version", Integer(), nullable=False),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    UniqueConstraint("source_namespace", "settle", name="uq_fill_watermark_source_settle"),
    CheckConstraint("length(source_namespace) BETWEEN 1 AND 80 AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'", name="ck_fill_watermark_source_namespace"),
    CheckConstraint("settle = 'usdt'", name="ck_fill_watermark_settle"),
    CheckConstraint("last_gate_trade_id IS NULL OR " + _positive_gate_id_sql("last_gate_trade_id"), name="ck_fill_watermark_gate_trade_id"),
    CheckConstraint("overlap_window_version >= 1", name="ck_fill_watermark_overlap_version"),
    CheckConstraint("version >= 1", name="ck_fill_watermark_version"),
    CheckConstraint(_utc_timestamp_sql("last_gate_time"), name="ck_fill_watermark_gate_time_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_fill_watermark_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_fill_watermark_updated_at_utc"),
)

account_contract_execution_leases = Table(
    "account_contract_execution_leases",
    TRADING_CONNECTION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("environment", String(16), nullable=False),
    Column("account_identity", String(64), nullable=False),
    Column("settle", String(16), nullable=False),
    Column("contract", String(48), nullable=False),
    Column("holder_id", String(120), nullable=False),
    Column("heartbeat_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    UniqueConstraint("environment", "account_identity", "settle", "contract", name="uq_account_contract_execution_lease"),
    CheckConstraint("environment IN ('testnet', 'live')", name="ck_execution_lease_environment"),
    CheckConstraint(_identity_hash_sql("account_identity"), name="ck_execution_lease_identity"),
    CheckConstraint("settle = 'usdt'", name="ck_execution_lease_settle"),
    CheckConstraint(_contract_sql("contract"), name="ck_execution_lease_contract"),
    CheckConstraint("expires_at > heartbeat_at", name="ck_execution_lease_expiry"),
    CheckConstraint("version >= 1", name="ck_execution_lease_version"),
    CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_execution_lease_heartbeat_utc"),
    CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_execution_lease_expiry_utc"),
)
Index("ix_account_contract_execution_leases_account_identity", account_contract_execution_leases.c.account_identity)

_trading_runs = TRADING_CONNECTION_METADATA.tables["strategy_runs"]
_trading_runs.append_column(Column("settle", String(16), nullable=True))
_trading_runs.append_column(Column("contract", String(48), nullable=True))
_trading_runs.append_column(
    Column(
        "execution_identity_guard",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_trading_runs.append_constraint(
    CheckConstraint(
        "execution_identity_guard = 1",
        name="ck_strategy_runs_execution_identity_guard",
    )
)

_STRATEGY_RUN_IDENTITY_TRIGGER_NAME = (
    "trg_strategy_runs_execution_identity_immutable"
)
_STRATEGY_RUN_IDENTITY_TRIGGER_SQL = f"""
CREATE TRIGGER {_STRATEGY_RUN_IDENTITY_TRIGGER_NAME}
BEFORE UPDATE OF
    strategy_id, api_connection_id, environment, source_namespace, settle, contract
ON strategy_runs
FOR EACH ROW
WHEN OLD.strategy_id IS NOT NEW.strategy_id
    OR OLD.api_connection_id IS NOT NEW.api_connection_id
    OR OLD.environment IS NOT NEW.environment
    OR OLD.source_namespace IS NOT NEW.source_namespace
    OR OLD.settle IS NOT NEW.settle
    OR OLD.contract IS NOT NEW.contract
BEGIN
    SELECT RAISE(ABORT, 'strategy run execution identity is immutable');
END
""".strip()
_CONNECTION_IDENTITY_TRIGGER_NAME = (
    "trg_api_connections_execution_identity_immutable"
)
_CONNECTION_IDENTITY_TRIGGER_SQL = f"""
CREATE TRIGGER {_CONNECTION_IDENTITY_TRIGGER_NAME}
BEFORE UPDATE OF environment, purpose, account_identity
ON api_connections
FOR EACH ROW
WHEN (
    OLD.environment IS NOT NEW.environment
    OR OLD.purpose IS NOT NEW.purpose
    OR OLD.account_identity IS NOT NEW.account_identity
)
AND (
    EXISTS (
        SELECT 1 FROM strategy_runs WHERE api_connection_id = OLD.id
    )
    OR EXISTS (
        SELECT 1 FROM account_action_journal WHERE api_connection_id = OLD.id
    )
)
BEGIN
    SELECT RAISE(ABORT, 'referenced connection execution identity is immutable');
END
""".strip()
_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS = frozenset(
    {
        (
            "trigger",
            _STRATEGY_RUN_IDENTITY_TRIGGER_NAME,
            "strategy_runs",
            _sqlite_schema_object_fingerprint(_STRATEGY_RUN_IDENTITY_TRIGGER_SQL),
        ),
        (
            "trigger",
            _CONNECTION_IDENTITY_TRIGGER_NAME,
            "api_connections",
            _sqlite_schema_object_fingerprint(_CONNECTION_IDENTITY_TRIGGER_SQL),
        ),
    }
)
_trading_runs.append_constraint(
    CheckConstraint(
        "settle IS NOT NULL AND settle = 'usdt' "
        "AND contract IS NOT NULL AND "
        + _contract_sql("contract"),
        name="ck_strategy_runs_execution_identity",
    )
)


TRADING_CONNECTION_TABLES = frozenset(TRADING_CONNECTION_METADATA.tables)


def _trading_connection_revision_schema_mismatch(
    connection: Connection,
) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        TRADING_CONNECTION_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


TERMINAL_FILL_METADATA = MetaData()
for _trading_table in TRADING_CONNECTION_METADATA.tables.values():
    _trading_table.to_metadata(TERMINAL_FILL_METADATA)

_terminal_fill_orders = TERMINAL_FILL_METADATA.tables["managed_orders"]
_terminal_fill_orders.append_column(
    Column("terminal_fill_quantity", String(38), nullable=True)
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR "
        + _canonical_execution_decimal_sql("terminal_fill_quantity"),
        name="ck_managed_orders_terminal_fill_quantity_canonical",
    )
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR "
        + _nonnegative_execution_decimal_sql("terminal_fill_quantity"),
        name="ck_managed_orders_terminal_fill_quantity_nonnegative",
    )
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR "
        "terminal_fill_quantity <= requested_quantity",
        name="ck_managed_orders_terminal_fill_quantity_requested_bound",
    )
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR "
        "filled_quantity <= terminal_fill_quantity",
        name="ck_managed_orders_terminal_fill_quantity_filled_bound",
    )
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR status IN ('filled', 'canceled')",
        name="ck_managed_orders_terminal_fill_quantity_status",
    )
)
_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR status <> 'filled' OR "
        "terminal_fill_quantity = requested_quantity",
        name="ck_managed_orders_terminal_fill_quantity_filled_exact",
    )
)


def terminal_fill_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        TERMINAL_FILL_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


TERMINAL_FILL_GUARD_METADATA = MetaData()
for _terminal_fill_table in TERMINAL_FILL_METADATA.tables.values():
    _terminal_fill_table.to_metadata(TERMINAL_FILL_GUARD_METADATA)

_guarded_terminal_fill_orders = TERMINAL_FILL_GUARD_METADATA.tables["managed_orders"]
_guarded_terminal_fill_orders.append_column(
    Column(
        "terminal_fill_guard",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_guarded_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_guard = 1",
        name="ck_managed_orders_terminal_fill_guard",
    )
)
_guarded_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "((status IN ('filled', 'canceled')) AND "
        "terminal_fill_quantity IS NOT NULL) OR "
        "((status NOT IN ('filled', 'canceled')) AND "
        "terminal_fill_quantity IS NULL)",
        name="ck_managed_orders_terminal_fill_quantity_pair",
    )
)
_guarded_terminal_fill_orders.append_constraint(
    CheckConstraint(
        "terminal_fill_quantity IS NULL OR "
        "substr(terminal_fill_quantity, 21, 18) = '000000000000000000'",
        name="ck_managed_orders_terminal_fill_quantity_integral",
    )
)


def terminal_fill_guard_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        TERMINAL_FILL_GUARD_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


DYNAMIC_FULL_CLOSE_METADATA = MetaData()
for _dynamic_close_table in TERMINAL_FILL_GUARD_METADATA.tables.values():
    _dynamic_close_table.to_metadata(DYNAMIC_FULL_CLOSE_METADATA)

_dynamic_close_orders = DYNAMIC_FULL_CLOSE_METADATA.tables["managed_orders"]
_dynamic_close_orders.append_column(
    Column(
        "dynamic_full_close",
        Boolean(),
        nullable=False,
        server_default=text("false"),
    )
)
_dynamic_close_orders.append_column(
    Column(
        "authorized_max_quantity",
        String(38),
        nullable=True,
    )
)
_dynamic_close_orders.append_column(
    Column(
        "dynamic_full_close_guard",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "dynamic_full_close IN (0, 1)",
        name="ck_managed_orders_dynamic_full_close_boolean",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "dynamic_full_close = 0 OR "
        "(kind = 'price_triggered' AND reduce_only = 1 AND "
        "purpose IN ('take_profit', 'emergency_close'))",
        name="ck_managed_orders_dynamic_full_close_scope",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "dynamic_full_close_guard = 1",
        name="ck_managed_orders_dynamic_full_close_guard",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "(dynamic_full_close = 0 AND authorized_max_quantity IS NULL) OR "
        "(dynamic_full_close = 1 AND authorized_max_quantity IS NOT NULL)",
        name="ck_managed_orders_dynamic_full_close_authorization_pair",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "authorized_max_quantity IS NULL OR "
        + _positive_execution_decimal_sql("authorized_max_quantity"),
        name="ck_managed_orders_authorized_max_quantity_positive",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "authorized_max_quantity IS NULL OR "
        + _canonical_execution_decimal_sql("authorized_max_quantity"),
        name="ck_managed_orders_authorized_max_quantity_canonical",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "authorized_max_quantity IS NULL OR "
        "substr(authorized_max_quantity, 21, 18) = '000000000000000000'",
        name="ck_managed_orders_authorized_max_quantity_integral",
    )
)
_dynamic_close_orders.append_constraint(
    CheckConstraint(
        "dynamic_full_close = 0 OR "
        "((status = 'filled' AND requested_quantity <= authorized_max_quantity) OR "
        "(status <> 'filled' AND requested_quantity = authorized_max_quantity))",
        name="ck_managed_orders_dynamic_full_close_quantity",
    )
)


def dynamic_full_close_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        DYNAMIC_FULL_CLOSE_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


PRICE_INTENT_LINK_METADATA = MetaData()
for _price_link_table in DYNAMIC_FULL_CLOSE_METADATA.tables.values():
    _price_link_table.to_metadata(PRICE_INTENT_LINK_METADATA)

_linked_orders = PRICE_INTENT_LINK_METADATA.tables["managed_orders"]
_linked_orders.append_column(
    Column("price_child_link_guard", Integer(), nullable=False, server_default=text("1"))
)
_linked_orders.append_constraint(
    CheckConstraint(
        "price_child_link_guard = 1",
        name="ck_managed_orders_price_child_link_guard",
    )
)
_linked_orders.append_constraint(
    CheckConstraint(
        "kind <> 'price_triggered' OR gate_order_id IS NULL OR "
        "gate_price_order_id IS NOT NULL",
        name="ck_managed_orders_price_child_requires_parent",
    )
)
Index(
    "ix_managed_orders_price_stream_attempt",
    _linked_orders.c.run_id,
    _linked_orders.c.side_cycle_id,
    _linked_orders.c.side,
    _linked_orders.c.purpose,
    _linked_orders.c.kind,
    _linked_orders.c.layer_no,
    _linked_orders.c.attempt_no,
)
Index(
    "ix_managed_orders_price_stream_latest",
    _linked_orders.c.run_id,
    _linked_orders.c.side_cycle_id,
    _linked_orders.c.side,
    _linked_orders.c.purpose,
    _linked_orders.c.kind,
    _linked_orders.c.id,
)
Index(
    "uq_managed_orders_active_price_stream",
    _linked_orders.c.run_id,
    _linked_orders.c.side_cycle_id,
    _linked_orders.c.side,
    _linked_orders.c.purpose,
    unique=True,
    sqlite_where=text(
        "kind = 'price_triggered' AND status IN "
        "('prepared', 'submitted', 'open', 'partially_filled', "
        "'cancel_pending', 'failed', 'unknown')"
    ),
)

_linked_intents = PRICE_INTENT_LINK_METADATA.tables["execution_intents"]
_linked_intents.append_column(
    Column(
        "managed_order_id",
        Integer(),
        ForeignKey("managed_orders.id"),
        nullable=True,
    )
)
_linked_intents.append_column(
    Column("managed_order_link_guard", Integer(), nullable=False, server_default=text("1"))
)
_linked_intents.append_constraint(
    CheckConstraint(
        "managed_order_link_guard = 1",
        name="ck_execution_intents_managed_order_link_guard",
    )
)
_linked_intents.append_constraint(
    CheckConstraint(
        "(kind IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered') AND "
        "managed_order_id IS NOT NULL) OR "
        "(kind NOT IN ('create_ordinary', 'cancel_ordinary', "
        "'create_price_triggered', 'cancel_price_triggered') AND "
        "managed_order_id IS NULL)",
        name="ck_execution_intents_managed_order_link_scope",
    )
)
Index(
    "ix_execution_intents_managed_order_kind_status",
    _linked_intents.c.managed_order_id,
    _linked_intents.c.kind,
    _linked_intents.c.status,
)
Index(
    "uq_execution_intents_managed_order_create",
    _linked_intents.c.managed_order_id,
    unique=True,
    sqlite_where=text("kind IN ('create_ordinary', 'create_price_triggered')"),
)


def price_intent_link_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        PRICE_INTENT_LINK_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


PRICE_CANCEL_UNIQUE_METADATA = MetaData()
for _price_cancel_table in PRICE_INTENT_LINK_METADATA.tables.values():
    _price_cancel_table.to_metadata(PRICE_CANCEL_UNIQUE_METADATA)

_price_cancel_intents = PRICE_CANCEL_UNIQUE_METADATA.tables["execution_intents"]
Index(
    "uq_execution_intents_managed_order_cancel",
    _price_cancel_intents.c.managed_order_id,
    unique=True,
    sqlite_where=text(
        "kind IN ('cancel_ordinary', 'cancel_price_triggered')"
    ),
)


def price_cancel_unique_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        PRICE_CANCEL_UNIQUE_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


FILL_RECOVERY_INDEX_METADATA = MetaData()
for _fill_recovery_table in PRICE_CANCEL_UNIQUE_METADATA.tables.values():
    _fill_recovery_table.to_metadata(FILL_RECOVERY_INDEX_METADATA)

_fill_recovery_orders = FILL_RECOVERY_INDEX_METADATA.tables["managed_orders"]
Index(
    "ix_managed_orders_recovery_gate_active",
    _fill_recovery_orders.c.source_namespace,
    _fill_recovery_orders.c.status,
    _fill_recovery_orders.c.id,
    sqlite_where=text(
        "gate_order_id IS NOT NULL AND status IN "
        "('submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown')"
    ),
)
Index(
    "ix_managed_orders_recovery_price_active",
    _fill_recovery_orders.c.source_namespace,
    _fill_recovery_orders.c.status,
    _fill_recovery_orders.c.id,
    sqlite_where=text(
        "gate_price_order_id IS NOT NULL AND status IN "
        "('submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown')"
    ),
)
Index(
    "ix_managed_orders_recovery_linked_created",
    _fill_recovery_orders.c.source_namespace,
    _fill_recovery_orders.c.created_at,
    sqlite_where=text("gate_order_id IS NOT NULL"),
)


def fill_recovery_index_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        FILL_RECOVERY_INDEX_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


PUSHPLUS_NOTIFICATION_METADATA = MetaData()
for _notification_base_table in FILL_RECOVERY_INDEX_METADATA.tables.values():
    _notification_base_table.to_metadata(PUSHPLUS_NOTIFICATION_METADATA)

_notification_settings = Table(
    "notification_settings",
    PUSHPLUS_NOTIFICATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("enabled", Boolean(), nullable=False, server_default=text("0")),
    Column("token_encrypted", Text(), nullable=True),
    Column("token_masked", String(64), nullable=True),
    Column("transaction_enabled", Boolean(), nullable=False, server_default=text("1")),
    Column("network_enabled", Boolean(), nullable=False, server_default=text("1")),
    Column("risk_enabled", Boolean(), nullable=False, server_default=text("1")),
    Column("service_enabled", Boolean(), nullable=False, server_default=text("1")),
    Column("quiet_minutes", Integer(), nullable=False, server_default=text("5")),
    Column("dropped_count", Integer(), nullable=False, server_default=text("0")),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("last_request_at", DateTime(timezone=True), nullable=True),
    Column("last_request_status", String(32), nullable=True),
    Column("last_message_id", String(120), nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("id = 1", name="ck_notification_settings_global_row"),
    CheckConstraint(
        "(token_encrypted IS NULL AND token_masked IS NULL) OR "
        "(token_encrypted IS NOT NULL AND token_masked IS NOT NULL)",
        name="ck_notification_settings_token_pair",
    ),
    CheckConstraint("enabled = 0 OR token_encrypted IS NOT NULL", name="ck_notification_settings_enabled_token"),
    CheckConstraint(
        "enabled IN (0, 1) AND transaction_enabled IN (0, 1) AND "
        "network_enabled IN (0, 1) AND risk_enabled IN (0, 1) AND "
        "service_enabled IN (0, 1)",
        name="ck_notification_settings_booleans",
    ),
    CheckConstraint("quiet_minutes BETWEEN 1 AND 60", name="ck_notification_settings_quiet_minutes"),
    CheckConstraint("dropped_count >= 0", name="ck_notification_settings_dropped_count"),
    CheckConstraint("version >= 1", name="ck_notification_settings_version"),
    CheckConstraint("last_request_at IS NULL OR " + _utc_timestamp_sql("last_request_at"), name="ck_notification_settings_last_request_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_notification_settings_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_notification_settings_updated_at_utc"),
)

_notification_outbox = Table(
    "notification_outbox",
    PUSHPLUS_NOTIFICATION_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("category", String(24), nullable=False),
    Column("priority", String(16), nullable=False, server_default=text("'normal'")),
    Column("dedup_key", String(240), nullable=False),
    Column("environment", String(16), nullable=False),
    Column("strategy_id", Integer(), nullable=True),
    Column("side", String(8), nullable=True),
    Column("event_code", String(120), nullable=False),
    Column("title", String(160), nullable=False),
    Column("body", Text(), nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("repeat_count", Integer(), nullable=False, server_default=text("1")),
    Column("evictable", Boolean(), nullable=False, server_default=text("0")),
    Column("status", String(24), nullable=False, server_default=text("'pending'")),
    Column("attempt_count", Integer(), nullable=False, server_default=text("0")),
    Column("next_attempt_at", DateTime(timezone=True), nullable=False),
    Column("claim_token", String(120), nullable=True),
    Column("pushplus_message_id", String(120), nullable=True),
    Column("error_code", String(120), nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("category IN ('transaction', 'network', 'risk', 'service')", name="ck_notification_outbox_category"),
    CheckConstraint("priority IN ('normal', 'high', 'critical')", name="ck_notification_outbox_priority"),
    CheckConstraint("environment IN ('testnet', 'live', 'system')", name="ck_notification_outbox_environment"),
    CheckConstraint("side IS NULL OR side IN ('long', 'short')", name="ck_notification_outbox_side"),
    CheckConstraint("status IN ('pending', 'dispatching', 'retry', 'accepted', 'failed', 'skipped')", name="ck_notification_outbox_status"),
    CheckConstraint("attempt_count BETWEEN 0 AND 3", name="ck_notification_outbox_attempt_count"),
    CheckConstraint("repeat_count >= 1", name="ck_notification_outbox_repeat_count"),
    CheckConstraint(
        "evictable IN (0, 1) AND "
        "(category NOT IN ('transaction', 'risk') OR evictable = 0)",
        name="ck_notification_outbox_evictable",
    ),
    CheckConstraint("length(dedup_key) BETWEEN 1 AND 240", name="ck_notification_outbox_dedup_key"),
    CheckConstraint("length(event_code) BETWEEN 1 AND 120", name="ck_notification_outbox_event_code"),
    CheckConstraint(_utc_timestamp_sql("occurred_at"), name="ck_notification_outbox_occurred_at_utc"),
    CheckConstraint(_utc_timestamp_sql("next_attempt_at"), name="ck_notification_outbox_next_attempt_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_notification_outbox_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_notification_outbox_updated_at_utc"),
)
Index(
    "ix_notification_outbox_dispatch",
    _notification_outbox.c.status,
    _notification_outbox.c.next_attempt_at,
    _notification_outbox.c.priority,
    _notification_outbox.c.id,
)
Index(
    "ix_notification_outbox_dedup",
    _notification_outbox.c.dedup_key,
    _notification_outbox.c.occurred_at,
    _notification_outbox.c.id,
)


def pushplus_notification_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        PUSHPLUS_NOTIFICATION_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


WORKER_RUNTIME_METADATA = MetaData()
for _worker_runtime_base_table in PUSHPLUS_NOTIFICATION_METADATA.tables.values():
    _worker_runtime_base_table.to_metadata(WORKER_RUNTIME_METADATA)

Table(
    "worker_runtime_status",
    WORKER_RUNTIME_METADATA,
    Column("name", String(80), primary_key=True),
    Column("holder_id", String(120), nullable=True),
    Column("environment", String(16), nullable=False, server_default=text("'testnet'")),
    Column("observer_only", Boolean(), nullable=False, server_default=text("1")),
    Column("phase", String(24), nullable=False, server_default=text("'stopped'")),
    Column("last_heartbeat_at", DateTime(timezone=True), nullable=True),
    Column("last_ws_message_at", DateTime(timezone=True), nullable=True),
    Column("last_rest_success_at", DateTime(timezone=True), nullable=True),
    Column("consecutive_rest_failures", Integer(), nullable=False, server_default=text("0")),
    Column("active_runs", Integer(), nullable=False, server_default=text("0")),
    Column("active_contracts", Integer(), nullable=False, server_default=text("0")),
    Column("last_error_code", String(120), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("name = 'execution-observer'", name="ck_worker_runtime_status_singleton"),
    CheckConstraint("environment = 'testnet'", name="ck_worker_runtime_status_environment"),
    CheckConstraint("observer_only = 1", name="ck_worker_runtime_status_observer_only"),
    CheckConstraint(
        "phase IN ('stopped', 'starting', 'reconciling', 'observing', 'paused', 'error')",
        name="ck_worker_runtime_status_phase",
    ),
    CheckConstraint(
        "holder_id IS NULL OR (length(holder_id) BETWEEN 1 AND 120 AND "
        "holder_id NOT GLOB '*[^A-Za-z0-9_.:-]*')",
        name="ck_worker_runtime_status_holder",
    ),
    CheckConstraint(
        "(phase = 'stopped' AND holder_id IS NULL) OR "
        "(phase <> 'stopped' AND holder_id IS NOT NULL AND last_heartbeat_at IS NOT NULL)",
        name="ck_worker_runtime_status_phase_holder",
    ),
    CheckConstraint("active_runs BETWEEN 0 AND 10000", name="ck_worker_runtime_status_active_runs"),
    CheckConstraint("active_contracts BETWEEN 0 AND 1000", name="ck_worker_runtime_status_active_contracts"),
    CheckConstraint(
        "consecutive_rest_failures BETWEEN 0 AND 3",
        name="ck_worker_runtime_status_rest_failures",
    ),
    CheckConstraint(
        "last_error_code IS NULL OR (length(last_error_code) BETWEEN 1 AND 120 "
        "AND last_error_code NOT GLOB '*[^A-Z0-9_.:-]*')",
        name="ck_worker_runtime_status_error_code",
    ),
    CheckConstraint("version >= 1", name="ck_worker_runtime_status_version"),
    CheckConstraint("last_heartbeat_at IS NULL OR " + _utc_timestamp_sql("last_heartbeat_at"), name="ck_worker_runtime_status_heartbeat_utc"),
    CheckConstraint("last_ws_message_at IS NULL OR " + _utc_timestamp_sql("last_ws_message_at"), name="ck_worker_runtime_status_ws_utc"),
    CheckConstraint("last_rest_success_at IS NULL OR " + _utc_timestamp_sql("last_rest_success_at"), name="ck_worker_runtime_status_rest_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_worker_runtime_status_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_worker_runtime_status_updated_at_utc"),
)


def worker_runtime_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        WORKER_RUNTIME_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


EXECUTION_WORKER_METADATA = MetaData()
for _execution_worker_base_table in WORKER_RUNTIME_METADATA.tables.values():
    _execution_worker_base_table.to_metadata(EXECUTION_WORKER_METADATA)

Table(
    "execution_run_runtime",
    EXECUTION_WORKER_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("run_id", ForeignKey("strategy_runs.id", ondelete="CASCADE"), nullable=False, unique=True),
    Column("command_kind", String(24), nullable=False, server_default=text("'start'")),
    Column("command_seq", Integer(), nullable=False, server_default=text("1")),
    Column("risk_action", String(24), nullable=False, server_default=text("'normal'")),
    Column("consecutive_rest_failures", Integer(), nullable=False, server_default=text("0")),
    Column("last_market_at", DateTime(timezone=True), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("command_kind IN ('start', 'pause', 'stop', 'emergency_close')", name="ck_execution_run_runtime_command"),
    CheckConstraint("risk_action IN ('normal', 'warn', 'stop_adds', 'pause', 'critical')", name="ck_execution_run_runtime_risk_action"),
    CheckConstraint("command_seq >= 1", name="ck_execution_run_runtime_command_seq"),
    CheckConstraint("consecutive_rest_failures BETWEEN 0 AND 3", name="ck_execution_run_runtime_rest_failures"),
    CheckConstraint("version >= 1", name="ck_execution_run_runtime_version"),
    CheckConstraint("last_market_at IS NULL OR " + _utc_timestamp_sql("last_market_at"), name="ck_execution_run_runtime_market_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_run_runtime_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_run_runtime_updated_at_utc"),
)

Table(
    "execution_cycle_runtime",
    EXECUTION_WORKER_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("side_cycle_id", ForeignKey("side_cycles.id", ondelete="CASCADE"), nullable=False, unique=True),
    Column("replenishment_armed", Boolean(), nullable=False, server_default=text("false")),
    Column("replenishment_target_price", String(38), nullable=True),
    Column("active_tier_snapshot", Integer(), nullable=True),
    Column("take_profit_target_price", String(38), nullable=True),
    Column("base_exit_entitlement_carry", String(38), nullable=False, server_default=text("'1000000000000000000.000000000000000000'")),
    Column("last_market_at", DateTime(timezone=True), nullable=True),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=text(UTC_SERVER_DEFAULT_SQL)),
    CheckConstraint("(replenishment_armed = 0 AND replenishment_target_price IS NULL) OR (replenishment_armed = 1 AND replenishment_target_price IS NOT NULL)", name="ck_execution_cycle_runtime_replenishment_pair"),
    CheckConstraint("(active_tier_snapshot IS NULL AND take_profit_target_price IS NULL) OR (active_tier_snapshot BETWEEN 1 AND 4 AND take_profit_target_price IS NOT NULL)", name="ck_execution_cycle_runtime_take_profit_pair"),
    CheckConstraint("replenishment_target_price IS NULL OR " + _positive_execution_decimal_sql("replenishment_target_price"), name="ck_execution_cycle_runtime_replenishment_positive"),
    CheckConstraint("take_profit_target_price IS NULL OR " + _positive_execution_decimal_sql("take_profit_target_price"), name="ck_execution_cycle_runtime_take_profit_positive"),
    CheckConstraint("replenishment_target_price IS NULL OR " + _canonical_execution_decimal_sql("replenishment_target_price"), name="ck_execution_cycle_runtime_replenishment_canonical"),
    CheckConstraint("take_profit_target_price IS NULL OR " + _canonical_execution_decimal_sql("take_profit_target_price"), name="ck_execution_cycle_runtime_take_profit_canonical"),
    CheckConstraint(_nonnegative_execution_decimal_sql("base_exit_entitlement_carry"), name="ck_execution_cycle_runtime_base_exit_carry_nonnegative"),
    CheckConstraint(_canonical_execution_decimal_sql("base_exit_entitlement_carry"), name="ck_execution_cycle_runtime_base_exit_carry_canonical"),
    CheckConstraint("version >= 1", name="ck_execution_cycle_runtime_version"),
    CheckConstraint("last_market_at IS NULL OR " + _utc_timestamp_sql("last_market_at"), name="ck_execution_cycle_runtime_market_utc"),
    CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_cycle_runtime_created_at_utc"),
    CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_cycle_runtime_updated_at_utc"),
)


def execution_worker_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        EXECUTION_WORKER_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


POSITION_AUDIT_METADATA = MetaData()
for _position_audit_base_table in EXECUTION_WORKER_METADATA.tables.values():
    _position_audit_base_table.to_metadata(POSITION_AUDIT_METADATA)

position_audit_snapshots = Table(
    "position_audit_snapshots",
    POSITION_AUDIT_METADATA,
    Column("id", Integer(), primary_key=True),
    Column(
        "run_id",
        ForeignKey("strategy_runs.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column("strategy_id", Integer(), nullable=False),
    Column("api_connection_id", Integer(), nullable=False),
    Column("environment", String(16), nullable=False),
    Column("settle", String(16), nullable=False),
    Column("contract", String(48), nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=False),
    Column("reason", String(32), nullable=False),
    Column("consistency_status", String(16), nullable=False),
    Column("safe_error_code", String(120), nullable=True),
    Column("event_fingerprint", String(64), nullable=False),
    Column("gate_long_size", String(38), nullable=True),
    Column("gate_long_entry_price", String(38), nullable=True),
    Column("gate_long_mark_price", String(38), nullable=True),
    Column("gate_long_margin", String(38), nullable=True),
    Column("gate_long_unrealized_pnl", String(38), nullable=True),
    Column("gate_long_liquidation_price", String(38), nullable=True),
    Column("gate_long_leverage", String(38), nullable=True),
    Column("gate_short_size", String(38), nullable=True),
    Column("gate_short_entry_price", String(38), nullable=True),
    Column("gate_short_mark_price", String(38), nullable=True),
    Column("gate_short_margin", String(38), nullable=True),
    Column("gate_short_unrealized_pnl", String(38), nullable=True),
    Column("gate_short_liquidation_price", String(38), nullable=True),
    Column("gate_short_leverage", String(38), nullable=True),
    Column("local_long_size", String(38), nullable=False),
    Column("local_long_average_price", String(38), nullable=True),
    Column("local_short_size", String(38), nullable=False),
    Column("local_short_average_price", String(38), nullable=True),
    Column("open_ordinary_orders", Integer(), nullable=False),
    Column("open_condition_orders", Integer(), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text(UTC_SERVER_DEFAULT_SQL),
    ),
    CheckConstraint(
        "environment IN ('testnet', 'live')",
        name="ck_position_audit_environment",
    ),
    CheckConstraint("settle = 'usdt'", name="ck_position_audit_settle"),
    CheckConstraint(_contract_sql("contract"), name="ck_position_audit_contract"),
    CheckConstraint(
        "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
        "'take_profit_fill', 'order_reconciled', 'cycle_started', "
        "'cycle_stopped', 'cycle_reset', 'position_mismatch', 'execution_error')",
        name="ck_position_audit_reason",
    ),
    CheckConstraint(
        "consistency_status IN ('matched', 'mismatch', 'unavailable')",
        name="ck_position_audit_consistency",
    ),
    CheckConstraint(
        "length(event_fingerprint) = 64 "
        "AND event_fingerprint NOT GLOB '*[^0-9a-f]*'",
        name="ck_position_audit_fingerprint",
    ),
    CheckConstraint(
        "safe_error_code IS NULL OR (length(safe_error_code) BETWEEN 1 AND 120 "
        "AND safe_error_code NOT GLOB '*[^A-Z0-9_.:-]*')",
        name="ck_position_audit_error_code",
    ),
    CheckConstraint(
        "((consistency_status = 'unavailable' AND safe_error_code IS NOT NULL "
        "AND gate_long_size IS NULL AND gate_short_size IS NULL) OR "
        "(consistency_status IN ('matched', 'mismatch') AND safe_error_code IS NULL "
        "AND gate_long_size IS NOT NULL AND gate_short_size IS NOT NULL))",
        name="ck_position_audit_availability",
    ),
    CheckConstraint(
        "open_ordinary_orders BETWEEN 0 AND 10000",
        name="ck_position_audit_ordinary_count",
    ),
    CheckConstraint(
        "open_condition_orders BETWEEN 0 AND 10000",
        name="ck_position_audit_condition_count",
    ),
    CheckConstraint(
        _nonnegative_execution_decimal_sql("local_long_size"),
        name="ck_position_audit_local_long_nonnegative",
    ),
    CheckConstraint(
        _nonnegative_execution_decimal_sql("local_short_size"),
        name="ck_position_audit_local_short_nonnegative",
    ),
    CheckConstraint(
        "gate_long_size IS NULL OR "
        + _nonnegative_execution_decimal_sql("gate_long_size"),
        name="ck_position_audit_gate_long_nonnegative",
    ),
    CheckConstraint(
        "gate_short_size IS NULL OR "
        + _nonnegative_execution_decimal_sql("gate_short_size"),
        name="ck_position_audit_gate_short_nonnegative",
    ),
    CheckConstraint(
        "(local_long_size = '1000000000000000000.000000000000000000' "
        "AND local_long_average_price IS NULL) OR "
        "(local_long_size <> '1000000000000000000.000000000000000000' "
        "AND local_long_average_price IS NOT NULL)",
        name="ck_position_audit_local_long_average_pair",
    ),
    CheckConstraint(
        "(local_short_size = '1000000000000000000.000000000000000000' "
        "AND local_short_average_price IS NULL) OR "
        "(local_short_size <> '1000000000000000000.000000000000000000' "
        "AND local_short_average_price IS NOT NULL)",
        name="ck_position_audit_local_short_average_pair",
    ),
    *(
        CheckConstraint(
            f"{column} IS NULL OR " + _canonical_execution_decimal_sql(column),
            name=f"ck_position_audit_{column}_canonical",
        )
        for column in (
            "gate_long_size",
            "gate_long_entry_price",
            "gate_long_mark_price",
            "gate_long_margin",
            "gate_long_unrealized_pnl",
            "gate_long_liquidation_price",
            "gate_long_leverage",
            "gate_short_size",
            "gate_short_entry_price",
            "gate_short_mark_price",
            "gate_short_margin",
            "gate_short_unrealized_pnl",
            "gate_short_liquidation_price",
            "gate_short_leverage",
            "local_long_average_price",
            "local_short_average_price",
        )
    ),
    CheckConstraint(
        _canonical_execution_decimal_sql("local_long_size"),
        name="ck_position_audit_local_long_size_canonical",
    ),
    CheckConstraint(
        _canonical_execution_decimal_sql("local_short_size"),
        name="ck_position_audit_local_short_size_canonical",
    ),
    CheckConstraint(
        _utc_timestamp_sql("observed_at"),
        name="ck_position_audit_observed_at_utc",
    ),
    CheckConstraint(
        _utc_timestamp_sql("created_at"),
        name="ck_position_audit_created_at_utc",
    ),
)
Index(
    "uq_position_audit_event_fingerprint",
    position_audit_snapshots.c.event_fingerprint,
    unique=True,
)
Index(
    "ix_position_audit_run_observed",
    position_audit_snapshots.c.run_id,
    position_audit_snapshots.c.observed_at,
    position_audit_snapshots.c.id,
)
Index(
    "ix_position_audit_contract_observed",
    position_audit_snapshots.c.contract,
    position_audit_snapshots.c.observed_at,
    position_audit_snapshots.c.id,
)
Index(
    "ix_position_audit_status_observed",
    position_audit_snapshots.c.consistency_status,
    position_audit_snapshots.c.observed_at,
    position_audit_snapshots.c.id,
)


def position_audit_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        POSITION_AUDIT_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


ROUNDED_AGGREGATE_METADATA = MetaData()
for _rounded_aggregate_base_table in POSITION_AUDIT_METADATA.tables.values():
    _rounded_aggregate_base_table.to_metadata(ROUNDED_AGGREGATE_METADATA)

_rounded_cycle_runtime = ROUNDED_AGGREGATE_METADATA.tables[
    "execution_cycle_runtime"
]
_rounded_cycle_runtime.append_column(
    Column("rolling_base_batch_id", Integer(), nullable=True)
)
_rounded_cycle_runtime.append_column(
    Column("rolling_base_reference_quantity", String(38), nullable=True)
)
_rounded_cycle_runtime.append_constraint(
    CheckConstraint(
        "(rolling_base_batch_id IS NULL AND "
        "rolling_base_reference_quantity IS NULL) OR "
        "(rolling_base_batch_id IS NOT NULL AND "
        "rolling_base_reference_quantity IS NOT NULL)",
        name="ck_execution_cycle_runtime_rolling_base_pair",
    )
)
_rounded_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_batch_id IS NULL OR rolling_base_batch_id > 0",
        name="ck_execution_cycle_runtime_rolling_base_id_positive",
    )
)
_rounded_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_reference_quantity IS NULL OR "
        + _positive_execution_decimal_sql("rolling_base_reference_quantity"),
        name="ck_execution_cycle_runtime_rolling_base_quantity_positive",
    )
)
_rounded_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_reference_quantity IS NULL OR "
        + _canonical_execution_decimal_sql("rolling_base_reference_quantity"),
        name="ck_execution_cycle_runtime_rolling_base_quantity_canonical",
    )
)


def rounded_aggregate_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        ROUNDED_AGGREGATE_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


# Revision 14 is the current application schema. Preserve the exact physical
# column order of revision 13, then append only revision-14 objects.
CROSS_AGGREGATE_METADATA = MetaData()
for _cross_aggregate_ancestor_table in ROUNDED_AGGREGATE_METADATA.tables.values():
    _cross_aggregate_ancestor_table.to_metadata(CROSS_AGGREGATE_METADATA)

_cross_strategy = CROSS_AGGREGATE_METADATA.tables["strategy_configs"]
_cross_strategy.append_column(
    Column(
        "cross_first_order_aggregate_enabled",
        Boolean(),
        nullable=False,
        server_default=text("false"),
    )
)

_cross_run_runtime = CROSS_AGGREGATE_METADATA.tables["execution_run_runtime"]
_cross_run_runtime.append_column(
    Column(
        "cross_first_order_aggregate_status",
        String(32),
        nullable=False,
        server_default=text("'disabled'"),
    )
)
_cross_run_runtime.append_constraint(
    CheckConstraint(
        "cross_first_order_aggregate_status IN "
        "('disabled', 'enabled_waiting_cycle', 'enabled', 'draining')",
        name="ck_execution_run_runtime_cross_aggregate_status",
    )
)

_cross_cycle_runtime = CROSS_AGGREGATE_METADATA.tables["execution_cycle_runtime"]
for _constraint in tuple(_cross_cycle_runtime.constraints):
    if _constraint.name == "ck_execution_cycle_runtime_rolling_base_pair":
        _cross_cycle_runtime.constraints.remove(_constraint)
_cross_cycle_runtime.append_column(
    Column("rolling_base_reference_average_price", String(38), nullable=True)
)
_cross_cycle_runtime.append_column(
    Column("rolling_base_refill_order_id", Integer(), nullable=True)
)
_cross_cycle_runtime.append_column(
    Column(
        "rolling_base_reference_version",
        Integer(),
        nullable=False,
        server_default=text("1"),
    )
)
_cross_cycle_runtime.append_constraint(
    ForeignKeyConstraint(
        ["rolling_base_refill_order_id"],
        ["managed_orders.id"],
        name="fk_execution_cycle_runtime_refill_order",
        ondelete="SET NULL",
    )
)
_cross_cycle_runtime.append_constraint(
    CheckConstraint(
        "(rolling_base_batch_id IS NULL AND "
        "rolling_base_reference_quantity IS NULL AND "
        "rolling_base_reference_average_price IS NULL) OR "
        "(rolling_base_batch_id IS NOT NULL AND "
        "rolling_base_reference_quantity IS NOT NULL AND "
        "rolling_base_reference_average_price IS NOT NULL)",
        name="ck_execution_cycle_runtime_rolling_base_pair",
    )
)
_cross_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_reference_average_price IS NULL OR "
        + _positive_execution_decimal_sql("rolling_base_reference_average_price"),
        name="ck_execution_cycle_runtime_rolling_base_price_positive",
    )
)
_cross_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_reference_average_price IS NULL OR "
        + _canonical_execution_decimal_sql("rolling_base_reference_average_price"),
        name="ck_execution_cycle_runtime_rolling_base_price_canonical",
    )
)
_cross_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_refill_order_id IS NULL OR rolling_base_batch_id IS NOT NULL",
        name="ck_execution_cycle_runtime_refill_requires_base",
    )
)
_cross_cycle_runtime.append_constraint(
    CheckConstraint(
        "rolling_base_reference_version >= 1",
        name="ck_execution_cycle_runtime_reference_version",
    )
)

from app.models import Base as _ApplicationBase


for _new_table_name in ("cross_aggregate_groups", "cross_aggregate_allocations"):
    _ApplicationBase.metadata.tables[_new_table_name].to_metadata(
        CROSS_AGGREGATE_METADATA
    )
for _table_name, _column_names in {
    "cross_aggregate_groups": (
        "selection_share",
        "initiator_quantity",
        "aggregate_quantity",
        "net_quantity",
        "initiator_reference_price",
        "opposite_reference_quantity",
        "opposite_reference_price",
        "virtual_price",
        "peak_profit_rate",
        "trigger_price",
    ),
    "cross_aggregate_allocations": (
        "planned_quantity",
        "applied_quantity",
    ),
}.items():
    for _column_name in _column_names:
        CROSS_AGGREGATE_METADATA.tables[_table_name].c[_column_name].type = String(38)

_cross_orders = CROSS_AGGREGATE_METADATA.tables["managed_orders"]
for _constraint in tuple(_cross_orders.constraints):
    if _constraint.name == "ck_managed_orders_purpose":
        _cross_orders.constraints.remove(_constraint)
_cross_orders.append_column(
    Column("cross_aggregate_group_id", Integer(), nullable=True)
)
_cross_orders.append_column(Column("cross_aggregate_leg", String(16), nullable=True))
_cross_orders.append_constraint(
    ForeignKeyConstraint(
        ["cross_aggregate_group_id"],
        ["cross_aggregate_groups.id"],
        name="fk_managed_orders_cross_aggregate_group",
        ondelete="RESTRICT",
    )
)

_cross_orders.append_constraint(
    CheckConstraint(
        "purpose IN ('initial', 'replenishment', 'base_refill', "
        "'take_profit', 'cross_take_profit', 'emergency_close')",
        name="ck_managed_orders_purpose",
    )
)
_cross_orders.append_constraint(
    CheckConstraint(
        "(purpose = 'cross_take_profit' AND "
        "cross_aggregate_group_id IS NOT NULL AND "
        "cross_aggregate_leg IN ('initiator', 'opposite')) OR "
        "(purpose <> 'cross_take_profit' AND "
        "cross_aggregate_group_id IS NULL AND cross_aggregate_leg IS NULL)",
        name="ck_managed_orders_cross_aggregate_binding",
    )
)

_cross_orders.append_constraint(
    CheckConstraint(
        "(purpose = 'base_refill' AND reduce_only = 0) OR "
        "(purpose = 'cross_take_profit' AND reduce_only = 1) OR "
        "purpose NOT IN ('base_refill', 'cross_take_profit')",
        name="ck_managed_orders_cross_purpose_reduce_only",
    )
)

# Revision 15 adds two columns without rebuilding the heavily referenced cross
# group table.  Keep an exact revision-14 snapshot for pre-upgrade validation,
# and use the unmodified copy for the current head.
DYNAMIC_CROSS_AGGREGATE_METADATA = MetaData()
for _table in CROSS_AGGREGATE_METADATA.tables.values():
    _table.to_metadata(DYNAMIC_CROSS_AGGREGATE_METADATA)
_dynamic_group = DYNAMIC_CROSS_AGGREGATE_METADATA.tables[
    "cross_aggregate_groups"
]
for _column_name in ("total_layer_count", "replan_requested"):
    _column = _dynamic_group.c[_column_name]
    _dynamic_group._columns.remove(_column)
    _dynamic_group._columns.add(_column)
_revision_14_group = CROSS_AGGREGATE_METADATA.tables["cross_aggregate_groups"]
for _constraint in tuple(_revision_14_group.constraints):
    if _constraint.name in {
        "ck_cross_aggregate_total_layer_count",
        "ck_cross_aggregate_replan_requested",
    }:
        _revision_14_group.constraints.remove(_constraint)
_revision_14_group._columns.remove(_revision_14_group.c.total_layer_count)
_revision_14_group._columns.remove(_revision_14_group.c.replan_requested)


def cross_aggregate_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        CROSS_AGGREGATE_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def dynamic_cross_aggregate_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        DYNAMIC_CROSS_AGGREGATE_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


POSITION_AUDIT_EXECUTION_REASONS_METADATA = MetaData()
for _table in DYNAMIC_CROSS_AGGREGATE_METADATA.tables.values():
    _table.to_metadata(POSITION_AUDIT_EXECUTION_REASONS_METADATA)
_execution_audit_table = POSITION_AUDIT_EXECUTION_REASONS_METADATA.tables[
    "position_audit_snapshots"
]
for _constraint in tuple(_execution_audit_table.constraints):
    if _constraint.name == "ck_position_audit_reason":
        _execution_audit_table.constraints.remove(_constraint)
_execution_audit_table.append_constraint(
    CheckConstraint(
        "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
        "'base_refill_fill', 'take_profit_fill', 'cross_take_profit_fill', "
        "'cross_aggregate_completed', 'order_reconciled', 'cycle_started', "
        "'cycle_stopped', 'cycle_reset', 'position_mismatch', "
        "'execution_error')",
        name="ck_position_audit_reason",
    )
)


def position_audit_execution_reasons_schema_mismatch(
    connection: Connection,
) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        POSITION_AUDIT_EXECUTION_REASONS_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


REFERENCE_IDENTITY_METADATA = MetaData()
for _table in POSITION_AUDIT_EXECUTION_REASONS_METADATA.tables.values():
    _table.to_metadata(REFERENCE_IDENTITY_METADATA)
_reference_identity_group = REFERENCE_IDENTITY_METADATA.tables[
    "cross_aggregate_groups"
]
_reference_identity_column = _reference_identity_group.c[
    "opposite_reference_quantity"
]
_reference_identity_group._columns.remove(_reference_identity_column)
_reference_identity_group._columns.add(_reference_identity_column)


def _remove_reference_identity_column(metadata: MetaData) -> None:
    group = metadata.tables["cross_aggregate_groups"]
    for constraint in tuple(group.constraints):
        if constraint.name in {
            "ck_cross_aggregate_opposite_quantity_positive",
            "ck_cross_aggregate_opposite_reference_quantity_canonical",
        }:
            group.constraints.remove(constraint)
    group._columns.remove(group.c.opposite_reference_quantity)


for _legacy_cross_metadata in (
    CROSS_AGGREGATE_METADATA,
    DYNAMIC_CROSS_AGGREGATE_METADATA,
    POSITION_AUDIT_EXECUTION_REASONS_METADATA,
):
    _remove_reference_identity_column(_legacy_cross_metadata)


def reference_identity_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        REFERENCE_IDENTITY_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


STRATEGY_GROUP_METADATA = MetaData()
for _table in REFERENCE_IDENTITY_METADATA.tables.values():
    _table.to_metadata(STRATEGY_GROUP_METADATA)

_strategy_groups = Table(
    "strategy_groups",
    STRATEGY_GROUP_METADATA,
    Column("id", Integer(), primary_key=True),
    Column("name", String(160), nullable=False),
    Column(
        "api_connection_id",
        Integer(),
        ForeignKey("api_connections.id", ondelete="RESTRICT"),
        nullable=False,
    ),
    Column(
        "cross_symbol_aggregate_enabled",
        Boolean(),
        nullable=False,
        server_default=text("false"),
    ),
    Column("config_version", Integer(), nullable=False, server_default=text("1")),
    Column("status", String(24), nullable=False, server_default=text("'draft'")),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    CheckConstraint(
        "status IN ('draft', 'validated', 'start_requested', 'running', "
        "'paused', 'error', 'disabled')",
        name="ck_strategy_groups_status",
    ),
    CheckConstraint(
        "config_version >= 1", name="ck_strategy_groups_config_version"
    ),
    CheckConstraint("version >= 1", name="ck_strategy_groups_version"),
)
Index("ix_strategy_groups_api_connection_id", _strategy_groups.c.api_connection_id)
Index(
    "uq_strategy_groups_active_connection",
    _strategy_groups.c.api_connection_id,
    unique=True,
    sqlite_where=text("status IN ('start_requested', 'running', 'paused')"),
)

_strategy_group_symbols = Table(
    "strategy_group_symbols",
    STRATEGY_GROUP_METADATA,
    Column("id", Integer(), primary_key=True),
    Column(
        "group_id",
        Integer(),
        ForeignKey("strategy_groups.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column(
        "strategy_id",
        Integer(),
        ForeignKey("strategy_configs.id", ondelete="RESTRICT"),
        nullable=False,
    ),
    Column("contract", String(48), nullable=False),
    Column("leverage", Numeric(18, 8), nullable=False),
    Column("base_margin_usdt", Numeric(24, 8), nullable=False),
    Column(
        "lifecycle_state",
        String(32),
        nullable=False,
        server_default=text("'stopped'"),
    ),
    Column(
        "replenishment_enabled", Boolean(), nullable=False, server_default=text("true")
    ),
    Column("source_enabled", Boolean(), nullable=False, server_default=text("true")),
    Column("target_enabled", Boolean(), nullable=False, server_default=text("true")),
    Column("version", Integer(), nullable=False, server_default=text("1")),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("group_id", "contract", name="uq_strategy_group_contract"),
    UniqueConstraint("strategy_id", name="uq_strategy_group_symbol_strategy"),
    CheckConstraint(
        _contract_sql("contract"), name="ck_strategy_group_symbols_contract"
    ),
    CheckConstraint("leverage > 0", name="ck_strategy_group_symbols_leverage"),
    CheckConstraint(
        "base_margin_usdt > 0", name="ck_strategy_group_symbols_base_margin"
    ),
    CheckConstraint(
        "lifecycle_state IN ('stopped', 'start_requested', 'running', "
        "'exit_only_requested', 'exit_only', 'close_requested', "
        "'isolated', 'error')",
        name="ck_strategy_group_symbols_lifecycle",
    ),
    CheckConstraint("version >= 1", name="ck_strategy_group_symbols_version"),
)
Index("ix_strategy_group_symbols_group_id", _strategy_group_symbols.c.group_id)

_strategy_group_replenishment_rules = Table(
    "strategy_group_replenishment_rules",
    STRATEGY_GROUP_METADATA,
    Column("id", Integer(), primary_key=True),
    Column(
        "group_id",
        Integer(),
        ForeignKey("strategy_groups.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column("layer_no", Integer(), nullable=False),
    Column("quantity_multiple", Numeric(18, 8), nullable=False),
    Column("price_gap_rate", Numeric(18, 8), nullable=False),
    Column("callback_rate", Numeric(18, 8), nullable=False),
    UniqueConstraint("group_id", "layer_no", name="uq_strategy_group_layer"),
    CheckConstraint(
        "layer_no BETWEEN 1 AND 30", name="ck_strategy_group_layer_no"
    ),
)
Index(
    "ix_strategy_group_replenishment_rules_group_id",
    _strategy_group_replenishment_rules.c.group_id,
)

_strategy_group_take_profit_tiers = Table(
    "strategy_group_take_profit_tiers",
    STRATEGY_GROUP_METADATA,
    Column("id", Integer(), primary_key=True),
    Column(
        "group_id",
        Integer(),
        ForeignKey("strategy_groups.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column("tier_no", Integer(), nullable=False),
    Column("activation_profit_rate", Numeric(18, 8), nullable=False),
    Column("peak_drawdown_rate", Numeric(18, 8), nullable=False),
    UniqueConstraint("group_id", "tier_no", name="uq_strategy_group_tier"),
    CheckConstraint("tier_no BETWEEN 1 AND 4", name="ck_strategy_group_tier_no"),
)
Index(
    "ix_strategy_group_take_profit_tiers_group_id",
    _strategy_group_take_profit_tiers.c.group_id,
)


def strategy_group_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        STRATEGY_GROUP_METADATA,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def _cross_symbol_aggregate_metadata(
    *,
    include_selection_seed: bool,
    include_candidate_material: bool = False,
    include_allocation_plans: bool = False,
    include_take_profit_peak_price: bool = True,
    allow_theoretical_depth: bool = False,
) -> MetaData:
    metadata = MetaData()
    for table in STRATEGY_GROUP_METADATA.tables.values():
        table.to_metadata(metadata)
    if include_take_profit_peak_price:
        metadata.tables["execution_cycle_runtime"].append_column(
            Column("take_profit_peak_price", String(38), nullable=True)
        )
    from app.models import Base

    for table_name in (
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "execution_quantity_locks",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
    ):
        if (
            table_name == "cross_symbol_batch_allocations"
            and not include_allocation_plans
        ):
            continue
        Base.metadata.tables[table_name].to_metadata(metadata)
    if not include_allocation_plans:
        allocation = Table(
            "cross_symbol_batch_allocations",
            metadata,
            Column("id", Integer(), primary_key=True),
            Column(
                "aggregate_group_id",
                Integer(),
                ForeignKey("cross_symbol_aggregate_groups.id", ondelete="CASCADE"),
                nullable=False,
            ),
            Column(
                "leg_id",
                Integer(),
                ForeignKey("cross_symbol_aggregate_legs.id", ondelete="CASCADE"),
                nullable=False,
            ),
            Column(
                "batch_id",
                Integer(),
                ForeignKey("virtual_batches.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            Column("applied_quantity", String(38), nullable=False),
            UniqueConstraint(
                "leg_id", "batch_id", name="uq_cross_symbol_batch_allocation"
            ),
            CheckConstraint(
                "substr(applied_quantity, 1, 1) = '1' AND "
                "applied_quantity <> "
                "'1000000000000000000.000000000000000000'",
                name="ck_cross_symbol_batch_allocation_positive",
            ),
            CheckConstraint(
                "length(applied_quantity) = 38 "
                "AND substr(applied_quantity, 1, 1) IN ('0', '1') "
                "AND substr(applied_quantity, 20, 1) = '.' "
                "AND substr(applied_quantity, 2, 18) NOT GLOB '*[^0-9]*' "
                "AND substr(applied_quantity, 21, 18) NOT GLOB '*[^0-9]*' "
                "AND (substr(applied_quantity, 1, 1) = '1' OR "
                "substr(applied_quantity, 2) <> "
                "'999999999999999999.999999999999999999')",
                name="ck_cross_symbol_batch_allocation_canonical",
            ),
        )
        for column in ("aggregate_group_id", "leg_id", "batch_id"):
            Index(
                f"ix_cross_symbol_batch_allocations_{column}",
                allocation.c[column],
            )
    if include_candidate_material:
        Base.metadata.tables["group_target_selections"].to_metadata(metadata)
    else:
        selection_columns = []
        selection_constraints = []
        if include_selection_seed:
            selection_columns.append(
                Column("selection_seed", Integer(), nullable=False, server_default=text("0"))
            )
            selection_constraints.append(
                CheckConstraint(
                    "selection_seed BETWEEN 0 AND 2147483647",
                    name="ck_group_target_selection_seed",
                )
            )
        target_selections = Table(
            "group_target_selections",
            metadata,
            Column("id", Integer(), primary_key=True),
            Column(
                "strategy_group_id",
                Integer(),
                ForeignKey("strategy_groups.id", ondelete="CASCADE"),
                nullable=False,
            ),
            Column(
                "selected_symbol_id",
                Integer(),
                ForeignKey("strategy_group_symbols.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            Column("selected_contract", String(48), nullable=False),
            Column("selected_side", String(8), nullable=False),
            Column("max_loss_layers", Integer(), nullable=False),
            Column("target_active_layers", Integer(), nullable=False),
            Column("candidate_digest", String(64), nullable=False),
            *selection_columns,
            Column("target_reference_version", Integer(), nullable=False),
            Column("version", Integer(), nullable=False, server_default=text("1")),
            Column(
                "created_at",
                DateTime(timezone=True),
                nullable=False,
                server_default=text(UTC_SERVER_DEFAULT_SQL),
            ),
            Column(
                "updated_at",
                DateTime(timezone=True),
                nullable=False,
                server_default=text(UTC_SERVER_DEFAULT_SQL),
            ),
            UniqueConstraint(
                "strategy_group_id", name="uq_group_target_selection_group"
            ),
            CheckConstraint(
                "selected_side IN ('long', 'short')", name="ck_group_target_side"
            ),
            CheckConstraint(
                "max_loss_layers BETWEEN 1 AND 31",
                name="ck_group_target_loss_layers",
            ),
            CheckConstraint(
                "target_active_layers BETWEEN max_loss_layers AND 31",
                name="ck_group_target_active_layers",
            ),
            CheckConstraint(
                "length(candidate_digest) = 64 AND "
                "candidate_digest NOT GLOB '*[^0-9a-f]*'",
                name="ck_group_target_digest",
            ),
            *selection_constraints,
            CheckConstraint(
                "target_reference_version >= 1",
                name="ck_group_target_reference_version",
            ),
            CheckConstraint("version >= 1", name="ck_group_target_version"),
            CheckConstraint(
                _contract_sql("selected_contract"), name="ck_group_target_contract"
            ),
            CheckConstraint(
                _utc_timestamp_sql("created_at"), name="ck_group_target_created_utc"
            ),
            CheckConstraint(
                _utc_timestamp_sql("updated_at"), name="ck_group_target_updated_utc"
            ),
        )
        Index(
            "ix_group_target_selections_strategy_group_id",
            target_selections.c.strategy_group_id,
        )
    if not allow_theoretical_depth:
        historical_constraints = (
            (
                "group_target_selections",
                "ck_group_target_active_layers",
                "target_active_layers BETWEEN max_loss_layers AND 31",
            ),
            (
                "cross_symbol_aggregate_groups",
                "ck_cross_symbol_target_layers",
                "target_loss_layers BETWEEN 1 AND target_active_layers "
                "AND target_active_layers BETWEEN 1 AND 31",
            ),
        )
        for table_name, constraint_name, sqltext in historical_constraints:
            table = metadata.tables[table_name]
            current = next(
                constraint
                for constraint in table.constraints
                if constraint.name == constraint_name
            )
            table.constraints.remove(current)
            table.append_constraint(CheckConstraint(sqltext, name=constraint_name))
    from app.core.sql_types import CanonicalDecimal

    for table_name in (
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "execution_quantity_locks",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
    ):
        for column in metadata.tables[table_name].columns:
            if isinstance(column.type, CanonicalDecimal):
                column.type = String(38)
    return metadata


def cross_symbol_aggregate_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        _cross_symbol_aggregate_metadata(
            include_selection_seed=False,
            include_take_profit_peak_price=False,
        ),
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def target_selection_seed_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        _cross_symbol_aggregate_metadata(include_selection_seed=True),
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def target_selection_material_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        _cross_symbol_aggregate_metadata(
            include_selection_seed=True, include_candidate_material=True
        ),
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def cross_symbol_allocation_plan_schema_mismatch(
    connection: Connection,
) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        _cross_symbol_aggregate_metadata(
            include_selection_seed=True,
            include_candidate_material=True,
            include_allocation_plans=True,
        ),
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def market_engine_recovery_schema_mismatch(
    connection: Connection,
) -> str | None:
    metadata = _cross_symbol_aggregate_metadata(
        include_selection_seed=True,
        include_candidate_material=True,
        include_allocation_plans=True,
    )
    from app.core.sql_types import CanonicalDecimal
    from app.models import Base

    for table_name in (
        "market_engine_recovery_outcomes",
        "market_engine_recovery_batches",
        "market_engine_recovery_items",
    ):
        Base.metadata.tables[table_name].to_metadata(metadata)
    for column in metadata.tables[
        "market_engine_recovery_outcomes"
    ].columns:
        if isinstance(column.type, CanonicalDecimal):
            column.type = String(38)
    return _frozen_schema_mismatch(
        connection,
        metadata,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def trigger_audit_health_schema_mismatch(connection: Connection) -> str | None:
    return _frozen_schema_mismatch(
        connection,
        _cross_symbol_aggregate_metadata(
            include_selection_seed=False,
            include_take_profit_peak_price=True,
        ),
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def price_depth_schema_mismatch(connection: Connection, *, include_symbol_removal: bool = False, include_group_removal: bool = False) -> str | None:
    metadata = _cross_symbol_aggregate_metadata(
        include_selection_seed=True,
        include_candidate_material=True,
        include_allocation_plans=True,
        allow_theoretical_depth=True,
    )
    from app.core.sql_types import CanonicalDecimal
    from app.models import Base

    for table_name in (
        "market_engine_recovery_outcomes",
        "market_engine_recovery_batches",
        "market_engine_recovery_items",
    ):
        Base.metadata.tables[table_name].to_metadata(metadata)
    managed_orders = metadata.tables["managed_orders"]
    if include_symbol_removal:
        metadata.tables["strategy_group_symbols"].append_column(
            Column("removed_at", DateTime(timezone=True), nullable=True)
        )
    if include_group_removal:
        metadata.tables["strategy_groups"].append_column(
            Column("removed_at", DateTime(timezone=True), nullable=True)
        )
    historical_layer = next(
        constraint
        for constraint in managed_orders.constraints
        if constraint.name == "ck_managed_orders_layer_no"
    )
    managed_orders.constraints.remove(historical_layer)
    managed_orders.append_constraint(
        CheckConstraint(
            "layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 31)",
            name="ck_managed_orders_layer_no",
        )
    )
    for column in metadata.tables[
        "market_engine_recovery_outcomes"
    ].columns:
        if isinstance(column.type, CanonicalDecimal):
            column.type = String(38)
    return _frozen_schema_mismatch(
        connection,
        metadata,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )


def symbol_removal_schema_mismatch(connection: Connection) -> str | None:
    return price_depth_schema_mismatch(connection, include_symbol_removal=True)


def group_removal_schema_mismatch(connection: Connection) -> str | None:
    return price_depth_schema_mismatch(connection, include_symbol_removal=True, include_group_removal=True)


trading_connection_schema_mismatch = group_removal_schema_mismatch


SchemaValidator = Callable[[Connection], str | None]

REVISION_SCHEMA_VALIDATORS: dict[str, SchemaValidator] = {
    "20260806_00": readonly_baseline_schema_mismatch,
    "20260807_01": execution_foundation_schema_mismatch,
    "20260808_02": _trading_connection_revision_schema_mismatch,
    "20260808_03": terminal_fill_schema_mismatch,
    "20260808_04": terminal_fill_guard_schema_mismatch,
    "20260808_05": dynamic_full_close_schema_mismatch,
    "20260808_06": price_intent_link_schema_mismatch,
    "20260808_07": price_cancel_unique_schema_mismatch,
    "20260808_08": fill_recovery_index_schema_mismatch,
    "20260809_09": pushplus_notification_schema_mismatch,
    "20260810_10": worker_runtime_schema_mismatch,
    "20260811_11": execution_worker_schema_mismatch,
    "20260811_12": position_audit_schema_mismatch,
    "20260814_13": rounded_aggregate_schema_mismatch,
    "20260821_14": cross_aggregate_schema_mismatch,
    "20260821_15": dynamic_cross_aggregate_schema_mismatch,
    "20260822_16": position_audit_execution_reasons_schema_mismatch,
    "20260825_17": reference_identity_schema_mismatch,
    "20260825_18": strategy_group_schema_mismatch,
    "20260825_19": cross_symbol_aggregate_schema_mismatch,
    "20260827_20": trigger_audit_health_schema_mismatch,
    "20260828_20": target_selection_seed_schema_mismatch,
    "20260829_21": target_selection_material_schema_mismatch,
    "20260829_22": cross_symbol_allocation_plan_schema_mismatch,
    "20260829_23": market_engine_recovery_schema_mismatch,
    "20260831_24": price_depth_schema_mismatch,
    "20260904_25": symbol_removal_schema_mismatch,
    "20260904_26": group_removal_schema_mismatch,
}
