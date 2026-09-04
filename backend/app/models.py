from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from app.core.sql_types import CanonicalDecimal, UTCDateTime


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


CANONICAL_DECIMAL_ZERO = "1000000000000000000.000000000000000000"
CANONICAL_DECIMAL_18_8_ZERO = "10000000000.00000000"
UTC_SERVER_DEFAULT_SQL = "strftime('%Y-%m-%d %H:%M:%S', 'now') || '.000000'"


def _canonical_decimal_sql(column: str, *, precision: int = 36, scale: int = 18) -> str:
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


def _positive_decimal_sql(column: str, *, precision: int = 36, scale: int = 18) -> str:
    return f"substr({column}, 1, 1) = '1' AND {column} <> '{_canonical_decimal_zero(precision, scale)}'"


def _nonnegative_decimal_sql(column: str) -> str:
    return f"substr({column}, 1, 1) = '1'"


def _canonical_decimal_zero(precision: int = 36, scale: int = 18) -> str:
    return "1" + "0" * (precision - scale) + "." + "0" * scale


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


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, onupdate=utc_now
    )


class ExecutionTimestampMixin:
    """Timestamps for execution records, including direct-SQL insert defaults."""

    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=text(UTC_SERVER_DEFAULT_SQL)
    )
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        onupdate=utc_now,
        server_default=text(UTC_SERVER_DEFAULT_SQL),
    )


class User(Base, TimestampMixin):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    password_hash: Mapped[str] = mapped_column(String(512))


class UserSession(Base):
    __tablename__ = "sessions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    csrf_token_hash: Mapped[str] = mapped_column(String(64))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class ApiConnection(Base, TimestampMixin):
    __tablename__ = "api_connections"
    __table_args__ = (
        CheckConstraint("purpose IN ('read_only', 'trading')", name="ck_api_connections_purpose"),
        CheckConstraint(
            "account_identity IS NULL OR " + _identity_hash_sql("account_identity"),
            name="ck_api_connections_account_identity",
        ),
        CheckConstraint(
            "purpose <> 'trading' OR account_identity IS NOT NULL",
            name="ck_api_connections_trading_identity",
        ),
        CheckConstraint(
            "length(allowed_contracts_json) BETWEEN 2 AND 1600",
            name="ck_api_connections_allowed_contracts_length",
        ),
        CheckConstraint(
            "purpose <> 'trading' OR allowed_contracts_json <> '[]'",
            name="ck_api_connections_trading_contracts",
        ),
        Index("uq_api_connections_id_environment", "id", "environment", unique=True),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(120), unique=True)
    environment: Mapped[str] = mapped_column(String(16))
    purpose: Mapped[str] = mapped_column(
        String(16), default="read_only", server_default=text("'read_only'")
    )
    account_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    allowed_contracts_json: Mapped[str] = mapped_column(
        Text, default="[]", server_default=text("'[]'")
    )
    api_key_masked: Mapped[str] = mapped_column(String(64))
    api_key_encrypted: Mapped[str] = mapped_column(Text)
    api_secret_encrypted: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(16), default="untested")
    permission_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_tested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)

    strategies: Mapped[list[StrategyConfig]] = relationship(back_populates="connection")
    strategy_groups: Mapped[list[StrategyGroup]] = relationship(
        back_populates="connection", passive_deletes="all"
    )
    strategy_runs: Mapped[list[StrategyRun]] = relationship(
        back_populates="connection", passive_deletes="all", overlaps="runs,strategy"
    )
    account_actions: Mapped[list[AccountActionJournal]] = relationship(
        back_populates="connection", passive_deletes="all"
    )


class ContractCache(Base):
    __tablename__ = "contract_cache"
    __table_args__ = (
        UniqueConstraint("environment", "settle", "symbol", name="uq_contract_environment"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    environment: Mapped[str] = mapped_column(String(16), index=True)
    settle: Mapped[str] = mapped_column(String(16), default="usdt")
    symbol: Mapped[str] = mapped_column(String(80), index=True)
    status: Mapped[str] = mapped_column(String(32))
    mark_price: Mapped[Decimal | None] = mapped_column(Numeric(36, 18), nullable=True)
    funding_rate: Mapped[Decimal | None] = mapped_column(Numeric(36, 18), nullable=True)
    quanto_multiplier: Mapped[Decimal] = mapped_column(Numeric(36, 18))
    order_size_min: Mapped[Decimal] = mapped_column(Numeric(36, 18))
    order_size_max: Mapped[Decimal | None] = mapped_column(Numeric(36, 18), nullable=True)
    order_size_step: Mapped[Decimal] = mapped_column(Numeric(36, 18), default=Decimal("1"))
    price_precision: Mapped[int] = mapped_column(Integer, default=8)
    leverage_max: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    raw_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class StrategyConfig(Base, TimestampMixin):
    __tablename__ = "strategy_configs"
    __table_args__ = (
        Index("uq_strategy_configs_id_connection", "id", "api_connection_id", unique=True),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    api_connection_id: Mapped[int] = mapped_column(
        ForeignKey("api_connections.id", ondelete="RESTRICT")
    )
    symbol: Mapped[str] = mapped_column(String(80))
    settle: Mapped[str] = mapped_column(String(16), default="usdt")
    direction: Mapped[str] = mapped_column(String(16), default="both")
    cycle_mode: Mapped[str] = mapped_column(String(16), default="single")
    leverage: Mapped[Decimal] = mapped_column(Numeric(18, 8), default=Decimal("20"))
    base_margin_usdt: Mapped[Decimal] = mapped_column(Numeric(24, 8), default=Decimal("2.5"))
    opening_double_enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    cross_first_order_aggregate_enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    first_order_share: Mapped[Decimal] = mapped_column(Numeric(8, 6), default=Decimal("0.10"))
    max_layers: Mapped[int] = mapped_column(Integer, default=30)
    risk_warning_layer: Mapped[int] = mapped_column(Integer, default=10)
    status: Mapped[str] = mapped_column(String(16), default="draft")

    connection: Mapped[ApiConnection] = relationship(back_populates="strategies")
    replenishment_rules: Mapped[list[ReplenishmentRuleModel]] = relationship(
        back_populates="strategy", cascade="all, delete-orphan", order_by="ReplenishmentRuleModel.layer_no"
    )
    take_profit_tiers: Mapped[list[TakeProfitTierModel]] = relationship(
        back_populates="strategy", cascade="all, delete-orphan", order_by="TakeProfitTierModel.tier_no"
    )
    runs: Mapped[list[StrategyRun]] = relationship(
        back_populates="strategy", passive_deletes="all", overlaps="strategy_runs,connection"
    )


class ReplenishmentRuleModel(Base):
    __tablename__ = "replenishment_rules"
    __table_args__ = (UniqueConstraint("strategy_id", "layer_no", name="uq_strategy_layer"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_configs.id", ondelete="CASCADE"), index=True
    )
    layer_no: Mapped[int] = mapped_column(Integer)
    quantity_multiple: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    price_gap_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    callback_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))

    strategy: Mapped[StrategyConfig] = relationship(back_populates="replenishment_rules")


class TakeProfitTierModel(Base):
    __tablename__ = "take_profit_tiers"
    __table_args__ = (UniqueConstraint("strategy_id", "tier_no", name="uq_strategy_tier"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_configs.id", ondelete="CASCADE"), index=True
    )
    tier_no: Mapped[int] = mapped_column(Integer)
    activation_profit_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    peak_drawdown_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))

    strategy: Mapped[StrategyConfig] = relationship(back_populates="take_profit_tiers")


class StrategyGroup(Base, TimestampMixin):
    __tablename__ = "strategy_groups"
    __table_args__ = (
        CheckConstraint(
            "status IN ('draft', 'validated', 'start_requested', 'running', "
            "'paused', 'error', 'disabled')",
            name="ck_strategy_groups_status",
        ),
        CheckConstraint(
            "config_version >= 1", name="ck_strategy_groups_config_version"
        ),
        CheckConstraint("version >= 1", name="ck_strategy_groups_version"),
        Index(
            "uq_strategy_groups_active_connection",
            "api_connection_id",
            unique=True,
            sqlite_where=text(
                "status IN ('start_requested', 'running', 'paused')"
            ),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    api_connection_id: Mapped[int] = mapped_column(
        ForeignKey("api_connections.id", ondelete="RESTRICT"), index=True
    )
    cross_symbol_aggregate_enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    config_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(
        String(24), default="draft", server_default=text("'draft'")
    )
    version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )

    connection: Mapped[ApiConnection] = relationship(back_populates="strategy_groups")
    symbols: Mapped[list[StrategyGroupSymbol]] = relationship(
        back_populates="group", cascade="all, delete-orphan", order_by="StrategyGroupSymbol.id"
    )
    replenishment_rules: Mapped[list[StrategyGroupReplenishmentRule]] = relationship(
        back_populates="group",
        cascade="all, delete-orphan",
        order_by="StrategyGroupReplenishmentRule.layer_no",
    )
    take_profit_tiers: Mapped[list[StrategyGroupTakeProfitTier]] = relationship(
        back_populates="group",
        cascade="all, delete-orphan",
        order_by="StrategyGroupTakeProfitTier.tier_no",
    )


class StrategyGroupSymbol(Base, TimestampMixin):
    __tablename__ = "strategy_group_symbols"
    __table_args__ = (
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

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    strategy_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_configs.id", ondelete="RESTRICT")
    )
    contract: Mapped[str] = mapped_column(String(48))
    leverage: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    base_margin_usdt: Mapped[Decimal] = mapped_column(Numeric(24, 8))
    lifecycle_state: Mapped[str] = mapped_column(
        String(32), default="stopped", server_default=text("'stopped'")
    )
    replenishment_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true")
    )
    source_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true")
    )
    target_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true")
    )
    version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )

    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    group: Mapped[StrategyGroup] = relationship(back_populates="symbols")
    strategy: Mapped[StrategyConfig] = relationship()


class StrategyGroupReplenishmentRule(Base):
    __tablename__ = "strategy_group_replenishment_rules"
    __table_args__ = (
        UniqueConstraint("group_id", "layer_no", name="uq_strategy_group_layer"),
        CheckConstraint("layer_no BETWEEN 1 AND 30", name="ck_strategy_group_layer_no"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    layer_no: Mapped[int] = mapped_column(Integer)
    quantity_multiple: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    price_gap_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    callback_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))

    group: Mapped[StrategyGroup] = relationship(back_populates="replenishment_rules")


class StrategyGroupTakeProfitTier(Base):
    __tablename__ = "strategy_group_take_profit_tiers"
    __table_args__ = (
        UniqueConstraint("group_id", "tier_no", name="uq_strategy_group_tier"),
        CheckConstraint("tier_no BETWEEN 1 AND 4", name="ck_strategy_group_tier_no"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    tier_no: Mapped[int] = mapped_column(Integer)
    activation_profit_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))
    peak_drawdown_rate: Mapped[Decimal] = mapped_column(Numeric(18, 8))

    group: Mapped[StrategyGroup] = relationship(back_populates="take_profit_tiers")


class AuditLog(Base):
    __tablename__ = "audit_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_type: Mapped[str] = mapped_column(String(80), index=True)
    result: Mapped[str] = mapped_column(String(24))
    actor_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    resource_type: Mapped[str | None] = mapped_column(String(80), nullable=True)
    resource_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    redacted_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class StrategyRun(Base, ExecutionTimestampMixin):
    __tablename__ = "strategy_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('starting', 'running', 'paused', 'stopped', 'reconciling', 'error')",
            name="ck_strategy_runs_status",
        ),
        CheckConstraint(
            "desired_state IN ('running', 'paused', 'stopped')",
            name="ck_strategy_runs_desired_state",
        ),
        CheckConstraint("version >= 1", name="ck_strategy_runs_version"),
        CheckConstraint(
            "length(source_namespace) BETWEEN 1 AND 80 "
            "AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_strategy_runs_source_namespace",
        ),
        CheckConstraint(
            "execution_identity_guard = 1",
            name="ck_strategy_runs_execution_identity_guard",
        ),
        CheckConstraint(
            "settle IS NOT NULL AND settle = 'usdt' "
            "AND contract IS NOT NULL AND "
            + _contract_sql("contract"),
            name="ck_strategy_runs_execution_identity",
        ),
        CheckConstraint(_utc_timestamp_sql("started_at"), name="ck_strategy_runs_started_at_utc"),
        CheckConstraint("stopped_at IS NULL OR " + _utc_timestamp_sql("stopped_at"), name="ck_strategy_runs_stopped_at_utc"),
        UniqueConstraint("id", "source_namespace", name="uq_strategy_runs_id_namespace"),
        ForeignKeyConstraint(
            ["strategy_id", "api_connection_id"],
            ["strategy_configs.id", "strategy_configs.api_connection_id"],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["api_connection_id", "environment"],
            ["api_connections.id", "api_connections.environment"],
            ondelete="RESTRICT",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_id: Mapped[int] = mapped_column(Integer, index=True)
    api_connection_id: Mapped[int] = mapped_column(Integer, index=True)
    environment: Mapped[str] = mapped_column(String(16))
    source_namespace: Mapped[str] = mapped_column(String(80))
    settle: Mapped[str] = mapped_column(String(16), nullable=True)
    contract: Mapped[str] = mapped_column(String(48), nullable=True)
    execution_identity_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(
        String(24), default="starting", server_default=text("'starting'")
    )
    desired_state: Mapped[str] = mapped_column(
        String(24), default="running", server_default=text("'running'")
    )
    config_snapshot_json: Mapped[str] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=text(UTC_SERVER_DEFAULT_SQL)
    )
    stopped_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    last_error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    strategy: Mapped[StrategyConfig] = relationship(back_populates="runs", overlaps="strategy_runs,connection")
    connection: Mapped[ApiConnection] = relationship(back_populates="strategy_runs", overlaps="runs,strategy")
    side_cycles: Mapped[list[SideCycle]] = relationship(
        back_populates="run", cascade="all, delete-orphan", passive_deletes=True
    )
    orders: Mapped[list[ManagedOrder]] = relationship(
        back_populates="run", cascade="all, delete-orphan", passive_deletes=True, overlaps="side_cycle"
    )
    intents: Mapped[list[ExecutionIntent]] = relationship(
        back_populates="run", cascade="all, delete-orphan", passive_deletes=True
    )


class SideCycle(Base, ExecutionTimestampMixin):
    __tablename__ = "side_cycles"
    __table_args__ = (
        UniqueConstraint("run_id", "side", "cycle_no", name="uq_run_side_cycle"),
        UniqueConstraint("id", "run_id", "side", name="uq_side_cycles_id_run_side"),
        CheckConstraint("side IN ('long', 'short')", name="ck_side_cycles_side"),
        CheckConstraint(
            "status IN ('opening', 'running', 'paused', 'complete', 'error')",
            name="ck_side_cycles_status",
        ),
        CheckConstraint("cycle_no >= 1", name="ck_side_cycles_cycle_no"),
        CheckConstraint("next_layer >= 1", name="ck_side_cycles_next_layer"),
        CheckConstraint("version >= 1", name="ck_side_cycles_version"),
        CheckConstraint("last_fill_price IS NULL OR " + _positive_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_price"),
        CheckConstraint("extremum_price IS NULL OR " + _positive_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_price"),
        CheckConstraint("last_fill_price IS NULL OR " + _canonical_decimal_sql("last_fill_price"), name="ck_side_cycles_last_fill_canonical"),
        CheckConstraint("extremum_price IS NULL OR " + _canonical_decimal_sql("extremum_price"), name="ck_side_cycles_extremum_canonical"),
        CheckConstraint(
            _canonical_decimal_sql("peak_profit_rate", precision=18, scale=8),
            name="ck_side_cycles_peak_canonical",
        ),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_side_cycles_created_at_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_side_cycles_updated_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("strategy_runs.id", ondelete="CASCADE"))
    side: Mapped[str] = mapped_column(String(8))
    cycle_no: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(
        String(24), default="opening", server_default=text("'opening'")
    )
    next_layer: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    last_fill_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    armed: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    extremum_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    peak_profit_rate: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(18, 8),
        default=Decimal("0"),
        server_default=text(f"'{CANONICAL_DECIMAL_18_8_ZERO}'"),
    )
    active_tier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    run: Mapped[StrategyRun] = relationship(back_populates="side_cycles")
    batches: Mapped[list[VirtualBatch]] = relationship(
        back_populates="side_cycle", cascade="all, delete-orphan", passive_deletes=True, overlaps="batch,source_order"
    )
    orders: Mapped[list[ManagedOrder]] = relationship(
        back_populates="side_cycle", cascade="all, delete-orphan", passive_deletes=True, overlaps="run,orders"
    )


class ExecutionRunRuntime(Base, ExecutionTimestampMixin):
    __tablename__ = "execution_run_runtime"
    __table_args__ = (
        CheckConstraint(
            "command_kind IN ('start', 'pause', 'stop', 'emergency_close')",
            name="ck_execution_run_runtime_command",
        ),
        CheckConstraint(
            "risk_action IN ('normal', 'warn', 'stop_adds', 'pause', 'critical')",
            name="ck_execution_run_runtime_risk_action",
        ),
        CheckConstraint("command_seq >= 1", name="ck_execution_run_runtime_command_seq"),
        CheckConstraint(
            "consecutive_rest_failures BETWEEN 0 AND 3",
            name="ck_execution_run_runtime_rest_failures",
        ),
        CheckConstraint(
            "cross_first_order_aggregate_status IN "
            "('disabled', 'enabled_waiting_cycle', 'enabled', 'draining')",
            name="ck_execution_run_runtime_cross_aggregate_status",
        ),
        CheckConstraint("version >= 1", name="ck_execution_run_runtime_version"),
        CheckConstraint(
            "last_market_at IS NULL OR " + _utc_timestamp_sql("last_market_at"),
            name="ck_execution_run_runtime_market_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_execution_run_runtime_created_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_execution_run_runtime_updated_at_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_runs.id", ondelete="CASCADE"), unique=True
    )
    command_kind: Mapped[str] = mapped_column(
        String(24), default="start", server_default=text("'start'")
    )
    command_seq: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    risk_action: Mapped[str] = mapped_column(
        String(24), default="normal", server_default=text("'normal'")
    )
    consecutive_rest_failures: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    cross_first_order_aggregate_status: Mapped[str] = mapped_column(
        String(32), default="disabled", server_default=text("'disabled'")
    )
    last_market_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class ExecutionCycleRuntime(Base, ExecutionTimestampMixin):
    __tablename__ = "execution_cycle_runtime"
    __table_args__ = (
        CheckConstraint(
            "(replenishment_armed = 0 AND replenishment_target_price IS NULL) OR "
            "(replenishment_armed = 1 AND replenishment_target_price IS NOT NULL)",
            name="ck_execution_cycle_runtime_replenishment_pair",
        ),
        CheckConstraint(
            "(active_tier_snapshot IS NULL AND take_profit_target_price IS NULL) OR "
            "(active_tier_snapshot BETWEEN 1 AND 4 AND take_profit_target_price IS NOT NULL)",
            name="ck_execution_cycle_runtime_take_profit_pair",
        ),
        CheckConstraint(
            "replenishment_target_price IS NULL OR "
            + _positive_decimal_sql("replenishment_target_price"),
            name="ck_execution_cycle_runtime_replenishment_positive",
        ),
        CheckConstraint(
            "take_profit_target_price IS NULL OR "
            + _positive_decimal_sql("take_profit_target_price"),
            name="ck_execution_cycle_runtime_take_profit_positive",
        ),
        CheckConstraint(
            "replenishment_target_price IS NULL OR "
            + _canonical_decimal_sql("replenishment_target_price"),
            name="ck_execution_cycle_runtime_replenishment_canonical",
        ),
        CheckConstraint(
            "take_profit_target_price IS NULL OR "
            + _canonical_decimal_sql("take_profit_target_price"),
            name="ck_execution_cycle_runtime_take_profit_canonical",
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("base_exit_entitlement_carry"),
            name="ck_execution_cycle_runtime_base_exit_carry_nonnegative",
        ),
        CheckConstraint(
            _canonical_decimal_sql("base_exit_entitlement_carry"),
            name="ck_execution_cycle_runtime_base_exit_carry_canonical",
        ),
        CheckConstraint(
            "(rolling_base_batch_id IS NULL AND "
            "rolling_base_reference_quantity IS NULL AND "
            "rolling_base_reference_average_price IS NULL) OR "
            "(rolling_base_batch_id IS NOT NULL AND "
            "rolling_base_reference_quantity IS NOT NULL AND "
            "rolling_base_reference_average_price IS NOT NULL)",
            name="ck_execution_cycle_runtime_rolling_base_pair",
        ),
        CheckConstraint(
            "rolling_base_batch_id IS NULL OR rolling_base_batch_id > 0",
            name="ck_execution_cycle_runtime_rolling_base_id_positive",
        ),
        CheckConstraint(
            "rolling_base_reference_quantity IS NULL OR "
            + _positive_decimal_sql("rolling_base_reference_quantity"),
            name="ck_execution_cycle_runtime_rolling_base_quantity_positive",
        ),
        CheckConstraint(
            "rolling_base_reference_quantity IS NULL OR "
            + _canonical_decimal_sql("rolling_base_reference_quantity"),
            name="ck_execution_cycle_runtime_rolling_base_quantity_canonical",
        ),
        CheckConstraint(
            "rolling_base_reference_average_price IS NULL OR "
            + _positive_decimal_sql("rolling_base_reference_average_price"),
            name="ck_execution_cycle_runtime_rolling_base_price_positive",
        ),
        CheckConstraint(
            "rolling_base_reference_average_price IS NULL OR "
            + _canonical_decimal_sql("rolling_base_reference_average_price"),
            name="ck_execution_cycle_runtime_rolling_base_price_canonical",
        ),
        CheckConstraint(
            "rolling_base_refill_order_id IS NULL OR "
            "rolling_base_batch_id IS NOT NULL",
            name="ck_execution_cycle_runtime_refill_requires_base",
        ),
        CheckConstraint(
            "rolling_base_reference_version >= 1",
            name="ck_execution_cycle_runtime_reference_version",
        ),
        CheckConstraint("version >= 1", name="ck_execution_cycle_runtime_version"),
        CheckConstraint(
            "last_market_at IS NULL OR " + _utc_timestamp_sql("last_market_at"),
            name="ck_execution_cycle_runtime_market_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_execution_cycle_runtime_created_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_execution_cycle_runtime_updated_at_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    side_cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="CASCADE"), unique=True
    )
    replenishment_armed: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    replenishment_target_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    active_tier_snapshot: Mapped[int | None] = mapped_column(Integer, nullable=True)
    take_profit_target_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    take_profit_peak_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    base_exit_entitlement_carry: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(),
        default=Decimal("0"),
        server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'"),
    )
    rolling_base_batch_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    rolling_base_reference_quantity: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    rolling_base_reference_average_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    rolling_base_refill_order_id: Mapped[int | None] = mapped_column(
        ForeignKey("managed_orders.id", ondelete="SET NULL"), nullable=True
    )
    rolling_base_reference_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    last_market_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class ManagedOrder(Base, ExecutionTimestampMixin):
    __tablename__ = "managed_orders"
    __table_args__ = (
        UniqueConstraint("client_tag", name="uq_managed_orders_client_tag"),
        UniqueConstraint("id", "side_cycle_id", name="uq_managed_orders_id_cycle"),
        UniqueConstraint("id", "source_namespace", name="uq_managed_orders_id_namespace"),
        Index(
            "uq_managed_orders_namespace_gate_order",
            "source_namespace",
            "gate_order_id",
            unique=True,
        ),
        Index(
            "uq_managed_orders_namespace_gate_price_order",
            "source_namespace",
            "gate_price_order_id",
            unique=True,
        ),
        Index(
            "ix_managed_orders_recovery_gate_active",
            "source_namespace",
            "status",
            "id",
            sqlite_where=text(
                "gate_order_id IS NOT NULL AND status IN "
                "('submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown')"
            ),
        ),
        Index(
            "ix_managed_orders_recovery_price_active",
            "source_namespace",
            "status",
            "id",
            sqlite_where=text(
                "gate_price_order_id IS NOT NULL AND status IN "
                "('submitted', 'open', 'partially_filled', 'cancel_pending', 'unknown')"
            ),
        ),
        Index(
            "ix_managed_orders_recovery_linked_created",
            "source_namespace",
            "created_at",
            sqlite_where=text("gate_order_id IS NOT NULL"),
        ),
        Index(
            "ix_managed_orders_price_stream_attempt",
            "run_id", "side_cycle_id", "side", "purpose", "kind", "layer_no", "attempt_no",
        ),
        Index(
            "ix_managed_orders_price_stream_latest",
            "run_id", "side_cycle_id", "side", "purpose", "kind", "id",
        ),
        Index(
            "uq_managed_orders_active_price_stream",
            "run_id", "side_cycle_id", "side", "purpose",
            unique=True,
            sqlite_where=text(
                "kind = 'price_triggered' AND status IN "
                "('prepared', 'submitted', 'open', 'partially_filled', "
                "'cancel_pending', 'failed', 'unknown')"
            ),
        ),
        ForeignKeyConstraint(
            ["run_id", "source_namespace"],
            ["strategy_runs.id", "strategy_runs.source_namespace"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["side_cycle_id", "run_id", "side"],
            ["side_cycles.id", "side_cycles.run_id", "side_cycles.side"],
            ondelete="CASCADE",
        ),
        CheckConstraint("side IN ('long', 'short')", name="ck_managed_orders_side"),
        CheckConstraint(
            "purpose IN ('initial', 'replenishment', 'base_refill', 'take_profit', "
            "'cross_take_profit', 'emergency_close')",
            name="ck_managed_orders_purpose",
        ),
        CheckConstraint(
            "(purpose = 'cross_take_profit' AND "
            "cross_aggregate_group_id IS NOT NULL AND "
            "cross_aggregate_leg IN ('initiator', 'opposite')) OR "
            "(purpose <> 'cross_take_profit' AND "
            "cross_aggregate_group_id IS NULL AND cross_aggregate_leg IS NULL)",
            name="ck_managed_orders_cross_aggregate_binding",
        ),
        CheckConstraint(
            "(purpose = 'base_refill' AND reduce_only = 0) OR "
            "(purpose = 'cross_take_profit' AND reduce_only = 1) OR "
            "purpose NOT IN ('base_refill', 'cross_take_profit')",
            name="ck_managed_orders_cross_purpose_reduce_only",
        ),
        CheckConstraint(
            "kind IN ('ordinary', 'price_triggered')", name="ck_managed_orders_kind"
        ),
        CheckConstraint(
            "status IN ('prepared', 'submitted', 'open', 'partially_filled', 'filled', "
            "'cancel_pending', 'canceled', 'failed', 'unknown')",
            name="ck_managed_orders_status",
        ),
        CheckConstraint(_positive_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_quantity"),
        CheckConstraint(_nonnegative_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_quantity_nonnegative"),
        CheckConstraint(
            "filled_quantity <= requested_quantity", name="ck_managed_orders_filled_quantity_bound"
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR "
            "filled_quantity <= terminal_fill_quantity",
            name="ck_managed_orders_terminal_fill_quantity_filled_bound",
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR "
            "terminal_fill_quantity <= requested_quantity",
            name="ck_managed_orders_terminal_fill_quantity_requested_bound",
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR status IN ('filled', 'canceled')",
            name="ck_managed_orders_terminal_fill_quantity_status",
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR status <> 'filled' OR "
            "terminal_fill_quantity = requested_quantity",
            name="ck_managed_orders_terminal_fill_quantity_filled_exact",
        ),
        CheckConstraint(
            "dynamic_full_close IN (0, 1)",
            name="ck_managed_orders_dynamic_full_close_boolean",
        ),
        CheckConstraint(
            "dynamic_full_close = 0 OR "
            "(kind = 'price_triggered' AND reduce_only = 1 AND "
            "purpose IN ('take_profit', 'emergency_close'))",
            name="ck_managed_orders_dynamic_full_close_scope",
        ),
        CheckConstraint(
            "dynamic_full_close_guard = 1",
            name="ck_managed_orders_dynamic_full_close_guard",
        ),
        CheckConstraint(
            "(dynamic_full_close = 0 AND authorized_max_quantity IS NULL) OR "
            "(dynamic_full_close = 1 AND authorized_max_quantity IS NOT NULL)",
            name="ck_managed_orders_dynamic_full_close_authorization_pair",
        ),
        CheckConstraint(
            "authorized_max_quantity IS NULL OR "
            + _positive_decimal_sql("authorized_max_quantity"),
            name="ck_managed_orders_authorized_max_quantity_positive",
        ),
        CheckConstraint(
            "authorized_max_quantity IS NULL OR "
            + _canonical_decimal_sql("authorized_max_quantity"),
            name="ck_managed_orders_authorized_max_quantity_canonical",
        ),
        CheckConstraint(
            "authorized_max_quantity IS NULL OR "
            "substr(authorized_max_quantity, 21, 18) = '000000000000000000'",
            name="ck_managed_orders_authorized_max_quantity_integral",
        ),
        CheckConstraint(
            "dynamic_full_close = 0 OR "
            "((status = 'filled' AND requested_quantity <= authorized_max_quantity) OR "
            "(status <> 'filled' AND requested_quantity = authorized_max_quantity))",
            name="ck_managed_orders_dynamic_full_close_quantity",
        ),
        CheckConstraint(
            "terminal_fill_guard = 1",
            name="ck_managed_orders_terminal_fill_guard",
        ),
        CheckConstraint(
            "((status IN ('filled', 'canceled')) AND "
            "terminal_fill_quantity IS NOT NULL) OR "
            "((status NOT IN ('filled', 'canceled')) AND "
            "terminal_fill_quantity IS NULL)",
            name="ck_managed_orders_terminal_fill_quantity_pair",
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR "
            "substr(terminal_fill_quantity, 21, 18) = '000000000000000000'",
            name="ck_managed_orders_terminal_fill_quantity_integral",
        ),
        CheckConstraint("attempt_no >= 1", name="ck_managed_orders_attempt_no"),
        CheckConstraint("version >= 1", name="ck_managed_orders_version"),
        CheckConstraint(
            "gate_order_id_format_version IN (0, 1)",
            name="ck_managed_orders_gate_order_id_format_version",
        ),
        CheckConstraint(
            "gate_order_id_format_guard = 1",
            name="ck_managed_orders_gate_order_id_format_guard",
        ),
        CheckConstraint(
            "(gate_order_id IS NULL AND gate_order_id_format_version = 1) OR "
            "(gate_order_id_format_version = 0 AND "
            + _legacy_gate_id_sql("gate_order_id")
            + ") OR (gate_order_id_format_version = 1 AND "
            + _positive_gate_id_sql("gate_order_id")
            + ")",
            name="ck_managed_orders_gate_order_id_format",
        ),
        CheckConstraint(
            "gate_price_order_id IS NULL OR " + _positive_gate_id_sql("gate_price_order_id"),
            name="ck_managed_orders_gate_price_order_id",
        ),
        CheckConstraint(
            "(kind = 'ordinary' AND gate_price_order_id IS NULL) OR kind = 'price_triggered'",
            name="ck_managed_orders_kind_parent",
        ),
        CheckConstraint(
            "price_child_link_guard = 1",
            name="ck_managed_orders_price_child_link_guard",
        ),
        CheckConstraint(
            "kind <> 'price_triggered' OR gate_order_id IS NULL OR "
            "gate_price_order_id IS NOT NULL",
            name="ck_managed_orders_price_child_requires_parent",
        ),
        CheckConstraint(
            "layer_no IS NULL OR (layer_no >= 0 AND layer_no <= 31)",
            name="ck_managed_orders_layer_no",
        ),
        CheckConstraint("average_fill_price IS NULL OR " + _positive_decimal_sql("average_fill_price"), name="ck_managed_orders_average_fill_price"),
        CheckConstraint("trigger_price IS NULL OR " + _positive_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_price"),
        CheckConstraint(
            f"(filled_quantity = '{CANONICAL_DECIMAL_ZERO}' AND average_fill_price IS NULL) OR "
            f"(filled_quantity <> '{CANONICAL_DECIMAL_ZERO}' AND average_fill_price IS NOT NULL)",
            name="ck_managed_orders_filled_average_pair",
        ),
        CheckConstraint("length(client_tag) BETWEEN 3 AND 30 AND substr(client_tag, 1, 2) = 't-' AND substr(client_tag, 3) NOT GLOB '*[^A-Za-z0-9_.-]*'", name="ck_managed_orders_client_tag"),
        CheckConstraint(_canonical_decimal_sql("requested_quantity"), name="ck_managed_orders_requested_canonical"),
        CheckConstraint(_canonical_decimal_sql("filled_quantity"), name="ck_managed_orders_filled_canonical"),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR "
            + _nonnegative_decimal_sql("terminal_fill_quantity"),
            name="ck_managed_orders_terminal_fill_quantity_nonnegative",
        ),
        CheckConstraint(
            "terminal_fill_quantity IS NULL OR "
            + _canonical_decimal_sql("terminal_fill_quantity"),
            name="ck_managed_orders_terminal_fill_quantity_canonical",
        ),
        CheckConstraint("average_fill_price IS NULL OR " + _canonical_decimal_sql("average_fill_price"), name="ck_managed_orders_average_canonical"),
        CheckConstraint("trigger_price IS NULL OR " + _canonical_decimal_sql("trigger_price"), name="ck_managed_orders_trigger_canonical"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_managed_orders_created_at_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_managed_orders_updated_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(Integer, index=True)
    side_cycle_id: Mapped[int] = mapped_column(Integer, index=True)
    side: Mapped[str] = mapped_column(String(8))
    source_namespace: Mapped[str] = mapped_column(String(80))
    purpose: Mapped[str] = mapped_column(String(32))
    kind: Mapped[str] = mapped_column(
        String(24), default="ordinary", server_default=text("'ordinary'")
    )
    client_tag: Mapped[str] = mapped_column(String(30))
    gate_order_id: Mapped[str | None] = mapped_column(String(80), nullable=True, index=True)
    gate_price_order_id: Mapped[str | None] = mapped_column(
        String(80), nullable=True, index=True
    )
    price_child_link_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(
        String(24), default="prepared", server_default=text("'prepared'")
    )
    requested_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    filled_quantity: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    terminal_fill_quantity: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    terminal_fill_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    dynamic_full_close: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    authorized_max_quantity: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    dynamic_full_close_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    average_fill_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    trigger_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    reduce_only: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    layer_no: Mapped[int | None] = mapped_column(Integer, nullable=True)
    attempt_no: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    gate_update_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    cross_aggregate_group_id: Mapped[int | None] = mapped_column(
        ForeignKey("cross_aggregate_groups.id", ondelete="RESTRICT"), nullable=True
    )
    cross_aggregate_leg: Mapped[str | None] = mapped_column(String(16), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    gate_order_id_format_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    gate_order_id_format_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )

    run: Mapped[StrategyRun] = relationship(back_populates="orders", overlaps="orders,side_cycle")
    side_cycle: Mapped[SideCycle] = relationship(back_populates="orders", overlaps="orders,run")
    fills: Mapped[list[ExecutionFill]] = relationship(
        back_populates="managed_order", cascade="all, delete-orphan", passive_deletes=True
    )
    batch: Mapped[VirtualBatch | None] = relationship(
        back_populates="source_order", uselist=False, passive_deletes="all", overlaps="batches,side_cycle"
    )


class VirtualBatch(Base):
    __tablename__ = "virtual_batches"
    __table_args__ = (
        UniqueConstraint("side_cycle_id", "sequence_no", name="uq_cycle_batch_sequence"),
        UniqueConstraint("source_order_id", name="uq_virtual_batches_source_order"),
        ForeignKeyConstraint(
            ["source_order_id", "side_cycle_id"],
            ["managed_orders.id", "managed_orders.side_cycle_id"],
            ondelete="NO ACTION",
            deferrable=True,
            initially="DEFERRED",
        ),
        CheckConstraint("sequence_no >= 1", name="ck_virtual_batches_sequence_no"),
        CheckConstraint("layer_no >= 0 AND layer_no <= 30", name="ck_virtual_batches_layer_no"),
        CheckConstraint(_positive_decimal_sql("original_quantity"), name="ck_virtual_batches_original_quantity"),
        CheckConstraint(_nonnegative_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_quantity_nonnegative"),
        CheckConstraint(
            "remaining_quantity <= original_quantity", name="ck_virtual_batches_remaining_quantity_bound"
        ),
        CheckConstraint(_positive_decimal_sql("average_price"), name="ck_virtual_batches_average_price"),
        CheckConstraint(_canonical_decimal_sql("original_quantity"), name="ck_virtual_batches_original_canonical"),
        CheckConstraint(_canonical_decimal_sql("remaining_quantity"), name="ck_virtual_batches_remaining_canonical"),
        CheckConstraint(_canonical_decimal_sql("average_price"), name="ck_virtual_batches_average_canonical"),
        CheckConstraint(_utc_timestamp_sql("opened_at"), name="ck_virtual_batches_opened_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    side_cycle_id: Mapped[int] = mapped_column(ForeignKey("side_cycles.id", ondelete="CASCADE"))
    sequence_no: Mapped[int] = mapped_column(Integer)
    layer_no: Mapped[int] = mapped_column(Integer)
    source_order_id: Mapped[int] = mapped_column(Integer)
    original_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    remaining_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    average_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    opened_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=text(UTC_SERVER_DEFAULT_SQL)
    )

    side_cycle: Mapped[SideCycle] = relationship(back_populates="batches", overlaps="batch,source_order")
    source_order: Mapped[ManagedOrder] = relationship(back_populates="batch", overlaps="batches,side_cycle")


class CrossAggregateGroup(Base, ExecutionTimestampMixin):
    __tablename__ = "cross_aggregate_groups"
    __table_args__ = (
        Index(
            "uq_cross_aggregate_active_initiator",
            "initiator_cycle_id",
            unique=True,
            sqlite_where=text(
                "status IN ('planned', 'prepared', 'active', 'draining')"
            ),
        ),
        CheckConstraint(
            "initiator_cycle_id <> opposite_cycle_id",
            name="ck_cross_aggregate_distinct_cycles",
        ),
        CheckConstraint(
            "initiator_side IN ('long', 'short')",
            name="ck_cross_aggregate_initiator_side",
        ),
        CheckConstraint(
            "status IN ('planned', 'prepared', 'active', 'draining', "
            "'completed', 'canceled', 'error')",
            name="ck_cross_aggregate_status",
        ),
        CheckConstraint(
            "opposite_layer_count BETWEEN 1 AND 30",
            name="ck_cross_aggregate_layer_count",
        ),
        CheckConstraint(
            "total_layer_count BETWEEN 1 AND 60",
            name="ck_cross_aggregate_total_layer_count",
        ),
        CheckConstraint(
            "replan_requested IN (0, 1)",
            name="ck_cross_aggregate_replan_requested",
        ),
        CheckConstraint(
            _positive_decimal_sql("selection_share"),
            name="ck_cross_aggregate_selection_share_positive",
        ),
        CheckConstraint(
            _positive_decimal_sql("initiator_quantity"),
            name="ck_cross_aggregate_initiator_quantity_positive",
        ),
        CheckConstraint(
            _positive_decimal_sql("aggregate_quantity"),
            name="ck_cross_aggregate_quantity_positive",
        ),
        CheckConstraint(
            _positive_decimal_sql("net_quantity"),
            name="ck_cross_aggregate_net_quantity_positive",
        ),
        CheckConstraint(
            "aggregate_quantity < initiator_quantity",
            name="ck_cross_aggregate_quantity_bound",
        ),
        CheckConstraint(
            _positive_decimal_sql("initiator_reference_price"),
            name="ck_cross_aggregate_initiator_price_positive",
        ),
        CheckConstraint(
            _positive_decimal_sql("opposite_reference_price"),
            name="ck_cross_aggregate_opposite_price_positive",
        ),
        CheckConstraint(
            "opposite_reference_quantity IS NULL OR "
            + _positive_decimal_sql("opposite_reference_quantity"),
            name="ck_cross_aggregate_opposite_quantity_positive",
        ),
        CheckConstraint(
            _positive_decimal_sql("virtual_price"),
            name="ck_cross_aggregate_virtual_price_positive",
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("peak_profit_rate"),
            name="ck_cross_aggregate_peak_nonnegative",
        ),
        CheckConstraint(
            "(active_tier IS NULL AND trigger_price IS NULL) OR "
            "(active_tier BETWEEN 1 AND 4 AND trigger_price IS NOT NULL)",
            name="ck_cross_aggregate_tracker_pair",
        ),
        CheckConstraint(
            "trigger_price IS NULL OR " + _positive_decimal_sql("trigger_price"),
            name="ck_cross_aggregate_trigger_positive",
        ),
        *(
            CheckConstraint(
                _canonical_decimal_sql(column),
                name=f"ck_cross_aggregate_{column}_canonical",
            )
            for column in (
                "selection_share",
                "initiator_quantity",
                "aggregate_quantity",
                "net_quantity",
                "initiator_reference_price",
                "opposite_reference_quantity",
                "opposite_reference_price",
                "virtual_price",
                "peak_profit_rate",
            )
        ),
        CheckConstraint(
            "trigger_price IS NULL OR " + _canonical_decimal_sql("trigger_price"),
            name="ck_cross_aggregate_trigger_canonical",
        ),
        CheckConstraint("version >= 1", name="ck_cross_aggregate_version"),
        CheckConstraint(
            _utc_timestamp_sql("created_at"), name="ck_cross_aggregate_created_at_utc"
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"), name="ck_cross_aggregate_updated_at_utc"
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_runs.id", ondelete="CASCADE"), index=True
    )
    initiator_cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="CASCADE"), index=True
    )
    opposite_cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="CASCADE"), index=True
    )
    initiator_side: Mapped[str] = mapped_column(String(8))
    status: Mapped[str] = mapped_column(
        String(24), default="planned", server_default=text("'planned'")
    )
    opposite_layer_count: Mapped[int] = mapped_column(Integer)
    total_layer_count: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    replan_requested: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    selection_share: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    initiator_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    aggregate_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    net_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    initiator_reference_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    opposite_reference_quantity: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    opposite_reference_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    virtual_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    active_tier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    peak_profit_rate: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    trigger_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    allocations: Mapped[list[CrossAggregateAllocation]] = relationship(
        back_populates="group", cascade="all, delete-orphan", passive_deletes=True
    )


class CrossAggregateAllocation(Base):
    __tablename__ = "cross_aggregate_allocations"
    __table_args__ = (
        UniqueConstraint(
            "group_id", "leg", "batch_id", name="uq_cross_aggregate_allocation"
        ),
        CheckConstraint(
            "leg IN ('initiator', 'opposite')",
            name="ck_cross_aggregate_allocation_leg",
        ),
        CheckConstraint(
            _positive_decimal_sql("planned_quantity"),
            name="ck_cross_aggregate_allocation_planned_positive",
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("applied_quantity"),
            name="ck_cross_aggregate_allocation_applied_nonnegative",
        ),
        CheckConstraint(
            "applied_quantity <= planned_quantity",
            name="ck_cross_aggregate_allocation_applied_bound",
        ),
        CheckConstraint(
            _canonical_decimal_sql("planned_quantity"),
            name="ck_cross_aggregate_allocation_planned_canonical",
        ),
        CheckConstraint(
            _canonical_decimal_sql("applied_quantity"),
            name="ck_cross_aggregate_allocation_applied_canonical",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(
        ForeignKey("cross_aggregate_groups.id", ondelete="CASCADE"), index=True
    )
    leg: Mapped[str] = mapped_column(String(16))
    batch_id: Mapped[int] = mapped_column(
        ForeignKey("virtual_batches.id", ondelete="RESTRICT"), index=True
    )
    planned_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    applied_quantity: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )

    group: Mapped[CrossAggregateGroup] = relationship(back_populates="allocations")


class GroupTargetSelection(Base, ExecutionTimestampMixin):
    __tablename__ = "group_target_selections"
    __table_args__ = (
        UniqueConstraint("strategy_group_id", name="uq_group_target_selection_group"),
        CheckConstraint("selected_side IN ('long', 'short')", name="ck_group_target_side"),
        CheckConstraint(
            "max_loss_layers BETWEEN 1 AND 31", name="ck_group_target_loss_layers"
        ),
        CheckConstraint(
            "target_active_layers BETWEEN 1 AND 31",
            name="ck_group_target_active_layers",
        ),
        CheckConstraint(
            "length(candidate_digest) = 64 AND "
            "candidate_digest NOT GLOB '*[^0-9a-f]*'",
            name="ck_group_target_digest",
        ),
        CheckConstraint(
            "selection_seed BETWEEN 0 AND 2147483647",
            name="ck_group_target_selection_seed",
        ),
        CheckConstraint(
            "target_reference_version >= 1", name="ck_group_target_reference_version"
        ),
        CheckConstraint("version >= 1", name="ck_group_target_version"),
        CheckConstraint(_contract_sql("selected_contract"), name="ck_group_target_contract"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_group_target_created_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_group_target_updated_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    selected_symbol_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_group_symbols.id", ondelete="RESTRICT")
    )
    selected_contract: Mapped[str] = mapped_column(String(48))
    selected_side: Mapped[str] = mapped_column(String(8))
    max_loss_layers: Mapped[int] = mapped_column(Integer)
    target_active_layers: Mapped[int] = mapped_column(Integer)
    candidate_digest: Mapped[str] = mapped_column(String(64))
    selection_seed: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    candidate_material: Mapped[str | None] = mapped_column(Text, nullable=True)
    target_reference_version: Mapped[int] = mapped_column(Integer)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class CrossSymbolAggregateGroup(Base, ExecutionTimestampMixin):
    __tablename__ = "cross_symbol_aggregate_groups"
    __table_args__ = (
        Index(
            "uq_cross_symbol_active_source_batch",
            "source_batch_id",
            unique=True,
            sqlite_where=text(
                "status IN ('tracking', 'prepared', 'submitting', 'draining')"
            ),
        ),
        CheckConstraint(
            "source_side IN ('long', 'short') AND target_side IN ('long', 'short')",
            name="ck_cross_symbol_sides",
        ),
        CheckConstraint(
            "status IN ('tracking', 'prepared', 'submitting', 'draining', "
            "'completed', 'canceled', 'error')",
            name="ck_cross_symbol_status",
        ),
        CheckConstraint(
            "target_loss_layers BETWEEN 1 AND 31 "
            "AND target_active_layers BETWEEN 1 AND 31",
            name="ck_cross_symbol_target_layers",
        ),
        CheckConstraint(
            "target_reference_version >= 1", name="ck_cross_symbol_reference_version"
        ),
        CheckConstraint("config_version >= 1", name="ck_cross_symbol_config_version"),
        CheckConstraint(
            "selection_version >= 1", name="ck_cross_symbol_selection_version"
        ),
        CheckConstraint(
            "active_tier IS NULL OR active_tier BETWEEN 1 AND 4",
            name="ck_cross_symbol_active_tier",
        ),
        CheckConstraint(
            "trigger_profit_rate IS NULL OR active_tier IS NOT NULL",
            name="ck_cross_symbol_tracker_pair",
        ),
        *(
            CheckConstraint(
                _positive_decimal_sql(column),
                name=f"ck_cross_symbol_{column}_positive",
            )
            for column in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
            )
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("peak_profit_rate"),
            name="ck_cross_symbol_peak_nonnegative",
        ),
        *(
            CheckConstraint(
                _canonical_decimal_sql(column),
                name=f"ck_cross_symbol_{column}_canonical",
            )
            for column in (
                "selection_share",
                "source_quantity",
                "target_reference_quantity",
                "source_entry_price",
                "target_reference_price",
                "source_contract_multiplier",
                "target_contract_multiplier",
                "raw_target_quantity",
                "target_quantity",
                "source_notional_usdt",
                "peak_profit_rate",
            )
        ),
        CheckConstraint(
            "trigger_profit_rate IS NULL OR " + _canonical_decimal_sql("trigger_profit_rate"),
            name="ck_cross_symbol_trigger_canonical",
        ),
        *(
            CheckConstraint(
                _canonical_decimal_sql(column),
                name=f"ck_cross_symbol_{column}_canonical",
            )
            for column in (
                "source_projected_pnl_usdt",
                "target_projected_pnl_usdt",
                "combined_projected_pnl_usdt",
                "current_profit_rate",
            )
        ),
        CheckConstraint("version >= 1", name="ck_cross_symbol_version"),
        CheckConstraint(_contract_sql("source_contract"), name="ck_cross_symbol_source_contract"),
        CheckConstraint(_contract_sql("target_contract"), name="ck_cross_symbol_target_contract"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_cross_symbol_created_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_cross_symbol_updated_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    owner_symbol_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_group_symbols.id", ondelete="RESTRICT"), index=True
    )
    source_symbol_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_group_symbols.id", ondelete="RESTRICT")
    )
    target_symbol_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_group_symbols.id", ondelete="RESTRICT")
    )
    source_run_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_runs.id", ondelete="RESTRICT"), index=True
    )
    source_cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="RESTRICT")
    )
    source_batch_id: Mapped[int] = mapped_column(
        ForeignKey("virtual_batches.id", ondelete="RESTRICT"), index=True
    )
    target_cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="RESTRICT"), index=True
    )
    source_contract: Mapped[str] = mapped_column(String(48))
    source_side: Mapped[str] = mapped_column(String(8))
    target_contract: Mapped[str] = mapped_column(String(48))
    target_side: Mapped[str] = mapped_column(String(8))
    target_loss_layers: Mapped[int] = mapped_column(Integer)
    target_active_layers: Mapped[int] = mapped_column(Integer)
    target_reference_version: Mapped[int] = mapped_column(Integer)
    config_version: Mapped[int] = mapped_column(Integer)
    selection_version: Mapped[int] = mapped_column(Integer)
    selection_share: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    source_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    target_reference_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    source_entry_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    target_reference_price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    source_contract_multiplier: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    target_contract_multiplier: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    raw_target_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    target_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    source_notional_usdt: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    source_projected_pnl_usdt: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    target_projected_pnl_usdt: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    combined_projected_pnl_usdt: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    current_profit_rate: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    status: Mapped[str] = mapped_column(
        String(24), default="tracking", server_default=text("'tracking'")
    )
    active_tier: Mapped[int | None] = mapped_column(Integer, nullable=True)
    peak_profit_rate: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    trigger_profit_rate: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    legs: Mapped[list[CrossSymbolAggregateLeg]] = relationship(
        back_populates="aggregate_group", cascade="all, delete-orphan", passive_deletes=True
    )


class CrossSymbolAggregateLeg(Base, ExecutionTimestampMixin):
    __tablename__ = "cross_symbol_aggregate_legs"
    __table_args__ = (
        UniqueConstraint("aggregate_group_id", "role", name="uq_cross_symbol_leg_role"),
        UniqueConstraint("client_tag", name="uq_cross_symbol_leg_client_tag"),
        Index(
            "uq_cross_symbol_leg_gate_order",
            "gate_order_id",
            unique=True,
            sqlite_where=text("gate_order_id IS NOT NULL"),
        ),
        CheckConstraint("role IN ('source', 'target')", name="ck_cross_symbol_leg_role"),
        CheckConstraint("side IN ('long', 'short')", name="ck_cross_symbol_leg_side"),
        CheckConstraint(
            "status IN ('pending', 'prepared', 'submitted', 'unknown', "
            "'partially_filled', 'filled', 'canceled', 'error')",
            name="ck_cross_symbol_leg_status",
        ),
        CheckConstraint(_positive_decimal_sql("planned_quantity"), name="ck_cross_symbol_leg_planned_positive"),
        CheckConstraint(_nonnegative_decimal_sql("filled_quantity"), name="ck_cross_symbol_leg_filled_nonnegative"),
        CheckConstraint("filled_quantity <= planned_quantity", name="ck_cross_symbol_leg_filled_bound"),
        CheckConstraint(
            "(filled_quantity = '1000000000000000000.000000000000000000' "
            "AND average_fill_price IS NULL) OR "
            "(filled_quantity <> '1000000000000000000.000000000000000000' "
            "AND average_fill_price IS NOT NULL)",
            name="ck_cross_symbol_leg_average_pair",
        ),
        CheckConstraint(_canonical_decimal_sql("planned_quantity"), name="ck_cross_symbol_leg_planned_canonical"),
        CheckConstraint(_canonical_decimal_sql("filled_quantity"), name="ck_cross_symbol_leg_filled_canonical"),
        CheckConstraint(
            "average_fill_price IS NULL OR " + _positive_decimal_sql("average_fill_price"),
            name="ck_cross_symbol_leg_average_positive",
        ),
        CheckConstraint(
            "average_fill_price IS NULL OR " + _canonical_decimal_sql("average_fill_price"),
            name="ck_cross_symbol_leg_average_canonical",
        ),
        CheckConstraint(_contract_sql("contract"), name="ck_cross_symbol_leg_contract"),
        CheckConstraint("version >= 1", name="ck_cross_symbol_leg_version"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_cross_symbol_leg_created_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_cross_symbol_leg_updated_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aggregate_group_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_groups.id", ondelete="CASCADE"), index=True
    )
    role: Mapped[str] = mapped_column(String(16))
    contract: Mapped[str] = mapped_column(String(48))
    side: Mapped[str] = mapped_column(String(8))
    cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="RESTRICT")
    )
    planned_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    filled_quantity: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    average_fill_price: Mapped[Decimal | None] = mapped_column(CanonicalDecimal(), nullable=True)
    client_tag: Mapped[str] = mapped_column(String(30))
    gate_order_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    status: Mapped[str] = mapped_column(String(24), default="pending", server_default=text("'pending'"))
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    aggregate_group: Mapped[CrossSymbolAggregateGroup] = relationship(back_populates="legs")


class ExecutionQuantityLock(Base, ExecutionTimestampMixin):
    __tablename__ = "execution_quantity_locks"
    __table_args__ = (
        UniqueConstraint("aggregate_group_id", "role", name="uq_execution_quantity_lock_group_role"),
        Index(
            "ix_execution_quantity_locks_active_target",
            "strategy_group_id",
            "cycle_id",
            "status",
        ),
        CheckConstraint("side IN ('long', 'short')", name="ck_execution_quantity_lock_side"),
        CheckConstraint("role IN ('source', 'target')", name="ck_execution_quantity_lock_role"),
        CheckConstraint(
            "status IN ('active', 'consumed', 'released', 'error')",
            name="ck_execution_quantity_lock_status",
        ),
        CheckConstraint(_positive_decimal_sql("quantity"), name="ck_execution_quantity_lock_positive"),
        CheckConstraint(_nonnegative_decimal_sql("consumed_quantity"), name="ck_execution_quantity_lock_consumed_nonnegative"),
        CheckConstraint("consumed_quantity <= quantity", name="ck_execution_quantity_lock_consumed_bound"),
        CheckConstraint(_canonical_decimal_sql("quantity"), name="ck_execution_quantity_lock_canonical"),
        CheckConstraint(_canonical_decimal_sql("consumed_quantity"), name="ck_execution_quantity_lock_consumed_canonical"),
        CheckConstraint(_contract_sql("contract"), name="ck_execution_quantity_lock_contract"),
        CheckConstraint("version >= 1", name="ck_execution_quantity_lock_version"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_quantity_lock_created_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_quantity_lock_updated_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    aggregate_group_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_groups.id", ondelete="CASCADE"), index=True
    )
    cycle_id: Mapped[int] = mapped_column(
        ForeignKey("side_cycles.id", ondelete="RESTRICT"), index=True
    )
    role: Mapped[str] = mapped_column(String(16))
    contract: Mapped[str] = mapped_column(String(48))
    side: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    consumed_quantity: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    status: Mapped[str] = mapped_column(String(16), default="active", server_default=text("'active'"))
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class CrossSymbolBatchAllocation(Base):
    __tablename__ = "cross_symbol_batch_allocations"
    __table_args__ = (
        UniqueConstraint("leg_id", "batch_id", name="uq_cross_symbol_batch_allocation"),
        CheckConstraint(
            _positive_decimal_sql("planned_quantity"),
            name="ck_cross_symbol_batch_allocation_planned_positive",
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("applied_quantity"),
            name="ck_cross_symbol_batch_allocation_applied_nonnegative",
        ),
        CheckConstraint(
            "applied_quantity <= planned_quantity",
            name="ck_cross_symbol_batch_allocation_applied_bound",
        ),
        CheckConstraint(
            _canonical_decimal_sql("planned_quantity"),
            name="ck_cross_symbol_batch_allocation_planned_canonical",
        ),
        CheckConstraint(_canonical_decimal_sql("applied_quantity"), name="ck_cross_symbol_batch_allocation_canonical"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aggregate_group_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_groups.id", ondelete="CASCADE"), index=True
    )
    leg_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_legs.id", ondelete="CASCADE"), index=True
    )
    batch_id: Mapped[int] = mapped_column(
        ForeignKey("virtual_batches.id", ondelete="RESTRICT"), index=True
    )
    planned_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    applied_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())


class CrossSymbolLegFill(Base, ExecutionTimestampMixin):
    __tablename__ = "cross_symbol_leg_fills"
    __table_args__ = (
        UniqueConstraint(
            "source_namespace", "fill_id", name="uq_cross_symbol_leg_fill"
        ),
        CheckConstraint(_positive_decimal_sql("quantity"), name="ck_cross_symbol_leg_fill_quantity_positive"),
        CheckConstraint(_positive_decimal_sql("price"), name="ck_cross_symbol_leg_fill_price_positive"),
        CheckConstraint(_canonical_decimal_sql("quantity"), name="ck_cross_symbol_leg_fill_quantity_canonical"),
        CheckConstraint(_canonical_decimal_sql("price"), name="ck_cross_symbol_leg_fill_price_canonical"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_cross_symbol_leg_fill_created_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_cross_symbol_leg_fill_updated_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aggregate_group_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_groups.id", ondelete="CASCADE"), index=True
    )
    leg_id: Mapped[int] = mapped_column(
        ForeignKey("cross_symbol_aggregate_legs.id", ondelete="CASCADE"), index=True
    )
    source_namespace: Mapped[str] = mapped_column(String(80))
    fill_id: Mapped[str] = mapped_column(String(80))
    quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    price: Mapped[Decimal] = mapped_column(CanonicalDecimal())


class PositionAuditSnapshot(Base):
    __tablename__ = "position_audit_snapshots"
    __table_args__ = (
        Index(
            "uq_position_audit_event_fingerprint",
            "event_fingerprint",
            unique=True,
        ),
        Index(
            "ix_position_audit_run_observed",
            "run_id",
            "observed_at",
            "id",
        ),
        Index(
            "ix_position_audit_contract_observed",
            "contract",
            "observed_at",
            "id",
        ),
        Index(
            "ix_position_audit_status_observed",
            "consistency_status",
            "observed_at",
            "id",
        ),
        CheckConstraint(
            "environment IN ('testnet', 'live')",
            name="ck_position_audit_environment",
        ),
        CheckConstraint("settle = 'usdt'", name="ck_position_audit_settle"),
        CheckConstraint(_contract_sql("contract"), name="ck_position_audit_contract"),
        CheckConstraint(
            "reason IN ('startup_reconcile', 'initial_fill', 'replenishment_fill', "
            "'base_refill_fill', 'take_profit_fill', 'cross_take_profit_fill', "
            "'cross_aggregate_completed', 'order_reconciled', 'cycle_started', "
            "'cycle_stopped', 'cycle_reset', 'position_mismatch', "
            "'execution_error')",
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
            _nonnegative_decimal_sql("local_long_size"),
            name="ck_position_audit_local_long_nonnegative",
        ),
        CheckConstraint(
            _nonnegative_decimal_sql("local_short_size"),
            name="ck_position_audit_local_short_nonnegative",
        ),
        CheckConstraint(
            "gate_long_size IS NULL OR " + _nonnegative_decimal_sql("gate_long_size"),
            name="ck_position_audit_gate_long_nonnegative",
        ),
        CheckConstraint(
            "gate_short_size IS NULL OR " + _nonnegative_decimal_sql("gate_short_size"),
            name="ck_position_audit_gate_short_nonnegative",
        ),
        CheckConstraint(
            f"(local_long_size = '{CANONICAL_DECIMAL_ZERO}' "
            "AND local_long_average_price IS NULL) OR "
            f"(local_long_size <> '{CANONICAL_DECIMAL_ZERO}' "
            "AND local_long_average_price IS NOT NULL)",
            name="ck_position_audit_local_long_average_pair",
        ),
        CheckConstraint(
            f"(local_short_size = '{CANONICAL_DECIMAL_ZERO}' "
            "AND local_short_average_price IS NULL) OR "
            f"(local_short_size <> '{CANONICAL_DECIMAL_ZERO}' "
            "AND local_short_average_price IS NOT NULL)",
            name="ck_position_audit_local_short_average_pair",
        ),
        *(
            CheckConstraint(
                f"{column} IS NULL OR " + _canonical_decimal_sql(column),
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
            _canonical_decimal_sql("local_long_size"),
            name="ck_position_audit_local_long_size_canonical",
        ),
        CheckConstraint(
            _canonical_decimal_sql("local_short_size"),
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

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_runs.id", ondelete="CASCADE")
    )
    strategy_id: Mapped[int] = mapped_column(Integer)
    api_connection_id: Mapped[int] = mapped_column(Integer)
    environment: Mapped[str] = mapped_column(String(16))
    settle: Mapped[str] = mapped_column(String(16))
    contract: Mapped[str] = mapped_column(String(48))
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime())
    reason: Mapped[str] = mapped_column(String(32))
    consistency_status: Mapped[str] = mapped_column(String(16))
    safe_error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
    event_fingerprint: Mapped[str] = mapped_column(String(64))
    gate_long_size: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_entry_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_mark_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_margin: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_unrealized_pnl: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_liquidation_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_long_leverage: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_size: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_entry_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_mark_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_margin: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_unrealized_pnl: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_liquidation_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    gate_short_leverage: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    local_long_size: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    local_long_average_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    local_short_size: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    local_short_average_price: Mapped[Decimal | None] = mapped_column(
        CanonicalDecimal(), nullable=True
    )
    open_ordinary_orders: Mapped[int] = mapped_column(Integer)
    open_condition_orders: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=text(UTC_SERVER_DEFAULT_SQL)
    )


class ExecutionFill(Base):
    __tablename__ = "execution_fills"
    __table_args__ = (
        UniqueConstraint("source_namespace", "gate_trade_id", name="uq_execution_fills_namespace_trade"),
        ForeignKeyConstraint(
            ["managed_order_id", "source_namespace"],
            ["managed_orders.id", "managed_orders.source_namespace"],
            ondelete="CASCADE",
        ),
        CheckConstraint(_positive_decimal_sql("quantity"), name="ck_execution_fills_quantity"),
        CheckConstraint(_positive_decimal_sql("price"), name="ck_execution_fills_price"),
        CheckConstraint("length(gate_trade_id) BETWEEN 1 AND 19 AND gate_trade_id <> '0' AND gate_trade_id NOT LIKE '0%' AND gate_trade_id NOT GLOB '*[^0-9]*' AND (length(gate_trade_id) < 19 OR gate_trade_id <= '9223372036854775807')", name="ck_execution_fills_gate_trade_id"),
        CheckConstraint(_canonical_decimal_sql("quantity"), name="ck_execution_fills_quantity_canonical"),
        CheckConstraint(_canonical_decimal_sql("price"), name="ck_execution_fills_price_canonical"),
        CheckConstraint(_canonical_decimal_sql("fee"), name="ck_execution_fills_fee_canonical"),
        CheckConstraint(_utc_timestamp_sql("occurred_at"), name="ck_execution_fills_occurred_at_utc"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_fills_created_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    managed_order_id: Mapped[int] = mapped_column(Integer, index=True)
    source_namespace: Mapped[str] = mapped_column(String(80))
    gate_trade_id: Mapped[str] = mapped_column(String(96))
    quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    price: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    fee: Mapped[Decimal] = mapped_column(
        CanonicalDecimal(), default=Decimal("0"), server_default=text(f"'{CANONICAL_DECIMAL_ZERO}'")
    )
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime())
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=text(UTC_SERVER_DEFAULT_SQL)
    )

    managed_order: Mapped[ManagedOrder] = relationship(back_populates="fills")


class ExecutionIntent(Base, ExecutionTimestampMixin):
    __tablename__ = "execution_intents"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_execution_intents_idempotency_key"),
        Index(
            "ix_execution_intents_managed_order_kind_status",
            "managed_order_id", "kind", "status",
        ),
        Index(
            "uq_execution_intents_managed_order_create",
            "managed_order_id",
            unique=True,
            sqlite_where=text(
                "kind IN ('create_ordinary', 'create_price_triggered')"
            ),
        ),
        Index(
            "uq_execution_intents_managed_order_cancel",
            "managed_order_id",
            unique=True,
            sqlite_where=text(
                "kind IN ('cancel_ordinary', 'cancel_price_triggered')"
            ),
        ),
        CheckConstraint("side IN ('long', 'short')", name="ck_execution_intents_side"),
        CheckConstraint(
            "status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')",
            name="ck_execution_intents_status",
        ),
        CheckConstraint("attempt_no >= 1", name="ck_execution_intents_attempt_no"),
        CheckConstraint("version >= 1", name="ck_execution_intents_version"),
        CheckConstraint(
            "status <> 'prepared' OR (gate_order_id IS NULL AND "
            "gate_order_id_format_version IS NULL AND error_code IS NULL)",
            name="ck_execution_intents_prepared_metadata",
        ),
        CheckConstraint(
            "gate_order_id_format_version IS NULL OR "
            "gate_order_id_format_version IN (0, 1)",
            name="ck_execution_intents_gate_order_id_format_version",
        ),
        CheckConstraint(
            "gate_order_id_format_guard = 1",
            name="ck_execution_intents_gate_order_id_format_guard",
        ),
        CheckConstraint(
            "managed_order_link_guard = 1",
            name="ck_execution_intents_managed_order_link_guard",
        ),
        CheckConstraint(
            "(kind IN ('create_ordinary', 'cancel_ordinary', "
            "'create_price_triggered', 'cancel_price_triggered') AND "
            "managed_order_id IS NOT NULL) OR "
            "(kind NOT IN ('create_ordinary', 'cancel_ordinary', "
            "'create_price_triggered', 'cancel_price_triggered') AND "
            "managed_order_id IS NULL)",
            name="ck_execution_intents_managed_order_link_scope",
        ),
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
        ),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_execution_intents_created_at_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_execution_intents_updated_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("strategy_runs.id", ondelete="CASCADE"), index=True)
    managed_order_id: Mapped[int | None] = mapped_column(
        ForeignKey("managed_orders.id"), nullable=True
    )
    managed_order_link_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    side: Mapped[str] = mapped_column(String(8))
    kind: Mapped[str] = mapped_column(String(48))
    idempotency_key: Mapped[str] = mapped_column(String(160))
    payload_json: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(
        String(24), default="prepared", server_default=text("'prepared'")
    )
    gate_order_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
    attempt_no: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    gate_order_id_format_version: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )
    gate_order_id_format_guard: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )

    run: Mapped[StrategyRun] = relationship(back_populates="intents")


class MarketEngineRecoveryOutcomeRecord(Base, ExecutionTimestampMixin):
    __tablename__ = "market_engine_recovery_outcomes"
    __table_args__ = (
        UniqueConstraint(
            "outcome_identity", name="uq_market_engine_recovery_outcome_identity"
        ),
        CheckConstraint(
            "length(source_engine_generation) BETWEEN 1 AND 128 "
            "AND source_engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_outcome_generation",
        ),
        CheckConstraint(
            "outcome_kind IN ('fill', 'no_fill')",
            name="ck_market_engine_recovery_outcome_kind",
        ),
        CheckConstraint(
            "length(outcome_identity) BETWEEN 1 AND 160 "
            "AND outcome_identity NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_outcome_identity",
        ),
        CheckConstraint(
            "((outcome_kind = 'fill' AND "
            + _positive_decimal_sql("cumulative_quantity")
            + ") OR (outcome_kind = 'no_fill' AND cumulative_quantity = '"
            + CANONICAL_DECIMAL_ZERO
            + "'))",
            name="ck_market_engine_recovery_outcome_quantity_kind",
        ),
        CheckConstraint(
            _canonical_decimal_sql("cumulative_quantity"),
            name="ck_market_engine_recovery_outcome_quantity_canonical",
        ),
        CheckConstraint(
            "terminal IN (0, 1)",
            name="ck_market_engine_recovery_outcome_terminal",
        ),
        CheckConstraint(
            "((aggregate_kind IS NULL AND aggregate_group_id IS NULL) OR "
            "(aggregate_kind IN ('same_symbol', 'cross_symbol') "
            "AND aggregate_group_id IS NOT NULL AND aggregate_group_id >= 1))",
            name="ck_market_engine_recovery_outcome_aggregate",
        ),
        CheckConstraint(
            "post_position_version >= 1 AND post_state_version >= 1",
            name="ck_market_engine_recovery_outcome_post_versions",
        ),
        CheckConstraint(
            "status IN ('pending', 'incremental_claimed', 'incremental_applied', "
            "'batch_claimed', 'snapshot_absorbed')",
            name="ck_market_engine_recovery_outcome_status",
        ),
        CheckConstraint(
            "incremental_request_message_id IS NULL OR "
            "(length(incremental_request_message_id) = 36 "
            "AND incremental_request_message_id NOT GLOB '*[^0-9A-Fa-f-]*')",
            name="ck_market_engine_recovery_outcome_incremental_request",
        ),
        CheckConstraint(
            "version >= 1", name="ck_market_engine_recovery_outcome_version"
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_market_engine_recovery_outcome_created_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_market_engine_recovery_outcome_updated_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    source_engine_generation: Mapped[str] = mapped_column(String(128), index=True)
    run_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_runs.id", ondelete="CASCADE"), index=True
    )
    candidate_intent_id: Mapped[int] = mapped_column(
        ForeignKey("execution_intents.id", ondelete="RESTRICT"), index=True
    )
    managed_order_id: Mapped[int] = mapped_column(
        ForeignKey("managed_orders.id", ondelete="RESTRICT"), index=True
    )
    outcome_kind: Mapped[str] = mapped_column(String(16))
    outcome_identity: Mapped[str] = mapped_column(String(160))
    cumulative_quantity: Mapped[Decimal] = mapped_column(CanonicalDecimal())
    terminal: Mapped[bool] = mapped_column(Boolean)
    aggregate_kind: Mapped[str | None] = mapped_column(String(16), nullable=True)
    aggregate_group_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    post_position_version: Mapped[int] = mapped_column(Integer)
    post_state_version: Mapped[int] = mapped_column(Integer)
    receipt_payload_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    incremental_request_message_id: Mapped[str | None] = mapped_column(
        String(36), nullable=True
    )
    status: Mapped[str] = mapped_column(
        String(24), default="pending", server_default=text("'pending'")
    )
    version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )


class MarketEngineRecoveryBatch(Base, ExecutionTimestampMixin):
    __tablename__ = "market_engine_recovery_batches"
    __table_args__ = (
        UniqueConstraint(
            "strategy_group_id",
            "engine_generation",
            "event_identity",
            name="uq_market_engine_recovery_batch_event",
        ),
        UniqueConstraint(
            "request_id", name="uq_market_engine_recovery_batch_request"
        ),
        CheckConstraint(
            "length(engine_generation) BETWEEN 1 AND 128 "
            "AND engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_generation",
        ),
        CheckConstraint(
            "snapshot_engine_generation IS NULL OR "
            "(length(snapshot_engine_generation) BETWEEN 1 AND 128 "
            "AND snapshot_engine_generation NOT GLOB '*[^A-Za-z0-9_.:-]*')",
            name="ck_market_engine_recovery_batch_snapshot_generation",
        ),
        CheckConstraint(
            "length(event_identity) BETWEEN 1 AND 160 "
            "AND event_identity NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_event_identity",
        ),
        CheckConstraint(
            "length(request_id) BETWEEN 1 AND 128 "
            "AND request_id NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_market_engine_recovery_batch_request_id",
        ),
        CheckConstraint(
            "reason = 'private_event_recovery'",
            name="ck_market_engine_recovery_batch_reason",
        ),
        CheckConstraint(
            "expected_config_version >= 1 AND expected_state_version >= 1",
            name="ck_market_engine_recovery_batch_expected_floors",
        ),
        CheckConstraint(
            "status IN ('pending', 'absorbed')",
            name="ck_market_engine_recovery_batch_status",
        ),
        CheckConstraint(
            "((status = 'pending' AND snapshot_engine_generation IS NULL "
            "AND snapshot_config_version IS NULL AND snapshot_state_version IS NULL) OR "
            "(status = 'absorbed' AND snapshot_engine_generation IS NOT NULL "
            "AND snapshot_config_version IS NOT NULL "
            "AND snapshot_state_version IS NOT NULL "
            "AND snapshot_config_version >= expected_config_version "
            "AND snapshot_state_version >= expected_state_version))",
            name="ck_market_engine_recovery_batch_absorption",
        ),
        CheckConstraint(
            "version >= 1", name="ck_market_engine_recovery_batch_version"
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_market_engine_recovery_batch_created_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_market_engine_recovery_batch_updated_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    strategy_group_id: Mapped[int] = mapped_column(
        ForeignKey("strategy_groups.id", ondelete="CASCADE"), index=True
    )
    engine_generation: Mapped[str] = mapped_column(String(128))
    event_identity: Mapped[str] = mapped_column(String(160))
    request_id: Mapped[str] = mapped_column(String(128))
    reason: Mapped[str] = mapped_column(
        String(32),
        default="private_event_recovery",
        server_default=text("'private_event_recovery'"),
    )
    expected_config_version: Mapped[int] = mapped_column(Integer)
    expected_state_version: Mapped[int] = mapped_column(Integer)
    snapshot_engine_generation: Mapped[str | None] = mapped_column(
        String(128), nullable=True
    )
    snapshot_config_version: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )
    snapshot_state_version: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )
    status: Mapped[str] = mapped_column(
        String(16), default="pending", server_default=text("'pending'")
    )
    version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )


class MarketEngineRecoveryItem(Base, ExecutionTimestampMixin):
    __tablename__ = "market_engine_recovery_items"
    __table_args__ = (
        UniqueConstraint(
            "recovery_batch_id", "outcome_id", name="uq_market_engine_recovery_item_pair"
        ),
        UniqueConstraint(
            "outcome_id", name="uq_market_engine_recovery_item_outcome"
        ),
        CheckConstraint(
            "status IN ('pending', 'absorbed')",
            name="ck_market_engine_recovery_item_status",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_market_engine_recovery_item_created_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_market_engine_recovery_item_updated_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    recovery_batch_id: Mapped[int] = mapped_column(
        ForeignKey("market_engine_recovery_batches.id", ondelete="CASCADE"),
        index=True,
    )
    outcome_id: Mapped[int] = mapped_column(
        ForeignKey("market_engine_recovery_outcomes.id", ondelete="RESTRICT"),
        index=True,
    )
    status: Mapped[str] = mapped_column(
        String(16), default="pending", server_default=text("'pending'")
    )


class AccountActionJournal(Base, ExecutionTimestampMixin):
    __tablename__ = "account_action_journal"
    __table_args__ = (
        UniqueConstraint(
            "environment",
            "account_identity",
            "settle",
            "idempotency_key",
            name="uq_account_action_scope_key",
        ),
        ForeignKeyConstraint(
            ["api_connection_id", "environment"],
            ["api_connections.id", "api_connections.environment"],
            ondelete="RESTRICT",
        ),
        CheckConstraint("environment IN ('testnet', 'live')", name="ck_account_action_environment"),
        CheckConstraint(_identity_hash_sql("account_identity"), name="ck_account_action_identity"),
        CheckConstraint("settle = 'usdt'", name="ck_account_action_settle"),
        CheckConstraint(_contract_sql("contract"), name="ck_account_action_contract"),
        CheckConstraint(
            "kind IN ('set_position_mode', 'set_leverage', 'preflight')",
            name="ck_account_action_kind",
        ),
        CheckConstraint(
            "status IN ('prepared', 'dispatching', 'submitted', 'confirmed', 'failed', 'unknown')",
            name="ck_account_action_status",
        ),
        CheckConstraint("version >= 1", name="ck_account_action_version"),
        CheckConstraint(
            "status <> 'prepared' OR "
            "(gate_result_id IS NULL AND error_code IS NULL)",
            name="ck_account_action_prepared_metadata",
        ),
        CheckConstraint(
            "gate_result_id IS NULL OR " + _positive_gate_id_sql("gate_result_id"),
            name="ck_account_action_gate_result_id",
        ),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_account_action_created_at_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_account_action_updated_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    api_connection_id: Mapped[int] = mapped_column(Integer, index=True)
    environment: Mapped[str] = mapped_column(String(16))
    account_identity: Mapped[str] = mapped_column(String(64), index=True)
    settle: Mapped[str] = mapped_column(String(16))
    contract: Mapped[str] = mapped_column(String(48))
    kind: Mapped[str] = mapped_column(String(48))
    idempotency_key: Mapped[str] = mapped_column(String(160))
    payload_json: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(
        String(24), default="prepared", server_default=text("'prepared'")
    )
    gate_result_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))

    connection: Mapped[ApiConnection] = relationship(back_populates="account_actions")


class FillWatermark(Base, ExecutionTimestampMixin):
    __tablename__ = "fill_watermarks"
    __table_args__ = (
        UniqueConstraint("source_namespace", "settle", name="uq_fill_watermark_source_settle"),
        CheckConstraint(
            "length(source_namespace) BETWEEN 1 AND 80 "
            "AND source_namespace NOT GLOB '*[^A-Za-z0-9_.:-]*'",
            name="ck_fill_watermark_source_namespace",
        ),
        CheckConstraint("settle = 'usdt'", name="ck_fill_watermark_settle"),
        CheckConstraint(
            "last_gate_trade_id IS NULL OR "
            + _positive_gate_id_sql("last_gate_trade_id"),
            name="ck_fill_watermark_gate_trade_id",
        ),
        CheckConstraint("overlap_window_version >= 1", name="ck_fill_watermark_overlap_version"),
        CheckConstraint("version >= 1", name="ck_fill_watermark_version"),
        CheckConstraint(_utc_timestamp_sql("last_gate_time"), name="ck_fill_watermark_gate_time_utc"),
        CheckConstraint(_utc_timestamp_sql("created_at"), name="ck_fill_watermark_created_at_utc"),
        CheckConstraint(_utc_timestamp_sql("updated_at"), name="ck_fill_watermark_updated_at_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_namespace: Mapped[str] = mapped_column(String(80))
    settle: Mapped[str] = mapped_column(String(16))
    last_gate_time: Mapped[datetime] = mapped_column(UTCDateTime())
    last_gate_trade_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    overlap_window_version: Mapped[int] = mapped_column(Integer)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class AccountContractExecutionLease(Base):
    __tablename__ = "account_contract_execution_leases"
    __table_args__ = (
        UniqueConstraint(
            "environment",
            "account_identity",
            "settle",
            "contract",
            name="uq_account_contract_execution_lease",
        ),
        CheckConstraint("environment IN ('testnet', 'live')", name="ck_execution_lease_environment"),
        CheckConstraint(_identity_hash_sql("account_identity"), name="ck_execution_lease_identity"),
        CheckConstraint("settle = 'usdt'", name="ck_execution_lease_settle"),
        CheckConstraint(_contract_sql("contract"), name="ck_execution_lease_contract"),
        CheckConstraint("expires_at > heartbeat_at", name="ck_execution_lease_expiry"),
        CheckConstraint("version >= 1", name="ck_execution_lease_version"),
        CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_execution_lease_heartbeat_utc"),
        CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_execution_lease_expiry_utc"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    environment: Mapped[str] = mapped_column(String(16))
    account_identity: Mapped[str] = mapped_column(String(64), index=True)
    settle: Mapped[str] = mapped_column(String(16))
    contract: Mapped[str] = mapped_column(String(48))
    holder_id: Mapped[str] = mapped_column(String(120))
    heartbeat_at: Mapped[datetime] = mapped_column(UTCDateTime())
    expires_at: Mapped[datetime] = mapped_column(UTCDateTime())
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class WorkerLease(Base):
    __tablename__ = "worker_leases"
    __table_args__ = (
        CheckConstraint("expires_at > heartbeat_at", name="ck_worker_leases_expiry"),
        CheckConstraint(_utc_timestamp_sql("heartbeat_at"), name="ck_worker_leases_heartbeat_utc"),
        CheckConstraint(_utc_timestamp_sql("expires_at"), name="ck_worker_leases_expiry_utc"),
    )

    name: Mapped[str] = mapped_column(String(80), primary_key=True)
    holder_id: Mapped[str] = mapped_column(String(120))
    heartbeat_at: Mapped[datetime] = mapped_column(UTCDateTime())
    expires_at: Mapped[datetime] = mapped_column(UTCDateTime())


class WorkerRuntimeStatus(Base, ExecutionTimestampMixin):
    __tablename__ = "worker_runtime_status"
    __table_args__ = (
        CheckConstraint(
            "name = 'execution-observer'",
            name="ck_worker_runtime_status_singleton",
        ),
        CheckConstraint(
            "environment = 'testnet'",
            name="ck_worker_runtime_status_environment",
        ),
        CheckConstraint(
            "observer_only = 1",
            name="ck_worker_runtime_status_observer_only",
        ),
        CheckConstraint(
            "phase IN ('stopped', 'starting', 'reconciling', 'observing', "
            "'paused', 'error')",
            name="ck_worker_runtime_status_phase",
        ),
        CheckConstraint(
            "holder_id IS NULL OR (length(holder_id) BETWEEN 1 AND 120 AND "
            "holder_id NOT GLOB '*[^A-Za-z0-9_.:-]*')",
            name="ck_worker_runtime_status_holder",
        ),
        CheckConstraint(
            "(phase = 'stopped' AND holder_id IS NULL) OR "
            "(phase <> 'stopped' AND holder_id IS NOT NULL AND "
            "last_heartbeat_at IS NOT NULL)",
            name="ck_worker_runtime_status_phase_holder",
        ),
        CheckConstraint(
            "active_runs BETWEEN 0 AND 10000",
            name="ck_worker_runtime_status_active_runs",
        ),
        CheckConstraint(
            "active_contracts BETWEEN 0 AND 1000",
            name="ck_worker_runtime_status_active_contracts",
        ),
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
        CheckConstraint(
            "last_heartbeat_at IS NULL OR " + _utc_timestamp_sql("last_heartbeat_at"),
            name="ck_worker_runtime_status_heartbeat_utc",
        ),
        CheckConstraint(
            "last_ws_message_at IS NULL OR " + _utc_timestamp_sql("last_ws_message_at"),
            name="ck_worker_runtime_status_ws_utc",
        ),
        CheckConstraint(
            "last_rest_success_at IS NULL OR " + _utc_timestamp_sql("last_rest_success_at"),
            name="ck_worker_runtime_status_rest_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_worker_runtime_status_created_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_worker_runtime_status_updated_at_utc",
        ),
    )

    name: Mapped[str] = mapped_column(String(80), primary_key=True)
    holder_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    environment: Mapped[str] = mapped_column(
        String(16), default="testnet", server_default=text("'testnet'")
    )
    observer_only: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("1")
    )
    phase: Mapped[str] = mapped_column(
        String(24), default="stopped", server_default=text("'stopped'")
    )
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(), nullable=True
    )
    last_ws_message_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(), nullable=True
    )
    last_rest_success_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(), nullable=True
    )
    consecutive_rest_failures: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    active_runs: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    active_contracts: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    last_error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))


class NotificationSetting(Base, ExecutionTimestampMixin):
    __tablename__ = "notification_settings"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_notification_settings_global_row"),
        CheckConstraint(
            "(token_encrypted IS NULL AND token_masked IS NULL) OR "
            "(token_encrypted IS NOT NULL AND token_masked IS NOT NULL)",
            name="ck_notification_settings_token_pair",
        ),
        CheckConstraint(
            "enabled = 0 OR token_encrypted IS NOT NULL",
            name="ck_notification_settings_enabled_token",
        ),
        CheckConstraint(
            "enabled IN (0, 1) AND transaction_enabled IN (0, 1) AND "
            "network_enabled IN (0, 1) AND risk_enabled IN (0, 1) AND "
            "service_enabled IN (0, 1)",
            name="ck_notification_settings_booleans",
        ),
        CheckConstraint(
            "quiet_minutes BETWEEN 1 AND 60",
            name="ck_notification_settings_quiet_minutes",
        ),
        CheckConstraint(
            "dropped_count >= 0",
            name="ck_notification_settings_dropped_count",
        ),
        CheckConstraint("version >= 1", name="ck_notification_settings_version"),
        CheckConstraint(
            "last_request_at IS NULL OR " + _utc_timestamp_sql("last_request_at"),
            name="ck_notification_settings_last_request_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_notification_settings_created_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_notification_settings_updated_at_utc",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("0")
    )
    token_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    token_masked: Mapped[str | None] = mapped_column(String(64), nullable=True)
    transaction_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("1")
    )
    network_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("1")
    )
    risk_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("1")
    )
    service_enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("1")
    )
    quiet_minutes: Mapped[int] = mapped_column(
        Integer, default=5, server_default=text("5")
    )
    dropped_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    version: Mapped[int] = mapped_column(Integer, default=1, server_default=text("1"))
    last_request_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(), nullable=True
    )
    last_request_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    last_message_id: Mapped[str | None] = mapped_column(String(120), nullable=True)


class NotificationOutbox(Base, ExecutionTimestampMixin):
    __tablename__ = "notification_outbox"
    __table_args__ = (
        CheckConstraint(
            "category IN ('transaction', 'network', 'risk', 'service')",
            name="ck_notification_outbox_category",
        ),
        CheckConstraint(
            "priority IN ('normal', 'high', 'critical')",
            name="ck_notification_outbox_priority",
        ),
        CheckConstraint(
            "environment IN ('testnet', 'live', 'system')",
            name="ck_notification_outbox_environment",
        ),
        CheckConstraint(
            "side IS NULL OR side IN ('long', 'short')",
            name="ck_notification_outbox_side",
        ),
        CheckConstraint(
            "status IN ('pending', 'dispatching', 'retry', 'accepted', "
            "'failed', 'skipped')",
            name="ck_notification_outbox_status",
        ),
        CheckConstraint(
            "attempt_count BETWEEN 0 AND 3",
            name="ck_notification_outbox_attempt_count",
        ),
        CheckConstraint(
            "repeat_count >= 1", name="ck_notification_outbox_repeat_count"
        ),
        CheckConstraint(
            "evictable IN (0, 1) AND "
            "(category NOT IN ('transaction', 'risk') OR evictable = 0)",
            name="ck_notification_outbox_evictable",
        ),
        CheckConstraint(
            "length(dedup_key) BETWEEN 1 AND 240",
            name="ck_notification_outbox_dedup_key",
        ),
        CheckConstraint(
            "length(event_code) BETWEEN 1 AND 120",
            name="ck_notification_outbox_event_code",
        ),
        CheckConstraint(
            _utc_timestamp_sql("occurred_at"),
            name="ck_notification_outbox_occurred_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("next_attempt_at"),
            name="ck_notification_outbox_next_attempt_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("created_at"),
            name="ck_notification_outbox_created_at_utc",
        ),
        CheckConstraint(
            _utc_timestamp_sql("updated_at"),
            name="ck_notification_outbox_updated_at_utc",
        ),
        Index(
            "ix_notification_outbox_dispatch",
            "status",
            "next_attempt_at",
            "priority",
            "id",
        ),
        Index(
            "ix_notification_outbox_dedup",
            "dedup_key",
            "occurred_at",
            "id",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    category: Mapped[str] = mapped_column(String(24))
    priority: Mapped[str] = mapped_column(
        String(16), default="normal", server_default=text("'normal'")
    )
    dedup_key: Mapped[str] = mapped_column(String(240))
    environment: Mapped[str] = mapped_column(String(16))
    strategy_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    side: Mapped[str | None] = mapped_column(String(8), nullable=True)
    event_code: Mapped[str] = mapped_column(String(120))
    title: Mapped[str] = mapped_column(String(160))
    body: Mapped[str] = mapped_column(Text)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime())
    repeat_count: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1")
    )
    evictable: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("0")
    )
    status: Mapped[str] = mapped_column(
        String(24), default="pending", server_default=text("'pending'")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )
    next_attempt_at: Mapped[datetime] = mapped_column(UTCDateTime())
    claim_token: Mapped[str | None] = mapped_column(String(120), nullable=True)
    pushplus_message_id: Mapped[str | None] = mapped_column(String(120), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(120), nullable=True)
