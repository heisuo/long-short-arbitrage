from decimal import Decimal
from functools import lru_cache
import math
import re
from typing import Literal

from cryptography.fernet import Fernet
from pydantic import AliasChoices, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        populate_by_name=True,
    )

    app_master_key: str = Field(validation_alias="APP_MASTER_KEY")
    database_url: str = Field(
        default="sqlite:////data/gate_quant.db", validation_alias="DATABASE_URL"
    )
    session_cookie_name: str = "gate_quant_session"
    session_secure: bool = Field(default=False, validation_alias="SESSION_SECURE")
    session_lifetime_hours: int = 24
    gate_timeout_seconds: float = 10.0
    contract_cache_ttl_seconds: int = 300
    notification_dispatch_enabled: bool = True
    notification_dispatch_interval_seconds: float = 1.0
    pushplus_timeout_seconds: float = 10.0
    execution_worker_enabled: bool = Field(
        default=False, validation_alias="EXECUTION_WORKER_ENABLED"
    )
    execution_worker_lease_ttl_seconds: int = Field(
        default=10, validation_alias="EXECUTION_WORKER_LEASE_TTL_SECONDS"
    )
    execution_worker_renew_interval_seconds: float = Field(
        default=3.0,
        validation_alias="EXECUTION_WORKER_RENEW_INTERVAL_SECONDS",
    )
    execution_worker_stale_seconds: float = Field(
        default=5.0, validation_alias="EXECUTION_WORKER_STALE_SECONDS"
    )
    execution_worker_quote_stale_seconds: float = Field(
        default=3.0,
        validation_alias="EXECUTION_WORKER_QUOTE_STALE_SECONDS",
    )
    execution_worker_private_queue_size: int = Field(
        default=4_096,
        validation_alias="EXECUTION_WORKER_PRIVATE_QUEUE_SIZE",
    )
    execution_worker_ack_timeout_seconds: float = Field(
        default=5.0,
        validation_alias="EXECUTION_WORKER_ACK_TIMEOUT_SECONDS",
    )
    execution_worker_ping_interval_seconds: float = Field(
        default=10.0,
        validation_alias="EXECUTION_WORKER_PING_INTERVAL_SECONDS",
    )
    execution_worker_recovery_poll_seconds: float = Field(
        default=5.0,
        validation_alias="EXECUTION_WORKER_RECOVERY_POLL_SECONDS",
    )
    execution_mode: Literal["observer", "testnet", "live"] = Field(
        default="observer", validation_alias="EXECUTION_MODE"
    )
    execution_runtime_mode: Literal[
        "legacy_polling", "group_websocket", "group_shadow"
    ] = Field(
        default="legacy_polling",
        validation_alias=AliasChoices(
            "LIVE_RUNTIME_MODE", "EXECUTION_RUNTIME_MODE"
        ),
    )
    market_engine_mode: Literal["python", "shadow", "rust"] = Field(
        default="python", validation_alias="MARKET_ENGINE_MODE"
    )
    market_engine_socket_path: str = Field(
        default="/run/gate-quant/market-engine.sock",
        validation_alias="MARKET_ENGINE_SOCKET_PATH",
    )
    market_engine_handshake_timeout_seconds: float = Field(
        default=10.0,
        validation_alias="MARKET_ENGINE_HANDSHAKE_TIMEOUT_SECONDS",
    )
    market_engine_candidate_freshness_seconds: float = Field(
        default=0.2,
        validation_alias="MARKET_ENGINE_CANDIDATE_FRESHNESS_SECONDS",
    )
    market_engine_health_timeout_seconds: float = Field(
        default=3.0,
        validation_alias="MARKET_ENGINE_HEALTH_TIMEOUT_SECONDS",
    )
    market_engine_write_queue_capacity: int = Field(
        default=128,
        validation_alias="MARKET_ENGINE_WRITE_QUEUE_CAPACITY",
    )
    live_trading_ack: str = Field(default="", validation_alias="LIVE_TRADING_ACK")
    live_allowed_contracts: str = Field(
        default="", validation_alias="LIVE_ALLOWED_CONTRACTS"
    )
    live_max_leverage: Decimal = Field(
        default=Decimal("0"), validation_alias="LIVE_MAX_LEVERAGE"
    )
    live_max_base_margin_usdt: Decimal = Field(
        default=Decimal("0"), validation_alias="LIVE_MAX_BASE_MARGIN_USDT"
    )
    live_max_order_contracts: int = Field(
        default=0, validation_alias="LIVE_MAX_ORDER_CONTRACTS"
    )
    live_max_strategy_margin_usdt: Decimal = Field(
        default=Decimal("0"), validation_alias="LIVE_MAX_STRATEGY_MARGIN_USDT"
    )
    live_strategy_id: int = Field(default=0, validation_alias="LIVE_STRATEGY_ID")
    live_group_id: int = Field(default=0, validation_alias="LIVE_GROUP_ID")
    live_poll_interval_seconds: float = Field(
        default=2.0, validation_alias="LIVE_POLL_INTERVAL_SECONDS"
    )

    @model_validator(mode="after")
    def validate_execution_worker(self) -> "Settings":
        ttl = self.execution_worker_lease_ttl_seconds
        renew = self.execution_worker_renew_interval_seconds
        if type(ttl) is not int or not 5 <= ttl <= 60:
            raise ValueError("execution worker lease TTL must be from 5 to 60 seconds")
        if not 0.01 <= renew <= ttl / 2:
            raise ValueError("execution worker renewal must be positive and at most half the TTL")
        for name, value, maximum in (
            ("stale timeout", self.execution_worker_stale_seconds, 60.0),
            (
                "quote stale timeout",
                self.execution_worker_quote_stale_seconds,
                60.0,
            ),
            ("acknowledgement timeout", self.execution_worker_ack_timeout_seconds, 30.0),
            ("ping interval", self.execution_worker_ping_interval_seconds, 300.0),
            ("recovery poll", self.execution_worker_recovery_poll_seconds, 300.0),
        ):
            if not 0.01 <= value <= maximum:
                raise ValueError(f"execution worker {name} is outside bounds")
        if (
            type(self.execution_worker_private_queue_size) is not int
            or not 1 <= self.execution_worker_private_queue_size <= 100_000
        ):
            raise ValueError("execution worker private queue size is outside bounds")
        return self

    @model_validator(mode="after")
    def validate_market_engine(self) -> "Settings":
        path = self.market_engine_socket_path
        if (
            not path.startswith("/")
            or "\x00" in path
            or len(path.encode()) > 100
        ):
            raise ValueError("market engine socket path is invalid")
        for name, value, minimum, maximum in (
            (
                "handshake timeout",
                self.market_engine_handshake_timeout_seconds,
                0.01,
                60.0,
            ),
            (
                "candidate freshness",
                self.market_engine_candidate_freshness_seconds,
                0.01,
                5.0,
            ),
            (
                "health timeout",
                self.market_engine_health_timeout_seconds,
                0.1,
                60.0,
            ),
        ):
            if (
                type(value) not in {int, float}
                or not math.isfinite(float(value))
                or not minimum <= float(value) <= maximum
            ):
                raise ValueError(f"market engine {name} is outside bounds")
        if (
            self.market_engine_mode != "python"
            and self.execution_runtime_mode != "group_websocket"
        ):
            raise ValueError(
                "Rust market engine requires the group websocket runtime"
            )
        if (
            type(self.market_engine_write_queue_capacity) is not int
            or not 1 <= self.market_engine_write_queue_capacity <= 100_000
        ):
            raise ValueError("market engine write queue capacity is outside bounds")
        return self

    @model_validator(mode="after")
    def validate_live_trading_authority(self) -> "Settings":
        if self.execution_mode != "live":
            return self
        if self.live_trading_ack != "GATE_LIVE_REAL_FUNDS":
            raise ValueError("live acknowledgement is invalid")
        contracts = self.live_allowed_contracts.split(",")
        contract_pattern = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
        if (
            not self.live_allowed_contracts
            or any(not contract_pattern.fullmatch(item) for item in contracts)
            or contracts != sorted(set(contracts))
        ):
            raise ValueError("live allowed contracts are invalid")
        if (
            not self.live_max_leverage.is_finite()
            or self.live_max_leverage <= 0
            or self.live_max_leverage != self.live_max_leverage.to_integral_value()
        ):
            raise ValueError("live leverage cap is invalid")
        if (
            not self.live_max_base_margin_usdt.is_finite()
            or self.live_max_base_margin_usdt <= 0
        ):
            raise ValueError("live base margin cap is invalid")
        if type(self.live_max_order_contracts) is not int or self.live_max_order_contracts <= 0:
            raise ValueError("live order contracts cap is invalid")
        if (
            not self.live_max_strategy_margin_usdt.is_finite()
            or self.live_max_strategy_margin_usdt <= 0
        ):
            raise ValueError("live strategy margin cap is invalid")
        if self.execution_worker_enabled:
            if self.execution_runtime_mode == "legacy_polling" and (
                type(self.live_strategy_id) is not int or self.live_strategy_id <= 0
            ):
                raise ValueError("live strategy id is required for the execution worker")
            if self.execution_runtime_mode != "legacy_polling" and (
                type(self.live_group_id) is not int or self.live_group_id <= 0
            ):
                raise ValueError("live group id is required for the execution worker")
        if not 0.25 <= self.live_poll_interval_seconds <= 10:
            raise ValueError("live poll interval must be from 0.25 to 10 seconds")
        return self

    @field_validator("notification_dispatch_interval_seconds")
    @classmethod
    def validate_notification_interval(cls, value: float) -> float:
        if not 0.1 <= value <= 60:
            raise ValueError("notification dispatch interval must be from 0.1 to 60 seconds")
        return value

    @field_validator("pushplus_timeout_seconds")
    @classmethod
    def validate_pushplus_timeout(cls, value: float) -> float:
        if not 0 < value <= 30:
            raise ValueError("PushPlus timeout must be greater than 0 and at most 30 seconds")
        return value

    @field_validator("app_master_key")
    @classmethod
    def validate_fernet_key(cls, value: str) -> str:
        try:
            Fernet(value.encode())
        except (ValueError, TypeError) as error:
            raise ValueError("APP_MASTER_KEY must be a valid Fernet key") from error
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
