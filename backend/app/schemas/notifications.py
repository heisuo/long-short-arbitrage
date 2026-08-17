from datetime import datetime

from pydantic import BaseModel, Field, field_validator


class NotificationSettingsUpdate(BaseModel):
    token: str | None = None
    enabled: bool | None = None
    transaction_enabled: bool | None = None
    network_enabled: bool | None = None
    risk_enabled: bool | None = None
    service_enabled: bool | None = None
    quiet_minutes: int | None = Field(default=None, ge=1, le=60)

    @field_validator("token")
    @classmethod
    def strip_token(cls, value: str | None) -> str | None:
        return value.strip() if value is not None else None


class NotificationSettingsResponse(BaseModel):
    configured: bool
    enabled: bool
    token_masked: str | None
    transaction_enabled: bool
    network_enabled: bool
    risk_enabled: bool
    service_enabled: bool
    quiet_minutes: int
    version: int
    last_request_at: datetime | None
    last_request_status: str | None
    last_message_id: str | None


class NotificationTestResponse(BaseModel):
    status: str = "queued"
    accepted: bool = False
