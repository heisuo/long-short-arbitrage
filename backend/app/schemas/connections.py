from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ConnectionCredentials(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    environment: Literal["live", "testnet"]
    purpose: Literal["read_only", "trading"] = "read_only"
    api_key: str = Field(min_length=8, max_length=256)
    api_secret: str = Field(min_length=8, max_length=512)

    @field_validator("name", "api_key", "api_secret")
    @classmethod
    def strip_values(cls, value: str) -> str:
        return value.strip()


class ConnectionUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    environment: Literal["live", "testnet"] | None = None
    purpose: Literal["read_only", "trading"] | None = None
    api_key: str | None = Field(default=None, max_length=256)
    api_secret: str | None = Field(default=None, max_length=512)

    @field_validator("name", "api_key", "api_secret")
    @classmethod
    def strip_optional_values(cls, value: str | None) -> str | None:
        return value.strip() if value is not None else None


class ConnectionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    environment: str
    purpose: str
    api_key_masked: str
    status: str
    permission_summary: str | None
    last_tested_at: datetime | None
    last_error_code: str | None
    created_at: datetime
    updated_at: datetime


class ConnectionTestResponse(BaseModel):
    success: bool = True
    purpose: Literal["read_only", "trading"]
    permission_summary: str
    contracts_count: int
