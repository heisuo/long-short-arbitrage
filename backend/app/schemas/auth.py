from pydantic import BaseModel, Field


class PasswordRequest(BaseModel):
    password: str = Field(min_length=12, max_length=256)


class PasswordChangeRequest(BaseModel):
    current_password: str = Field(min_length=12, max_length=256)
    new_password: str = Field(min_length=12, max_length=256)


class AuthStatusResponse(BaseModel):
    initialized: bool
    authenticated: bool


class SessionResponse(BaseModel):
    authenticated: bool = True
    csrf_token: str
