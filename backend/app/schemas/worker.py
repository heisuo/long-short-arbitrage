from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class WorkerStatusResponse(BaseModel):
    enabled: bool
    phase: Literal[
        "stopped", "starting", "reconciling", "observing", "paused", "error"
    ]
    online: bool
    environment: Literal["testnet", "live"]
    observer_only: bool
    active_runs: int
    active_contracts: int
    consecutive_rest_failures: int
    last_heartbeat_at: datetime | None
    last_ws_message_at: datetime | None
    last_rest_success_at: datetime | None
    last_error_code: str | None
