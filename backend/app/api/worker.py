from dataclasses import asdict, replace
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request

from app.api.dependencies import get_current_session
from app.models import UserSession, WorkerLease, WorkerRuntimeStatus
from app.schemas.worker import WorkerStatusResponse
from app.services.worker_runtime import WorkerRuntimeRepository


router = APIRouter(prefix="/worker", tags=["Worker"])


def _lease_matches_runtime(request: Request) -> bool:
    with request.app.state.database.session() as session:
        runtime = session.get(WorkerRuntimeStatus, "execution-observer")
        lease = session.get(WorkerLease, "execution-observer")
        return bool(
            runtime is not None
            and lease is not None
            and runtime.holder_id is not None
            and runtime.holder_id == lease.holder_id
            and lease.expires_at > datetime.now(timezone.utc)
        )


@router.get("/status", response_model=WorkerStatusResponse)
def get_worker_status(
    request: Request,
    _current: UserSession = Depends(get_current_session),
) -> WorkerStatusResponse:
    settings = request.app.state.settings
    status = WorkerRuntimeRepository(
        request.app.state.database
    ).public_status(
        enabled=settings.execution_worker_enabled,
        stale_after_seconds=settings.execution_worker_lease_ttl_seconds,
        environment=("live" if settings.execution_mode == "live" else "testnet"),
        observer_only=settings.execution_mode != "live",
    )
    if status.online and not _lease_matches_runtime(request):
        status = replace(status, online=False)
    return WorkerStatusResponse(**asdict(status))
