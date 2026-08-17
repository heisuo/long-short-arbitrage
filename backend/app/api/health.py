from fastapi import APIRouter, HTTPException, Request

from app.core.database import check_database


router = APIRouter(prefix="/health", tags=["health"])


@router.get("/live")
def liveness() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
def readiness(request: Request) -> dict[str, str]:
    try:
        check_database(request.app.state.database.engine)
        sentinel = request.app.state.secret_box.encrypt("ready")
        if request.app.state.secret_box.decrypt(sentinel) != "ready":
            raise RuntimeError("encryption self-check failed")
    except Exception as error:
        raise HTTPException(status_code=503, detail="服务尚未就绪") from error
    return {"status": "ready", "database": "ok", "encryption": "ok"}

