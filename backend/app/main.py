from contextlib import asynccontextmanager
import asyncio

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.api.auth import router as auth_router
from app.api.audit import router as audit_router
from app.api.connections import router as connections_router
from app.api.gate import router as gate_router
from app.api.health import router as health_router
from app.api.notifications import router as notifications_router
from app.api.position_audit import router as position_audit_router
from app.api.strategies import router as strategies_router
from app.api.strategy_groups import router as strategy_groups_router
from app.api.statistics import router as statistics_router
from app.api.worker import router as worker_router
from app.core.config import Settings, get_settings
from app.core.database import Database
from app.core.security import SecretBox
from app.services.gate_client import GateReadOnlyClient
from app.services.notification_dispatcher import NotificationDispatcher
from app.services.pushplus_client import PushPlusClient


_SENSITIVE_REQUEST_FIELDS = {
    "api_key",
    "api_secret",
    "password",
    "secret",
    "token",
}


def _safe_validation_errors(error: RequestValidationError) -> list[dict]:
    safe_errors = []
    for item in error.errors():
        rendered = dict(item)
        rendered.pop("input", None)
        rendered.pop("ctx", None)
        location = {
            str(part).lower().replace("-", "_")
            for part in rendered.get("loc", ())
        }
        if location & _SENSITIVE_REQUEST_FIELDS:
            rendered["msg"] = "凭据格式无效"
        safe_errors.append(rendered)
    return safe_errors


def create_app(
    settings: Settings | None = None,
    database: Database | None = None,
) -> FastAPI:
    configured_settings = settings or get_settings()
    configured_database = database or Database(configured_settings.database_url)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        configured_database.migrate()
        task = None
        notification_client = None
        dispatcher = None
        if configured_settings.notification_dispatch_enabled:
            notification_client = _app.state.pushplus_client_factory(
                timeout_seconds=configured_settings.pushplus_timeout_seconds
            )
            dispatcher = NotificationDispatcher(
                configured_database,
                _app.state.secret_box,
                notification_client,
                interval_seconds=(
                    configured_settings.notification_dispatch_interval_seconds
                ),
            )
            task = asyncio.create_task(dispatcher.run())
        try:
            yield
        finally:
            if dispatcher is not None:
                dispatcher.stop()
            if task is not None:
                await task
            if notification_client is not None:
                await notification_client.aclose()

    app = FastAPI(
        title="Gate 多空双开量化控制台",
        version="0.1.0",
        description="Gate 永续合约行情、策略配置、经验证的交易连接用途、套利统计，以及受显式权限边界保护的观察或实盘执行 Worker。",
        lifespan=lifespan,
    )

    @app.exception_handler(RequestValidationError)
    async def safe_request_validation_error(
        _request: Request,
        error: RequestValidationError,
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={"detail": jsonable_encoder(_safe_validation_errors(error))},
        )

    app.state.settings = configured_settings
    app.state.database = configured_database
    app.state.secret_box = SecretBox(configured_settings.app_master_key)
    app.state.gate_client_factory = GateReadOnlyClient
    app.state.pushplus_client_factory = PushPlusClient
    app.include_router(auth_router, prefix="/api")
    app.include_router(audit_router, prefix="/api")
    app.include_router(connections_router, prefix="/api")
    app.include_router(gate_router, prefix="/api")
    app.include_router(strategies_router, prefix="/api")
    app.include_router(strategy_groups_router, prefix="/api")
    app.include_router(statistics_router, prefix="/api")
    app.include_router(health_router, prefix="/api")
    app.include_router(notifications_router, prefix="/api")
    app.include_router(position_audit_router, prefix="/api")
    app.include_router(worker_router, prefix="/api")
    return app


app = create_app()
