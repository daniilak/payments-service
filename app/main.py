from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.config import Settings
from app.model.db import create_database
from app.model.repositories import PaymentRepository
from app.monitoring import install_monitoring
from app.presenter.payments import PaymentService
from app.view.api.auth import api_key_dependency
from app.view.api.router import create_router


def create_app(settings: Settings, *, engine: AsyncEngine | None = None) -> FastAPI:
    owns_engine = engine is None
    if engine is None:
        engine, sessions = create_database(settings.database_url)
    else:
        sessions = async_sessionmaker(engine, expire_on_commit=False)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owns_engine:
                await engine.dispose()

    app = FastAPI(title="Сервис процессинга платежей", version="2.0.0", lifespan=lifespan, openapi_url=None)
    service = PaymentService(PaymentRepository(sessions))
    app.include_router(create_router(service, settings.api_key, settings.api_prefix))
    install_monitoring(app, settings.api_key, engine, metrics_key=settings.metrics_key)

    protected = [Depends(api_key_dependency(settings.api_key))]

    @app.get("/openapi.json", include_in_schema=False, dependencies=protected)
    async def schema() -> dict[str, Any]:
        return app.openapi()

    @app.get("/docs", include_in_schema=False, dependencies=protected)
    async def docs() -> HTMLResponse:
        return get_swagger_ui_html(openapi_url="", title=app.title, swagger_ui_parameters={"spec": app.openapi()})

    return app
