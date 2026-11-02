"""The app factory. Everything the app uses arrives as an argument."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from starlette.staticfiles import StaticFiles

from phalanx.api.envelope import install_error_handlers
from phalanx.api.guard import RequestGuard
from phalanx.api.routes import ApiDeps, chaos_routes, read_routes, stream_routes
from phalanx.api.stream import StreamDeps, StreamMonitor


def create_app(deps: ApiDeps, *, monitor: StreamMonitor | None = None) -> FastAPI:
    """The database belongs to the caller. Children started here are reaped when the app stops."""
    closing = asyncio.Event()
    stream = StreamDeps(
        events=deps.events,
        catalog=deps.catalog,
        config=deps.config.stream,
        monitor=monitor or StreamMonitor(),
        closing=closing,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            closing.set()
            if deps.launcher is not None:
                await deps.launcher.shutdown()

    app = FastAPI(
        title="Phalanx", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None
    )
    app.add_middleware(RequestGuard, allowed_hosts=deps.config.allowed_hosts)
    install_error_handlers(app)
    app.include_router(read_routes(deps))
    app.include_router(chaos_routes(deps))
    app.include_router(stream_routes(deps, stream))
    # Last, because a mount at the root matches everything left.
    app.mount("/", StaticFiles(directory=deps.config.ui_dir, html=True))
    return app
