import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.logging_setup import setup_logging
from app.core.middleware import RequestTracingMiddleware
from app.core.runtime import IS_SERVERLESS
from app.models.models import create_tables
from app.routers import admin, agents, analytics, geocoding, incidents, training
from app.routers.training import seed_scenarios
from app.services import dispatch as dispatch_service
from app.services import simulation as simulation_service
from app.websocket.manager import ws_manager

_BOOTSTRAP_LOCK = 7_203_114_001  # arbitrary; names this app's bootstrap among advisory locks


def _bootstrap_db() -> bool:
    """Create tables and seed data. Returns True on success.

    Every worker and every serverless instance runs this at startup. On PostgreSQL it all
    happens in one transaction behind an advisory lock: the first process creates and seeds,
    the others wait and then find everything in place. Without the lock, workers starting
    together raced in CREATE TABLE and the losers failed on a unique violation in the catalog.
    """
    try:
        with engine.begin() as conn:
            if engine.dialect.name == "postgresql":
                conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _BOOTSTRAP_LOCK})
            freed = create_tables(conn)
            if freed:
                logger.warning("Unassigned {n} incidents whose unit was dispatched twice", n=freed)
            with Session(bind=conn) as db:  # joins the transaction above; commits when it does
                dispatch_service.seed_agents(db)
                dispatch_service.seed_stats(db)
                seed_scenarios(db)
        logger.info("Database bootstrap complete")
    except SQLAlchemyError:
        logger.exception("Database bootstrap failed — will retry on next request")
        return False
    return True


def _tick_once() -> dict | None:
    """One simulation step and, if anyone is listening, the state to push. Blocking."""
    db = SessionLocal()
    try:
        # Every worker runs the loop; the shared clock lets one of them tick.
        simulation_service.tick_if_due(db, settings.simulation_tick_seconds * 0.9)
        return ws_manager.snapshot(db) if ws_manager.has_clients else None
    finally:
        db.close()


async def _simulation_loop() -> None:
    logger.info(
        "Simulation loop started (interval={s}s)", s=settings.simulation_tick_seconds
    )
    while True:
        await asyncio.sleep(settings.simulation_tick_seconds)
        try:
            # In a thread, never on the event loop. A tick that waits for a row lock or a
            # pooled connection would otherwise stop this worker from finishing the very
            # requests that hold them: under load that froze a worker until the pool's
            # 30-second timeout.
            state = await asyncio.to_thread(_tick_once)
            if state is not None:
                await ws_manager.broadcast(state)
        except SQLAlchemyError:
            logger.exception("Simulation tick failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    app.state.db_ready = _bootstrap_db()
    if IS_SERVERLESS:
        logger.info("Running in serverless mode — background loop disabled")
    else:
        asyncio.create_task(_simulation_loop())
    logger.info("Sentinel Command API ready (serverless={s})", s=IS_SERVERLESS)
    yield
    logger.info("Sentinel Command API shutting down")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Sentinel Command API",
        version="2.0.0",
        lifespan=lifespan,
    )

    app.add_middleware(RequestTracingMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(admin.router)
    app.include_router(incidents.router)
    app.include_router(agents.router)
    app.include_router(analytics.router)
    app.include_router(geocoding.router)
    app.include_router(training.router)

    @app.middleware("http")
    async def lazy_bootstrap(request, call_next):
        if not getattr(app.state, "db_ready", False):
            app.state.db_ready = _bootstrap_db()
        return await call_next(request)

    return app


app = create_app()
