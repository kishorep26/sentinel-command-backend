import os

from loguru import logger
from sqlalchemy.exc import SQLAlchemyError

# Vercel serverless has no persistent process
IS_SERVERLESS = bool(os.environ.get("VERCEL") or os.environ.get("AWS_LAMBDA_FUNCTION_NAME"))


def run_request_tick() -> None:
    """Advance the simulation from a request when in serverless mode (no background loop).

    Requests only offer a tick. The shared clock lets one through per
    `SERVERLESS_TICK_SECONDS`, so the simulation does not run faster with more visitors.
    """
    if not IS_SERVERLESS:
        return
    from app.core.config import settings
    from app.core.database import SessionLocal
    from app.services import simulation as simulation_service
    try:
        db = SessionLocal()
        try:
            simulation_service.tick_if_due(db, settings.serverless_tick_seconds)
        finally:
            db.close()
    except SQLAlchemyError as exc:
        logger.warning("Request-tick failed (non-fatal): {e}", e=exc)
