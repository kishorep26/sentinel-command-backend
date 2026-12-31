from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Response
from loguru import logger
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from app.core import metrics, runtime
from app.core.clerk_auth import verify_clerk_token
from app.core.database import DbSession
from app.core.security import reset_limit
from app.events import outbox
from app.models.models import (
    AgentDB,
    DispatchDB,
    IncidentDB,
    IncidentHistoryDB,
    StatsDB,
)

router = APIRouter(tags=["admin"])


@router.get("/")
def root():
    return {"message": "Sentinel Command Backend API", "status": "online"}


@router.get("/health")
def health(db: DbSession):
    db_ok = False
    try:
        db.execute(text("SELECT 1"))
        db_ok = True
    except SQLAlchemyError as exc:
        logger.warning("Health check DB ping failed: {e}", e=exc)
    return {
        "status": "healthy" if db_ok else "degraded",
        "database": "connected" if db_ok else "unreachable",
        "timestamp": datetime.now().astimezone().isoformat(),
    }


@router.get("/metrics", include_in_schema=False)
def prometheus_metrics():
    if runtime.IS_SERVERLESS:
        # An instance lives for a few requests and there are many of them: a scrape would
        # see one instance's counters since its cold start, which measures nothing.
        raise HTTPException(status_code=404, detail="Not available on a serverless deployment")
    body, content_type = metrics.render()
    return Response(content=body, media_type=content_type)


@router.post("/reset", dependencies=[Depends(verify_clerk_token), Depends(reset_limit)])
def reset_system(db: DbSession):
    try:
        outbox.start_new_epoch(db)  # first: events already on their way belong to the old data
        db.query(IncidentHistoryDB).delete()
        db.query(DispatchDB).delete()
        db.query(IncidentDB).delete()
        # The simulation tick locks every unit in id order. A bare DELETE takes them in
        # whatever order they lie on disk, and the two could each hold what the other needs.
        db.execute(select(AgentDB.id).order_by(AgentDB.id).with_for_update())
        db.query(AgentDB).delete()
        db.query(StatsDB).delete()

        db.add(StatsDB(total_incidents=0, active_incidents=0, resolved_incidents=0))

        center_lat, center_lon = 40.7831, -73.9712
        seed_data = [
            ("Fire Engine 1", "fire", "🚒", 0.01, -0.01),
            ("Fire Engine 2", "fire", "🚒", -0.01, 0.01),
            ("Police Patrol 1", "police", "🚓", 0.02, 0.0),
            ("Police Patrol 2", "police", "🚓", -0.02, 0.0),
            ("Ambulance 1", "medical", "🚑", 0.0, 0.02),
            ("Ambulance 2", "medical", "🚑", 0.0, -0.02),
        ]
        for name, atype, icon, dlat, dlon in seed_data:
            db.add(
                AgentDB(
                    name=name,
                    type=atype,
                    icon=icon,
                    status="available",
                    lat=center_lat + dlat,
                    lon=center_lon + dlon,
                    fuel=100.0,
                    stress=0.0,
                    role="standard",
                    status_message="Patrolling Sector",
                )
            )

        db.commit()
        return {"status": "reset_complete", "message": "System reset to factory state"}
    except SQLAlchemyError as exc:
        db.rollback()
        logger.exception("Reset failed")
        raise HTTPException(status_code=500, detail="Reset failed. Please try again.") from exc
