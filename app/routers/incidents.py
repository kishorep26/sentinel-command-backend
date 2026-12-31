from fastapi import APIRouter, Depends, HTTPException
from loguru import logger
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.core.database import DbSession
from app.core.security import create_incident_limit, mutate_limit, verify_api_key
from app.models.models import IncidentDB
from app.schemas.schemas import IncidentIn, IncidentLoc, IncidentOut
from app.services import ai as ai_service
from app.services import dispatch as dispatch_service
from app.services import quota
from app.services.dispatch import INCIDENT_TYPE_MAP

router = APIRouter(tags=["incidents"])


def _to_out(incident: IncidentDB) -> IncidentOut:
    return IncidentOut(
        id=incident.id,
        type=incident.type,
        location=IncidentLoc(lat=incident.lat, lon=incident.lon),
        description=incident.description,
        status=incident.status,
        timestamp=incident.created_at or incident.timestamp,
    )


def _enforce_hourly_cap(db: DbSession) -> None:
    """Global cap across all visitors and instances, so the shared LLM quota can't be drained."""
    if not quota.take_slot(db, settings.incidents_per_hour_cap):
        raise HTTPException(
            status_code=429,
            detail="The public demo has reached its hourly incident limit. Please try again later.",
            headers={"Retry-After": "600"},
        )


@router.get("/incidents", response_model=list[IncidentOut])
def get_incidents(db: DbSession):
    return [_to_out(i) for i in db.query(IncidentDB).all()]


@router.post(
    "/incidents",
    response_model=list[IncidentOut],
    dependencies=[Depends(verify_api_key), Depends(create_incident_limit)],
)
def create_incident(incident: IncidentIn, db: DbSession):
    """
    Create one or more incidents from a situation report.
    Complex emergencies (e.g. fire + casualties + crime) produce multiple incidents,
    each with an appropriate unit dispatched automatically.
    """
    _enforce_hourly_cap(db)
    if incident.type in ("auto", "unknown", ""):
        classified = ai_service.ai_classify_multi(incident.description)
    else:
        # Manual type override — single incident
        mapped = INCIDENT_TYPE_MAP.get(incident.type.lower(), incident.type)
        classified = [
            {"type": mapped, "severity": 7, "description": incident.description}
        ]

    created: list[IncidentOut] = []
    try:
        for item in classified:
            opened = dispatch_service.open_incident(
                db,
                item["type"],
                item["description"],
                incident.location.lat,
                incident.location.lon,
            )
            created.append(_to_out(opened))
    except SQLAlchemyError as exc:
        db.rollback()
        logger.exception("Error creating incident(s)")
        # The database error names tables, columns and values; the caller gets none of it.
        raise HTTPException(
            status_code=500, detail="Could not record the incident. Please try again."
        ) from exc
    logger.info("Created {n} incident(s) from single report", n=len(created))
    return created


@router.put(
    "/incidents/{incident_id}/resolve",
    response_model=IncidentOut,
    dependencies=[Depends(verify_api_key), Depends(mutate_limit)],
)
def resolve_incident(incident_id: int, db: DbSession):
    incident = dispatch_service.resolve_incident(db, incident_id)
    if incident is None:
        raise HTTPException(status_code=404, detail="Incident not found")
    return _to_out(incident)
