from fastapi import APIRouter, Depends, HTTPException, WebSocket, WebSocketDisconnect
from sqlalchemy.exc import IntegrityError

from app.core import runtime
from app.core.database import DbSession
from app.core.security import mutate_limit
from app.events import outbox
from app.models.models import AgentDB, IncidentDB
from app.schemas.schemas import AgentOut
from app.services import dispatch as dispatch_service
from app.websocket.manager import ws_manager

router = APIRouter(tags=["agents"])


def _to_out(agent: AgentDB) -> AgentOut:
    return AgentOut(
        id=agent.id,
        name=agent.name,
        type=agent.type,
        icon=agent.icon or "",
        status=agent.status,
        current_incident=agent.current_incident,
        decision=agent.decision,
        response_time=agent.response_time,
        efficiency=agent.efficiency,
        total_responses=agent.total_responses,
        successful_responses=agent.successful_responses,
        updated_at=agent.updated_at,
        lat=agent.lat,
        lon=agent.lon,
        fuel=agent.fuel,
        stress=agent.stress,
        role=agent.role,
        status_message=agent.status_message,
    )


@router.get("/agents", response_model=list[AgentOut])
def get_agents(db: DbSession):
    from app.core.runtime import run_request_tick

    run_request_tick()
    return [_to_out(a) for a in db.query(AgentDB).all()]


@router.post("/assign-agent", dependencies=[Depends(mutate_limit)])
def assign_agent(incident_id: int, db: DbSession):
    outbox.join_epoch(db)
    # The incident row is locked first, so two manual assignments of the same incident, or an
    # assignment and a resolve, take turns instead of each acting on what it read earlier.
    incident = (
        db.query(IncidentDB)
        .filter(IncidentDB.id == incident_id)
        .with_for_update()
        .populate_existing()
        .first()
    )
    if not incident:
        raise HTTPException(status_code=404, detail="Incident not found")
    if incident.assigned_agent_id:
        db.rollback()
        return {
            "message": "Agent already assigned",
            "agent_id": incident.assigned_agent_id,
        }
    if incident.status == "resolved":
        db.rollback()
        raise HTTPException(status_code=409, detail="Incident is already resolved")

    try:
        chosen = dispatch_service.dispatch(db, incident, manual=True)
        if chosen is None:
            db.rollback()
            raise HTTPException(status_code=404, detail="No available agents")
        db.commit()
    except IntegrityError:
        # The database allows one dispatch per incident; a simultaneous one got in first.
        db.rollback()
        current = db.get(IncidentDB, incident_id)
        return {
            "message": "Agent already assigned",
            "agent_id": current.assigned_agent_id if current else None,
        }
    return {"status": "assigned", "agent": _to_out(db.get(AgentDB, chosen.unit_id))}


@router.websocket("/ws/updates")
async def ws_updates(websocket: WebSocket):
    if runtime.IS_SERVERLESS:
        # A serverless instance has no background loop, so nothing would ever be pushed.
        # Refuse the handshake (HTTP 403) instead of accepting a socket that stays silent:
        # the client falls back to polling at once, and the platform is not left holding
        # an idle connection open for every visitor.
        await websocket.close(code=1008)
        return
    await ws_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
