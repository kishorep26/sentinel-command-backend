import math
import random
from collections import defaultdict
from statistics import median

from fastapi import APIRouter, HTTPException
from sqlalchemy import func

from app.core.config import settings
from app.core.database import DbSession
from app.events import projector, relay
from app.models.models import AgentDB, DispatchDB, IncidentDB, IncidentHistoryDB
from app.schemas.schemas import IncidentHistoryOut, StatsOut

router = APIRouter(tags=["analytics"])


@router.get("/stats", response_model=StatsOut)
def get_stats(db: DbSession):
    from app.core.runtime import run_request_tick
    run_request_tick()
    active = db.query(IncidentDB).filter(IncidentDB.status != "resolved").count()
    total = db.query(IncidentDB).count()
    resolved = db.query(IncidentDB).filter(IncidentDB.status == "resolved").count()
    total_agents = db.query(AgentDB).count()
    active_agents = db.query(AgentDB).filter(AgentDB.status != "available").count()
    # Mean distance a dispatched unit had to cover, in km (the dashboard labels it so).
    avg_rt = db.query(func.avg(DispatchDB.distance_km)).scalar() or 0.0
    return StatsOut(
        total_incidents=total,
        active_incidents=active,
        resolved_incidents=resolved,
        average_response_time=avg_rt,
        total_agents=total_agents,
        active_agents=active_agents,
    )


@router.get("/analytics/operations")
def operations(db: DbSession):
    """How incidents moved through the system, read from the projection the event stream
    builds (`incident_facts`). The tables the requests write cannot answer this: they keep an
    incident's current status, not when it was dispatched or resolved."""
    if not settings.events_enabled:
        raise HTTPException(
            status_code=404, detail="The event pipeline is not enabled on this deployment"
        )
    facts = db.scalars(projector.current_facts(db)).all()
    by_type: dict[str, list] = defaultdict(list)
    per_hour: dict[str, dict[str, int]] = defaultdict(lambda: {"reported": 0, "resolved": 0})
    for fact in facts:
        by_type[fact.type or "unknown"].append(fact)
        if fact.reported_at is not None:
            per_hour[f"{fact.reported_at:%Y-%m-%dT%H}:00Z"]["reported"] += 1
        if fact.resolved_at is not None:
            per_hour[f"{fact.resolved_at:%Y-%m-%dT%H}:00Z"]["resolved"] += 1

    def summary(kind: str, rows: list) -> dict:
        resolved = [f for f in rows if f.resolved_at is not None]
        took = [
            (f.resolved_at - f.reported_at).total_seconds()
            for f in resolved
            if f.reported_at is not None
        ]
        distances = [f.distance_km for f in rows if f.distance_km is not None]
        return {
            "type": kind,
            "reported": len(rows),
            "dispatched": sum(1 for f in rows if f.dispatched_at is not None),
            "resolved": len(resolved),
            "open": len(rows) - len(resolved),
            "mean_dispatch_km": sum(distances) / len(distances) if distances else None,
            "median_seconds_to_resolve": median(took) if took else None,
        }

    waiting, oldest_seconds = relay.backlog(db)
    return {
        "by_type": [summary(kind, rows) for kind, rows in sorted(by_type.items())],
        "per_hour": [{"hour": hour, **counts} for hour, counts in sorted(per_hour.items())],
        # How far behind the projection may be: events committed but not yet published.
        "events_waiting": waiting,
        "oldest_waiting_seconds": round(oldest_seconds, 3),
    }


@router.get("/incident-history", response_model=list[IncidentHistoryOut])
def get_incident_history(db: DbSession):
    return db.query(IncidentHistoryDB).order_by(IncidentHistoryDB.timestamp.desc()).limit(50).all()


@router.get("/analytics/prediction")
def predict_risk_zones(db: DbSession):
    incidents = db.query(IncidentDB).all()
    if len(incidents) < 5:
        return {"status": "insufficient_data", "message": "Need at least 5 incidents"}

    points = [(i.lat, i.lon) for i in incidents]
    k = min(5, len(points) // 5) + 1
    centers, clusters = _kmeans(points, k)

    zones = []
    for i, (center, cluster) in enumerate(zip(centers, clusters)):
        if not cluster:
            continue
        risk = len(cluster) / len(points)
        zones.append({
            "id": i,
            "lat": center[0],
            "lon": center[1],
            "risk_score": risk,
            "radius": 500 + risk * 2000,
            "label": "HIGH RISK ZONE" if risk > 0.3 else "MODERATE RISK ZONE",
        })

    zones.sort(key=lambda z: z["risk_score"], reverse=True)
    return {"status": "success", "zones": zones, "algorithm": "custom_kmeans_v1"}


def _kmeans(data: list[tuple], k: int, max_iter: int = 10):
    centroids = random.sample(data, k)
    for _ in range(max_iter):
        clusters: list[list] = [[] for _ in range(k)]
        for point in data:
            dists = [math.hypot(point[0] - c[0], point[1] - c[1]) for c in centroids]
            clusters[dists.index(min(dists))].append(point)
        new_centroids = []
        for i in range(k):
            if clusters[i]:
                new_centroids.append((
                    sum(p[0] for p in clusters[i]) / len(clusters[i]),
                    sum(p[1] for p in clusters[i]) / len(clusters[i]),
                ))
            else:
                new_centroids.append(centroids[i])
        if new_centroids == centroids:
            break
        centroids = new_centroids
    return centroids, clusters
