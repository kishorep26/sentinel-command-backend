"""Hammer a running API with concurrent reports and resolves, then check what must stay true.

    python -m loadtest.race --base http://127.0.0.1:8000 \
        --db postgresql+psycopg://user@localhost/sentinel --reports 300 --concurrency 32

It resets the database it is pointed at (never run it against one you care about), seeds two
units of each type, and then:

1. sends `--reports` situation reports at once (typed, so no LLM call is made),
2. resolves a share of them, each one twice at the same moment, while more reports arrive.

Then it reads the database and counts broken invariants:

- double_dispatch: a unit assigned to more than one open incident
- unit_mismatch: an open incident whose unit is not busy with that incident
- unassigned: an open incident with no unit
- wrong_response: a response that does not hold exactly the incident its request created
- response_drift: a unit whose response counter differs from the dispatches recorded for it
- success_drift: a unit credited with more or fewer completed missions than it completed
- duplicate_resolve: an incident with more than one "mission complete" record
- server_errors: any 5xx
- dropped_connections: a request the server never answered (status 0 in `status_codes`)

Exit status is 1 if any invariant is broken.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import statistics
import time
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import httpx
from sqlalchemy import create_engine, text

CENTER = (40.7831, -73.9712)
TYPES = ("fire", "medical", "police")
ICONS = {"fire": "🚒", "medical": "🚑", "police": "🚓"}


def reset(db_url: str, units_per_type: int) -> None:
    engine = create_engine(db_url)
    with engine.begin() as conn:

        def exists(table: str) -> bool:
            return bool(conn.execute(text("SELECT to_regclass(:t)"), {"t": table}).scalar())

        if exists("event_epoch"):
            # As the API's own reset does, and first: events still on their way describe
            # the data that is about to go, and must not be mistaken for the new data.
            conn.execute(text("UPDATE event_epoch SET epoch = epoch + 1"))
            conn.execute(
                text(
                    "INSERT INTO outbox (epoch, key, type, payload, created_at) "
                    "SELECT epoch, 'system', 'system.reset', '{}', :now FROM event_epoch"
                ),
                {"now": datetime.now(UTC).replace(tzinfo=None)},
            )
            conn.execute(text("SELECT pg_notify('sentinel_outbox', '')"))
        for table in ("incident_history", "incidents", "agents", "stats"):
            conn.execute(text(f"DELETE FROM {table}"))
        for table in ("dispatches", "hourly_quota", "sim_clock"):
            if exists(table):
                conn.execute(text(f"DELETE FROM {table}"))
        conn.execute(
            text(
                "INSERT INTO stats (total_incidents, active_incidents, resolved_incidents, "
                "average_response_time) VALUES (0, 0, 0, 0)"
            )
        )
        for kind in TYPES:
            for n in range(1, units_per_type + 1):
                conn.execute(
                    text(
                        "INSERT INTO agents (name, type, icon, status, lat, lon, fuel, stress, "
                        "role, response_time, efficiency, total_responses, successful_responses) "
                        "VALUES (:name, :type, :icon, 'available', :lat, :lon, 100, 0, "
                        "'standard', 0, 90, 0, 0)"
                    ),
                    {
                        "name": f"{kind.title()} Unit {n}",
                        "type": kind,
                        "icon": ICONS[kind],
                        "lat": CENTER[0] + 0.01 * n,
                        "lon": CENTER[1] - 0.01 * n,
                    },
                )
    engine.dispose()


def check(db_url: str) -> dict[str, int]:
    """Count rows that break each database invariant."""
    queries = {
        "double_dispatch": """
            SELECT count(*) FROM (
                SELECT assigned_agent_id FROM incidents
                WHERE status <> 'resolved' AND assigned_agent_id IS NOT NULL
                GROUP BY assigned_agent_id HAVING count(*) > 1
            ) t""",
        "unit_mismatch": """
            SELECT count(*) FROM incidents i JOIN agents a ON a.id = i.assigned_agent_id
            WHERE i.status <> 'resolved'
              AND (a.status <> 'busy' OR a.current_incident IS DISTINCT FROM i.id::text)""",
        "unassigned": """
            SELECT count(*) FROM incidents
            WHERE status <> 'resolved' AND assigned_agent_id IS NULL""",
        "response_drift": """
            SELECT count(*) FROM agents a
            WHERE a.total_responses <> (
                SELECT count(*) FROM incident_history h
                WHERE h.agent_id = a.id AND h.event_type = 'agent_dispatched')""",
        "success_drift": """
            SELECT count(*) FROM agents a
            WHERE a.successful_responses <> (
                SELECT count(DISTINCT h.incident_id) FROM incident_history h
                WHERE h.agent_id = a.id AND h.event_type = 'mission_complete')""",
        "duplicate_resolve": """
            SELECT count(*) FROM (
                SELECT incident_id FROM incident_history
                WHERE event_type = 'mission_complete'
                GROUP BY incident_id HAVING count(*) > 1
            ) t""",
    }
    engine = create_engine(db_url)
    with engine.connect() as conn:
        found = {name: int(conn.execute(text(sql)).scalar() or 0) for name, sql in queries.items()}
    engine.dispose()
    return found


def _percentiles(samples: list[float]) -> dict[str, float]:
    if not samples:
        return {}
    ordered = sorted(samples)

    def at(q: float) -> float:
        return round(ordered[min(len(ordered) - 1, int(q * len(ordered)))] * 1000, 1)

    return {
        "p50_ms": at(0.50),
        "p95_ms": at(0.95),
        "p99_ms": at(0.99),
        "max_ms": round(ordered[-1] * 1000, 1),
        "mean_ms": round(statistics.fmean(ordered) * 1000, 1),
    }


async def run(
    args: argparse.Namespace, answered: dict[int, datetime] | None = None
) -> dict[str, Any]:
    """Send the load and count what broke. `answered`, when given, is filled with the moment
    (UTC, as the server stores it) each report's response arrived, by incident id."""
    rng = random.Random(args.seed)
    headers = {"x-api-key": args.api_key}
    gate = asyncio.Semaphore(args.concurrency)
    statuses: Counter[int] = Counter()
    latencies: dict[str, list[float]] = {"report": [], "resolve": []}
    wrong_response = 0
    created: list[int] = []

    async with httpx.AsyncClient(
        base_url=args.base,
        headers=headers,
        timeout=60,
        limits=httpx.Limits(max_connections=args.concurrency),
    ) as client:

        async def report(n: int) -> None:
            nonlocal wrong_response
            token = f"race-{args.seed}-{n}"
            body = {
                "type": TYPES[n % len(TYPES)],
                "description": token,
                "location": {
                    "lat": CENTER[0] + rng.uniform(-0.03, 0.03),
                    "lon": CENTER[1] + rng.uniform(-0.03, 0.03),
                },
            }
            async with gate:
                started = time.perf_counter()
                try:
                    resp = await client.post("/incidents", json=body)
                except httpx.TransportError:
                    statuses[0] += 1
                    return
                finally:
                    latencies["report"].append(time.perf_counter() - started)
            statuses[resp.status_code] += 1
            if resp.status_code != 200:
                return
            rows = resp.json()
            if len(rows) != 1 or rows[0]["description"] != token:
                wrong_response += 1
            mine = [r["id"] for r in rows if r["description"] == token]
            created.extend(mine)
            if answered is not None:
                now = datetime.now(UTC).replace(tzinfo=None)
                answered.update(dict.fromkeys(mine, now))

        async def resolve(incident_id: int) -> None:
            async with gate:
                started = time.perf_counter()
                try:
                    resp = await client.put(f"/incidents/{incident_id}/resolve")
                except httpx.TransportError:
                    statuses[0] += 1
                    return
                finally:
                    latencies["resolve"].append(time.perf_counter() - started)
            statuses[resp.status_code] += 1

        first = args.reports * 2 // 3
        started = time.perf_counter()
        await asyncio.gather(*(report(n) for n in range(first)))
        to_resolve = rng.sample(created, int(len(created) * args.resolve_share))
        await asyncio.gather(
            *(report(n) for n in range(first, args.reports)),
            *(resolve(i) for i in to_resolve for _ in range(2)),
        )
        elapsed = time.perf_counter() - started

    broken = check(args.db)
    broken["wrong_response"] = wrong_response
    broken["server_errors"] = sum(n for code, n in statuses.items() if code >= 500)
    broken["dropped_connections"] = statuses[0]
    requests = sum(statuses.values())
    return {
        "reports": args.reports,
        "resolves_sent": 2 * len(to_resolve),
        "concurrency": args.concurrency,
        "seconds": round(elapsed, 2),
        "requests_per_second": round(requests / elapsed, 1),
        "status_codes": dict(sorted(statuses.items())),
        "latency": {name: _percentiles(v) for name, v in latencies.items()},
        "broken": broken,
        "broken_total": sum(broken.values()),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--db", required=True, help="SQLAlchemy URL of the API's database")
    parser.add_argument("--api-key", default="sentinel-dev-key")
    parser.add_argument("--reports", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--resolve-share", type=float, default=0.5)
    parser.add_argument("--units-per-type", type=int, default=2)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", default=None, help="also write the result JSON here")
    args = parser.parse_args()

    reset(args.db, args.units_per_type)
    result = asyncio.run(run(args))
    print(json.dumps(result, indent=2))
    if args.out:
        with open(args.out, "w") as fh:
            json.dump(result, fh, indent=2)
            fh.write("\n")
    return 1 if result["broken_total"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
