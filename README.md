# Sentinel Command Backend

[![CI](https://github.com/kishorep26/sentinel-command-backend/actions/workflows/ci.yml/badge.svg)](https://github.com/kishorep26/sentinel-command-backend/actions/workflows/ci.yml)

The API behind [Sentinel Command](https://sentinel-command.vercel.app), an emergency-dispatch
simulation: someone reports a situation in plain words, the backend works out what kind of
help it needs, sends the best available unit, and keeps a simulated city of fire, medical and
police units moving.

**Live:** app <https://sentinel-command.vercel.app> · API docs
<https://smart-city-backend-lime.vercel.app/docs> ·
frontend repo [sentinel-command-frontend](https://github.com/kishorep26/sentinel-command-frontend)

> The city, its units and their movement are **simulated**. Nothing here dispatches real
> responders. The classification, dispatch logic, persistence, auth, rate limits and tests
> are real.

## What it does

- **Classifies a situation report into incidents.** `POST /incidents` with free text and a
  location. An LLM on Groq (model set by `GROQ_MODEL`, default `openai/gpt-oss-20b`) splits a
  complex report into separate incidents: "fire with casualties and looting" becomes a fire,
  a medical and a police incident. Without a Groq key, or when the call fails, a keyword
  classifier does the same job, so the API never depends on the LLM being up.
- **Dispatches a unit for each incident.** It picks from the free units of the right type and
  ranks them by great-circle distance, with a penalty for crew stress and low fuel. If no unit
  of that type is free, it activates a reserve unit near the incident. Every decision is
  written to the incident history with its reason (`OPTIMAL`, `STRESSED_ASSIGNMENT`,
  `RESERVE_ACTIVATION`). Two reports arriving at the same moment never get the same unit:
  see [Correct when requests arrive together](#correct-when-requests-arrive-together).
- **Runs the simulation.** Each tick moves patrolling units, drains fuel, builds or relieves
  stress, sends low-fuel units to refuel, retires idle reserves, and resolves incidents left
  open for more than two hours.
- **Training mode.** Three seeded, timed scenarios ("First Responder Basics", "Urban Crisis",
  "Mass Casualty Event"). A trainee dispatches against the clock and is scored per event: 100
  points for the right unit type, plus 25 for answering in under 8 seconds. Instructors can
  add scenarios and see every trainee's sessions.
- **Analytics.** Live counts and mean dispatch distance, the dispatch history, and risk zones
  from k-means clustering of past incident locations.
- **Address search.** `/search-address` proxies OpenStreetMap's Nominatim, rate limited.

## Two ways to run it

| | Long-running (Uvicorn, Render) | Serverless (Vercel) |
|---|---|---|
| Simulation | background loop, one tick every 30 s | advances on incoming requests, at most once every 4 s across all instances; there is no background process |
| Live updates | pushed over a WebSocket at `/ws/updates` after every tick | the socket is refused (HTTP 403) and clients poll over HTTP |
| Entry point | `uvicorn app.main:app` (`render.yaml`) | `index.py` |

The WebSocket is refused on serverless on purpose. Vercel accepts WebSocket upgrades, but an
instance with no background loop would never write to the socket, and a client that trusted
the open connection would wait forever. That happened: the public dashboard sat empty until
the socket was refused here and the frontend was changed to load over HTTP first.

## Correct when requests arrive together

A dispatcher is only useful if two calls at the same moment never get the same engine. The
first version of this API was written and tested one request at a time.
[`loadtest/race.py`](loadtest/race.py) sends reports and resolves concurrently, then reads
the database and counts the things that must never happen. Against PostgreSQL 18:

| Counted after each run | Before, 1 process: 300 reports, 32 at a time (3 runs) | Before, 4 processes: 3,000 reports, 64 at a time (2 runs) | Now, same two tests (3 runs each) |
|---|---|---|---|
| Units sent to two open incidents at once | 3 to 6 | 6 to 7 | 0 |
| Open incidents whose unit was not working on them | 10 to 14 | 11 to 24 | 0 |
| Responses holding another caller's incident | 182 to 186 of 300 | 361 to 372 of 3,000 | 0 |
| Requests answered with HTTP 500 | 13 to 18 of about 320 | 1,134 to 1,167 of about 4,100 | 0 of 500 and 0 of 5,000 |
| Incidents marked "mission complete" more than once | 0 to 1 | 7 to 17 | 0 |
| Units whose response count disagreed with the dispatch log | 3 to 6 | 6 to 7 | 0 |

One result file per column is in [`loadtest/results/`](loadtest/results). Throughput did not
pay for it: about 245 to 260 requests a second before and 270 to 295 now on one process (p99
about 0.4 to 0.5 s both times), and 150 to 165 before and 160 to 175 now on four processes
(p99 about 1.7 to 2.1 s both times). These come from an 8 GB laptop that was busy with other
work, so they show that the fix was not paid for in speed, not what the service can do.

What makes it hold:

- **A unit is claimed, not read and then written.** Dispatch ranks the free units, then
  takes the best one with `SELECT ... FOR UPDATE SKIP LOCKED` and marks it busy in the same
  transaction. A claim never waits: a dispatcher that loses moves to the next unit in its
  ranking, looks again up to three times, and only then activates a reserve.
- **The database enforces the rule as well.** A partial unique index allows one open
  incident per unit, and the dispatch log allows one row per incident, so a bug in the code
  becomes a rejected write instead of two engines on one fire. Older databases get the index
  at startup or from `alembic upgrade head`; a unit that was already double-booked keeps the
  incident it is working on and its other incidents go back to unassigned.
- **Resolving is compare-and-set.** `UPDATE incidents SET status = 'resolved' WHERE id = ? AND
  status <> 'resolved'`; only the request whose update changed a row releases the unit and
  credits the mission. Counters are incremented in SQL, not read into Python and written back.
- **The hourly cap is one conditional `UPDATE`** on the current hour's row, so 24 requests
  arriving together with 10 slots left get exactly 10.
- **One process runs each simulation tick.** A clock row is advanced with compare-and-set, so
  four workers, or any number of serverless instances, do one tick per interval between them.
- **Each response holds exactly the incidents that request created.** The old code answered
  with "the newest incidents in the table", which under load were usually someone else's.
- **Reserve units are named after their row id.** The old random three-digit names collided
  on the unique name index; that was every HTTP 500 in the table.

Three more bugs the load test found on the way, the first of them in my own first fix:

1. **A deadlock.** The first claim was a guarded `UPDATE ... WHERE status = 'available'`.
   PostgreSQL keeps the row lock of an `UPDATE` whose condition fails when it re-checks the
   row, so a dispatcher that lost a claim still held that unit while it reached for the next,
   and the simulation tick, locking every unit in id order, met it coming the other way.
   The `SKIP LOCKED` claim cannot wait on a lock, so it cannot be part of a cycle.
2. **A 30-second stall.** The background tick ran blocking database calls on the asyncio
   event loop. Under load it waited for a pooled connection that only the event loop could
   give back: every request froze until the pool timed out, 25 requests failed and one
   connection was dropped, in one of three runs. The tick now runs in a worker thread.
3. **A startup race.** Four processes starting together each ran `CREATE TABLE`; the losers
   failed with a unique violation in the system catalog and came up without having checked
   the schema. Startup now runs in one transaction behind `pg_advisory_xact_lock`.

To reproduce:

```bash
# 24 threads, each with its own connection, released at the same instant
SENTINEL_TEST_DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost:5432/sentinel_test \
  pytest tests/test_postgres_races.py

# the load test, against a running API; it wipes the database it is pointed at
python -m loadtest.race --base http://127.0.0.1:8000 \
  --db postgresql+psycopg://postgres:postgres@localhost:5432/sentinel_test --reports 600
```

CI does both on every push, against PostgreSQL 18 and four API processes with a one-second
tick, and fails if any count above is not zero.

Limits: the load test sends typed reports, so the LLM call is not part of it; it has not been
run against the hosted demo, because it wipes the database; and the per-IP rate limits below
are still per process.

## Protecting a public demo

- Per-IP sliding-window rate limits: 6 reports a minute and 30 an hour, 30 other changes a
  minute, 3 resets a minute, 20 address searches a minute. They are kept in memory per
  process, so on serverless they are a first line of defence, not a guarantee.
- The backstop is a global cap of 40 new incidents an hour, counted in the database, because
  each free-text report calls the LLM. A slot is taken with one conditional `UPDATE`, so
  requests arriving together cannot overshoot it.
- `POST /reset` and training sessions need a signed-in user: Clerk JWTs are verified against
  the Clerk JWKS endpoint, and instructor routes check the user's role.
- Write routes also expect the shared `X-API-Key` the frontend sends. The browser can read
  that key, so it only keeps casual scripts out; the rate limits are the real protection.

## Stack

- Python 3.14, FastAPI on Starlette, Uvicorn (WebSockets enabled)
- SQLAlchemy 2 ORM, Alembic migrations, PostgreSQL through psycopg 3 (SQLite in tests)
- Pydantic 2 and pydantic-settings
- Groq for classification, with the keyword fallback
- PyJWT for Clerk tokens, loguru for logs
- pytest (warnings are errors), ruff, pip-audit, a migration check and the concurrency gate
  in CI

## Run it locally

```bash
python3.14 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env          # set DATABASE_URL (PostgreSQL, or sqlite:///dev.db)
alembic upgrade head          # tables and seed data are also created on startup
uvicorn app.main:app --reload
```

API docs are then at <http://localhost:8000/docs>. `GROQ_API_KEY` is optional: without it,
reports are classified by keywords.

```bash
ruff check app/ tests/ migrations/ loadtest/ index.py
pytest                        # 52 tests on in-memory SQLite, no network; 5 race tests need PostgreSQL
```

## Layout

```
app/main.py            app factory, startup seeding, background simulation loop
app/routers/           incidents, agents (+ WebSocket), analytics, geocoding, training, admin
app/services/          ai.py (classification), dispatch.py (ranking, claiming, resolving),
                       quota.py (hourly cap), simulation.py (tick)
app/core/              settings, database, Clerk auth, rate limits, serverless runtime
app/websocket/         connection manager that pushes state to connected clients
migrations/            Alembic
loadtest/              race.py (concurrent load test and invariant check), results/
tests/                 test_postgres_races.py runs real races; the rest run on SQLite
index.py, vercel.json  Vercel entry point
render.yaml            long-running deployment
```

The Python version for both deployments is read from `.python-version`.
