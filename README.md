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
  `RESERVE_ACTIVATION`).
- **Runs the simulation.** Each tick moves patrolling units, drains fuel, builds or relieves
  stress, sends low-fuel units to refuel, retires idle reserves, and resolves incidents left
  open for more than two hours.
- **Training mode.** Three seeded, timed scenarios ("First Responder Basics", "Urban Crisis",
  "Mass Casualty Event"). A trainee dispatches against the clock and is scored per event: 100
  points for the right unit type, plus 25 for answering in under 8 seconds. Instructors can
  add scenarios and see every trainee's sessions.
- **Analytics.** Live counts and average response time, the dispatch history, and risk zones
  from k-means clustering of past incident locations.
- **Address search.** `/search-address` proxies OpenStreetMap's Nominatim, rate limited.

## Two ways to run it

| | Long-running (Uvicorn, Render) | Serverless (Vercel) |
|---|---|---|
| Simulation | background loop, one tick every 30 s | advances on incoming requests; there is no background process |
| Live updates | pushed over a WebSocket at `/ws/updates` after every tick | the socket is refused (HTTP 403) and clients poll over HTTP |
| Entry point | `uvicorn app.main:app` (`render.yaml`) | `index.py` |

The WebSocket is refused on serverless on purpose. Vercel accepts WebSocket upgrades, but an
instance with no background loop would never write to the socket, and a client that trusted
the open connection would wait forever. That happened: the public dashboard sat empty until
the socket was refused here and the frontend was changed to load over HTTP first.

## Protecting a public demo

- Per-IP sliding-window rate limits: 6 reports a minute and 30 an hour, 30 other changes a
  minute, 3 resets a minute, 20 address searches a minute. They are kept in memory per
  process, so on serverless they are a first line of defence, not a guarantee.
- The backstop is a global cap of 40 new incidents an hour, counted in the database, because
  each free-text report calls the LLM.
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
- pytest (warnings are errors), ruff, and pip-audit in CI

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
ruff check app/ tests/ migrations/ index.py
pytest                        # 40 tests, in-memory SQLite, no network
```

## Layout

```
app/main.py            app factory, startup seeding, background simulation loop
app/routers/           incidents, agents (+ WebSocket), analytics, geocoding, training, admin
app/services/          ai.py (classification), dispatch.py (unit choice), simulation.py (tick)
app/core/              settings, database, Clerk auth, rate limits, serverless runtime
app/websocket/         connection manager that pushes state to connected clients
migrations/            Alembic
index.py, vercel.json  Vercel entry point
render.yaml            long-running deployment
```

The Python version for both deployments is read from `.python-version`.
