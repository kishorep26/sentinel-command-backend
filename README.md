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
  from k-means clustering of past incident locations. With the event pipeline on,
  `/analytics/operations` adds reported, dispatched and resolved counts per type and per
  hour, and the median time to resolve.
- **Address search.** `/search-address` proxies OpenStreetMap's Nominatim, rate limited.

## Two ways to run it

| | Long-running (Uvicorn, Render) | Serverless (Vercel) |
|---|---|---|
| Simulation | background loop, one tick every 30 s | advances on incoming requests, at most once every 4 s across all instances; there is no background process |
| Live updates | pushed over a WebSocket at `/ws/updates` after every tick, and within tens of milliseconds of a change when the [event pipeline](#events-that-survive-a-crash) is on | the socket is refused (HTTP 403) and clients poll over HTTP |
| Entry point | `uvicorn app.main:app` (`render.yaml`) | `index.py` |
| Event pipeline, metrics, traces | optional: `docker compose up` runs them | not available |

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

## Events that survive a crash

Every dispatch decision is also published as an event, for two readers: a projection that
answers what the request tables cannot (when each incident was dispatched and resolved, and
how long each type takes), and the live feed behind the dashboard. Publishing is the easy
part. The work is in never losing an event, and never inventing one, when a process dies at
the wrong moment.

```
 request ──► PostgreSQL          one transaction writes the change and its event (outbox)
                 │  NOTIFY when it commits
                 ▼
               relay              publishes a batch, marks it only after the broker's ack
                 ▼
    Kafka  sentinel.incidents     3 partitions, keyed by incident id; bad events go to .dlq
          │               │
          ▼               ▼
      projector      every API process (no group, reads from the end) ──► WebSocket push
          ▼
   incident_facts ──► GET /analytics/operations
```

It is off by default (`EVENTS_ENABLED=false`), and the hosted demo runs without it:
serverless has nowhere to run a relay or a consumer. `docker compose up --build` runs all
of it.

What is promised, and what makes it true:

- **A change and its event are one write.** The event row is inserted by the transaction
  that makes the change (a transactional outbox), so neither exists without the other,
  whatever crashes.
- **Every event reaches the topic at least once.** The relay keeps a batch locked
  (`FOR UPDATE SKIP LOCKED`) until the broker has acknowledged all of it, and marks it
  published only then. A relay that dies in between publishes the batch again: the topic can
  hold an event twice, never zero times.
- **Every event reaches the projection at least once.** The projector commits its Kafka
  offsets only after its database transaction has committed.
- **Twice, or out of order, gives the same projection.** Each event type sets only its own
  columns with `INSERT ... ON CONFLICT DO UPDATE`, and an incident has at most one event of
  each type. So nothing upstream has to promise exactly-once delivery or ordering.
- **A reset cannot leak old events into new data.** `POST /reset` deletes everything while
  events about the old data may still be on their way. Every write first takes a shared lock
  on an epoch row; a reset takes it exclusively and increments it. Events and projected rows
  carry their epoch, and readers look only at the current one.
- **A bad event does not stop the stream.** An event that can never be applied (unreadable,
  an unknown type, refused by the database) goes to `sentinel.incidents.dlq` with the reason
  and the offset it came from, and the projector carries on. An unreachable database or
  broker is a different case: the projector seeks back and retries until it returns.
- **Nothing polls.** The commit of a transaction that wrote events sends a PostgreSQL
  `NOTIFY`. The relay sleeps on `LISTEN`, with a one-second timer as a fallback.

### Measured

[`loadtest/pipeline.py`](loadtest/pipeline.py) loads the API and, while it does, kills the
relay and the projector with `SIGKILL` and puts messages on the topic that can never be
applied. Afterwards it reads the topic and the database and counts. Against PostgreSQL 18
and one Kafka 4.4 broker:

| | 600 reports, 32 at a time, a kill about every second (3 runs) | 3,000 reports, 64 at a time, 4 API processes, a kill about every 2 s |
|---|---|---|
| Processes killed during the load | 4 in each run | 17 (relay 13, projector 4) |
| Requests answered with HTTP 200 | 1,000 of 1,000 | 5,000 of 5,000 |
| Events written to the outbox | 1,401 | 7,001 |
| Events that never reached the topic | 0 | 0 |
| Events in the topic twice | 0 | 2 |
| Incidents where the projection disagrees with the tables | 0 | 0 |
| The same, after deleting the projection and replaying the topic | 0 | 0 |
| Poison messages set aside in the dead-letter topic | 12 of 12 | 20 of 20 |
| Longest wait for a report to reach the projection | 1.5 to 3.1 s | 1.6 s |

The waits in the last row are a killed Python process starting again. With nothing being
killed:

- **Under load** (600 reports, 32 at a time, about 190 requests a second on two API
  processes, 3 runs): 83% to 90% of reports were already in the projection when the caller
  received its HTTP response, and the slowest of the rest waited 13 to 79 ms. Measured from
  the moment the event is written, which is inside the request's transaction: p50 16 to
  27 ms, p99 85 to 126 ms.
- **One request at a time** (60 reports): in the projection 7 ms after the response at the
  median, 16 ms at worst.
- **Live updates** (30 reports, a WebSocket client on one of 3 API processes, 2 runs): the
  client had the new incident 20 to 24 ms after the report was sent at the median, p95 31 to
  112 ms. Before, a client learned of a change at its process's next simulation tick: up to
  30 seconds at the default setting.
- **Two relays and two projectors** (6 runs, 5 with kills, the largest 5,000 requests with
  21 kills): the same zeros. Two relays do deliver events out of order (1 to 3 events
  arrived behind a later event for the same incident in 3 of the runs) and the projection
  was the same. In the run where only relays were killed the longest wait was 0.15 s,
  because the other relay keeps publishing. A killed projector's partitions wait for it to
  come back: up to 2.5 s.
- **Broker restart.** Restarting the broker by hand in the middle of 5,000 requests (about
  2 seconds down): every request was answered with 200, because requests never talk to the
  broker; the events waited in the outbox; 7,001 were written and 7,001 are in the topic,
  none twice. Longest wait 1.9 s.

Result files are in [`loadtest/results/`](loadtest/results). Same laptop as above, with
everything on it, so read the latencies as "tens of milliseconds", not as a benchmark.

What building and testing it found:

1. **A deadlock between a reset and the simulation tick**, in 1 of 12 runs of the new reset
   test. The reset deleted all units in whatever order the table gave them while the tick
   locked them in id order. The reset now locks them in id order first; 60 runs since, none.
2. **A lone event waited up to a second.** The projector asked for 200 messages with a
   one-second timeout, and the Kafka client waits that long for the batch to fill. It now
   waits for the first message and takes whatever else has already arrived.
3. **The first events after a relay start waited about 320 ms** while the producer made its
   first connection. It now connects before it takes a batch.
4. **A database that was recreated under a topic that was kept.** Events are told apart by
   epoch and id, and both start again in a new database, so the old events in the topic
   looked like the new database's: 22 incidents that never existed after a replay. This one
   is a limit, not a fix (below); the load test now refuses to start when it sees it.
5. **Does the epoch lock matter?** Without it the reset test fails 12 times of 12.

Limits: the hosted demo does not run the pipeline. One broker with replication factor 1,
so losing the broker's disk is untested, and the broker restart was done by hand, not in
CI. The projection lives in the same PostgreSQL as the tables it is checked against. A
database that is recreated or restored needs a new topic. Incidents written while events
were off have no events. Replaying from the beginning needs the topic's retention set to
forever; Kafka's default is 7 days.

```bash
# Needs PostgreSQL, Kafka and the API started with EVENTS_ENABLED=true and rate limits off
# (the settings CI uses are in .github/workflows/ci.yml). It starts and kills its own relay
# and projector, and wipes the database it is pointed at.
docker compose up -d postgres kafka          # 127.0.0.1:5433 and 127.0.0.1:9092
python -m loadtest.pipeline --base http://127.0.0.1:8000 \
  --db postgresql+psycopg://sentinel:sentinel@127.0.0.1:5433/sentinel \
  --bootstrap 127.0.0.1:9092 --reports 600 --kill-every 1 --poison 12
python -m loadtest.pipeline ... --live 30     # live-update wait instead
```

CI runs both on every push against PostgreSQL 18 and Kafka 4.4, and fails if an event is
lost, the projection differs, a poison message is not set aside, or a live update is
missed.

## Seeing what it is doing

- **Metrics.** `GET /metrics` in Prometheus format: requests and durations by method, route
  template and status; dispatches by reason and claims lost to another dispatcher; ticks run
  or skipped; database connections in use against the pool's capacity; WebSocket clients;
  events written. The relay and the projector export their own on ports 9101 and 9102, each
  from a registry of its own: events published, the outbox backlog and the age of its oldest
  event, lag per partition, events applied or dead-lettered, and the delay from event to
  projection. With several Uvicorn workers, `PROMETHEUS_MULTIPROC_DIR` lets whichever worker
  is scraped answer for all of them (checked with 3 workers and 500 requests: every scrape
  gave the same totals).
- **Alerts.** Nine rules in [`ops/alerts.yml`](ops/alerts.yml), each for a failure this
  system has shown or for one hop of the pipeline stopping: the 99.9% error budget burning
  14.4 times too fast over both five minutes and an hour, the slowest 1% of requests taking
  over two seconds, more than 80% of the connection pool in use (the 30-second stall above
  began as an exhausted pool), no simulation tick for five minutes, the relay or the
  projector down, the oldest unpublished event older than 30 seconds, projector lag over
  1,000, and any dead letter. Four of them were made to fire in the Compose stack: with the
  broker stopped for two minutes the API went on answering in about 10 ms, the stuck-events
  alert fired, and the 10 events that had waited were projected once the broker was back;
  stopping the relay and the projector fired theirs; one malformed message fired the
  dead-letter alert. On the healthy stack none is active.
- **Traces.** OpenTelemetry, off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set; the SDK and
  exporter are imported only then, so the serverless demo does not install them (checked
  with a clean install of `requirements.txt`). The trace context is stored in the outbox row
  and travels inside the event, so one trace runs through three processes:
  `POST /incidents` → `dispatch` → `relay.publish` → `projector.apply`. In Jaeger one
  report is a single trace of 28 spans from the three services, SQL statements included.
- **Dashboard.** A Grafana dashboard is provisioned from [`ops/grafana/`](ops/grafana):
  12 panels, and every query behind them returns data on the running stack.

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile observability up --build
# Prometheus http://localhost:9090 · Grafana http://localhost:3001 · Jaeger http://localhost:16686
```

The unit tests passed and the first run in containers still found three things:

1. **Turning tracing on stopped the API and the projector at startup.** The SQLAlchemy
   instrumentation imports SQLAlchemy's asyncio module, which needs `greenlet`, and
   SQLAlchemy 2.1 no longer installs it. No test ran the real instrumentation. One does
   now, and CI turns tracing on inside the image.
2. **An alert fired on a healthy system.** The relay and the projector import the API's
   modules, so they also served the API's metrics, all at zero, and "no simulation tick for
   five minutes" fired for both. Each now serves a registry of its own.
3. **The stuck-events alert could not fire during a broker outage.** The backlog was
   reported only after a batch that worked, so it read zero for exactly as long as the
   broker was down. It is now reported after a failed batch as well.

Limits: the alert thresholds are reasoned from the failures above, not tuned on real
traffic, and nothing routes them anywhere (there is no Alertmanager). The other five rules
have not been made to fire.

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
- Optional event pipeline: Kafka 4 through confluent-kafka (librdkafka), a transactional
  outbox and PostgreSQL `LISTEN/NOTIFY`
- Prometheus client, OpenTelemetry (OTLP), Grafana and Jaeger through Docker Compose
- pytest (warnings are errors), ruff, pip-audit, a migration check, the concurrency gate,
  the pipeline crash test and an image build in CI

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

Or everything at once, with PostgreSQL, Kafka, two API workers, the relay and the projector:

```bash
docker compose up --build     # API on http://localhost:8000
```

```bash
ruff check app/ tests/ migrations/ loadtest/ index.py
pytest                        # 84 tests on in-memory SQLite, no network; 8 race tests need PostgreSQL
```

## Layout

```
app/main.py            app factory, startup seeding, background simulation loop, live feed
app/routers/           incidents, agents (+ WebSocket), analytics, geocoding, training, admin
app/services/          ai.py (classification), dispatch.py (ranking, claiming, resolving),
                       quota.py (hourly cap), simulation.py (tick)
app/events/            outbox.py (events and epochs), relay.py, consumer.py and projector.py
                       (the projection and its check), live.py (per-process feed), topics.py
app/core/              settings, database, Clerk auth, rate limits, serverless runtime,
                       metrics.py, telemetry.py
app/websocket/         connection manager that pushes state to connected clients
migrations/            Alembic
loadtest/              race.py (concurrent load and invariant check), pipeline.py (the same
                       load while the relay and projector are killed), results/
ops/                   Prometheus config and alert rules, Grafana dashboard
tests/                 test_postgres_races.py runs real races; the rest run on SQLite
Dockerfile, docker-compose.yml   the long-running system on one machine
index.py, vercel.json  Vercel entry point
render.yaml            long-running deployment
```

The Python version for both deployments is read from `.python-version`.
