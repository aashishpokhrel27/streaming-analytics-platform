# Streaming Analytics Platform

A real-time streaming analytics platform: events flow in through Kafka, get
processed by a FastAPI backend, land in Postgres, and show up on a React
dashboard. Everything runs locally in Docker with free, open-source software
only. No paid services, no cloud accounts needed.

## Architecture

```text
                    +------------------+
                    |  Event producers |
                    |  (API clients,   |
                    |   future sources)|
                    +--------+---------+
                             | POST /events
                             v
                    +------------------+        +------------------+
                    |  FastAPI backend | -------> |  Kafka (KRaft)   |
                    |  :8000           | publish  |  topic: events   |
                    +--------+---------+          +--------+---------+
                             |                             | consume
                             |                             v
                    +--------v---------+          +------------------+
                    |  Postgres 16     | <------- |  Consumer worker |
                    |  events table    |  store   |  (same backend   |
                    +--------+---------+          |   image)         |
                             |                     +------------------+
                             | SQL                       |
                             v                           | export job
                    +------------------+                 | (one-shot)
                    |  React dashboard |                 v
                    |  :5173           |          +------------------+
                    +------------------+          |  Apache Iceberg  |
                                            |  analytics.events|
                                            |  (local warehouse,|
                                            |   Parquet files) |
                                            +------------------+
```

Flow: a client POSTs an event to the backend, the backend publishes it to
the `events` Kafka topic, the consumer worker reads it back and stores it in
the `events` table in Postgres, and the dashboard polls the query API and
shows the newest events in a live table that refreshes every 5 seconds.
Stored events can be archived to an Apache Iceberg table with the
one-shot export job (see [Apache Iceberg sink](#apache-iceberg-sink)),
so the event history is queryable as a partitioned Parquet lake table
as well as in Postgres. A Flink job reads the same topic in its own
consumer group and writes per-minute per-type counts into Postgres (see
[Apache Flink stream processing](#apache-flink-stream-processing)),
served by `GET /stats/flink`. Once a day at 02:00 UTC, a Dagster job
rolls the stored events up into per-day per-type counts and archives
them to Iceberg (see [Dagster orchestration](#dagster-orchestration)),
served by `GET /stats/daily`.

## Tech stack

| Layer    | Tech                                        |
| -------- | ------------------------------------------- |
| Ingestion| Apache Kafka 3.8 (KRaft mode, no Zookeeper) |
| Stream processing | Apache Flink 1.20 (PyFlink DataStream API, Kafka source, JDBC sink) |
| Orchestration | Dagster 1.13 (assets, jobs, schedules) |
| Backend  | Python 3.12, FastAPI, SQLAlchemy, kafka-python |
| Storage  | Postgres 16, Apache Iceberg 0.12 (PyIceberg, local filesystem warehouse) |
| Frontend | React 18, Vite 5, TypeScript                |
| Runtime  | Docker + Docker Compose                     |
| CI       | GitHub Actions (ruff, pytest, coverage, npm build, Compose validation) |

## How to run locally

Prerequisites: Docker and Docker Compose (v2).

```bash
# From the repo root, start the whole stack
docker compose up -d --build

# Check the backend is up
curl http://localhost:8000/health

# Send a test event
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{"event_type": "page_view", "source": "web", "payload": {"page": "/pricing"}}'

# Stop everything (add -v to wipe the data volumes too)
docker compose down
```

For the guided version — start the stack, wait for the backend, seed demo
data, and print the URLs — run the demo script instead (see
[Demo script](#demo-script)):

```bash
./scripts/demo.sh up
```

| Service  | URL                       |
| -------- | ------------------------- |
| Frontend | http://localhost:5173     |
| Backend  | http://localhost:8000     |
| Backend docs (Swagger) | http://localhost:8000/docs |
| Metrics (Prometheus) | http://localhost:8000/metrics |
| Flink UI | http://localhost:8081     |
| Dagster UI | http://localhost:3000   |
| Kafka    | localhost:9092 (host) / kafka:9092 (inside Compose) |
| Postgres | localhost:5432           |

### Run the backend without Docker

```bash
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp ../.env.example .env   # adjust DATABASE_URL / KAFKA_BOOTSTRAP_SERVERS
uvicorn app.main:app --reload
```

### Run the frontend without Docker

```bash
cd frontend
npm install
npm run dev   # serves on http://localhost:5173
```

### Run the tests

```bash
cd backend
pytest
ruff check app tests
cd ../frontend
npm test
npm run build
```

Coverage is reported on every CI run (term-missing in the log, plus a
`backend-coverage` artifact with `coverage.xml`); run it locally with:

```bash
cd backend
pytest --cov=app --cov-report=term-missing --cov-report=xml
```

The integration tests (`backend/tests/test_integration.py`) boot real
Postgres and Kafka containers, so they need a Docker daemon and skip
cleanly without one. Run only them, or skip them:

```bash
pytest tests/test_integration.py   # just the end-to-end tests
pytest tests -m "not integration"  # everything except them
```

## API

| Method     | Path      | Description                              |
| ---------- | --------- | ---------------------------------------- |
| `GET`      | `/health` | Service status (no auth, no dependencies)|
| `POST`     | `/events` | Publish an event to the `events` topic; payload validated against its event schema, returns `202` |
| `GET`      | `/events` | List stored events, newest first, with filters and pagination |
| `GET`      | `/schemas` | List registered event schemas with their versions and JSON Schema |
| `GET`      | `/schemas/{event_type}` | Schema versions for one event type |
| `GET`      | `/stats/by-type` | Count stored events grouped by event type, most common first |
| `GET`      | `/stats/throughput` | Events per time bucket over a recent window |
| `GET`      | `/stats/flink` | Per-type event counts per 1-minute window, computed by the Flink job |
| `GET`      | `/stats/daily` | Per-day per-type event counts, computed by the Dagster job |
| `GET`      | `/metrics` | Prometheus metrics: request counts and durations, pipeline counters, process stats |
| `GET`      | `/docs`   | Interactive Swagger UI                   |

Query an event feed:

```bash
# All events, newest first
curl http://localhost:8000/events

# Only page views from the web, in a time window, second page of 10
curl "http://localhost:8000/events?event_type=page_view&source=web&start=2026-12-17T00:00:00Z&end=2026-12-17T23:59:59Z&limit=10&offset=10"
```

`GET /events` accepts `event_type`, `source`, `start` and `end` (ISO 8601)
filters plus `limit` (1-100, default 50) and `offset` (default 0), and
returns `{"events": [...], "total": N, "limit": 50, "offset": 0}`.

`GET /stats/by-type` accepts optional `source`, `start`, and `end` filters
and returns `{"total": N, "by_type": [{"event_type": "page_view", "count": 3}]}`,
sorted most common first.

`GET /stats/throughput` takes `window_minutes` (1-1440, default 60),
`bucket_seconds` (one of 60, 300, 900, 3600; default 60), and an optional
`source` filter. It returns the window and one bucket per interval, oldest
first, with empty buckets included as `count: 0` so a chart draws a
continuous series. Buckets are aligned to clock boundaries, and the counts
are computed in SQL with `GROUP BY`.

Event payload shape:

```json
{
  "event_type": "page_view",
  "source": "web",
  "schema_version": 1,
  "payload": {"page": "/pricing"}
}
```

`schema_version` is optional and defaults to 1. The payload is validated
against the registered schema for its event type and version before
anything is published (see [Event schemas](#event-schemas) below); a
payload that does not match is rejected with `422` and a per-field error
list, and an unregistered version of a known type is rejected with `422`
naming the available versions. The consumer re-validates each message it
reads from the topic, so a producer writing straight to Kafka cannot
store a bad payload either. A message that cannot be stored is retried
when the failure looks transient, and otherwise sent to the dead-letter
topic (see [Error handling](#error-handling)); nothing is dropped
silently. Each stored event keeps its `schema_version`,
and `GET /events` returns it, so the dashboard can show which schema a
payload follows.

## Event schemas

Registered event types and their payload schemas (all version 1 for now):

| Event type | Required fields | Optional fields |
| ---------- | --------------- | --------------- |
| `page_view` | `page` (string) | `referrer`, `user_id` |
| `click` | `element` (string) | `page`, `user_id` |
| `purchase` | `order_id` (string), `amount` (number, >= 0) | `currency` (3-letter code, default `USD`), `items` (integer, >= 1) |
| `signup` | `user_id` (string) | `plan`, `referral_code` |

Rules:

- Unknown fields are rejected, so a typo in a field name fails loudly
  instead of silently storing a payload the dashboard misreads.
- Defaults are filled in during validation: a `purchase` without
  `currency` is stored with `"currency": "USD"`.
- Event types with no registered schema are accepted as-is, so a new
  producer is not blocked while its schema is being added. To register
  one, add its payload model to `SCHEMA_REGISTRY` in
  `backend/app/schemas.py`; a new version is a new model class, so old
  payloads keep validating against the version they were sent with.
- `GET /schemas` lists every registered type with its versions and JSON
  Schema, so clients can discover the contract without reading the code:

```bash
curl http://localhost:8000/schemas/page_view
```

## Live dashboard feed

The dashboard polls `GET /events` every 5 seconds and renders the newest
events in a table (received time, event type, source, payload). The feed has
text filters for event type and source, 10 events per page with Previous /
Next pagination, an auto-refresh checkbox to pause polling, a manual
Refresh button, and loading, empty, and error states. The API client lives
in `frontend/src/api.ts`; the feed component in
`frontend/src/components/EventFeed.tsx`, covered by Vitest + Testing
Library tests (`npm test` in `frontend/`).

## Aggregations and charts

The dashboard has an Aggregations section with two charts, both fed by
endpoints that aggregate in SQL (`GROUP BY`) so the database does the
counting:

- **Events by type**: a horizontal bar chart of `GET /stats/by-type`, with
  counts and the overall total.
- **Throughput**: a bar chart of `GET /stats/throughput` over a selectable
  window (last 15 minutes, last hour, last 6 hours). Bucket size adapts to
  the window (60s, 60s, 300s); empty buckets show as zero-height bars.

Both charts are plain SVG (no charting dependency), poll every 5 seconds
with an auto-refresh checkbox to pause, and have a manual Refresh button.
The components live in `frontend/src/components/StatsPanel.tsx`,
`ByTypeChart.tsx`, and `ThroughputChart.tsx`, covered by Vitest + Testing
Library tests.

## Seed data generator

`backend/app/seed.py` generates realistic events (page views, clicks,
purchases, signups) and sends them to the backend, so the dashboard can be
demoed without manual curl calls. The mix is weighted like small-product
traffic: about 55% page views, 25% clicks, 12% signups, 8% purchases, from
a pool of real-looking pages, elements, plans, and currencies. Every
payload is built from the registered Pydantic models in
`backend/app/schemas.py`, so seeded events always pass the same
validation real producers go through.

```bash
# With the stack up: 200 events at 20 per second
python -m app.seed --count 200 --rate 20

# Same events every time (reproducible demo)
python -m app.seed --count 50 --seed 42

# Only purchases, or print the events instead of sending them
python -m app.seed --count 10 --types purchase
python -m app.seed --count 10 --dry-run

# Against a backend somewhere else (or set SEED_API_URL)
python -m app.seed --api-url http://localhost:8000
```

Run it from `backend/` (or `docker compose --profile tools run --rm seed`
for the one-shot Compose service, which targets the backend service by
name). The script exits non-zero if the backend cannot be reached or any
event is rejected. Tests live in `backend/tests/test_seed.py`: same seed
gives the same events, every generated event passes schema validation,
and the send path counts accepted vs. rejected responses.

## Apache Iceberg sink

The hot path (Kafka to Postgres) is for live queries; the Iceberg sink
is the cold-storage side. `backend/app/iceberg_sink.py` writes stored
events to an `analytics.events` Iceberg table in a local filesystem
warehouse, and `backend/app/iceberg_export.py` is the one-shot job
that copies every row of the Postgres `events` table into it:

```bash
# With the stack up (writes to the iceberg-warehouse volume)
docker compose --profile tools run --rm export-iceberg

# Or locally, from backend/ (writes to ./data/iceberg-warehouse)
python -m app.iceberg_export
```

The table mirrors the Postgres `events` table: `id`, `event_type`,
`source`, `payload` (the validated payload serialized to a JSON
string, so one column covers every payload shape), `schema_version`,
and `received_at`. It is partitioned by `day(received_at)` and
`event_type`, so a query for one day or one type reads only the files
it needs, and every append creates a new snapshot, so the table keeps
its history.

No extra service is needed: PyIceberg writes the Parquet data files
and Iceberg metadata under the warehouse directory, with a SQL catalog
backed by a SQLite database next to it (`catalog.db`). Point
`ICEBERG_WAREHOUSE_PATH` at shared storage (S3, GCS, ADLS) and swap the
catalog URI to run the same table against a remote warehouse; the table
definition does not change. A query engine that reads Iceberg (Spark,
Trino, DuckDB) can then query the archive directly.

Two things to know about the export as it stands:

- It is append-only and has no watermark: running it twice exports
  every row twice. Run it against a fresh warehouse, or delete the
  warehouse between runs, when exact-once counts matter. An
  incremental export (only rows with `id` past the last exported one)
  is the natural next step.
- The export only reads what the consumer already stored, and never
  touches Kafka, so a failed export cannot lose or duplicate live
  events.

Tests live in `backend/tests/test_iceberg_sink.py`: table creation
with the schema and partition spec, append and read-back round trips,
empty-append and double-append behavior, Parquet files landing in the
day partitions, and the export job against an in-memory database. The
tests need the `pyiceberg-core` extra (a Rust extension PyIceberg uses
for partition transforms such as `day`); it is in `requirements.txt`.

## Apache Flink stream processing

The SQL aggregations in `/stats` answer "how many events so far"; the
Flink job answers the same question in the stream, as the events
arrive. `backend/app/flink_job.py` is a PyFlink DataStream job:

```text
Kafka events topic --(own consumer group)--> Flink job
    (1-minute tumbling processing-time windows, keyed by event type)
        --JDBC upsert--> Postgres flink_event_counts
```

- **Source:** the `events` Kafka topic, from the earliest offset, in
  the `streaming-analytics-flink` consumer group, so the job never
  interferes with the consumer that stores events.
- **Windows:** 1-minute tumbling processing-time windows
  (`FLINK_WINDOW_SECONDS`), keyed by event type; a bad record (not a
  JSON object, or no string `event_type`) is filtered out, not counted.
- **Sink:** the JDBC sink upserts one row per (window, event type) into
  `flink_event_counts`, on the composite primary key
  `(window_start, event_type)`, so a replayed window overwrites instead
  of duplicating. The job checkpoints every 30 seconds
  (`FLINK_CHECKPOINT_INTERVAL_MS`).
- **Serving:** `GET /stats/flink` reads the table back, newest window
  first, with an optional `event_type` filter and a `window_minutes`
  lookback (default 60).

The cluster runs in Compose: `flink-jobmanager` (Flink UI on
http://localhost:8081), `flink-taskmanager`, and `flink-job`, which
submits the job with `flink run -py` and stays attached while it runs.
All three use the `flink/Dockerfile` image (official Flink 1.20.6 plus
Python 3.10, PyFlink 1.20.0, and the Kafka, JDBC, and Postgres JDBC
connector jars in `$FLINK_HOME/lib`); the job code is the backend's
`app` package, so it reads the same settings as the backend. Restarting
the job re-reads the topic from the earliest offset and rebuilds the
counts; the upsert keeps them correct.

```bash
# Check the job is running (Flink UI), and read its output
curl "http://localhost:8000/stats/flink?window_minutes=60"
```

Two things to know about the job as it stands:

- It counts in processing time, not event time: a window is the minute
  the events arrived in, so late or replayed events land in the window
  they are processed in, not the one they were sent in.
- Checkpoints go to the jobmanager's local directory, so a jobmanager
  restart loses them; the job restarts from the earliest offset and the
  upsert rebuilds the counts (see docs/production.md).

Tests live in `backend/tests/test_flink_job.py`: the pure helpers
(record parsing, window bounds, the upsert SQL), the aggregation and
window functions, the pipeline wiring against stubbed PyFlink modules
(source topic and group, window size, JDBC sink SQL and connection),
and the `/stats/flink` endpoint plus the table's primary key. The live
job is not covered by tests: it needs a JVM and a cluster, so run
`docker compose up` and watch the Flink UI and `GET /stats/flink` to
prove it end to end.

## Dagster orchestration

The hot path (Kafka to Postgres) and the stream job (Flink) run on
their own; Dagster owns the batch side. `backend/app/dagster_defs.py`
defines three assets, one job, and one schedule:

```text
stored_events --(read the events table)--> daily_event_counts
              \\--> iceberg_archive
```

- **`stored_events`**: reads the Postgres `events` table and reports
  how many events are stored (plus the latest event id and received
  time), as asset metadata. It is the ordering anchor: the two
  downstream assets only run after a successful read.
- **`daily_event_counts`**: rolls the stored events up into one row
  per (day, event type) in `daily_event_counts` (UTC calendar days),
  via the pure helpers in `backend/app/dagster_ops.py`. A re-run for a
  day overwrites its rows instead of duplicating them, so a failed run
  can simply be retried. Served by `GET /stats/daily`.
- **`iceberg_archive`**: reuses the one-shot export job
  (`app.iceberg_export`) to append every stored event to the
  `analytics.events` Iceberg table. The export is append-only with no
  watermark, so the same caveat applies as for the manual export: run
  it twice and every row is exported twice.

The `daily_pipeline_job` materializes all three assets, and the
`daily_pipeline_schedule` runs it every day at 02:00 UTC
(`DAGSTER_DAILY_CRON`). The services run in Compose:
`dagster-webserver` (Dagster UI on http://localhost:3000) and
`dagster-daemon` (runs the schedule); both use the `dagster/Dockerfile`
image, which copies the backend's `app` package so the assets read the
same settings as the backend. Run storage is SQLite files under
`$DAGSTER_HOME` (the `dagster-home` volume); see docs/production.md
for the Postgres-storage note.

```bash
# Check the schedule is loaded (Dagster UI), and read the job's output
curl "http://localhost:8000/stats/daily?days=7"
```

Two things to know about the job as it stands:

- The schedule only runs while the daemon is up: a missed 02:00 run is
  not queued. Re-run it from the Dagster UI (Assets >
  `daily_pipeline_job` > Materialize); the upsert makes the backfill
  safe.
- The daily counts are UTC calendar days of `received_at`, while the
  Flink counts are 1-minute processing-time windows: the two answer
  different questions (how many per day vs. how many per minute as
  events arrived), so they are complementary, not redundant.

Tests live in `backend/tests/test_dagster_defs.py`: the pure helpers
(daily grouping, upsert overwrite behavior, the full materialize step),
the asset wiring against a stubbed `dagster` module (asset keys and
dependencies, job selection, schedule cron and default status), the
asset bodies against SQLite (with the session factory and the Iceberg
export stubbed), and the `/stats/daily` endpoint plus its filters. The
live schedule is not covered by tests: it needs the daemon, so run
`docker compose up` and watch the Dagster UI and `GET /stats/daily` to
prove it end to end.

## Demo script

`scripts/demo.sh` is the one-command way to show the platform working:

```bash
./scripts/demo.sh up      # start the stack, wait for the backend, seed data
./scripts/demo.sh status  # stack state, backend health, events by type
./scripts/demo.sh down    # stop the stack, keep the data volumes
./scripts/demo.sh clean   # stop the stack and wipe the data volumes
```

`up` builds and starts the Compose stack, polls `GET /health` until the
backend answers (up to 90 seconds, override with
`HEALTH_TIMEOUT_SECONDS`), then runs the one-shot `seed` service (200
events at 20 per second) and prints the dashboard, API docs, and metrics
URLs plus the seeded event counts. It runs from the repo root no matter
where you call it from, and exits non-zero with a pointer to the backend
logs if the backend never becomes healthy. `down` and `clean` are thin
wrappers over `docker compose down` (with `-v` for `clean`), so the data
volumes survive a plain stop and are only wiped when asked for.

## Error handling

The consumer never drops a record silently. When an event cannot be
stored, what happens depends on why it failed:

| Failure | Handling |
| ------- | -------- |
| Permanent: payload fails schema validation, unknown schema version, message is not valid JSON or not an object, message has no `event_type` | Sent straight to the dead-letter topic, no retries |
| Transient: the database is unreachable, or any other unexpected error | Retried up to 3 times with exponential backoff (1s, 2s, 4s), then sent to the dead-letter topic |
| Even the dead-letter publish fails | Logged as an error; the consumer moves on so one bad record cannot wedge it |

The dead-letter topic is `events.dlq` (auto-created by the broker, since
topic auto-creation is on). Each dead letter is an envelope with the
original message untouched, so the event can be inspected and replayed,
plus where it came from and why it failed:

```json
{
  "original_message": {"event_type": "purchase", "payload": {"amount": -5}},
  "error_type": "ValidationError",
  "error": "1 validation error for PurchasePayloadV1 ...",
  "source_topic": "events",
  "source_partition": 0,
  "source_offset": 42,
  "attempts": 0,
  "failed_at": "2026-12-23T16:00:00.123456+00:00"
}
```

`attempts` counts retries performed, so it is 0 for a permanent failure
and 3 when a transient failure exhausted the retries. Inspect the topic
with the Kafka console consumer:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic events.dlq --from-beginning
```

Offsets are committed manually, one record at a time, only after the
record has been stored or dead-lettered. A crash mid-retry therefore
replays the record instead of losing it, and a handled record is never
replayed.

Tune the behavior with environment variables (`KAFKA_DLQ_TOPIC`,
`CONSUMER_MAX_RETRIES`, `CONSUMER_RETRY_BACKOFF_SECONDS`, all in
`.env.example` and set for the consumer service in `docker-compose.yml`).
Tests live in `backend/tests/test_error_handling.py`: permanent failures
go straight to the dead letter, transient failures retry with exponential
backoff and then dead-letter, malformed messages are dead-lettered, and a
dead-letter publish failure does not wedge the consumer.

## Observability

Every request and pipeline step is visible without attaching a debugger:

- **Structured JSON logging.** All backend and consumer logs are one JSON
  object per line (`timestamp`, `level`, `logger`, `message`, plus
  fields). Key events carry structured fields: a stored event logs its
  `event_id`, `event_type`, and Kafka `offset`; a dead letter logs its
  `error_type` and `attempts`. Set the level with `LOG_LEVEL`
  (`DEBUG`, `INFO`, `WARNING`, `ERROR`; default `INFO`).
- **Request ids and timing.** Every response carries `X-Request-ID`
  (echoes a caller-supplied id, otherwise a fresh UUID) and
  `X-Process-Time` (handler duration in seconds), and every request
  writes one structured log line with the method, path, status, and
  `duration_ms`. The id is attached to all log lines written while the
  request is handled, so one request's logs can be correlated.
- **`GET /metrics`.** Prometheus exposition format, with the standard
  process metrics plus:
  - `http_requests_total{method, route, status}` and
    `http_request_duration_seconds{method, route}` (the route label is
    the route template, never the raw path, so path parameters cannot
    explode the series count; `/metrics` itself is not counted, so a
    scrape does not inflate the numbers);
  - `events_published_total{event_type}`,
    `events_stored_total{event_type}`, and
    `events_dead_lettered_total{error_type}`, so the counters trace an
    event from publish through storage or the dead-letter topic.

```bash
curl http://localhost:8000/metrics
```

Tests live in `backend/tests/test_observability.py`: response headers,
counter and histogram deltas, the `/metrics` self-counting exclusion,
the JSON formatter, and the structured request log line.

## Integration tests

`backend/tests/test_integration.py` proves the whole pipeline against
real services instead of fakes: testcontainers boots Postgres 16 and
Kafka (`apache/kafka:3.8.0`, KRaft mode, the same image and settings as
`docker-compose.yml`), then the tests POST events through the FastAPI
app, run the real consumer, and read the results back through the query
API. Covered:

- The full pipeline: POST -> Kafka -> consumer -> Postgres, then
  `GET /events` and the `/stats` endpoints read the stored events back.
- A payload that fails validation is rejected with `422` and never
  reaches the topic (a fresh consumer group still sees only the valid
  events).
- A producer writing straight to Kafka bypasses API validation, so the
  consumer dead-letters the bad payloads: the `events.dlq` envelopes
  carry the original message, the error type, and the source offset.

The Kafka container is a plain `DockerContainer` with the Compose
environment, because testcontainers' own `KafkaContainer` only supports
the Confluent image (its start script sources `/etc/confluent/docker/*`).
The broker binds host port 9092, as in Compose, so the advertised
listener is known before the container starts.

Both the Compose file and the test container set
`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` (and the same for the
transaction-state topic): the internal `__consumer_offsets` topic
defaults to replication factor 3, which a one-broker cluster can never
satisfy, so without it the group coordinator never becomes available
and every consumer hangs on `FindCoordinator` with
`COORDINATOR_NOT_AVAILABLE` while the producer keeps working. That is
what the integration tests hit before this was set (CI run 51977899008:
8,334 such responses across the run, zero records consumed).

The readiness wait matches the log line KRaft-mode Kafka actually
prints, `[KafkaRaftServer nodeId=1] Kafka Server started` (see
`KAFKA_READY_PATTERN` in `test_integration.py`). The Zookeeper-era line
`[KafkaServer id=1] started` never appears in KRaft mode, so waiting for
it timed the tests out at setup even though the broker was up; a unit
test in `test_kafka_wait.py` pins the pattern against the real KRaft
line without needing Docker.

The tests need a Docker daemon and skip cleanly without one, so they run
in CI on every pull request and stay out of the way on machines without
Docker. They share one stack for the module and build on each other's
state, so they run in file order.

```text
.
├── docker-compose.yml          # kafka, postgres, backend, consumer, frontend,
│                               # flink cluster + job, dagster webserver +
│                               # daemon, seed + Iceberg export one-shot services
├── docker-compose.prod.yml     # production overrides: restart, limits,
│                               # log rotation, localhost-only ports
├── docs/
│   └── production.md           # production checklist: secrets, exposure,
│                               # scaling, retention, backups, monitoring
├── scripts/
│   └── demo.sh                 # demo: up, status, down, clean
├── .env.example                # local config template (copy to .env)
├── backend/
│   ├── app/
│   │   ├── main.py             # FastAPI app: routes, middleware, lifespan
│   │   ├── events.py           # GET /events: filters + pagination
│   │   ├── schemas.py          # event schemas: registry, validation, GET /schemas
│   │   ├── aggregations.py     # GET /stats/by-type, /stats/throughput,
│   │   │                       # /stats/flink, /stats/daily
│   │   ├── observability.py    # /metrics, request timing + ids, pipeline counters
│   │   ├── logging_config.py   # structured JSON logging
│   │   ├── config.py           # env-based settings
│   │   ├── db.py               # SQLAlchemy engine + session
│   │   ├── models.py           # events, flink_event_counts,
│   │   │                       # daily_event_counts tables
│   │   ├── kafka_producer.py   # publish events to Kafka
│   │   ├── kafka_consumer.py   # consume events into Postgres, with
│   │   │                       # retries and a dead-letter topic
│   │   ├── iceberg_sink.py     # Apache Iceberg sink: analytics.events
│   │   │                       # table (day + event_type partitions)
│   │   ├── iceberg_export.py   # one-shot export: Postgres -> Iceberg
│   │   ├── flink_job.py        # Apache Flink job: 1-minute per-type
│   │   │                       # windowed counts, Kafka -> Postgres
│   │   ├── flink_transforms.py # pure helpers for the Flink job: record
│   │   │                       # parsing, window bounds, upsert SQL
│   │   ├── dagster_defs.py     # Dagster assets, daily job, 02:00 UTC
│   │   │                       # schedule (stored events -> daily
│   │   │                       # counts + Iceberg archive)
│   │   ├── dagster_ops.py      # pure helpers for the Dagster job:
│   │   │                       # daily grouping, upsert SQL
│   │   └── seed.py             # seed data generator: realistic demo events
│   ├── tests/
│   │   ├── test_health.py
│   │   ├── test_events.py      # GET /events: filters, time range, pagination
│   │   ├── test_schemas.py     # schema validation, versioning, GET /schemas
│   │   ├── test_seed.py        # seed generator: determinism, validity, send path
│   │   ├── test_error_handling.py  # consumer retries, dead-letter topic
│   │   ├── test_aggregations.py  # /stats/by-type + /stats/throughput
│   │   ├── test_observability.py  # JSON logs, /metrics, request timing, counters
│   │   ├── test_kafka_wait.py  # Kafka readiness pattern vs the KRaft log line
│   │   ├── test_iceberg_sink.py  # Iceberg table, append/read, export job
│   │   ├── test_flink_job.py   # Flink helpers, pipeline wiring (stubbed
│   │   │                       # PyFlink), GET /stats/flink
│   │   ├── test_dagster_defs.py  # Dagster helpers, asset wiring (stubbed
│   │   │                       # Dagster), GET /stats/daily
│   │   └── test_integration.py  # end-to-end: real Postgres + Kafka
│   ├── requirements.txt
│   └── Dockerfile
├── flink/                      # Flink 1.20 image: Python + PyFlink +
│   ├── Dockerfile              # Kafka/JDBC connector jars, job code
│   └── requirements.txt        # apache-flink + pydantic-settings
├── dagster/                    # Dagster 1.13 image: webserver + daemon,
│   ├── Dockerfile              # backend app package as the code location
│   ├── requirements.txt        # dagster + dagster-webserver
│   ├── dagster.yaml            # instance config: local storage, no telemetry
│   └── workspace.yaml          # code location: app.dagster_defs
├── frontend/                   # React + Vite + TypeScript dashboard
│   ├── src/App.tsx             # dashboard shell, shows backend status
│   ├── src/api.ts              # typed client for GET /events and /stats
│   ├── src/components/EventFeed.tsx  # live event table, filters, polling
│   ├── src/components/EventFeed.test.tsx
│   ├── src/components/StatsPanel.tsx  # aggregations: charts, window, polling
│   ├── src/components/ByTypeChart.tsx  # horizontal bar chart
│   ├── src/components/ThroughputChart.tsx  # per-bucket bar chart
│   ├── src/components/StatsPanel.test.tsx
│   ├── src/api.test.ts
│   ├── vitest.config.ts        # Vitest + jsdom test setup
│   └── Dockerfile
└── .github/workflows/ci.yml    # backend ruff + pytest, frontend build,
                                # Compose validation
```

## Production notes

The base Compose file is a local demo setup: every port is published on
all interfaces and the database password is the placeholder from
`.env.example`. Before running the stack anywhere else, read
[docs/production.md](docs/production.md) and start it with the
production overrides:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

The overrides add restart policies, CPU/memory limits, log rotation,
localhost-only port bindings, and a backend healthcheck. The doc covers
the rest of the checklist: real secrets in a `.env` file, keeping the API
behind a reverse proxy with TLS (there is no authentication on the API),
scaling the consumer, Kafka retention, Postgres backups, and what to
monitor on `/metrics`.

## Milestone plan

1. **Day 1 — Project scaffolding** (PR #1, open): repo layout, Docker Compose
   stack, FastAPI + Kafka + Postgres skeleton, React dashboard shell, CI.
2. **Event query API** (PR #2, open): `GET /events` with filters (type, source, time
   range) and pagination, reading from Postgres.
3. **Live dashboard feed** (PR #3, open): event table in React, polling the
   query API, auto-refresh.
4. **Aggregations and charts** (PR #4, open): counts by event type and
   throughput over time, computed in SQL, rendered as charts.
5. **Event schemas** (PR #5, open): per-type payload validation and schema
   versioning.
6. **Seed data generator** (PR #6, open): script that produces realistic
   events so the dashboard can be demoed without manual curl calls.
7. **Error handling** (PR #7, open): dead-letter topic for events that
   fail to store, retry handling in the consumer.
8. **Integration tests** (PR #8, open): end-to-end tests with testcontainers (real Kafka
   and Postgres), coverage reporting.
9. **Observability** (PR #9, open): structured logging, a `/metrics` endpoint, basic
   request timing.
10. **Polish and docs** (PR #10, open): production-oriented Compose notes, demo script,
    final README pass.
11. **Apache Iceberg sink** (PR #11, skill-gap milestone): export stored
    events from Postgres to an `analytics.events` Iceberg table in a local
    filesystem warehouse (PyIceberg, SQL catalog on SQLite), partitioned by
    day and event type, with a one-shot export job and tests.
12. **Apache Flink stream processing** (PR #12, skill-gap milestone):
    PyFlink DataStream job counting events per type in 1-minute
    tumbling windows, Kafka source in its own consumer group, JDBC sink
    upserting into `flink_event_counts` in Postgres, served by
    `GET /stats/flink`; Flink 1.20 cluster (jobmanager, taskmanager,
    submitter) in Compose with the Flink UI on :8081.
13. **Dagster orchestration** (this PR, skill-gap milestone): Dagster
    1.13 assets (`stored_events`, `daily_event_counts`,
    `iceberg_archive`), a daily job and a 02:00 UTC schedule rolling
    stored events up into `daily_event_counts` and archiving them to
    the Iceberg table, served by `GET /stats/daily`; webserver and
    daemon in Compose with the Dagster UI on :3000.

## What Day 1 includes

- Docker Compose stack: Kafka (KRaft, no Zookeeper), Postgres 16, backend,
  consumer worker, frontend. One command brings it all up.
- FastAPI backend with a working `/health` endpoint and `POST /events`,
  which publishes to Kafka.
- Real Kafka producer and consumer modules (kafka-python), configured by
  environment variables; the consumer persists events to Postgres.
- SQLAlchemy `events` table model and database session wiring.
- React + Vite + TypeScript dashboard shell that fetches the backend
  `/health` endpoint and shows backend status.
- Pytest coverage for the health endpoint, ruff linting, and a GitHub
  Actions CI workflow covering backend and frontend.

## License

MIT. See [LICENSE](LICENSE).
