# Production notes

This stack is built for local demos first: `docker-compose.yml` publishes
every port on all interfaces, uses the `streaming` / `streaming` database
password, and runs a single consumer. That is fine on a laptop, and it is
not how it should run anywhere else. This doc is the checklist for taking
it further, in the order that matters most.

## Use the production overrides

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

`docker-compose.prod.yml` adds, for every long-running service:

- `restart: unless-stopped`, so a host reboot or a crashed process brings
  the service back instead of leaving the pipeline half up;
- CPU and memory limits, so one service cannot starve the rest of the host;
- JSON log rotation (`max-size: 10m`, `max-file: 3`), so a chatty service
  cannot fill the host disk;
- localhost-only port bindings (`127.0.0.1:9092:9092`, and the same for
  Postgres, the backend, and the frontend), so Kafka and Postgres are not
  reachable from the network the host sits on;
- a healthcheck on the backend (`GET /health`), so a wedged backend is
  visible instead of silently serving nothing.

CI validates that both Compose files parse and merge cleanly
(`docker compose config --quiet`).

## Secrets: never commit them

The base Compose file hardcodes `POSTGRES_USER` / `POSTGRES_PASSWORD` /
`POSTGRES_DB` as `streaming` because the demo has to work with no setup.
For anything beyond a laptop, set real values in a `.env` file next to
`docker-compose.yml` (it is gitignored; `.env.example` is the template)
and reference them from the Compose file instead of hardcoding them:

```yaml
environment:
  POSTGRES_USER: ${POSTGRES_USER}
  POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
  POSTGRES_DB: ${POSTGRES_DB}
```

The backend and consumer read the same `DATABASE_URL`, so rotate it in
one place. There are no other secrets in the stack: no API keys, no
hosted services.

## Do not expose the API or the dashboard directly

There is **no authentication** on the API: anyone who can reach
`POST /events` can publish, and anyone who can reach `GET /events` can
read everything stored. Treat the backend as an internal service:

- put the stack behind a reverse proxy (nginx, Caddy, Traefik) that
  terminates TLS and only forwards the paths you intend to publish;
- keep Kafka (`9092`) and Postgres (`5432`) off any public interface
  entirely — the production overrides already bind them to localhost;
- add authentication at the proxy (or in the API, as a future milestone)
  before the backend is reachable from anywhere untrusted.

The frontend container runs `npm run preview`, Vite's preview server.
That is fine for a demo; for real traffic, serve the built output
(`npm run build`, the `frontend/dist` directory) from a static host or
the same reverse proxy instead.

## Scale the consumer, not the API

The consumer is the stateful part of the pipeline: it owns the
`streaming-analytics` consumer group and commits offsets only after a
record is stored or dead-lettered, so a crash replays instead of losing
data. To handle more throughput, run more consumer replicas — Kafka
rebalances the topic's 3 partitions across them automatically. One
prerequisite: remove the fixed `container_name: streaming-consumer`
from the consumer service in `docker-compose.yml` first, because Compose
refuses to scale a service with a fixed container name. Then:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --scale consumer=3
```

The backend is stateless (every request is one publish), so it scales the
same way behind a load balancer. Postgres is the single writer bottleneck;
if it becomes one, the fix is a bigger instance or a read replica for
`GET /events` and `/stats`, not more app replicas.

## Flink: checkpoints and restarts

- The Flink job checkpoints every 30 seconds
  (`FLINK_CHECKPOINT_INTERVAL_MS`) to the jobmanager's local directory,
  so a jobmanager restart loses the checkpoints; the job then restarts
  from the earliest Kafka offset and rebuilds the counts. The JDBC
  upsert makes the rebuild overwrite rather than duplicate rows, so the
  counts stay correct.
- The Flink UI on `:8081` has no authentication: the production
  overrides bind it to localhost, and it must stay behind the same
  reverse proxy as the API if it is ever exposed.
- The jobmanager and taskmanager each need roughly 1-2 GB of memory;
  the production overrides cap them (1G / 2G). Raise the taskmanager
  limit before raising the job's parallelism.

## Dagster: storage, schedules, and the UI

- The Dagster services keep their run and event-log storage in SQLite
  files under `$DAGSTER_HOME` (the `dagster-home` volume). That is a
  single-writer store: it is fine for a local demo, but for anything
  shared, switch the instance to Postgres storage with the
  `dagster-postgres` package and point `dagster.yaml` at the database.
- The daily pipeline schedule only runs while the daemon is up. If the
  daemon is down at 02:00 UTC, that day's run is missed, not queued:
  re-run it from the Dagster UI (Assets > daily_pipeline_job > Materialize)
  or with `dagster job execute`. The daily summary upsert makes a
  re-run overwrite rather than duplicate rows, so a missed day is safe
  to backfill.
- The Dagster UI on `:3000` has no authentication: the production
  overrides bind it to localhost, and it must stay behind the same
  reverse proxy as the API if it is ever exposed.
- The webserver and daemon share the `dagster-home` volume, so they
  must run on the same host (or the same shared volume) or they will
  each see a different run history.

## Retention and backups

- Kafka keeps topics for 7 days by default. To change that, set
  `KAFKA_LOG_RETENTION_HOURS` / `KAFKA_LOG_RETENTION_BYTES` on the Kafka
  service; the dead-letter topic `events.dlq` shares the same defaults,
  so raise its retention (or export it) if dead letters need to survive
  longer than the events themselves.
- Postgres data lives in the named `postgres-data` volume, Kafka data in
  `kafka-data`. Back the Postgres volume up with `pg_dump` against the
  running container, and snapshot the volume for disaster recovery:

  ```bash
  docker compose exec postgres pg_dump -U streaming streaming > backup.sql
  ```

- The Iceberg warehouse lives in the named `iceberg-warehouse` volume
  (Parquet data files plus the SQLite catalog). It is the long-term
  archive, so back it up with the Postgres volume; restoring Postgres
  without it loses the exported history, not the live events.
- `docker compose down -v` wipes all the data volumes. The demo script's `clean`
  command does exactly that on purpose; never run it against data you
  want to keep.

## Monitoring

The backend exposes Prometheus metrics at `GET /metrics` (request counts
and durations, `events_published_total`, `events_stored_total`,
`events_dead_lettered_total`; see the Observability section of the
README). A minimal scrape config:

```yaml
scrape_configs:
  - job_name: streaming-backend
    static_configs:
      - targets: ["localhost:8000"]
```

Alert on the counters, not just on uptime: a flat
`events_stored_total` while `events_published_total` climbs means the
consumer is stuck, and a rising `events_dead_lettered_total` means
producers are sending payloads the consumer cannot store. Logs are one
JSON object per line (see the Observability section), so a log shipper
can forward them without parsing free text.

## Upgrades

All images are pinned (`apache/kafka:3.8.0`, `postgres:16`,
`python:3.12-slim`, `node:20-alpine`, `flink:1.20.6-scala_2.12-java17`), and the backend pins its Python
dependencies in `backend/requirements.txt`. Upgrade one layer at a time,
then run the test suite and the integration tests before deploying:
`cd backend && pytest`, and `docker compose up` followed by
`./scripts/demo.sh up` to prove the stack still comes up end to end.
