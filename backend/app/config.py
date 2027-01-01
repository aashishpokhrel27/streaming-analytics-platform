"""Environment-based settings for the backend.

Every value can be overridden with an environment variable of the same name,
or through a local `.env` file (see `.env.example` at the repo root).
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "streaming-analytics-platform"
    environment: str = "development"
    host: str = "0.0.0.0"
    port: int = 8000
    # Log level for the structured JSON logs (DEBUG, INFO, WARNING, ERROR).
    log_level: str = "INFO"

    database_url: str = (
        "postgresql+psycopg://streaming:streaming@localhost:5432/streaming"
    )
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "events"
    kafka_consumer_group: str = "streaming-analytics"
    # Topic for events that cannot be stored, even after retries.
    kafka_dlq_topic: str = "events.dlq"
    # How many times the consumer retries a transient store failure
    # before sending the record to the dead-letter topic.
    consumer_max_retries: int = 3
    # Base delay in seconds before the first retry; doubles each attempt.
    consumer_retry_backoff_seconds: float = 1.0

    # Apache Iceberg sink (app.iceberg_sink): local filesystem warehouse
    # for the exported events table. In Compose this is a named volume
    # mounted at /data/iceberg-warehouse; locally it is a directory
    # under the repo (gitignored).
    iceberg_warehouse_path: str = "./data/iceberg-warehouse"
    iceberg_namespace: str = "analytics"
    iceberg_table: str = "events"

    # Apache Flink stream-processing job (app.flink_job): windowed
    # per-type counts from the Kafka topic into flink_event_counts.
    # The JDBC URL is separate from DATABASE_URL because the Flink JDBC
    # sink needs a jdbc: URL, not a SQLAlchemy one; the defaults match
    # the local services (localhost here, the `postgres` service name in
    # Compose), override with env vars elsewhere.
    flink_window_seconds: int = 60
    flink_kafka_group_id: str = "streaming-analytics-flink"
    flink_checkpoint_interval_ms: int = 30000
    flink_jdbc_url: str = "jdbc:postgresql://localhost:5432/streaming"
    flink_jdbc_user: str = "streaming"
    flink_jdbc_password: str = "streaming"

    # Dagster orchestration (app.dagster_defs): the daily pipeline job
    # (daily summary + Iceberg archive) runs on this cron schedule, in
    # UTC, when the Dagster daemon is running. The default is 02:00 UTC.
    dagster_daily_cron: str = "0 2 * * *"


settings = Settings()
