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

    database_url: str = (
        "postgresql+psycopg://streaming:streaming@localhost:5432/streaming"
    )
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "events"
    kafka_consumer_group: str = "streaming-analytics"


settings = Settings()
