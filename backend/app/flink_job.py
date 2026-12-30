"""Apache Flink stream-processing job: windowed per-type event counts.

Reads the same `events` Kafka topic the consumer reads (its own consumer
group, so it never interferes with the Postgres store path), counts
events per type in tumbling processing-time windows, and upserts one row
per (window, event type) into the `flink_event_counts` table in Postgres
with the JDBC sink. The counts are served by GET /stats/flink.

Run it with:  flink run -m <jobmanager-host>:8081 -py app/flink_job.py
(the flink-job Compose service does this against the cluster; see
flink/Dockerfile). It needs a JVM and the connector jars in
$FLINK_HOME/lib, so it is never imported by the backend: the pure
helpers it uses live in app.flink_transforms, which the tests cover
without Flink, and tests/test_flink_job.py covers the wiring with
stubbed PyFlink modules.

Imports are absolute, not relative, because `flink run -py` executes
this file as a script rather than as part of the app package; the Flink
image sets PYTHONPATH to the job root (/opt/flink-job) so `app.*`
resolves both for the submitting client and for the taskmanager workers.
"""

import logging

from pyflink.common import Row, Time, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.jdbc import (
    JdbcConnectionOptions,
    JdbcExecutionOptions,
    JdbcSink,
)
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows

from app.config import settings
from app.flink_transforms import (
    FLINK_UPSERT_SQL,
    extract_event_type,
    window_row,
)

logger = logging.getLogger(__name__)

# One row per (window, event type): window start/end as naive UTC
# timestamps (Flink SQL_TIMESTAMP), event type, count.
RESULT_ROW_TYPE = Types.ROW(
    [Types.SQL_TIMESTAMP(), Types.SQL_TIMESTAMP(), Types.STRING(), Types.LONG()]
)


class CountAggregate(AggregateFunction):
    """Incremental counter: one integer accumulator per key and window."""

    def create_accumulator(self):
        return 0

    def add(self, value, accumulator):
        return accumulator + 1

    def get_result(self, accumulator):
        return accumulator

    def merge(self, acc_a, acc_b):
        return acc_a + acc_b


class WindowResult(ProcessWindowFunction):
    """Turn one finished window's count into a JDBC sink row.

    `elements` holds a single value, the aggregate result, because the
    aggregation is incremental; the window's start and end come from the
    context in epoch milliseconds.
    """

    def process(self, key, context, elements):
        count = next(iter(elements))
        window = context.window()
        start, end, event_type, event_count = window_row(
            window.start, window.end, key, count
        )
        yield Row(start, end, event_type, event_count)


def build_kafka_source():
    """Kafka source on the events topic, from the earliest offset.

    Earliest on purpose: a resubmitted job rebuilds the counts from the
    whole topic, and the upsert makes the rebuild overwrite rather than
    duplicate rows.
    """
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap_servers)
        .set_topics(settings.kafka_topic)
        .set_group_id(settings.flink_kafka_group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def build_jdbc_sink():
    """JDBC sink upserting windowed counts into flink_event_counts."""
    connection_options = (
        JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
        .with_url(settings.flink_jdbc_url)
        .with_driver_name("org.postgresql.Driver")
        .with_user_name(settings.flink_jdbc_user)
        .with_password(settings.flink_jdbc_password)
        .build()
    )
    execution_options = (
        JdbcExecutionOptions.builder()
        .with_batch_size(100)
        .with_batch_interval_ms(1000)
        .with_max_retries(3)
        .build()
    )
    return JdbcSink.sink(
        FLINK_UPSERT_SQL, RESULT_ROW_TYPE, connection_options, execution_options
    )


def build_job(env: StreamExecutionEnvironment) -> None:
    """Wire the pipeline onto an execution environment (no execution)."""
    env.enable_checkpointing(settings.flink_checkpoint_interval_ms)
    events = env.from_source(
        build_kafka_source(),
        WatermarkStrategy.no_watermarks(),
        "events-kafka-source",
    )
    counts = (
        events.map(lambda raw: extract_event_type(raw), output_type=Types.STRING())
        .filter(lambda event_type: event_type is not None)
        .key_by(lambda event_type: event_type, key_type=Types.STRING())
        .window(
            TumblingProcessingTimeWindows.of(
                Time.seconds(settings.flink_window_seconds)
            )
        )
        .aggregate(
            CountAggregate(),
            WindowResult(),
            accumulator_type=Types.LONG(),
            output_type=RESULT_ROW_TYPE,
        )
    )
    counts.add_sink(build_jdbc_sink())


def main() -> None:
    """Build and execute the job against the configured cluster."""
    logging.basicConfig(level=settings.log_level)
    logger.info(
        "Starting Flink job: topic=%s group=%s window=%ss jdbc=%s",
        settings.kafka_topic,
        settings.flink_kafka_group_id,
        settings.flink_window_seconds,
        settings.flink_jdbc_url,
    )
    env = StreamExecutionEnvironment.get_execution_environment()
    build_job(env)
    env.execute("streaming-analytics-flink-counts")


if __name__ == "__main__":
    main()
