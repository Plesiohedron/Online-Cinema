CREATE TABLE IF NOT EXISTS movie_events
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       LowCardinality(String),
    event_time       DateTime64(3, 'UTC'),
    timestamp        Int64,
    device_type      LowCardinality(String),
    session_id       String,
    progress_seconds Int32
)
    ENGINE = MergeTree
    PARTITION BY toYYYYMM(event_time)
    ORDER BY (user_id, event_time, event_id)
    TTL toDateTime(event_time) + toIntervalDay(400)
    SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS movie_events_kafka
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       String,
    timestamp        Int64,
    device_type      String,
    session_id       String,
    progress_seconds Int32
)
    ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1:29092,kafka2:29092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'ch_movie_events_consumer',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081',
    kafka_num_consumers = 1,
    kafka_max_block_size = 1048576;

CREATE MATERIALIZED VIEW IF NOT EXISTS movie_events_mv TO movie_events
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       LowCardinality(String),
    event_time       DateTime64(3, 'UTC'),
    timestamp        Int64,
    device_type      LowCardinality(String),
    session_id       String,
    progress_seconds Int32
)
AS
SELECT
    event_id,
    user_id,
    movie_id,
    toLowCardinality(event_type) AS event_type,
    toDateTime64(toFloat64(timestamp) / 1000, 3, 'UTC') AS event_time,
    timestamp,
    toLowCardinality(device_type) AS device_type,
    session_id,
    progress_seconds
FROM movie_events_kafka;

CREATE TABLE IF NOT EXISTS analytics_metrics_daily
(
    metric_date   Date,
    metric_name   LowCardinality(String),
    dimension     String DEFAULT '',
    value         Float64,
    computed_at   DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
    ENGINE = ReplacingMergeTree(computed_at)
    PARTITION BY toYYYYMM(metric_date)
    ORDER BY (metric_date, metric_name, dimension);

CREATE TABLE IF NOT EXISTS analytics_cohort_retention
(
    cohort_date  Date,
    day_offset   UInt8,
    rate         Float64,
    computed_at  DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
)
    ENGINE = ReplacingMergeTree(computed_at)
    PARTITION BY toYYYYMM(cohort_date)
    ORDER BY (cohort_date, day_offset);
