CREATE TABLE IF NOT EXISTS daily_metrics (
    id BIGSERIAL PRIMARY KEY,
    metric_date   DATE NOT NULL,
    metric_name   TEXT NOT NULL,
    dimension     TEXT NOT NULL DEFAULT '',
    value         DOUBLE PRECISION,
    extra         JSONB DEFAULT '{}',
    computed_at   TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_metric_per_day_dim UNIQUE (metric_date, metric_name, dimension)
);

CREATE INDEX IF NOT EXISTS idx_daily_metrics_date ON daily_metrics (metric_date DESC);

CREATE TABLE IF NOT EXISTS s3_export_log (
    id BIGSERIAL PRIMARY KEY,
    target_date  DATE NOT NULL,
    s3_path      TEXT NOT NULL,
    exported_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_s3_per_day UNIQUE (target_date, s3_path)
);
