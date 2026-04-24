-- Последняя версия когорты (ReplacingMergeTree)
CREATE VIEW IF NOT EXISTS v_cohort_retention AS
SELECT
    cohort_date,
    day_offset,
    argMax(rate, computed_at) AS rate
FROM analytics_cohort_retention
GROUP BY cohort_date, day_offset;
