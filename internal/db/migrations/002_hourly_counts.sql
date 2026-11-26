-- Hourly submission counts produced by the Flink streaming job.
--
-- The primary key is (window_start, form_id): Flink's JDBC sink uses it to
-- upsert. That is what makes the pipeline safe against double counting when a
-- window is re-emitted (early fire) or replayed after a recovery.

-- Timestamps are stored without a time zone and represent UTC (the Flink job
-- runs with table.local-time-zone = UTC). Flink's JDBC connector in 1.19
-- cannot write TIMESTAMP_LTZ, so the sink uses plain TIMESTAMP end to end.
CREATE TABLE IF NOT EXISTS submission_hourly_counts (
    window_start     TIMESTAMP   NOT NULL,
    window_end       TIMESTAMP   NOT NULL,
    form_id          TEXT        NOT NULL,
    submission_count BIGINT      NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (window_start, form_id)
);
