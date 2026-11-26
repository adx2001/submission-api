-- Flink SQL job: submission counts per form per hour.
--
-- Submitted by scripts/submit-flink-job.sh, which replaces the __DB_*__
-- placeholders from .env so credentials never live in this file.

SET 'pipeline.name' = 'hourly-submission-counts';
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';

-- Emit intermediate results every 5 s so the table updates while an hour is
-- still in progress; the final value is emitted when the window closes.
SET 'table.exec.emit.early-fire.enabled' = 'true';
SET 'table.exec.emit.early-fire.delay' = '5s';
SET 'table.local-time-zone' = 'UTC';

-- One row per Kafka message published by the API. event_time is derived from
-- the millisecond epoch timestamp, which avoids timezone parsing ambiguity.
CREATE TABLE submissions_source (
    submission_id BIGINT,
    form_id       STRING,
    created_at_ms BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(created_at_ms, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'submissions',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-hourly-counts',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

-- Upsert sink: the JDBC connector writes INSERT ... ON CONFLICT DO UPDATE
-- because this table declares a primary key.
-- The JDBC connector in Flink 1.19 does not support TIMESTAMP_LTZ, so the
-- sink uses plain TIMESTAMP. With table.local-time-zone set to UTC above, the
-- cast below produces UTC wall-clock values, which is what the TIMESTAMP
-- columns in PostgreSQL store.
CREATE TABLE hourly_counts (
    window_start     TIMESTAMP(3),
    window_end       TIMESTAMP(3),
    form_id          STRING,
    submission_count BIGINT,
    PRIMARY KEY (window_start, form_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://db:5432/__DB_NAME__',
    'table-name' = 'submission_hourly_counts',
    'username' = '__DB_USER__',
    'password' = '__DB_PASSWORD__',
    'sink.buffer-flush.max-rows' = '100',
    'sink.buffer-flush.interval' = '2s'
);

-- Legacy group-window syntax is used deliberately: in Flink 1.19 early fire is
-- supported for group-window aggregation but not for window TVFs. Early fire
-- is what makes the hourly counts visible (and continuously updated) while the
-- hour is still open instead of only at the end of the hour.
INSERT INTO hourly_counts
SELECT
    CAST(TUMBLE_START(event_time, INTERVAL '1' HOUR) AS TIMESTAMP(3)) AS window_start,
    CAST(TUMBLE_END(event_time, INTERVAL '1' HOUR)   AS TIMESTAMP(3)) AS window_end,
    form_id,
    COUNT(*) AS submission_count
FROM submissions_source
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), form_id;
