-- Schema used by the cleanup job.
-- Fixture only: table/column names are neutral, no customer identifier appears.

CREATE TABLE IF NOT EXISTS trk_event_raw (
    id          uuid PRIMARY KEY,
    org_id      uuid        NOT NULL,
    site_id     uuid,
    event_name  text        NOT NULL,
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at  timestamptz NOT NULL,
    created_by  uuid,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    deleted_at  timestamptz
) PARTITION BY RANGE (created_at);

-- One partition per month; the job discovers children at runtime, so new
-- months only need to be created by the ingestion side.
CREATE TABLE IF NOT EXISTS trk_event_raw_2025_01 PARTITION OF trk_event_raw
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
CREATE TABLE IF NOT EXISTS trk_event_raw_2025_02 PARTITION OF trk_event_raw
    FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
CREATE TABLE IF NOT EXISTS trk_event_raw_2025_03 PARTITION OF trk_event_raw
    FOR VALUES FROM ('2025-03-01') TO ('2025-04-01');

-- Rolling aggregate. Long-lived: never touched by the cleanup job.
CREATE TABLE IF NOT EXISTS trk_event_daily (
    stat_date   date        NOT NULL,
    org_id      uuid        NOT NULL,
    event_name  text        NOT NULL,
    event_count bigint      NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stat_date, org_id, event_name)
);

-- Operations log: one row per cleanup run, written before any state change.
CREATE TABLE IF NOT EXISTS ops_job_log (
    job_id           text PRIMARY KEY,
    job_type         text        NOT NULL,
    retention_months integer     NOT NULL,
    dry_run          boolean     NOT NULL DEFAULT false,
    cutoff_date      date        NOT NULL,
    status           text        NOT NULL,
    detail           jsonb       NOT NULL DEFAULT '[]'::jsonb,
    error            text,
    started_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

CREATE INDEX IF NOT EXISTS idx_ops_job_log_started_at ON ops_job_log (started_at DESC);
