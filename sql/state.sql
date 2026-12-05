-- Run state, one row per (spec, table, day). Kept in a metadata schema so
-- the analytical schema stays readable. Mirrors backfill/state.py SCHEMA.
CREATE TABLE IF NOT EXISTS meta.backfill_runs (
    run_key       TEXT PRIMARY KEY,
    table_name    TEXT NOT NULL,
    partition_day DATE NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS backfill_runs_table_day
    ON meta.backfill_runs (table_name, partition_day);
