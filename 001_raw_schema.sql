-- Stage 1.5: raw schema for landing Open Food Facts data exactly as fetched.
-- Run this once against your local Postgres before running ingest.py.

CREATE SCHEMA IF NOT EXISTS raw;

-- One row per product, keyed by barcode (`code`). Storing the raw JSON
-- payload preserves whatever the API actually returned, so nothing is
-- lost or reshaped before it reaches staging.
CREATE TABLE IF NOT EXISTS raw.products (
    code        TEXT PRIMARY KEY,
    lc          TEXT,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    raw_json    JSONB NOT NULL
);

-- Run metadata: one row per ingestion run, giving a queryable history of
-- when each run happened, how many rows it processed, and whether it
-- succeeded — useful for debugging and auditing pipeline health.
CREATE TABLE IF NOT EXISTS raw.ingestion_runs (
    run_id             SERIAL PRIMARY KEY,
    started_at         TIMESTAMPTZ NOT NULL,
    finished_at        TIMESTAMPTZ,
    rows_fetched       INTEGER,
    rows_kept_english  INTEGER,
    rows_upserted      INTEGER,
    status             TEXT,
    error_message      TEXT
);
