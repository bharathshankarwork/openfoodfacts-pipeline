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

-- Stage 1.4: run metadata — one row per ingestion run, so you (and later,
-- a hiring manager reading your README) can see run history: when it ran,
-- how many rows, and whether it succeeded.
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
