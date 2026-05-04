-- pm_collector schema v1
-- Idempotent: safe to run multiple times.
-- Uses CREATE IF NOT EXISTS + ALTER TABLE ADD COLUMN IF NOT EXISTS for additive migrations.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Session tracking for restarts / debugging
CREATE TABLE IF NOT EXISTS collector_session (
    session_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at     TIMESTAMPTZ,
    venue        TEXT NOT NULL DEFAULT 'polymarket',
    ws_url       TEXT NOT NULL,
    market       TEXT,
    asset_id     TEXT,
    notes        TEXT
);

-- Raw websocket events (one row per message received)
CREATE TABLE IF NOT EXISTS raw_ws_event (
    id           BIGSERIAL PRIMARY KEY,
    ts_recv      TIMESTAMPTZ NOT NULL DEFAULT now(),
    session_id   UUID NOT NULL REFERENCES collector_session(session_id),
    venue        TEXT NOT NULL DEFAULT 'polymarket',
    ws_url       TEXT NOT NULL,
    market       TEXT,
    asset_id     TEXT,
    event_type   TEXT NOT NULL,
    ts_venue_ms  BIGINT,
    payload      JSONB NOT NULL,
    dedupe_key   TEXT NOT NULL
);

-- Additive migration: inserted_at (defaults to now(); existing rows get NULL which is fine)
ALTER TABLE raw_ws_event ADD COLUMN IF NOT EXISTS inserted_at TIMESTAMPTZ DEFAULT now();

-- Additive migration: received_at_utc (Python-side ingest timestamp; NOT NULL with default for backfill)
ALTER TABLE raw_ws_event ADD COLUMN IF NOT EXISTS received_at_utc TIMESTAMPTZ DEFAULT now() NOT NULL;

-- Additive migration: ws_seq (monotonic WS sequence number, NULL when absent)
ALTER TABLE raw_ws_event ADD COLUMN IF NOT EXISTS ws_seq BIGINT;

-- Dedupe enforcement at DB level
CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_ws_event_dedupe_key
    ON raw_ws_event (dedupe_key);

-- Query indexes (ts_recv-based, legacy)
CREATE INDEX IF NOT EXISTS ix_raw_ws_event_market_ts
    ON raw_ws_event (market, ts_recv DESC);

CREATE INDEX IF NOT EXISTS ix_raw_ws_event_session_ts
    ON raw_ws_event (session_id, ts_recv DESC);

-- Query indexes (ts_venue_ms-based, for analysis)
CREATE INDEX IF NOT EXISTS ix_raw_ws_event_ts_venue_ms
    ON raw_ws_event (ts_venue_ms);

CREATE INDEX IF NOT EXISTS ix_raw_ws_event_asset_ts_venue
    ON raw_ws_event (asset_id, ts_venue_ms);

CREATE INDEX IF NOT EXISTS ix_raw_ws_event_market_ts_venue
    ON raw_ws_event (market, ts_venue_ms);

CREATE INDEX IF NOT EXISTS ix_raw_ws_event_evtype_ts_venue
    ON raw_ws_event (event_type, ts_venue_ms);

-- Rotator state (observable + restart-friendly)
CREATE TABLE IF NOT EXISTS rotator_state (
    series_prefix      TEXT PRIMARY KEY,
    interval_seconds   INT NOT NULL,
    tz                 TEXT NOT NULL,
    current_slug       TEXT NOT NULL,
    current_bucket_ts  BIGINT NOT NULL,
    current_asset_ids  JSONB NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Rotator targets (audit log of every rotation decision)
CREATE TABLE IF NOT EXISTS rotator_targets (
    series_prefix  TEXT NOT NULL,
    bucket_ts      BIGINT NOT NULL,
    slug           TEXT NOT NULL,
    event_start    TIMESTAMPTZ,
    asset_ids      JSONB NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (series_prefix, bucket_ts)
);
