-- pm_collector schema v0
-- Idempotent: safe to run multiple times.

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

-- Dedupe enforcement at DB level
CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_ws_event_dedupe_key
    ON raw_ws_event (dedupe_key);

-- Query indexes
CREATE INDEX IF NOT EXISTS ix_raw_ws_event_market_ts
    ON raw_ws_event (market, ts_recv DESC);

CREATE INDEX IF NOT EXISTS ix_raw_ws_event_session_ts
    ON raw_ws_event (session_id, ts_recv DESC);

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
