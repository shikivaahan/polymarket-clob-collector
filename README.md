# Polymarket CLOB Raw Data Collector (v1 — Rotator)

> **Repository name note:** the current GitHub repo is `Market-Making`,
> which is misleading — this project does not place orders or quote markets.
> The recommended name is `polymarket-clob-collector`. Renaming is a
> one-line `gh repo rename` after publish.

Restart-proof raw data collector for Polymarket CLOB websocket events.
Subscribes to **multiple intervals simultaneously** (5 m / 15 m / 1 D by
default), deterministically derives the current market slug from the clock,
fetches asset IDs from the Gamma API, and **auto-rotates** the WS
subscription at every interval boundary — keeping the collector subscribed
forever with zero manual intervention.

Every websocket message is stored as JSONB in Postgres with deterministic
dedupe keys for idempotent inserts. A multi-level fallback chain keeps the
collector running when the Gamma API is temporarily unavailable.

## What this project is

- A **read-only** raw-event collector for the public Polymarket CLOB
  websocket. It stores every message it receives, unmodified, as JSONB.
- A study in **restart resilience**: deterministic slug derivation from
  wall-clock UTC, idempotent inserts via `ON CONFLICT (dedupe_key) DO
  NOTHING`, an audit log of every rotation decision, and a DB-backed
  fallback when the Gamma API is down at startup.
- A reference for **multi-interval rotation** on top of a single
  websocket connection: one WS, one subscribe message, multiple series.

## What this project is NOT

- **Not** a market-making or order-placement system. It only consumes
  the public CLOB websocket and stores events. It does not call the
  CLOB order API.
- **Not** a backtester. It does not interpret `book` or `price_change`
  payloads, does not compute pnl, and does not produce trading signals.
- **Not** a strategy runner. See the user's other repositories for that.
- **Not** a data warehouse or analytics platform. The raw events are
  stored as JSONB; downstream analysis is out of scope.
- **Not** an "enterprise-grade" or "production-ready" SaaS. It is a
  single-process Python asyncio service intended for self-hosted
  research data collection. There is no auth, no multi-tenancy, no
  horizontal scaling, and no managed deployment path.

## Architecture

```mermaid
flowchart LR
    CLOB[Polymarket CLOB<br/>public websocket] -->|raw frames| WSClient
    Gamma[Polymarket Gamma API<br/>public REST] -->|asset_ids, event_start| Rotator
    Rotator -->|subscribe_msg| WSClient
    WSClient[websockets client<br/>+ reconnect backoff] -->|parsed event| DB[(Postgres<br/>raw_ws_event)]
    WSClient -->|system event| DB
    Rotator -->|upsert current| DB2[(Postgres<br/>rotator_state)]
    Rotator -->|insert target| DB3[(Postgres<br/>rotator_targets)]
    DB -.->|restart fallback| Rotator
```

* The websocket client subscribes to **all asset_ids across all enabled
  intervals** in a single connection.
* The rotator computes the active market slug from wall-clock UTC every
  cycle, fetches asset IDs from Gamma, and persists both current state
  (`rotator_state`) and an audit log (`rotator_targets`).
* On restart, if Gamma is unreachable, the rotator falls back to
  `rotator_state` so the collector resumes the last-known target set
  rather than refusing to subscribe.

---

## Table of Contents

- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [How the Rotator Works](#how-the-rotator-works)
- [Error Handling & Fallback Mechanisms](#error-handling--fallback-mechanisms)
- [Environment Variables](#environment-variables)
- [Database Schema](#database-schema)
- [Dedupe Key Rules](#dedupe-key-rules)
- [Project Structure](#project-structure)
- [Running Tests](#running-tests)
- [Verifying It Works](#verifying-it-works)

---

## Features

### Deterministic Market Rotator

- Computes the active Polymarket slug from wall-clock time — **no manual input
  needed**.
- Supports configurable series: BTC Up/Down 5 m, 15 m, and daily out of the
  box (60 m can be opted-in if/when Polymarket offers it).
- Floors current UTC unix timestamp by interval to derive `bucket_ts`, then
  builds a slug like `btc-updown-5m-{bucket_ts}`.
- Daily (1 D) uses a fixed slug (Mode B) — no timestamp suffix, no rotation.

### Multi-Interval WebSocket Collection

- Subscribes to **all active asset IDs across all series** on a single WS
  connection.
- Captures raw `book` and `price_change` events from the Polymarket CLOB WS.
- Auto-reconnects on WS errors with exponential backoff (1 s → 60 s cap,
  with jitter).

### Rotation Orchestrator

- Sleeps until the next interval boundary + configurable buffer
  (`PM_ROTATE_BUFFER_SECONDS`, default 2 s).
- Tears down the WS cleanly via `stop_event`, then reconnects with updated
  asset IDs.
- Runs indefinitely — every 5 minutes (minimum, when 5 m is enabled) the full
  target set is recalculated.

### Idempotent Data Persistence

- `insert_event` uses `ON CONFLICT (dedupe_key) DO NOTHING` — safe to replay
  or restart without duplicates.
- Dedupe keys are deterministic per event type (venue hash for `book`,
  SHA-256 for others).
- System events (connect / disconnect / error) throttled to 1 per kind per
  second via truncated timestamps.

### Rotator State & Audit Tables

| Table              | Purpose                                           | Conflict strategy                        |
|--------------------|---------------------------------------------------|------------------------------------------|
| `rotator_state`    | Current slug + asset_ids per series (restart recovery) | `ON CONFLICT DO UPDATE` (last write wins) |
| `rotator_targets`  | Audit log of every rotation decision               | `ON CONFLICT DO NOTHING` (first write wins) |

### Idempotent Schema Management

- `pm-init-db` runs `schema.sql` which is fully idempotent (`CREATE TABLE IF
  NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`, `ALTER TABLE ADD COLUMN IF NOT
  EXISTS`).
- Additive migrations only — safe to run repeatedly on a live database with
  existing data.

---

## Prerequisites

- **Python 3.11+**
- **[uv](https://docs.astral.sh/uv/)** (Python package manager)
- **PostgreSQL 14+** running on localhost with a database and user ready:

```sql
-- Run once in psql as a superuser. Pick your own password; do not
-- reuse the example 'CHANGE_ME' value from .env.example.
CREATE USER pm_collector WITH PASSWORD 'YOUR_PASSWORD_HERE';
CREATE DATABASE pm_data OWNER pm_collector;
```

---

## Quick Start

### 1. Clone & install

```bash
git clone https://github.com/shikivaahan/Market-Making.git
cd Market-Making

uv sync
```

### 2. Configure

```bash
cp .env.example .env
# Edit .env if you need to change DATABASE_URL, prefixes, intervals, etc.
```

### 3. Initialise the database schema

```bash
uv run pm-init-db
```

This creates / updates all tables, indexes, and columns (idempotent — safe to
run repeatedly on a database that already has data).

### 4. Start collecting

```bash
uv run pm-collect
```

The collector will:
1. Open a Postgres connection and create a new session in `collector_session`.
2. For each enabled interval, derive the current market slug from the UTC clock.
3. Fetch asset IDs for each slug from the Gamma API (with exponential-backoff retry and fallback chain).
4. Open a single websocket and subscribe to **all** asset IDs across all intervals.
5. Insert every received message into `raw_ws_event` with an `ON CONFLICT DO NOTHING` guard.
6. Persist the rotation decision to `rotator_state` and `rotator_targets`.
7. When any interval boundary arrives, gracefully stop the WS, re-derive slugs, re-fetch, and reconnect.
8. On disconnect / network error, wait with exponential backoff (1 s → 60 s cap, with jitter) and reconnect.
9. On `Ctrl+C`, mark the session as ended and exit cleanly.

---

## How the Rotator Works

```
time ──────────────────────────────────────────────┐
                                                   │
  compute_bucket_start(now, interval)              │  UTC floor
           │                                       │
  slug_for_bucket(prefix, bucket_ts)               │  e.g. "btc-updown-5m-1718064000"
           │                                       │
  fetch_market_info_with_retry(gamma, slug)        │  Gamma API → asset IDs
           │         ╲                             │
           │          ╲── 404? ── in-memory cache? │  keep previous target
           │                   ╲                   │
           │                    ╲── DB fallback    │  load_rotator_state()
           │                         ╲             │
           │                          ╲── skip     │  log error, exclude series
           │                                       │
  subscribe_msg(all_asset_ids)                     │  single WS: all intervals combined
           │                                       │
  upsert_rotator_state + upsert_rotator_target     │  persist + audit
           │                                       │
  next_wakeup(now) + buffer                        │  sleep until rotation
           │                                       │
  needs_rotation(now) == True  ──── reconnect with new slugs
```

- **5 m / 15 m** — slug = `{prefix}-{unix_ts}`, rotates every interval.
- **1 D** — slug = `{prefix}` (fixed, no timestamp suffix); does **not** rotate (Mode B).
- **60 m** — not enabled by default (Polymarket does not currently list 60 m BTC markets). Can be opted-in via `PM_INTERVALS_ENABLED=300,900,3600,86400`.

---

## Error Handling & Fallback Mechanisms

### Gamma API failures (slug fetch)

```
 1. GET /markets/slug/{prefix}-{bucket_ts}        ← primary fetch
         ↓ failure?
 2. Exponential backoff retry (0.5 s → 1 s → 2 s → 4 s → 8 s, 5 attempts)
         ↓ still failing?
 3. Keep in-memory target (if current bucket already resolved previously)
         ↓ no in-memory target?
 4. DB fallback: load_rotator_state() — reuse last known slug + asset_ids
         ↓ no DB state either?
 5. Skip series for this rotation cycle (logged as error)
```

### WebSocket errors

| Situation                    | Behaviour                                                     |
|------------------------------|---------------------------------------------------------------|
| Connection refused / dropped | Exponential backoff reconnect (1 s base → 60 s cap, +jitter) |
| Malformed JSON message       | Logged, skipped, connection stays open                        |
| Non-dict element in message  | Logged, skipped                                               |
| Rotation boundary reached    | `stop_event` set → clean exit from read loop → reconnect with new asset IDs |
| `Ctrl+C` / SIGINT           | `end_session()` called, session marked `ended_at` in DB      |
| No asset IDs resolved        | Retry in 10 s (all series failed or returned empty)           |

### Deduplication

| Scenario                                    | Handling                                                            |
|---------------------------------------------|---------------------------------------------------------------------|
| Same event received twice (WS replay)       | `ON CONFLICT (dedupe_key) DO NOTHING` → `insert_event` returns `False` |
| Overlapping sessions (restart during bucket) | Same dedupe keys → no duplicate rows                               |
| System event spam                           | Key includes second-truncated timestamp → max 1 per kind per second |

### Restart Recovery

1. Rotator computes targets fresh from current time (deterministic — no persistent state required).
2. If Gamma is down at startup, `load_rotator_state()` provides the last-known slug + asset_ids from Postgres.
3. A new `collector_session` row is created; old session's `ended_at` may be NULL (unclean shutdown) but data integrity is preserved by dedupe keys.

### Rotator State Persistence

- **`upsert_rotator_state`**: `ON CONFLICT (series_prefix) DO UPDATE` — always reflects the latest rotation target. Used for DB fallback on restart.
- **`upsert_rotator_target`**: `ON CONFLICT (series_prefix, bucket_ts) DO NOTHING` — first insert wins. Immutable audit log of every rotation decision.

---

## Testing

### Run all tests

```bash
uv run pytest
```

### Run with coverage report

```bash
uv run pytest --cov=pm_collector --cov-report=term-missing
```

### Test structure

| File | Module tested | Tests |
|------|--------------|-------|
| `tests/test_dedupe.py` | `dedupe.py` | Dedupe key generation (all branches + edge cases), `canonical_json`, `sha256_hex` |
| `tests/test_config.py` | `config.py` | `Config` dataclass, `subscribe_msg()`, `load_config()` env loading & validation |
| `tests/test_db.py` | `db.py` | `get_connection`, `init_schema`, `create_session`, `end_session`, `insert_event` (mock-only) |
| `tests/test_collector.py` | `collector.py` | `_now_utc`, `_log_system_event`, `run_collector` (subscribe, dict/list messages, non-JSON, reconnect) |
| `tests/test_cli.py` | `cli.py` | `_setup_logging`, `init_db`, `collect` lifecycle & error handling |

### Coverage

The test suite is **mock-only**: no real Postgres, no real Gamma API
calls, no real websocket server. Everything is exercised through
`unittest.mock` and in-process fakes.

Run with `uv run pytest --cov=pm_collector --cov-report=term-missing`
to regenerate the table below. The numbers below are from the most
recent run on a clean checkout; do not treat the prose claims as
load-bearing — read the table instead.

<!-- coverage-start -->
Run `uv run pytest --cov=pm_collector --cov-report=term-missing` to
regenerate this block.
<!-- coverage-end -->

## Environment Variables

| Variable                   | Required | Default                                                  | Description                                       |
|----------------------------|----------|----------------------------------------------------------|---------------------------------------------------|
| `DATABASE_URL`             | **Yes**  | *(none — must be set; the collector refuses to start without it)* | Postgres connection string (`postgresql+psycopg://USER:PASS@host:5432/db`) |
| `PM_WS_URL`               | No       | `wss://ws-subscriptions-clob.polymarket.com/ws/market`   | Websocket endpoint (falls back to `WS_URL`)       |
| `PM_GAMMA_BASE`           | No       | `https://gamma-api.polymarket.com`                       | Gamma API base URL                                |
| `PM_TZ`                   | No       | `America/New_York`                                       | IANA timezone for logging                         |
| `PM_ROTATE_BUFFER_SECONDS`| No       | `2`                                                      | Seconds before boundary to trigger rotation       |
| `PM_INTERVALS_ENABLED`    | No       | `300,900,86400`                                          | Comma-separated interval seconds to collect       |
| `PM_INTERVAL_SECONDS`     | No       | —                                                        | Override: collect a single interval only           |
| `PM_MARKET_PREFIX_5M`     | No       | `btc-updown-5m`                                          | Slug prefix for 5-minute markets                  |
| `PM_MARKET_PREFIX_15M`    | No       | `btc-updown-15m`                                         | Slug prefix for 15-minute markets                 |
| `PM_MARKET_PREFIX_60M`    | No       | `btc-updown-60m`                                         | Slug prefix for 60-minute markets (opt-in)        |
| `PM_MARKET_PREFIX_1D`     | No       | `bitcoin-up-or-down-on-february-19`                      | Slug prefix for daily market (Mode B — fixed)     |

> **Note:** 60 m is excluded from `PM_INTERVALS_ENABLED` by default because
> Polymarket does not currently list 60 m BTC up/down markets. To opt in:
> `PM_INTERVALS_ENABLED=300,900,3600,86400`.

> **Note:** `PM_MARKET_PREFIX_1D` uses a date-specific slug (e.g.
> `bitcoin-up-or-down-on-february-19`). Polymarket rolls this market monthly;
> update the prefix in `.env` whenever the daily market name changes.

---

## Database Schema

### `collector_session`

Tracks each run of the collector for debugging and auditing.

| Column       | Type          | Notes                        |
|--------------|---------------|------------------------------|
| `session_id` | UUID (PK)     | Auto-generated               |
| `started_at` | timestamptz   | Auto `now()`                 |
| `ended_at`   | timestamptz   | Set on clean shutdown        |
| `venue`      | text          | Always `polymarket`          |
| `ws_url`     | text          | Websocket URL used           |
| `market`     | text          | Market condition ID          |
| `asset_id`   | text          | Asset token ID               |
| `notes`      | text          | Free-form notes              |

### `raw_ws_event`

One row per websocket message received.

| Column        | Type          | Notes                                        |
|---------------|---------------|----------------------------------------------|
| `id`          | bigserial (PK)| Auto-increment                               |
| `ts_recv`     | timestamptz   | When the collector received the message       |
| `inserted_at` | timestamptz   | DB insert time (default `now()`)             |
| `session_id`  | UUID (FK)     | References `collector_session`               |
| `venue`       | text          | Always `polymarket`                          |
| `ws_url`      | text          | Websocket URL                                |
| `market`      | text          | Extracted from message                       |
| `asset_id`    | text          | Extracted from message                       |
| `event_type`  | text          | `book`, `price_change`, `system`, etc.       |
| `ts_venue_ms`      | bigint        | Venue timestamp (epoch ms) if present             |
| `payload`          | jsonb         | Full raw message                                  |
| `dedupe_key`       | text (UNIQUE) | Deterministic key for idempotent inserts          |
| `received_at_utc`  | timestamptz   | Collector-side ingest time (NOT NULL, migration)  |
| `ws_seq`           | bigint        | WS sequence number if present (migration)         |

**Indexes on `raw_ws_event`:**

| Index                                  | Columns                       | Purpose                   |
|----------------------------------------|-------------------------------|---------------------------|
| `uq_raw_ws_event_dedupe_key`          | `dedupe_key`                  | Uniqueness / dedupe       |
| `ix_raw_ws_event_market_ts`           | `market`, `ts_recv DESC`      | Query by market + time    |
| `ix_raw_ws_event_session_ts`          | `session_id`, `ts_recv DESC`  | Query by session          |
| `ix_raw_ws_event_ts_venue_ms`         | `ts_venue_ms`                 | Venue-time analysis       |
| `ix_raw_ws_event_asset_ts_venue`      | `asset_id`, `ts_venue_ms`     | Per-asset time series     |
| `ix_raw_ws_event_market_ts_venue`     | `market`, `ts_venue_ms`       | Per-market venue time     |
| `ix_raw_ws_event_evtype_ts_venue`     | `event_type`, `ts_venue_ms`   | Filter by event type      |

### `rotator_state`

Tracks the current rotation target per series (observable + restart-friendly).

| Column              | Type          | Notes                                   |
|---------------------|---------------|-----------------------------------------|
| `series_prefix`     | text (PK)     | e.g. `btc-updown-5m`                   |
| `interval_seconds`  | int           | 300, 900, or 86400                      |
| `tz`                | text          | IANA timezone used                      |
| `current_slug`      | text          | Active market slug                      |
| `current_bucket_ts` | bigint        | UTC unix of current bucket start        |
| `current_asset_ids` | jsonb         | Array of asset token IDs                |
| `updated_at`        | timestamptz   | Last upsert time                        |

### `rotator_targets`

Immutable audit log of every rotation decision (first insert wins).

| Column          | Type          | Notes                                    |
|-----------------|---------------|------------------------------------------|
| `series_prefix` | text          | Composite PK part 1                      |
| `bucket_ts`     | bigint        | Composite PK part 2                      |
| `slug`          | text          | Market slug used for this bucket         |
| `event_start`   | timestamptz   | Gamma API `event_start_time` (nullable)  |
| `asset_ids`     | jsonb         | Array of asset token IDs                 |
| `created_at`    | timestamptz   | When this row was first inserted         |

---

## Dedupe Key Rules

| Event type       | Key format                                                       | Uniqueness source                    |
|------------------|------------------------------------------------------------------|--------------------------------------|
| `book`           | `polymarket:book:{market}:{asset_id}:{hash}`                    | Polymarket's own `hash` field        |
| `price_change`   | `polymarket:price_change:{market}:{timestamp}:{sha256}`          | Timestamp + sorted inner hashes      |
| Other events     | `polymarket:{event_type}:{market}:{sha256}`                      | SHA-256 of canonical JSON payload    |
| System events    | `polymarket:system:{kind}:{session_id}:{ts_trunc}`              | Truncated to second (max 1/sec/kind) |

---

## Project Structure

```
src/pm_collector/
├── __init__.py      # Package marker
├── cli.py           # Entry points: pm-init-db, pm-collect
├── collector.py     # WS loop with reconnect + rotation orchestrator
├── config.py        # Env var loading + Config dataclass + series_list()
├── db.py            # Postgres helpers: inserts, rotator state, audit log
├── dedupe.py        # Deterministic dedupe key generation
├── rotator.py       # Time buckets, slug derivation, Gamma fetch, fallback chain
└── schema.sql       # DDL (tables, indexes, additive migrations)
```

---

## Running Tests

All tests are mock-only (no real Postgres or network calls required).

```bash
# Full suite (coverage flags are added automatically via pyproject.toml addopts)
uv run pytest -v

# Run a specific test file
uv run pytest tests/test_rotator_fallback.py -v

# Run tests matching a keyword
uv run pytest -k "dedupe" -v
```

---

## Verifying It Works

```sql
-- Check sessions
SELECT session_id, started_at, ended_at
  FROM collector_session
 ORDER BY started_at DESC LIMIT 5;

-- Count events by type
SELECT event_type, count(*)
  FROM raw_ws_event
 GROUP BY event_type;

-- Check for duplicates (should return 0 rows)
SELECT dedupe_key, count(*)
  FROM raw_ws_event
 GROUP BY dedupe_key
HAVING count(*) > 1;

-- Check current rotator state per series
SELECT series_prefix, current_slug, current_bucket_ts, updated_at
  FROM rotator_state;

-- Audit: rotation decisions over time
SELECT series_prefix, bucket_ts, slug, created_at
  FROM rotator_targets
 ORDER BY created_at DESC LIMIT 20;

-- Database size
SELECT pg_size_pretty(pg_database_size('pm_data'));
```
