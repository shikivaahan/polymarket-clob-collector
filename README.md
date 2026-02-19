# Polymarket CLOB Websocket Collector (v1 — Rotator)

Restart-proof raw data collector for Polymarket CLOB websocket events.
Subscribes to **multiple intervals simultaneously** (5 m / 15 m / 60 m / 1 D),
deterministically derives the current market slug from the clock, fetches
asset IDs from the Gamma API, and **auto-rotates** the WS subscription at every
interval boundary — keeping the collector subscribed forever with zero manual
intervention.

Every websocket message is stored as JSONB in Postgres with deterministic
dedupe keys for idempotent inserts.

## Prerequisites

- **Python 3.11+**
- **[uv](https://docs.astral.sh/uv/)** (Python package manager)
- **PostgreSQL 14+** running on localhost with a database and user ready:

```sql
-- Run once in psql as a superuser:
CREATE USER pm_collector WITH PASSWORD 'zxcv';
CREATE DATABASE pm_data OWNER pm_collector;
```

## Quick Start

### 1. Clone & install

```bash
git clone https://github.com/shikivaahan/Market-Making.git
cd Market-Making

uv venv
# Windows
.venv\Scripts\activate
# Linux / macOS
source .venv/bin/activate

uv pip install -e .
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

This creates the `collector_session` and `raw_ws_event` tables (idempotent — safe to run repeatedly).

### 4. Start collecting

```bash
uv run pm-collect
```

The collector will:
1. Create a new session in `collector_session`.
2. For each enabled interval, derive the current market slug from the UTC clock.
3. Fetch asset IDs for each slug from the Gamma API (with exponential-backoff retry).
4. Open a single websocket and subscribe to **all** asset IDs across all intervals.
5. Insert every received message into `raw_ws_event` with an `ON CONFLICT DO NOTHING` guard.
6. When any interval boundary arrives, gracefully stop the WS, re-derive slugs, re-fetch, and reconnect.
7. On disconnect / network error, wait with exponential backoff (1 s → 60 s cap) and reconnect.
8. On `Ctrl+C`, mark the session as ended and exit cleanly.

## How the Rotator Works

```
time ──────────────────────────────────────┐
                                           │
  compute_bucket_start(now, interval)      │  UTC floor
           │                               │
  slug_for_bucket(prefix, bucket_ts)       │  e.g. "btc-updown-5m-1718064000"
           │                               │
  fetch_market_info(gamma, slug)           │  Gamma API → asset IDs
           │                               │
  subscribe_msg(all_asset_ids)             │  single WS: all intervals combined
           │                               │
  next_wakeup(now) - buffer                │  sleep until rotation
           │                               │
  needs_rotation(now) == True  ──── reconnect with new slugs
```

- **5 m / 15 m / 60 m** — slug = `{prefix}-{unix_ts}`, rotates every interval.
- **1 D** — slug = `{prefix}` (fixed, no timestamp suffix); does **not** rotate (Mode B / TODO).

## Environment Variables

| Variable                   | Required | Default                                                  | Description                                       |
|----------------------------|----------|----------------------------------------------------------|---------------------------------------------------|
| `DATABASE_URL`             | No       | `postgresql://pm_collector:zxcv@localhost:5432/pm_data`  | Postgres connection string                        |
| `PM_WS_URL`               | No       | `wss://ws-subscriptions-clob.polymarket.com/ws/market`   | Websocket endpoint (falls back to `WS_URL`)       |
| `PM_GAMMA_BASE`           | No       | `https://gamma-api.polymarket.com`                       | Gamma API base URL                                |
| `PM_TZ`                   | No       | `America/New_York`                                       | IANA timezone for logging                         |
| `PM_ROTATE_BUFFER_SECONDS`| No       | `2`                                                      | Seconds before boundary to trigger rotation       |
| `PM_INTERVALS_ENABLED`    | No       | `300,900,3600,86400`                                     | Comma-separated interval seconds to collect       |
| `PM_INTERVAL_SECONDS`     | No       | —                                                        | Override: collect a single interval only           |
| `PM_MARKET_PREFIX_5M`     | No       | `btc-updown-5m`                                          | Slug prefix for 5-minute markets                  |
| `PM_MARKET_PREFIX_15M`    | No       | `btc-updown-15m`                                         | Slug prefix for 15-minute markets                 |
| `PM_MARKET_PREFIX_60M`    | No       | `btc-updown-60m`                                         | Slug prefix for 60-minute markets                 |
| `PM_MARKET_PREFIX_1D`     | No       | `bitcoin-up-or-down-on-february-19`                      | Slug prefix for daily market (Mode B — fixed)     |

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
| `session_id`  | UUID (FK)     | References `collector_session`               |
| `venue`       | text          | Always `polymarket`                          |
| `ws_url`      | text          | Websocket URL                                |
| `market`      | text          | Extracted from message                       |
| `asset_id`    | text          | Extracted from message                       |
| `event_type`  | text          | `book`, `price_change`, `system`, etc.       |
| `ts_venue_ms` | bigint        | Venue timestamp (epoch ms) if present        |
| `payload`     | jsonb         | Full raw message                             |
| `dedupe_key`  | text (UNIQUE) | Deterministic key for idempotent inserts     |

### Dedupe Key Rules

- **`book`**: `polymarket:book:{market}:{asset_id}:{hash}`
- **`price_change`**: `polymarket:price_change:{market}:{timestamp}:{sha256(sorted inner hashes)}`
- **Other**: `polymarket:{event_type}:{market}:{sha256(canonical_json(payload))}`
- **System events**: `polymarket:system:{kind}:{session_id}:{ts_recv_truncated_to_second}`

### `rotator_state`

Tracks the current rotation target per series (observable + restart-friendly).

| Column              | Type          | Notes                                   |
|---------------------|---------------|-----------------------------------------|
| `series_prefix`     | text (PK)     | e.g. `btc-updown-5m`                   |
| `interval_seconds`  | int           | 300, 900, 3600, or 86400               |
| `tz`                | text          | IANA timezone used                      |
| `current_slug`      | text          | Active market slug                      |
| `current_bucket_ts` | bigint        | UTC unix of current bucket start        |
| `current_asset_ids` | jsonb         | Array of asset token IDs                |
| `updated_at`        | timestamptz   | Last upsert time                        |

## Project Structure

```
src/pm_collector/
├── __init__.py      # Package marker
├── cli.py           # Entry points: pm-init-db, pm-collect
├── collector.py     # Websocket loop with reconnect + rotation orchestrator
├── config.py        # Env var loading + Config dataclass + series_list()
├── db.py            # Postgres connection + insert helpers + rotator state
├── dedupe.py        # Deterministic dedupe key generation
├── rotator.py       # Time buckets, slug derivation, Gamma fetch, Rotator class
└── schema.sql       # DDL (tables + indexes)
```

## Verifying It Works

```sql
-- Check sessions
SELECT * FROM collector_session ORDER BY started_at DESC LIMIT 5;

-- Count events
SELECT event_type, count(*) FROM raw_ws_event GROUP BY event_type;

-- Check for duplicates (should be 0)
SELECT dedupe_key, count(*) FROM raw_ws_event
GROUP BY dedupe_key HAVING count(*) > 1;
```
