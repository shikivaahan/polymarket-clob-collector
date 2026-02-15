# Polymarket CLOB Websocket Collector (v0)

Minimal, restart-proof raw data collector for Polymarket CLOB websocket events.
Connects to one asset, captures every websocket message as JSONB in Postgres,
and enforces idempotency at the database level via deterministic dedupe keys.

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

uv sync
```

### 2. Configure

```bash
cp .env.example .env
# Edit .env if you need to change DATABASE_URL, ASSET_ID, etc.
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
2. Connect to the Polymarket websocket and subscribe to the configured asset.
3. Insert every received message into `raw_ws_event` with an `ON CONFLICT DO NOTHING` guard.
4. On disconnect, wait with exponential backoff (1 s → 60 s cap) and reconnect.
5. On `Ctrl+C`, mark the session as ended and exit cleanly.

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

<!-- coverage-start -->
```
Name                            Stmts   Miss  Cover   Missing
-------------------------------------------------------------
src/pm_collector/__init__.py        0      0   100%
src/pm_collector/cli.py            33      0   100%
src/pm_collector/collector.py      74      6    92%   145, 166-174, 181-183
src/pm_collector/config.py         23      0   100%
src/pm_collector/db.py             26      0   100%
src/pm_collector/dedupe.py         25      0   100%
-------------------------------------------------------------
TOTAL                             181      6    97%
```

**71 tests, 97% line coverage** — all modules tested (mock-only, no Postgres required).
<!-- coverage-end -->

## Environment Variables

| Variable       | Required | Default                                                       | Description                          |
|----------------|----------|---------------------------------------------------------------|--------------------------------------|
| `DATABASE_URL` | No       | `postgresql://pm_collector:zxcv@localhost:5432/pm_data`       | Postgres connection string           |
| `WS_URL`       | No       | `wss://ws-subscriptions-clob.polymarket.com/ws/market`        | Websocket endpoint                   |
| `ASSET_ID`     | **Yes**  | —                                                             | Polymarket asset token ID            |
| `MARKET`       | No       | —                                                             | Market condition ID (hex)            |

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

## Project Structure

```
src/pm_collector/
├── __init__.py      # Package marker
├── cli.py           # Entry points: pm-init-db, pm-collect
├── collector.py     # Websocket loop with reconnect
├── config.py        # Env var loading + Config dataclass
├── db.py            # Postgres connection + insert helpers
├── dedupe.py        # Deterministic dedupe key generation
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
