# Database Schema

Source of truth: [src/pm_collector/schema.sql](src/pm_collector/schema.sql)

This project uses an idempotent PostgreSQL schema. The DDL can be run multiple times safely because it uses `CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`, and additive `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` statements.

## Extension

- `pgcrypto` for `gen_random_uuid()`.

## Tables

### `collector_session`

Tracks each collector run for debugging and restart handling.

| Column | Type | Notes |
|---|---|---|
| `session_id` | `UUID` | Primary key, defaults to `gen_random_uuid()` |
| `started_at` | `TIMESTAMPTZ` | Not null, defaults to `now()` |
| `ended_at` | `TIMESTAMPTZ` | Set when the session ends cleanly |
| `venue` | `TEXT` | Not null, defaults to `polymarket` |
| `ws_url` | `TEXT` | WebSocket URL used by the session |
| `market` | `TEXT` | Optional market label |
| `asset_id` | `TEXT` | Optional asset label |
| `notes` | `TEXT` | Optional free-form notes |

### `raw_ws_event`

Stores one row per websocket message received.

| Column | Type | Notes |
|---|---|---|
| `id` | `BIGSERIAL` | Primary key |
| `ts_recv` | `TIMESTAMPTZ` | Not null, defaults to `now()` |
| `session_id` | `UUID` | Not null, foreign key to `collector_session(session_id)` |
| `venue` | `TEXT` | Not null, defaults to `polymarket` |
| `ws_url` | `TEXT` | WebSocket URL used when the event was received |
| `market` | `TEXT` | Optional market label |
| `asset_id` | `TEXT` | Optional asset ID |
| `event_type` | `TEXT` | Not null, event kind such as `book` or `price_change` |
| `ts_venue_ms` | `BIGINT` | Optional venue timestamp in milliseconds |
| `payload` | `JSONB` | Not null, raw websocket payload |
| `dedupe_key` | `TEXT` | Not null, unique idempotency key |
| `inserted_at` | `TIMESTAMPTZ` | Added by migration, defaults to `now()` |
| `received_at_utc` | `TIMESTAMPTZ` | Added by migration, not null, defaults to `now()` |
| `ws_seq` | `BIGINT` | Optional websocket sequence number |

Indexes and constraints:

- Unique index on `dedupe_key`
- Index on `(market, ts_recv DESC)`
- Index on `(session_id, ts_recv DESC)`
- Index on `ts_venue_ms`
- Index on `(asset_id, ts_venue_ms)`
- Index on `(market, ts_venue_ms)`
- Index on `(event_type, ts_venue_ms)`

### `rotator_state`

Stores the latest resolved target for each market series so the collector can recover after a restart.

| Column | Type | Notes |
|---|---|---|
| `series_prefix` | `TEXT` | Primary key |
| `interval_seconds` | `INT` | Not null |
| `tz` | `TEXT` | Not null |
| `current_slug` | `TEXT` | Not null |
| `current_bucket_ts` | `BIGINT` | Not null |
| `current_asset_ids` | `JSONB` | Not null |
| `updated_at` | `TIMESTAMPTZ` | Not null, defaults to `now()` |

### `rotator_targets`

Audit log of rotation decisions.

| Column | Type | Notes |
|---|---|---|
| `series_prefix` | `TEXT` | Part of the primary key |
| `bucket_ts` | `BIGINT` | Part of the primary key |
| `slug` | `TEXT` | Not null |
| `event_start` | `TIMESTAMPTZ` | Optional start time from Gamma |
| `asset_ids` | `JSONB` | Not null |
| `created_at` | `TIMESTAMPTZ` | Not null, defaults to `now()` |

## Relationships

- `raw_ws_event.session_id` references `collector_session.session_id`
- `rotator_state` and `rotator_targets` are keyed by `series_prefix`
