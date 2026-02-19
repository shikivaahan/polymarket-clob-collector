"""
Database helpers.

Uses psycopg (v3) synchronously with autocommit for simple single-row inserts.
No ORM, no connection pool – minimal for v0.
"""
from __future__ import annotations

import importlib.resources
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg
import psycopg.sql


def get_connection(database_url: str) -> psycopg.Connection:
    """Open a new autocommit connection to Postgres."""
    return psycopg.connect(database_url, autocommit=True)


def init_schema(conn: psycopg.Connection) -> None:
    """Run schema.sql to create tables/indexes (idempotent)."""
    schema_sql = (
        importlib.resources.files("pm_collector")
        .joinpath("schema.sql")
        .read_text(encoding="utf-8")
    )
    conn.execute(psycopg.sql.SQL(schema_sql))  # type: ignore[arg-type]  # loaded from bundled schema.sql
    print("Schema initialised (or already up-to-date).")


def create_session(
    conn: psycopg.Connection,
    ws_url: str,
    market: str | None,
    asset_id: str,
) -> uuid.UUID:
    """Insert a new collector_session row and return its session_id."""
    row = conn.execute(
        """
        INSERT INTO collector_session (ws_url, market, asset_id)
        VALUES (%s, %s, %s)
        RETURNING session_id
        """,
        (ws_url, market, asset_id),
    ).fetchone()
    assert row is not None
    session_id: uuid.UUID = row[0]
    print(f"Session started: {session_id}")
    return session_id


def end_session(conn: psycopg.Connection, session_id: uuid.UUID) -> None:
    """Mark a collector_session as ended."""
    conn.execute(
        "UPDATE collector_session SET ended_at = now() WHERE session_id = %s",
        (session_id,),
    )
    print(f"Session ended: {session_id}")


def insert_event(
    conn: psycopg.Connection,
    *,
    session_id: uuid.UUID,
    ws_url: str,
    market: str | None,
    asset_id: str | None,
    event_type: str,
    ts_venue_ms: int | None,
    payload: Any,
    dedupe_key: str,
) -> bool:
    """
    Insert a raw_ws_event row. Returns True if inserted, False if duplicate.

    Uses ON CONFLICT (dedupe_key) DO NOTHING for idempotent inserts.
    """
    import psycopg.types.json  # noqa: ensure json adapter loaded

    cur = conn.execute(
        """
        INSERT INTO raw_ws_event
            (session_id, ws_url, market, asset_id,
             event_type, ts_venue_ms, payload, dedupe_key)
        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s)
        ON CONFLICT (dedupe_key) DO NOTHING
        """,
        (
            session_id,
            ws_url,
            market,
            asset_id,
            event_type,
            ts_venue_ms,
            psycopg.types.json.Jsonb(payload),
            dedupe_key,
        ),
    )
    return cur.rowcount == 1


# Public alias matching the table name for discoverability
insert_raw_ws_event = insert_event


def load_rotator_state(
    conn: psycopg.Connection,
    *,
    series_prefix: str,
) -> dict | None:
    """Load the most recent rotator_state row for *series_prefix*.

    Returns a dict with keys matching the DB columns, or None if not found.
    """
    row = conn.execute(
        """
        SELECT series_prefix, interval_seconds, tz,
               current_slug, current_bucket_ts, current_asset_ids
          FROM rotator_state
         WHERE series_prefix = %s
        """,
        (series_prefix,),
    ).fetchone()
    if row is None:
        return None
    return {
        "series_prefix": row[0],
        "interval_seconds": row[1],
        "tz": row[2],
        "current_slug": row[3],
        "current_bucket_ts": row[4],
        "current_asset_ids": row[5],
    }


def upsert_rotator_state(
    conn: psycopg.Connection,
    *,
    series_prefix: str,
    interval_seconds: int,
    tz: str,
    current_slug: str,
    current_bucket_ts: int,
    current_asset_ids: list[str],
) -> None:
    """Insert or update a rotator_state row for a given series.

    Uses ON CONFLICT (series_prefix) DO UPDATE for idempotent upserts.
    """
    import psycopg.types.json  # noqa: ensure json adapter loaded

    conn.execute(
        """
        INSERT INTO rotator_state
            (series_prefix, interval_seconds, tz,
             current_slug, current_bucket_ts, current_asset_ids)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (series_prefix) DO UPDATE SET
            interval_seconds   = EXCLUDED.interval_seconds,
            tz                 = EXCLUDED.tz,
            current_slug       = EXCLUDED.current_slug,
            current_bucket_ts  = EXCLUDED.current_bucket_ts,
            current_asset_ids  = EXCLUDED.current_asset_ids,
            updated_at         = now()
        """,
        (
            series_prefix,
            interval_seconds,
            tz,
            current_slug,
            current_bucket_ts,
            psycopg.types.json.Jsonb(current_asset_ids),
        ),
    )


def upsert_rotator_target(
    conn: psycopg.Connection,
    *,
    series_prefix: str,
    bucket_ts: int,
    slug: str,
    event_start: str | None,
    asset_ids: list[str],
) -> None:
    """Record a rotation decision in the rotator_targets audit table.

    Uses ON CONFLICT (series_prefix, bucket_ts) DO NOTHING — first insert wins.
    """
    import psycopg.types.json  # noqa: ensure json adapter loaded

    conn.execute(
        """
        INSERT INTO rotator_targets
            (series_prefix, bucket_ts, slug, event_start, asset_ids)
        VALUES (%s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (series_prefix, bucket_ts) DO NOTHING
        """,
        (
            series_prefix,
            bucket_ts,
            slug,
            event_start,
            psycopg.types.json.Jsonb(asset_ids),
        ),
    )
