"""
CLI entry points.

  pm-init-db   – create/update the Postgres schema
  pm-collect   – start the websocket collector with rotator
"""
from __future__ import annotations

import asyncio
import logging
import sys


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )


# ── pm-init-db ───────────────────────────────────────────────

def init_db() -> None:
    """Create tables and indexes (idempotent)."""
    _setup_logging()

    import os
    from dotenv import load_dotenv
    from pm_collector.db import get_connection, init_schema, ensure_schema_up_to_date

    load_dotenv()
    database_url = os.environ.get(
        "DATABASE_URL",
        "postgresql://pm_collector:zxcv@localhost:5432/pm_data",
    )
    conn = get_connection(database_url)
    try:
        init_schema(conn)
        ensure_schema_up_to_date(conn)
    finally:
        conn.close()


# ── pm-collect ───────────────────────────────────────────────

def collect() -> None:
    """Start the websocket collector with rotator (blocks forever, Ctrl+C to stop)."""
    _setup_logging()
    log = logging.getLogger("pm_collector")

    from pm_collector.config import load_config
    from pm_collector.db import get_connection, create_session, end_session, ensure_schema_up_to_date
    from pm_collector.collector import run_with_rotation
    from pm_collector.rotator import Rotator

    cfg = load_config()
    conn = get_connection(cfg.database_url)
    ensure_schema_up_to_date(conn)
    session_id = create_session(conn, cfg.ws_url, None, "rotator")

    rotator = Rotator(
        series=cfg.series_list(),
        gamma_base=cfg.gamma_base,
        tz=cfg.tz,
        rotate_buffer_seconds=cfg.rotate_buffer_seconds,
        conn=conn,
    )

    try:
        asyncio.run(run_with_rotation(cfg, conn, session_id, rotator))
    except KeyboardInterrupt:
        log.info("Interrupted – shutting down.")
    finally:
        end_session(conn, session_id)
        conn.close()
        log.info("Done.")
