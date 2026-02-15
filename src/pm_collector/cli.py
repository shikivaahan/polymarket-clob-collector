"""
CLI entry points.

  pm-init-db   – create/update the Postgres schema
  pm-collect   – start the websocket collector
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
    from pm_collector.db import get_connection, init_schema

    load_dotenv()
    database_url = os.environ.get(
        "DATABASE_URL",
        "postgresql://pm_collector:zxcv@localhost:5432/pm_data",
    )
    conn = get_connection(database_url)
    try:
        init_schema(conn)
    finally:
        conn.close()


# ── pm-collect ───────────────────────────────────────────────

def collect() -> None:
    """Start the websocket collector (blocks forever, Ctrl+C to stop)."""
    _setup_logging()
    log = logging.getLogger("pm_collector")

    from pm_collector.config import load_config
    from pm_collector.db import get_connection, create_session, end_session
    from pm_collector.collector import run_collector

    cfg = load_config()
    conn = get_connection(cfg.database_url)
    session_id = create_session(conn, cfg.ws_url, cfg.market, cfg.asset_id)

    try:
        asyncio.run(run_collector(cfg, conn, session_id))
    except KeyboardInterrupt:
        log.info("Interrupted – shutting down.")
    finally:
        end_session(conn, session_id)
        conn.close()
        log.info("Done.")
