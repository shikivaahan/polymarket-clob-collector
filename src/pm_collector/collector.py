"""
Websocket collector loop with reconnect + exponential backoff.

Connects to the Polymarket CLOB websocket, subscribes to a single asset,
and writes every raw message into Postgres via db.insert_event().
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

import websockets
import websockets.exceptions

from pm_collector.config import Config
from pm_collector.db import get_connection, insert_event
from pm_collector.dedupe import dedupe_key, system_dedupe_key

log = logging.getLogger("pm_collector")


# ── helpers ──────────────────────────────────────────────────

def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _log_system_event(
    conn,
    *,
    session_id: uuid.UUID,
    ws_url: str,
    kind: str,
    message: str,
) -> None:
    """Write a system event (connect / disconnect / reconnect) to raw_ws_event."""
    ts = _now_utc()
    payload = {"kind": kind, "message": message}
    dkey = system_dedupe_key(kind, str(session_id), ts)
    inserted = insert_event(
        conn,
        session_id=session_id,
        ws_url=ws_url,
        market=None,
        asset_id=None,
        event_type="system",
        ts_venue_ms=None,
        payload=payload,
        dedupe_key=dkey,
    )
    if inserted:
        log.info("system event: %s – %s", kind, message)


# ── main loop ────────────────────────────────────────────────

async def run_collector(
    config: Config,
    conn,
    session_id: uuid.UUID,
) -> None:
    """
    Outer loop: connect → subscribe → read messages → insert.
    On failure: log disconnect, backoff, reconnect.
    """
    backoff = config.reconnect_base_s
    inserted_total = 0
    duplicate_total = 0
    msg_count = 0

    while True:
        try:
            log.info("Connecting to %s …", config.ws_url)
            async with websockets.connect(config.ws_url) as ws:
                # Reset backoff on successful connect
                backoff = config.reconnect_base_s

                _log_system_event(
                    conn,
                    session_id=session_id,
                    ws_url=config.ws_url,
                    kind="connect",
                    message=f"Connected to {config.ws_url}",
                )

                # Subscribe
                sub_msg = json.dumps(config.subscribe_msg())
                await ws.send(sub_msg)
                log.info("Subscribed: %s", sub_msg)

                # Read loop
                async for raw in ws:
                    msg_count += 1
                    ts_recv = _now_utc()

                    try:
                        parsed = json.loads(raw)
                    except json.JSONDecodeError:
                        log.warning("Non-JSON message (len=%d), skipping", len(raw))
                        continue

                    # Server may send a single dict or a list of dicts
                    msgs = parsed if isinstance(parsed, list) else [parsed]

                    for msg in msgs:
                        if not isinstance(msg, dict):
                            log.warning("Non-dict element in message, skipping: %s", type(msg))
                            continue

                        # Extract fields
                        event_type = msg.get("event_type", "unknown")
                        market = msg.get("market")
                        asset_id = msg.get("asset_id")
                        ts_str = msg.get("timestamp")
                        ts_venue_ms = int(ts_str) if ts_str else None

                        # Compute dedupe key
                        dkey = dedupe_key(msg)

                        # Insert (idempotent)
                        was_inserted = insert_event(
                            conn,
                            session_id=session_id,
                            ws_url=config.ws_url,
                            market=market,
                            asset_id=asset_id,
                            event_type=event_type,
                            ts_venue_ms=ts_venue_ms,
                            payload=msg,
                            dedupe_key=dkey,
                        )

                        if was_inserted:
                            inserted_total += 1
                        else:
                            duplicate_total += 1

                    # Periodic stats (every 100 messages)
                    if msg_count % 100 == 0:
                        log.info(
                            "Stats: messages=%d inserted=%d duplicates=%d",
                            msg_count,
                            inserted_total,
                            duplicate_total,
                        )

        except (
            websockets.exceptions.ConnectionClosed,
            websockets.exceptions.WebSocketException,
            OSError,
        ) as exc:
            _log_system_event(
                conn,
                session_id=session_id,
                ws_url=config.ws_url,
                kind="disconnect",
                message=str(exc),
            )
            log.warning("Disconnected: %s", exc)

        except Exception as exc:
            _log_system_event(
                conn,
                session_id=session_id,
                ws_url=config.ws_url,
                kind="disconnect",
                message=f"Unexpected: {exc!r}",
            )
            log.exception("Unexpected error")

        # ── Backoff before reconnect ─────────────────────────
        jitter = random.uniform(0, backoff * 0.3)
        wait = backoff + jitter
        log.info("Reconnecting in %.1f s …", wait)
        await asyncio.sleep(wait)
        backoff = min(backoff * 2, config.reconnect_max_s)

        _log_system_event(
            conn,
            session_id=session_id,
            ws_url=config.ws_url,
            kind="reconnect",
            message=f"Reconnecting (backoff was {wait:.1f}s)",
        )
