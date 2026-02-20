"""
Websocket collector loop with reconnect + exponential backoff.

Connects to the Polymarket CLOB websocket, subscribes to asset IDs
determined by the rotator, and writes every raw message into Postgres
via db.insert_event().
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
from pm_collector.db import get_connection, insert_event, upsert_rotator_state, upsert_rotator_target
from pm_collector.dedupe import dedupe_key, system_dedupe_key
from pm_collector.rotator import Rotator, subscribe_msg

log = logging.getLogger("pm_collector")


# ── helpers ──────────────────────────────────────────────────

def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _extract_ws_seq(msg: dict) -> int | None:
    """Best-effort extraction of a monotonic sequence number from the message.

    Checks common top-level keys: seq, sequence, offset.
    Returns the integer value, or None if absent / not int-like.
    """
    for key in ("seq", "sequence", "offset"):
        val = msg.get(key)
        if val is not None:
            try:
                return int(val)
            except (TypeError, ValueError):
                return None
    return None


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
        received_at_utc=ts,
    )
    if inserted:
        log.info("system event: %s – %s", kind, message)


# ── main loop ────────────────────────────────────────────────

async def run_collector(
    config: Config,
    conn,
    session_id: uuid.UUID,
    asset_ids: list[str],
    stop_event: asyncio.Event | None = None,
) -> None:
    """
    Outer loop: connect → subscribe → read messages → insert.
    On failure: log disconnect, backoff, reconnect.

    If *stop_event* is set, break out of the loop cleanly (used by the
    rotation orchestrator to signal a target change).
    """
    backoff = config.reconnect_base_s
    inserted_total = 0
    duplicate_total = 0
    msg_count = 0

    while True:
        if stop_event and stop_event.is_set():
            log.info("Stop event received — exiting collector loop.")
            return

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

                # Subscribe with all asset_ids
                sub = subscribe_msg(asset_ids)
                sub_json = json.dumps(sub)
                await ws.send(sub_json)
                log.info("Subscribed: %s", sub_json)

                # Read loop
                async for raw in ws:
                    # Check stop_event between messages
                    if stop_event and stop_event.is_set():
                        log.info("Stop event received mid-stream — closing WS.")
                        return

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

                        # Best-effort WS sequence extraction
                        ws_seq = _extract_ws_seq(msg)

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
                            received_at_utc=ts_recv,
                            ws_seq=ws_seq,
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
        if stop_event and stop_event.is_set():
            log.info("Stop event received — skipping reconnect.")
            return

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


# ── Rotation orchestrator ────────────────────────────────────

async def run_with_rotation(
    config: Config,
    conn,
    session_id: uuid.UUID,
    rotator: Rotator,
) -> None:
    """
    Orchestrator loop: compute targets via rotator, run collector until
    the next rotation boundary, then reconnect with updated asset_ids.
    """
    while True:
        now = _now_utc()
        targets = rotator.get_targets(now)
        asset_ids = rotator.all_asset_ids()

        if not asset_ids:
            log.error("No asset_ids resolved — retrying in 10s.")
            await asyncio.sleep(10)
            continue

        # Persist rotator state + audit log for each target
        for t in targets:
            try:
                upsert_rotator_state(
                    conn,
                    series_prefix=t.prefix,
                    interval_seconds=t.interval_seconds,
                    tz=config.tz,
                    current_slug=t.slug,
                    current_bucket_ts=t.bucket_ts,
                    current_asset_ids=list(t.asset_ids),
                )
                upsert_rotator_target(
                    conn,
                    series_prefix=t.prefix,
                    bucket_ts=t.bucket_ts,
                    slug=t.slug,
                    event_start=None,
                    asset_ids=list(t.asset_ids),
                )
            except Exception as exc:
                log.warning("Failed to upsert rotator state for %s: %s", t.prefix, exc)

        log.info(
            "Rotation targets: %s",
            [(t.prefix, t.slug, t.asset_ids) for t in targets],
        )
        log.info("Subscribing to %d asset_ids: %s", len(asset_ids), asset_ids)

        # Compute sleep until next rotation
        sleep_secs = rotator.next_wakeup(_now_utc())
        log.info("Next rotation in %.1f s", sleep_secs)

        # Run collector until rotation timer fires
        stop_event = asyncio.Event()

        async def _rotation_timer():
            await asyncio.sleep(sleep_secs)
            stop_event.set()

        timer_task = asyncio.create_task(_rotation_timer())
        collector_task = asyncio.create_task(
            run_collector(config, conn, session_id, asset_ids, stop_event)
        )

        done, pending = await asyncio.wait(
            [timer_task, collector_task],
            return_when=asyncio.FIRST_COMPLETED,
        )

        # Ensure both tasks are cleaned up
        stop_event.set()
        for task in pending:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        log.info("Rotation cycle complete — refreshing targets.")
