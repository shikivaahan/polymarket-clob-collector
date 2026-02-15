"""
Deterministic dedupe-key generation for raw websocket events.

Keys are human-readable prefixed strings. The DB enforces uniqueness via a
UNIQUE index on raw_ws_event.dedupe_key, so duplicates are silently skipped.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime


def canonical_json(obj: object) -> str:
    """Stable JSON serialisation (sorted keys, no extra whitespace)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def sha256_hex(s: str) -> str:
    """SHA-256 hex digest of a UTF-8 string."""
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def dedupe_key(msg: dict) -> str:
    """
    Build a deterministic dedupe key from a parsed websocket message.

    Rules (from spec):
      - book event  → polymarket:book:{market}:{asset_id}:{hash}
      - price_change → polymarket:price_change:{market}:{timestamp}:{sha256(sorted hashes)}
      - anything else → polymarket:{event_type}:{market}:{sha256(canonical_json)}
    """
    event_type = msg.get("event_type", "unknown")
    market = msg.get("market", "")

    if event_type == "book" and "hash" in msg:
        asset_id = msg.get("asset_id", "")
        return f"polymarket:book:{market}:{asset_id}:{msg['hash']}"

    if event_type == "price_change" and "price_changes" in msg:
        timestamp = msg.get("timestamp", "")
        inner_hashes = sorted(
            pc["hash"]
            for pc in msg["price_changes"]
            if "hash" in pc
        )
        joined = ",".join(inner_hashes)
        digest = sha256_hex(joined)
        return f"polymarket:price_change:{market}:{timestamp}:{digest}"

    # Fallback: hash the entire payload
    digest = sha256_hex(canonical_json(msg))
    return f"polymarket:{event_type}:{market}:{digest}"


def system_dedupe_key(
    kind: str,
    session_id: str,
    ts_recv: datetime,
) -> str:
    """
    Dedupe key for collector-generated system events (connect/disconnect/reconnect).

    Truncates ts_recv to the second so that at most one event per kind per second
    is recorded (prevents duplicates on rapid reconnects).
    """
    ts_trunc = ts_recv.strftime("%Y%m%dT%H%M%S")
    return f"polymarket:system:{kind}:{session_id}:{ts_trunc}"
