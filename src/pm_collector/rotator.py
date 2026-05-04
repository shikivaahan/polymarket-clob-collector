"""
Deterministic rotator for Polymarket WS collector.

Computes the active market slug from wall-clock time, fetches market info
from the Gamma API, and manages rotation across interval boundaries.
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from pm_collector.db import load_rotator_state

log = logging.getLogger("pm_collector.rotator")


# ── Data types ───────────────────────────────────────────────


@dataclass(frozen=True)
class Series:
    """A market series definition (e.g. btc-updown-5m, 300s interval)."""
    prefix: str
    interval_seconds: int
    timestamp_suffix: bool = True


@dataclass(frozen=True)
class MarketInfo:
    """Parsed response from Gamma /markets/slug/<slug> endpoint."""
    event_start_time: datetime
    asset_ids: tuple[str, ...]
    raw_json: dict[str, Any]


@dataclass(frozen=True)
class Target:
    """A resolved market target with slug, asset IDs, and bucket info."""
    slug: str
    asset_ids: tuple[str, ...]
    bucket_ts: int
    interval_seconds: int
    prefix: str


# ── Pure functions ───────────────────────────────────────────


def compute_bucket_start(now: datetime, interval_seconds: int) -> int:
    """Floor *now* (any timezone) to the nearest interval boundary in UTC unix seconds."""
    utc_ts = int(now.timestamp())
    return (utc_ts // interval_seconds) * interval_seconds


def bucket_start_to_utc_unix(dt: datetime) -> int:
    """Convert a timezone-aware datetime to a UTC unix timestamp (integer seconds)."""
    return int(dt.timestamp())


def slug_for_bucket(
    prefix: str,
    bucket_ts: int,
    timestamp_suffix: bool = True,
) -> str:
    """Build a market slug from prefix and bucket timestamp.

    If *timestamp_suffix* is False (e.g. daily/1D markets), return the prefix as-is.
    """
    if not timestamp_suffix:
        return prefix
    return f"{prefix}-{bucket_ts}"


# ── Gamma API fetch ──────────────────────────────────────────


def fetch_market_info(gamma_base: str, slug: str) -> MarketInfo:
    """Fetch market info from the Gamma API for a given slug.

    Raises on HTTP errors (4xx/5xx) or network failures.
    """
    url = f"{gamma_base}/markets/slug/{slug}"
    resp = httpx.get(url, timeout=10.0)
    resp.raise_for_status()
    data = resp.json()

    # Parse eventStartTime (ISO UTC string → aware datetime)
    est_str = data["eventStartTime"]
    event_start_time = datetime.fromisoformat(est_str.replace("Z", "+00:00"))

    # Parse clobTokenIds (stringified JSON array → tuple of strings)
    clob_raw = data["clobTokenIds"]
    token_ids = tuple(json.loads(clob_raw))

    return MarketInfo(
        event_start_time=event_start_time,
        asset_ids=token_ids,
        raw_json=data,
    )


def fetch_market_info_with_retry(
    gamma_base: str,
    slug: str,
    *,
    max_attempts: int = 5,
    initial_backoff: float = 0.5,
) -> MarketInfo | None:
    """Fetch market info with exponential backoff retry.

    Returns None if all attempts fail.
    """
    backoff = initial_backoff
    for attempt in range(1, max_attempts + 1):
        try:
            return fetch_market_info(gamma_base, slug)
        except Exception as exc:
            if attempt == max_attempts:
                log.error(
                    "fetch_market_info failed after %d attempts for slug=%s: %s",
                    max_attempts, slug, exc,
                )
                return None
            log.warning(
                "fetch_market_info attempt %d/%d failed for slug=%s: %s — retrying in %.1fs",
                attempt, max_attempts, slug, exc, backoff,
            )
            time.sleep(backoff)
            backoff *= 2
    return None  # unreachable but satisfies type checker


# ── Subscribe message helper ─────────────────────────────────


def subscribe_msg(asset_ids: list[str]) -> dict:
    """Build the WS subscribe message for the given asset IDs.

    Polymarket CLOB WS expects:
        {"type": "subscribe", "channel": "market", "assets_ids": [...]}
    """
    return {
        "type": "subscribe",
        "channel": "market",
        "assets_ids": asset_ids,
    }


# ── Rotator class ────────────────────────────────────────────


class Rotator:
    """Manages active market targets across multiple series/intervals.

    Computes bucket timestamps, fetches market info, tracks current state,
    and determines when rotation is needed.
    """

    def __init__(
        self,
        series: list[Series],
        gamma_base: str,
        tz: str = "America/New_York",
        rotate_buffer_seconds: int = 2,
        conn=None,
    ) -> None:
        self._series = series
        self._gamma_base = gamma_base
        self._tz = ZoneInfo(tz)
        self._buffer = rotate_buffer_seconds
        self._conn = conn
        # interval_seconds → current Target
        self._current: dict[int, Target] = {}

    def get_targets(self, now: datetime) -> list[Target]:
        """Compute/refresh targets for all series at *now*.

        Only fetches from Gamma when the bucket changes (or on first call).
        On fetch failure, keeps the previous target if available.
        """
        targets: list[Target] = []
        for s in self._series:
            bucket_ts = compute_bucket_start(now, s.interval_seconds)
            slug = slug_for_bucket(s.prefix, bucket_ts, s.timestamp_suffix)

            existing = self._current.get(s.interval_seconds)
            if existing and existing.bucket_ts == bucket_ts:
                targets.append(existing)
                continue

            # Bucket changed (or first call) — fetch from Gamma
            log.info(
                "Rotation: series=%s interval=%ds bucket_ts=%d slug=%s",
                s.prefix, s.interval_seconds, bucket_ts, slug,
            )
            info = fetch_market_info_with_retry(self._gamma_base, slug)
            if info is not None:
                target = Target(
                    slug=slug,
                    asset_ids=info.asset_ids,
                    bucket_ts=bucket_ts,
                    interval_seconds=s.interval_seconds,
                    prefix=s.prefix,
                )
                self._current[s.interval_seconds] = target
                targets.append(target)
                log.info(
                    "Fetched: slug=%s eventStartTime=%s asset_ids=%s",
                    slug, info.event_start_time.isoformat(), info.asset_ids,
                )
            elif existing:
                # Fetch failed — keep previous target
                log.warning(
                    "Fetch failed for slug=%s, keeping previous target slug=%s",
                    slug, existing.slug,
                )
                targets.append(existing)
            elif self._conn is not None:
                # No in-memory target — try DB fallback
                try:
                    state = load_rotator_state(
                        self._conn, series_prefix=s.prefix,
                    )
                except Exception as exc:
                    log.warning(
                        "DB fallback failed for series=%s: %s", s.prefix, exc,
                    )
                    state = None

                if state is not None:
                    target = Target(
                        slug=state["current_slug"],
                        asset_ids=tuple(state["current_asset_ids"]),
                        bucket_ts=state["current_bucket_ts"],
                        interval_seconds=s.interval_seconds,
                        prefix=s.prefix,
                    )
                    self._current[s.interval_seconds] = target
                    targets.append(target)
                    log.info(
                        "DB fallback: series=%s slug=%s asset_ids=%s",
                        s.prefix, target.slug, target.asset_ids,
                    )
                else:
                    log.error(
                        "Fetch failed for slug=%s and no DB fallback — skipping series %s",
                        slug, s.prefix,
                    )
            else:
                log.error(
                    "Fetch failed for slug=%s and no previous target — skipping series %s",
                    slug, s.prefix,
                )
        return targets

    def all_asset_ids(self) -> list[str]:
        """Return a flat list of all asset IDs across current targets."""
        ids: list[str] = []
        for target in self._current.values():
            ids.extend(target.asset_ids)
        return ids

    def needs_rotation(self, now: datetime) -> bool:
        """Return True if any timestamp-suffix series has a new bucket."""
        for s in self._series:
            if not s.timestamp_suffix:
                continue
            bucket_ts = compute_bucket_start(now, s.interval_seconds)
            existing = self._current.get(s.interval_seconds)
            if existing is None or existing.bucket_ts != bucket_ts:
                return True
        return False

    def next_wakeup(self, now: datetime) -> float:
        """Return seconds until the next rotation boundary + buffer.

        Only considers timestamp-suffix series. Returns float('inf') if none.
        """
        now_utc_ts = now.timestamp()
        min_sleep = float("inf")

        for s in self._series:
            if not s.timestamp_suffix:
                continue
            existing = self._current.get(s.interval_seconds)
            if existing is None:
                continue
            next_bucket_ts = existing.bucket_ts + s.interval_seconds
            wake_at = next_bucket_ts + self._buffer
            sleep_s = wake_at - now_utc_ts
            if sleep_s < min_sleep:
                min_sleep = sleep_s

        return max(0.0, min_sleep)
