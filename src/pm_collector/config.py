"""
Configuration loader.

Reads from environment variables (and .env file via python-dotenv).
All tunables live here so they're easy to find and change.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

from dotenv import load_dotenv


# Interval → default prefix mapping
_DEFAULT_PREFIXES: dict[int, str] = {
    300: "btc-updown-5m",
    900: "btc-updown-15m",
    3600: "btc-updown-60m",
    86400: "bitcoin-up-or-down-on-february-19",
}


@dataclass(frozen=True)
class Config:
    database_url: str
    ws_url: str

    # ── Rotator settings ────────────────────────────────────
    gamma_base: str = "https://gamma-api.polymarket.com"
    tz: str = "America/New_York"
    rotate_buffer_seconds: int = 2
    intervals_enabled: tuple[int, ...] = (300, 900, 86400)
    prefix_5m: str = "btc-updown-5m"
    prefix_15m: str = "btc-updown-15m"
    prefix_60m: str = "btc-updown-60m"
    prefix_1d: str = "bitcoin-up-or-down-on-february-19"

    # ── Reconnect tunables ──────────────────────────────────
    reconnect_base_s: float = 1.0
    reconnect_max_s: float = 60.0

    def series_list(self) -> list:
        """Build a list of Series objects from enabled intervals + prefixes.

        Import here to avoid circular imports.
        """
        from pm_collector.rotator import Series

        _prefix_map: dict[int, str] = {
            300: self.prefix_5m,
            900: self.prefix_15m,
            3600: self.prefix_60m,
            86400: self.prefix_1d,
        }

        series = []
        for interval in self.intervals_enabled:
            prefix = _prefix_map.get(interval, f"unknown-{interval}")
            # Daily (86400) uses Mode B: fixed slug, no timestamp suffix
            # TODO: if daily slugs become timestamped, switch to timestamp_suffix=True
            ts_suffix = interval != 86400
            series.append(Series(
                prefix=prefix,
                interval_seconds=interval,
                timestamp_suffix=ts_suffix,
            ))
        return series


def load_config() -> Config:
    """Load and validate configuration from env vars / .env file."""
    load_dotenv()  # reads .env if present, does not override existing env

    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is not set. Copy .env.example to .env and set "
            "DATABASE_URL to a valid postgresql+psycopg:// connection string. "
            "See README → Prerequisites for the database setup."
        )
    ws_url = os.environ.get(
        "PM_WS_URL",
        os.environ.get(
            "WS_URL",
            "wss://ws-subscriptions-clob.polymarket.com/ws/market",
        ),
    )
    gamma_base = os.environ.get(
        "PM_GAMMA_BASE",
        "https://gamma-api.polymarket.com",
    )
    tz = os.environ.get("PM_TZ", "America/New_York")
    rotate_buffer = int(os.environ.get("PM_ROTATE_BUFFER_SECONDS", "2"))
    prefix_5m = os.environ.get("PM_MARKET_PREFIX_5M", "btc-updown-5m")
    prefix_15m = os.environ.get("PM_MARKET_PREFIX_15M", "btc-updown-15m")
    prefix_60m = os.environ.get("PM_MARKET_PREFIX_60M", "btc-updown-60m")
    prefix_1d = os.environ.get(
        "PM_MARKET_PREFIX_1D", "bitcoin-up-or-down-on-february-19",
    )

    # Parse enabled intervals
    single = os.environ.get("PM_INTERVAL_SECONDS")
    if single:
        intervals_enabled = (int(single),)
    else:
        raw = os.environ.get("PM_INTERVALS_ENABLED", "300,900,86400")
        intervals_enabled = tuple(int(x.strip()) for x in raw.split(","))

    return Config(
        database_url=database_url,
        ws_url=ws_url,
        gamma_base=gamma_base,
        tz=tz,
        rotate_buffer_seconds=rotate_buffer,
        intervals_enabled=intervals_enabled,
        prefix_5m=prefix_5m,
        prefix_15m=prefix_15m,
        prefix_60m=prefix_60m,
        prefix_1d=prefix_1d,
    )
