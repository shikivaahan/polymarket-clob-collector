"""
Configuration loader.

Reads from environment variables (and .env file via python-dotenv).
All tunables live here so they're easy to find and change.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv


@dataclass(frozen=True)
class Config:
    database_url: str
    ws_url: str
    asset_id: str
    market: str | None

    # ── Reconnect tunables ──────────────────────────────────
    reconnect_base_s: float = 1.0
    reconnect_max_s: float = 60.0

    # ── Subscribe message shape ─────────────────────────────
    # Polymarket CLOB WS expects exactly this JSON on connect.
    # If the upstream API changes the field name, edit here.
    def subscribe_msg(self) -> dict:
        return {
            "type": "subscribe",
            "channel": "market",
            "assets_ids": [self.asset_id],
        }


def load_config() -> Config:
    """Load and validate configuration from env vars / .env file."""
    load_dotenv()  # reads .env if present, does not override existing env

    database_url = os.environ.get(
        "DATABASE_URL",
        "postgresql://pm_collector:zxcv@localhost:5432/pm_data",
    )
    ws_url = os.environ.get(
        "WS_URL",
        "wss://ws-subscriptions-clob.polymarket.com/ws/market",
    )
    asset_id = os.environ.get("ASSET_ID", "")
    market = os.environ.get("MARKET") or None

    if not asset_id:
        raise SystemExit(
            "ASSET_ID env var is required. "
            "Set it in .env or export it before running."
        )

    return Config(
        database_url=database_url,
        ws_url=ws_url,
        asset_id=asset_id,
        market=market,
    )
