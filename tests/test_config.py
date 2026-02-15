"""Tests for config.py – Config dataclass and load_config()."""
from __future__ import annotations

import os
from unittest.mock import patch

import pytest

from pm_collector.config import Config, load_config


# ── Config dataclass ─────────────────────────────────────────

class TestConfig:
    """Tests for the Config frozen dataclass."""

    def test_frozen(self):
        cfg = Config(
            database_url="postgres://...",
            ws_url="wss://...",
            asset_id="abc",
            market=None,
        )
        with pytest.raises(AttributeError):
            cfg.database_url = "changed"  # type: ignore[misc]

    def test_defaults(self):
        cfg = Config(
            database_url="postgres://...",
            ws_url="wss://...",
            asset_id="abc",
            market=None,
        )
        assert cfg.reconnect_base_s == 1.0
        assert cfg.reconnect_max_s == 60.0

    def test_subscribe_msg_shape(self):
        cfg = Config(
            database_url="x",
            ws_url="x",
            asset_id="tok-123",
            market="mkt-456",
        )
        msg = cfg.subscribe_msg()
        assert msg == {
            "type": "subscribe",
            "channel": "market",
            "assets_ids": ["tok-123"],
        }

    def test_subscribe_msg_contains_asset_id(self):
        cfg = Config(
            database_url="x",
            ws_url="x",
            asset_id="MY_ASSET",
            market=None,
        )
        assert cfg.subscribe_msg()["assets_ids"] == ["MY_ASSET"]


# ── load_config() ────────────────────────────────────────────

class TestLoadConfig:
    """Tests for load_config() – env var loading and validation."""

    @patch("pm_collector.config.load_dotenv")
    @patch.dict(os.environ, {"ASSET_ID": "tok-1"}, clear=True)
    def test_defaults_when_no_env(self, mock_dotenv):
        """DATABASE_URL and WS_URL should use defaults when unset."""
        cfg = load_config()
        assert cfg.database_url == "postgresql://pm_collector:zxcv@localhost:5432/pm_data"
        assert cfg.ws_url == "wss://ws-subscriptions-clob.polymarket.com/ws/market"
        assert cfg.asset_id == "tok-1"
        assert cfg.market is None

    @patch.dict(os.environ, {
        "ASSET_ID": "tok-2",
        "DATABASE_URL": "postgresql://custom:1234/db",
        "WS_URL": "wss://custom.ws/market",
        "MARKET": "0xabc",
    }, clear=True)
    def test_all_env_vars_set(self):
        cfg = load_config()
        assert cfg.database_url == "postgresql://custom:1234/db"
        assert cfg.ws_url == "wss://custom.ws/market"
        assert cfg.asset_id == "tok-2"
        assert cfg.market == "0xabc"

    @patch("pm_collector.config.load_dotenv")
    @patch.dict(os.environ, {}, clear=True)
    def test_asset_id_required(self, mock_dotenv):
        """load_config() must raise SystemExit when ASSET_ID is missing."""
        with pytest.raises(SystemExit, match="ASSET_ID"):
            load_config()

    @patch("pm_collector.config.load_dotenv")
    @patch.dict(os.environ, {"ASSET_ID": ""}, clear=True)
    def test_empty_asset_id_raises(self, mock_dotenv):
        """Empty ASSET_ID string should also raise SystemExit."""
        with pytest.raises(SystemExit, match="ASSET_ID"):
            load_config()

    @patch("pm_collector.config.load_dotenv")
    @patch.dict(os.environ, {"ASSET_ID": "tok-3", "MARKET": ""}, clear=True)
    def test_empty_market_becomes_none(self, mock_dotenv):
        """Empty string MARKET should become None."""
        cfg = load_config()
        assert cfg.market is None

    @patch.dict(os.environ, {"ASSET_ID": "tok-4"}, clear=True)
    @patch("pm_collector.config.load_dotenv")
    def test_load_dotenv_called(self, mock_dotenv):
        """Verify load_dotenv() is called to read .env files."""
        load_config()
        mock_dotenv.assert_called_once()
