"""Tests for pm_collector.config — happy paths + failure paths."""
from __future__ import annotations

import os
from unittest.mock import patch

import pytest

from pm_collector.config import Config, load_config


# ── Config dataclass ─────────────────────────────────────────

class TestConfigDataclass:
    def test_frozen_immutability(self):
        cfg = Config(
            database_url="postgresql://x",
            ws_url="wss://x",
        )
        with pytest.raises(AttributeError):
            cfg.ws_url = "changed"  # type: ignore[misc]

    def test_default_reconnect_values(self):
        cfg = Config(database_url="x", ws_url="x")
        assert cfg.reconnect_base_s == 1.0
        assert cfg.reconnect_max_s == 60.0

    def test_default_rotator_values(self):
        cfg = Config(database_url="x", ws_url="x")
        assert cfg.gamma_base == "https://gamma-api.polymarket.com"
        assert cfg.tz == "America/New_York"
        assert cfg.rotate_buffer_seconds == 2
        assert cfg.intervals_enabled == (300, 900, 86400)
        assert cfg.prefix_5m == "btc-updown-5m"
        assert cfg.prefix_15m == "btc-updown-15m"
        assert cfg.prefix_60m == "btc-updown-60m"
        assert cfg.prefix_1d == "bitcoin-up-or-down-on-february-19"


class TestSeriesList:
    def test_default_three_series(self):
        cfg = Config(database_url="x", ws_url="x")
        series = cfg.series_list()
        assert len(series) == 3
        prefixes = [s.prefix for s in series]
        assert "btc-updown-5m" in prefixes
        assert "btc-updown-15m" in prefixes
        assert "bitcoin-up-or-down-on-february-19" in prefixes

    def test_60m_opt_in(self):
        """60m is not in defaults but can be explicitly enabled."""
        cfg = Config(database_url="x", ws_url="x", intervals_enabled=(300, 900, 3600, 86400))
        series = cfg.series_list()
        assert len(series) == 4
        prefixes = [s.prefix for s in series]
        assert "btc-updown-60m" in prefixes

    def test_5m_series_has_timestamp_suffix(self):
        cfg = Config(database_url="x", ws_url="x")
        series = cfg.series_list()
        s5m = [s for s in series if s.interval_seconds == 300][0]
        assert s5m.timestamp_suffix is True

    def test_1d_series_no_timestamp_suffix(self):
        cfg = Config(database_url="x", ws_url="x")
        series = cfg.series_list()
        s1d = [s for s in series if s.interval_seconds == 86400][0]
        assert s1d.timestamp_suffix is False

    def test_single_interval(self):
        cfg = Config(database_url="x", ws_url="x", intervals_enabled=(300,))
        series = cfg.series_list()
        assert len(series) == 1
        assert series[0].prefix == "btc-updown-5m"

    def test_custom_prefix(self):
        cfg = Config(database_url="x", ws_url="x", prefix_5m="custom-5m",
                     intervals_enabled=(300,))
        series = cfg.series_list()
        assert series[0].prefix == "custom-5m"


# ── load_config – happy paths ────────────────────────────────

class TestLoadConfig:
    @patch("pm_collector.config.load_dotenv")
    def test_missing_database_url_raises(self, mock_dotenv):
        """DATABASE_URL must be set explicitly; no hardcoded default that
        would mask a forgotten .env file."""
        with patch.dict(os.environ, {}, clear=True):
            with pytest.raises(RuntimeError, match="DATABASE_URL is not set"):
                load_config()

    @patch("pm_collector.config.load_dotenv")
    def test_env_vars_override_defaults(self, mock_dotenv):
        env = {
            "DATABASE_URL": "postgresql://custom",
            "PM_WS_URL": "wss://custom",
            "PM_GAMMA_BASE": "https://custom-gamma",
            "PM_TZ": "UTC",
            "PM_ROTATE_BUFFER_SECONDS": "5",
            "PM_MARKET_PREFIX_5M": "custom-5m",
            "PM_MARKET_PREFIX_15M": "custom-15m",
            "PM_MARKET_PREFIX_60M": "custom-60m",
            "PM_MARKET_PREFIX_1D": "custom-1d",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = load_config()
        assert cfg.database_url == "postgresql://custom"
        assert cfg.ws_url == "wss://custom"
        assert cfg.gamma_base == "https://custom-gamma"
        assert cfg.tz == "UTC"
        assert cfg.rotate_buffer_seconds == 5
        assert cfg.prefix_5m == "custom-5m"

    @patch("pm_collector.config.load_dotenv")
    def test_legacy_ws_url_env(self, mock_dotenv):
        """WS_URL (legacy) still works if PM_WS_URL not set."""
        with patch.dict(
            os.environ,
            {"DATABASE_URL": "postgresql://x", "WS_URL": "wss://legacy"},
            clear=True,
        ):
            cfg = load_config()
        assert cfg.ws_url == "wss://legacy"

    @patch("pm_collector.config.load_dotenv")
    def test_pm_ws_url_overrides_legacy(self, mock_dotenv):
        env = {
            "DATABASE_URL": "postgresql://x",
            "WS_URL": "wss://legacy",
            "PM_WS_URL": "wss://new",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = load_config()
        assert cfg.ws_url == "wss://new"

    @patch("pm_collector.config.load_dotenv")
    def test_single_interval_override(self, mock_dotenv):
        with patch.dict(
            os.environ,
            {"DATABASE_URL": "postgresql://x", "PM_INTERVAL_SECONDS": "300"},
            clear=True,
        ):
            cfg = load_config()
        assert cfg.intervals_enabled == (300,)

    @patch("pm_collector.config.load_dotenv")
    def test_intervals_enabled_list(self, mock_dotenv):
        with patch.dict(
            os.environ,
            {"DATABASE_URL": "postgresql://x", "PM_INTERVALS_ENABLED": "300,900"},
            clear=True,
        ):
            cfg = load_config()
        assert cfg.intervals_enabled == (300, 900)

    @patch("pm_collector.config.load_dotenv")
    def test_pm_interval_seconds_overrides_list(self, mock_dotenv):
        env = {
            "DATABASE_URL": "postgresql://x",
            "PM_INTERVAL_SECONDS": "3600",
            "PM_INTERVALS_ENABLED": "300,900",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = load_config()
        assert cfg.intervals_enabled == (3600,)

    @patch("pm_collector.config.load_dotenv")
    def test_load_dotenv_called(self, mock_dotenv):
        with patch.dict(os.environ, {"DATABASE_URL": "postgresql://x"}, clear=True):
            load_config()
        mock_dotenv.assert_called_once()


# ── load_config – failure paths ──────────────────────────────

class TestLoadConfigFailures:
    @patch("pm_collector.config.load_dotenv")
    def test_load_dotenv_exception_propagates(self, mock_dotenv):
        """If load_dotenv raises (e.g. malformed .env), it propagates uncaught."""
        mock_dotenv.side_effect = OSError("bad .env file")
        with pytest.raises(OSError, match="bad .env"):
            load_config()
