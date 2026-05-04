"""Tests for Rotator fallback chain — DB state fallback on Gamma 404."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch, call
from zoneinfo import ZoneInfo

import pytest

from pm_collector.rotator import (
    Rotator,
    Series,
    Target,
    MarketInfo,
)

ET = ZoneInfo("America/New_York")
GAMMA_BASE = "https://gamma-api.polymarket.com"


def _market_info(asset_ids=("aaa", "bbb"), event_start_time=None):
    return MarketInfo(
        event_start_time=event_start_time or datetime(2026, 2, 19, 20, 40, 0, tzinfo=timezone.utc),
        asset_ids=asset_ids,
        raw_json={"clobTokenIds": json.dumps(list(asset_ids))},
    )


def _make_rotator(series=None, conn=None, buffer=2):
    if series is None:
        series = [
            Series(prefix="btc-updown-60m", interval_seconds=3600, timestamp_suffix=True),
        ]
    return Rotator(
        series=series,
        gamma_base=GAMMA_BASE,
        tz="America/New_York",
        rotate_buffer_seconds=buffer,
        conn=conn,
    )


class TestRotatorDbFallback:
    """When Gamma 404s and no in-memory target, Rotator should fall back to DB."""

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_gamma_404_falls_back_to_db(self, mock_load, mock_fetch):
        """If primary slug 404s, load from rotator_state DB table."""
        mock_fetch.return_value = None  # Gamma fails
        mock_load.return_value = {
            "series_prefix": "btc-updown-60m",
            "interval_seconds": 3600,
            "tz": "America/New_York",
            "current_slug": "btc-updown-60m-1771531200",
            "current_bucket_ts": 1771531200,
            "current_asset_ids": ["db_tok1", "db_tok2"],
        }
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)

        assert len(targets) == 1
        assert targets[0].slug == "btc-updown-60m-1771531200"
        assert targets[0].asset_ids == ("db_tok1", "db_tok2")
        mock_load.assert_called_once_with(mock_conn, series_prefix="btc-updown-60m")

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_gamma_ok_no_db_lookup(self, mock_load, mock_fetch):
        """When Gamma succeeds, no DB fallback should happen."""
        mock_fetch.return_value = _market_info(("g1", "g2"))
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)

        assert targets[0].asset_ids == ("g1", "g2")
        mock_load.assert_not_called()

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_gamma_404_db_empty_skips_series(self, mock_load, mock_fetch):
        """If Gamma 404s AND DB has nothing, series is skipped (no target)."""
        mock_fetch.return_value = None
        mock_load.return_value = None  # Nothing in DB either
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)
        assert len(targets) == 0

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_no_conn_skips_db_fallback(self, mock_load, mock_fetch):
        """If no DB connection provided, DB fallback is skipped."""
        mock_fetch.return_value = None
        rotator = _make_rotator(conn=None)  # No DB connection
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)
        assert len(targets) == 0
        mock_load.assert_not_called()

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_db_fallback_cached_in_memory(self, mock_load, mock_fetch):
        """Once DB fallback is used, it becomes the in-memory target.

        A second call to get_targets with the same bucket should NOT re-query DB.
        """
        mock_fetch.return_value = None
        mock_load.return_value = {
            "series_prefix": "btc-updown-60m",
            "interval_seconds": 3600,
            "tz": "America/New_York",
            "current_slug": "btc-updown-60m-1771531200",
            "current_bucket_ts": 1771531200,
            "current_asset_ids": ["db1", "db2"],
        }
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        rotator.get_targets(now)
        # Second call — same bucket, should use in-memory cache (no re-fetch)
        mock_fetch.reset_mock()
        mock_load.reset_mock()
        targets = rotator.get_targets(now)

        assert len(targets) == 1
        # In-memory cache → bucket matches → no fetch or DB call
        mock_fetch.assert_not_called()
        mock_load.assert_not_called()

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_in_memory_target_preferred_over_db(self, mock_load, mock_fetch):
        """If there's already an in-memory target from a previous bucket,
        and Gamma 404s for the new bucket, use in-memory (not DB)."""
        info1 = _market_info(("mem1", "mem2"))
        mock_fetch.side_effect = [info1, None]  # first OK, second fails
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)

        # First call: Gamma OK, stores in memory
        rotator.get_targets(datetime(2026, 2, 19, 14, 0, 2, tzinfo=ET))
        # Second call: new bucket, Gamma 404
        targets = rotator.get_targets(datetime(2026, 2, 19, 15, 0, 2, tzinfo=ET))

        assert len(targets) == 1
        assert targets[0].asset_ids == ("mem1", "mem2")
        # Should NOT have called DB since in-memory exists
        mock_load.assert_not_called()

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_db_error_during_fallback_is_handled(self, mock_load, mock_fetch):
        """If DB read fails during fallback, series is skipped — no crash."""
        mock_fetch.return_value = None
        mock_load.side_effect = Exception("connection lost")
        mock_conn = MagicMock()
        rotator = _make_rotator(conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)
        assert len(targets) == 0  # Skipped, no crash

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    @patch("pm_collector.rotator.load_rotator_state")
    def test_mixed_series_one_fails_one_ok(self, mock_load, mock_fetch):
        """With 2 series, if one 404s and has DB fallback, the other works from Gamma."""
        series = [
            Series(prefix="btc-updown-5m", interval_seconds=300, timestamp_suffix=True),
            Series(prefix="btc-updown-60m", interval_seconds=3600, timestamp_suffix=True),
        ]
        # 5m: Gamma OK. 60m: Gamma fails.
        mock_fetch.side_effect = [_market_info(("g1", "g2")), None]
        mock_load.return_value = {
            "series_prefix": "btc-updown-60m",
            "interval_seconds": 3600,
            "tz": "America/New_York",
            "current_slug": "btc-updown-60m-1771531200",
            "current_bucket_ts": 1771531200,
            "current_asset_ids": ["db1", "db2"],
        }
        mock_conn = MagicMock()
        rotator = _make_rotator(series=series, conn=mock_conn)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)
        assert len(targets) == 2
        slugs = [t.slug for t in targets]
        # 5m from Gamma, 60m from DB
        assert any("5m" in s for s in slugs)
        assert "btc-updown-60m-1771531200" in slugs


class TestRotatorConnParam:
    """Verify Rotator accepts an optional conn parameter."""

    def test_conn_default_none(self):
        r = Rotator(
            series=[],
            gamma_base=GAMMA_BASE,
        )
        # Should not crash — conn is optional
        assert r._conn is None

    def test_conn_stored(self):
        mock_conn = MagicMock()
        r = Rotator(
            series=[],
            gamma_base=GAMMA_BASE,
            conn=mock_conn,
        )
        assert r._conn is mock_conn
