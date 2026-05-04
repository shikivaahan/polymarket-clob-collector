"""Tests for Rotator class — integration of time, slug, fetch, and rotation logic."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from pm_collector.rotator import (
    Rotator,
    Series,
    Target,
    MarketInfo,
    subscribe_msg,
)

ET = ZoneInfo("America/New_York")
GAMMA_BASE = "https://gamma-api.polymarket.com"


def _market_info(asset_ids=("aaa", "bbb"), event_start_time=None):
    return MarketInfo(
        event_start_time=event_start_time or datetime(2026, 2, 19, 20, 40, 0, tzinfo=timezone.utc),
        asset_ids=asset_ids,
        raw_json={"clobTokenIds": json.dumps(list(asset_ids))},
    )


class TestSeries:
    def test_frozen(self):
        s = Series(prefix="btc-updown-5m", interval_seconds=300, timestamp_suffix=True)
        with pytest.raises(AttributeError):
            s.prefix = "x"  # type: ignore[misc]

    def test_defaults(self):
        s = Series(prefix="btc-updown-5m", interval_seconds=300)
        assert s.timestamp_suffix is True


class TestTarget:
    def test_fields(self):
        t = Target(
            slug="btc-updown-5m-1771533600",
            asset_ids=("aaa", "bbb"),
            bucket_ts=1771533600,
            interval_seconds=300,
            prefix="btc-updown-5m",
        )
        assert t.slug == "btc-updown-5m-1771533600"
        assert t.asset_ids == ("aaa", "bbb")


class TestSubscribeMsg:
    def test_shape(self):
        msg = subscribe_msg(["aaa", "bbb"])
        assert msg == {
            "type": "subscribe",
            "channel": "market",
            "assets_ids": ["aaa", "bbb"],
        }

    def test_multiple_assets(self):
        msg = subscribe_msg(["a", "b", "c", "d"])
        assert len(msg["assets_ids"]) == 4

    def test_empty_list(self):
        msg = subscribe_msg([])
        assert msg["assets_ids"] == []


class TestRotator:
    """Core Rotator class tests — mock fetch_market_info_with_retry."""

    def _make_rotator(self, series=None, buffer=2):
        if series is None:
            series = [
                Series(prefix="btc-updown-5m", interval_seconds=300, timestamp_suffix=True),
            ]
        return Rotator(
            series=series,
            gamma_base=GAMMA_BASE,
            tz="America/New_York",
            rotate_buffer_seconds=buffer,
        )

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_get_targets_first_call(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator()
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)

        targets = rotator.get_targets(now)
        assert len(targets) == 1
        assert targets[0].slug == "btc-updown-5m-1771533600"
        assert targets[0].asset_ids == ("aaa", "bbb")
        assert targets[0].bucket_ts == 1771533600
        mock_fetch.assert_called_once()

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_get_targets_no_refetch_same_bucket(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator()
        now1 = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)
        now2 = datetime(2026, 2, 19, 15, 42, 0, tzinfo=ET)

        rotator.get_targets(now1)
        rotator.get_targets(now2)
        # Should only fetch once — same bucket
        assert mock_fetch.call_count == 1

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_get_targets_refetches_on_bucket_change(self, mock_fetch):
        info1 = _market_info(("a1", "a2"))
        info2 = _market_info(("b1", "b2"))
        mock_fetch.side_effect = [info1, info2]
        rotator = self._make_rotator()

        t1 = rotator.get_targets(datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET))
        t2 = rotator.get_targets(datetime(2026, 2, 19, 15, 45, 2, tzinfo=ET))

        assert t1[0].asset_ids == ("a1", "a2")
        assert t2[0].asset_ids == ("b1", "b2")
        assert mock_fetch.call_count == 2

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_all_asset_ids(self, mock_fetch):
        series = [
            Series(prefix="btc-updown-5m", interval_seconds=300),
            Series(prefix="btc-updown-15m", interval_seconds=900),
        ]
        mock_fetch.side_effect = [
            _market_info(("a1", "a2")),
            _market_info(("b1", "b2")),
        ]
        rotator = self._make_rotator(series=series)
        rotator.get_targets(datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET))

        ids = rotator.all_asset_ids()
        assert set(ids) == {"a1", "a2", "b1", "b2"}

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_needs_rotation_false_same_bucket(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator()
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)
        rotator.get_targets(now)

        assert rotator.needs_rotation(datetime(2026, 2, 19, 15, 42, 0, tzinfo=ET)) is False

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_needs_rotation_true_new_bucket(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator()
        rotator.get_targets(datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET))

        assert rotator.needs_rotation(datetime(2026, 2, 19, 15, 45, 2, tzinfo=ET)) is True

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_next_wakeup(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator(buffer=2)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)
        rotator.get_targets(now)

        wakeup = rotator.next_wakeup(now)
        # Next bucket: 1771533600 + 300 = 1771533900
        # Wake at: 1771533900 + 2 = 1771533902
        # now_utc = 1771533602
        # sleep = 1771533902 - 1771533602 = 300
        assert wakeup == pytest.approx(300.0, abs=1.0)

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_next_wakeup_near_boundary(self, mock_fetch):
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator(buffer=2)
        # Start near end of bucket
        now = datetime(2026, 2, 19, 15, 44, 58, tzinfo=ET)
        rotator.get_targets(now)

        wakeup = rotator.next_wakeup(now)
        # now_utc = 1771533898, next wake = 1771533902 → sleep = 4
        assert wakeup == pytest.approx(4.0, abs=1.0)

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_1d_series_no_rotation(self, mock_fetch):
        """Daily series (timestamp_suffix=False) never triggers rotation."""
        series = [
            Series(prefix="bitcoin-up-or-down-on-february-19", interval_seconds=86400,
                   timestamp_suffix=False),
        ]
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator(series=series)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)
        rotator.get_targets(now)

        # Even hours later, no rotation needed for 1D
        much_later = datetime(2026, 2, 19, 23, 59, 59, tzinfo=ET)
        assert rotator.needs_rotation(much_later) is False

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_1d_slug_is_prefix_only(self, mock_fetch):
        series = [
            Series(prefix="bitcoin-up-or-down-on-february-19", interval_seconds=86400,
                   timestamp_suffix=False),
        ]
        mock_fetch.return_value = _market_info()
        rotator = self._make_rotator(series=series)
        targets = rotator.get_targets(datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET))
        assert targets[0].slug == "bitcoin-up-or-down-on-february-19"

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_fetch_failure_keeps_previous_target(self, mock_fetch):
        """If fetch fails on rotation, keep the previous target."""
        info1 = _market_info(("a1", "a2"))
        mock_fetch.side_effect = [info1, None]  # first ok, second fails
        rotator = self._make_rotator()

        t1 = rotator.get_targets(datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET))
        t2 = rotator.get_targets(datetime(2026, 2, 19, 15, 45, 2, tzinfo=ET))

        # Should keep previous target on failure
        assert t2[0].asset_ids == ("a1", "a2")

    @patch("pm_collector.rotator.fetch_market_info_with_retry")
    def test_multiple_series_shortest_interval_wakeup(self, mock_fetch):
        """next_wakeup should return the minimum across all timestamp-suffix series."""
        series = [
            Series(prefix="btc-updown-5m", interval_seconds=300),
            Series(prefix="btc-updown-60m", interval_seconds=3600),
        ]
        mock_fetch.side_effect = [
            _market_info(("a1", "a2")),
            _market_info(("b1", "b2")),
        ]
        rotator = self._make_rotator(series=series, buffer=2)
        now = datetime(2026, 2, 19, 15, 40, 2, tzinfo=ET)
        rotator.get_targets(now)

        wakeup = rotator.next_wakeup(now)
        # 5m wakes at bucket+302 from now; 60m wakes at bucket+3602 from now
        # 5m bucket 1771533600+300+2 = 1771533902, now_utc=1771533602, sleep=300
        # 60m bucket 1771531200+3600+2 = 1771534802, now_utc=1771533602, sleep=1200
        # min is 300
        assert wakeup == pytest.approx(300.0, abs=1.0)
