"""Tests for Gamma API fetch — mocked HTTP, no network."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from pm_collector.rotator import fetch_market_info, fetch_market_info_with_retry, MarketInfo


GAMMA_BASE = "https://gamma-api.polymarket.com"

# ── Sample Gamma response ────────────────────────────────────
SAMPLE_GAMMA_JSON = {
    "slug": "btc-updown-5m-1771533600",
    "eventStartTime": "2026-02-19T20:40:00Z",
    "clobTokenIds": json.dumps([
        "11111111111111111111111111111111",
        "22222222222222222222222222222222",
    ]),
    "conditionId": "0xabc123",
    "question": "Will BTC go up?",
}


def _make_response(status_code=200, json_data=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data or SAMPLE_GAMMA_JSON
    resp.raise_for_status = MagicMock()
    if status_code >= 400:
        import httpx
        resp.raise_for_status.side_effect = httpx.HTTPStatusError(
            "Not Found", request=MagicMock(), response=resp,
        )
    return resp


class TestFetchMarketInfo:
    @patch("pm_collector.rotator.httpx.get")
    def test_happy_path(self, mock_get):
        mock_get.return_value = _make_response(200, SAMPLE_GAMMA_JSON)
        info = fetch_market_info(GAMMA_BASE, "btc-updown-5m-1771533600")

        assert isinstance(info, MarketInfo)
        assert info.event_start_time == datetime(2026, 2, 19, 20, 40, 0, tzinfo=timezone.utc)
        assert info.asset_ids == (
            "11111111111111111111111111111111",
            "22222222222222222222222222222222",
        )
        assert info.raw_json == SAMPLE_GAMMA_JSON

    @patch("pm_collector.rotator.httpx.get")
    def test_url_constructed_correctly(self, mock_get):
        mock_get.return_value = _make_response(200, SAMPLE_GAMMA_JSON)
        fetch_market_info(GAMMA_BASE, "btc-updown-5m-1771533600")
        mock_get.assert_called_once_with(
            f"{GAMMA_BASE}/markets/slug/btc-updown-5m-1771533600",
            timeout=10.0,
        )

    @patch("pm_collector.rotator.httpx.get")
    def test_parses_stringified_clob_token_ids(self, mock_get):
        data = {
            **SAMPLE_GAMMA_JSON,
            "clobTokenIds": json.dumps(["aaa", "bbb"]),
        }
        mock_get.return_value = _make_response(200, data)
        info = fetch_market_info(GAMMA_BASE, "test-slug")
        assert info.asset_ids == ("aaa", "bbb")

    @patch("pm_collector.rotator.httpx.get")
    def test_404_raises(self, mock_get):
        mock_get.return_value = _make_response(404)
        with pytest.raises(Exception):
            fetch_market_info(GAMMA_BASE, "nonexistent-slug")

    @patch("pm_collector.rotator.httpx.get")
    def test_event_start_time_parsed_as_utc(self, mock_get):
        data = {**SAMPLE_GAMMA_JSON, "eventStartTime": "2026-03-01T12:00:00Z"}
        mock_get.return_value = _make_response(200, data)
        info = fetch_market_info(GAMMA_BASE, "test-slug")
        assert info.event_start_time.tzinfo == timezone.utc
        assert info.event_start_time.year == 2026
        assert info.event_start_time.month == 3


class TestFetchMarketInfoWithRetry:
    @patch("pm_collector.rotator.time.sleep")
    @patch("pm_collector.rotator.httpx.get")
    def test_succeeds_on_first_attempt(self, mock_get, mock_sleep):
        mock_get.return_value = _make_response(200, SAMPLE_GAMMA_JSON)
        info = fetch_market_info_with_retry(GAMMA_BASE, "slug", max_attempts=3)
        assert info is not None
        assert isinstance(info, MarketInfo)
        mock_sleep.assert_not_called()

    @patch("pm_collector.rotator.time.sleep")
    @patch("pm_collector.rotator.httpx.get")
    def test_retries_on_failure_then_succeeds(self, mock_get, mock_sleep):
        fail = _make_response(404)
        ok = _make_response(200, SAMPLE_GAMMA_JSON)
        mock_get.side_effect = [fail, fail, ok]

        info = fetch_market_info_with_retry(
            GAMMA_BASE, "slug", max_attempts=5, initial_backoff=0.1,
        )
        assert info is not None
        assert mock_get.call_count == 3
        assert mock_sleep.call_count == 2  # slept between retries

    @patch("pm_collector.rotator.time.sleep")
    @patch("pm_collector.rotator.httpx.get")
    def test_exponential_backoff(self, mock_get, mock_sleep):
        fail = _make_response(404)
        ok = _make_response(200, SAMPLE_GAMMA_JSON)
        mock_get.side_effect = [fail, fail, fail, ok]

        fetch_market_info_with_retry(
            GAMMA_BASE, "slug", max_attempts=5, initial_backoff=0.5,
        )
        # Backoff: 0.5, 1.0, 2.0
        sleeps = [c.args[0] for c in mock_sleep.call_args_list]
        assert sleeps[0] == pytest.approx(0.5)
        assert sleeps[1] == pytest.approx(1.0)
        assert sleeps[2] == pytest.approx(2.0)

    @patch("pm_collector.rotator.time.sleep")
    @patch("pm_collector.rotator.httpx.get")
    def test_returns_none_after_max_attempts(self, mock_get, mock_sleep):
        fail = _make_response(404)
        mock_get.return_value = fail

        result = fetch_market_info_with_retry(
            GAMMA_BASE, "slug", max_attempts=3, initial_backoff=0.1,
        )
        assert result is None
        assert mock_get.call_count == 3

    @patch("pm_collector.rotator.time.sleep")
    @patch("pm_collector.rotator.httpx.get")
    def test_network_error_retried(self, mock_get, mock_sleep):
        import httpx
        mock_get.side_effect = [
            httpx.ConnectError("conn refused"),
            _make_response(200, SAMPLE_GAMMA_JSON),
        ]
        info = fetch_market_info_with_retry(
            GAMMA_BASE, "slug", max_attempts=3, initial_backoff=0.1,
        )
        assert info is not None
        assert mock_get.call_count == 2
