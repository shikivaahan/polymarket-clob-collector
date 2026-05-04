"""Tests for rotator_state DB helpers — mock-only, no real Postgres."""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from pm_collector.db import upsert_rotator_state


class TestUpsertRotatorState:
    def test_executes_upsert_sql(self):
        mock_conn = MagicMock()
        upsert_rotator_state(
            mock_conn,
            series_prefix="btc-updown-5m",
            interval_seconds=300,
            tz="America/New_York",
            current_slug="btc-updown-5m-1771533600",
            current_bucket_ts=1771533600,
            current_asset_ids=["aaa", "bbb"],
        )
        mock_conn.execute.assert_called_once()

    def test_sql_contains_on_conflict(self):
        mock_conn = MagicMock()
        upsert_rotator_state(
            mock_conn,
            series_prefix="btc-updown-5m",
            interval_seconds=300,
            tz="America/New_York",
            current_slug="btc-updown-5m-1771533600",
            current_bucket_ts=1771533600,
            current_asset_ids=["aaa", "bbb"],
        )
        sql = mock_conn.execute.call_args[0][0]
        assert "ON CONFLICT" in sql
        assert "DO UPDATE" in sql

    def test_params_include_prefix_and_slug(self):
        mock_conn = MagicMock()
        upsert_rotator_state(
            mock_conn,
            series_prefix="btc-updown-15m",
            interval_seconds=900,
            tz="America/New_York",
            current_slug="btc-updown-15m-1771533900",
            current_bucket_ts=1771533900,
            current_asset_ids=["x", "y"],
        )
        params = mock_conn.execute.call_args[0][1]
        assert "btc-updown-15m" in params
        assert "btc-updown-15m-1771533900" in params
        assert 900 in params
        assert 1771533900 in params

    def test_asset_ids_as_jsonb(self):
        """current_asset_ids should be wrapped in Jsonb for proper Postgres JSONB storage."""
        mock_conn = MagicMock()
        upsert_rotator_state(
            mock_conn,
            series_prefix="btc-updown-5m",
            interval_seconds=300,
            tz="America/New_York",
            current_slug="btc-updown-5m-1771533600",
            current_bucket_ts=1771533600,
            current_asset_ids=["aaa", "bbb"],
        )
        params = mock_conn.execute.call_args[0][1]
        # The asset_ids param should be a Jsonb wrapper
        import psycopg.types.json
        jsonb_params = [p for p in params if isinstance(p, psycopg.types.json.Jsonb)]
        assert len(jsonb_params) == 1
        assert jsonb_params[0].obj == ["aaa", "bbb"]

    def test_idempotent_call_twice_no_error(self):
        """Calling upsert twice with same prefix should not raise."""
        mock_conn = MagicMock()
        kwargs = dict(
            series_prefix="btc-updown-5m",
            interval_seconds=300,
            tz="America/New_York",
            current_slug="btc-updown-5m-1771533600",
            current_bucket_ts=1771533600,
            current_asset_ids=["aaa", "bbb"],
        )
        upsert_rotator_state(mock_conn, **kwargs)
        upsert_rotator_state(mock_conn, **kwargs)
        assert mock_conn.execute.call_count == 2

    def test_db_error_propagates(self):
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("connection lost")
        with pytest.raises(Exception, match="connection lost"):
            upsert_rotator_state(
                mock_conn,
                series_prefix="btc-updown-5m",
                interval_seconds=300,
                tz="America/New_York",
                current_slug="slug",
                current_bucket_ts=0,
                current_asset_ids=[],
            )
