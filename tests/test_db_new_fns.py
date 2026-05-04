"""Tests for new db.py functions — mock-only, no real Postgres."""
from __future__ import annotations

import uuid
from unittest.mock import MagicMock, patch

import pytest


# ── insert_raw_ws_event (alias for insert_event) ───────────


class TestInsertRawWsEvent:
    """insert_raw_ws_event should be a public alias for insert_event."""

    def test_importable(self):
        from pm_collector.db import insert_raw_ws_event
        assert callable(insert_raw_ws_event)

    def test_same_as_insert_event(self):
        from pm_collector.db import insert_event, insert_raw_ws_event
        assert insert_raw_ws_event is insert_event

    def test_returns_bool(self):
        from pm_collector.db import insert_raw_ws_event
        from datetime import datetime, timezone
        mock_conn = MagicMock()
        mock_conn.execute.return_value.rowcount = 1
        result = insert_raw_ws_event(
            mock_conn,
            session_id=uuid.uuid4(),
            ws_url="wss://x",
            market=None,
            asset_id=None,
            event_type="book",
            ts_venue_ms=None,
            payload={"a": 1},
            dedupe_key="dk1",
            received_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        assert result is True


# ── load_rotator_state ──────────────────────────────────────


class TestLoadRotatorState:
    """load_rotator_state reads the last saved state for a series from DB."""

    def test_importable(self):
        from pm_collector.db import load_rotator_state
        assert callable(load_rotator_state)

    def test_returns_dict_when_found(self):
        from pm_collector.db import load_rotator_state
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (
            "btc-updown-5m",  # series_prefix
            300,               # interval_seconds
            "America/New_York",# tz
            "btc-updown-5m-1771533600",  # current_slug
            1771533600,        # current_bucket_ts
            ["aaa", "bbb"],    # current_asset_ids (decoded jsonb)
        )
        result = load_rotator_state(mock_conn, series_prefix="btc-updown-5m")
        assert result is not None
        assert result["current_slug"] == "btc-updown-5m-1771533600"
        assert result["current_bucket_ts"] == 1771533600
        assert result["current_asset_ids"] == ["aaa", "bbb"]

    def test_returns_none_when_not_found(self):
        from pm_collector.db import load_rotator_state
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = None
        result = load_rotator_state(mock_conn, series_prefix="nonexistent")
        assert result is None

    def test_sql_selects_by_series_prefix(self):
        from pm_collector.db import load_rotator_state
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = None
        load_rotator_state(mock_conn, series_prefix="btc-updown-15m")
        sql = mock_conn.execute.call_args[0][0]
        assert "rotator_state" in sql
        assert "series_prefix" in sql
        params = mock_conn.execute.call_args[0][1]
        assert "btc-updown-15m" in params

    def test_db_error_propagates(self):
        from pm_collector.db import load_rotator_state
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("connection lost")
        with pytest.raises(Exception, match="connection lost"):
            load_rotator_state(mock_conn, series_prefix="x")


# ── upsert_rotator_target ──────────────────────────────────


class TestUpsertRotatorTarget:
    """upsert_rotator_target records each rotation decision for audit."""

    def test_importable(self):
        from pm_collector.db import upsert_rotator_target
        assert callable(upsert_rotator_target)

    def test_executes_insert(self):
        from pm_collector.db import upsert_rotator_target
        mock_conn = MagicMock()
        upsert_rotator_target(
            mock_conn,
            series_prefix="btc-updown-5m",
            bucket_ts=1771533600,
            slug="btc-updown-5m-1771533600",
            event_start="2026-02-19T20:40:00+00:00",
            asset_ids=["aaa", "bbb"],
        )
        mock_conn.execute.assert_called_once()

    def test_sql_has_on_conflict_do_nothing(self):
        from pm_collector.db import upsert_rotator_target
        mock_conn = MagicMock()
        upsert_rotator_target(
            mock_conn,
            series_prefix="btc-updown-5m",
            bucket_ts=1771533600,
            slug="btc-updown-5m-1771533600",
            event_start=None,
            asset_ids=["aaa"],
        )
        sql = mock_conn.execute.call_args[0][0]
        assert "rotator_targets" in sql
        assert "ON CONFLICT" in sql

    def test_params_include_prefix_bucket_slug(self):
        from pm_collector.db import upsert_rotator_target
        mock_conn = MagicMock()
        upsert_rotator_target(
            mock_conn,
            series_prefix="btc-updown-15m",
            bucket_ts=1771533900,
            slug="btc-updown-15m-1771533900",
            event_start="2026-02-19T20:45:00+00:00",
            asset_ids=["x", "y"],
        )
        params = mock_conn.execute.call_args[0][1]
        assert "btc-updown-15m" in params
        assert 1771533900 in params
        assert "btc-updown-15m-1771533900" in params

    def test_asset_ids_as_jsonb(self):
        from pm_collector.db import upsert_rotator_target
        import psycopg.types.json
        mock_conn = MagicMock()
        upsert_rotator_target(
            mock_conn,
            series_prefix="btc-updown-5m",
            bucket_ts=1771533600,
            slug="slug",
            event_start=None,
            asset_ids=["aaa", "bbb"],
        )
        params = mock_conn.execute.call_args[0][1]
        jsonb_params = [p for p in params if isinstance(p, psycopg.types.json.Jsonb)]
        assert len(jsonb_params) == 1
        assert jsonb_params[0].obj == ["aaa", "bbb"]

    def test_idempotent_double_call(self):
        from pm_collector.db import upsert_rotator_target
        mock_conn = MagicMock()
        kwargs = dict(
            series_prefix="btc-updown-5m",
            bucket_ts=1771533600,
            slug="slug",
            event_start=None,
            asset_ids=["a"],
        )
        upsert_rotator_target(mock_conn, **kwargs)
        upsert_rotator_target(mock_conn, **kwargs)
        assert mock_conn.execute.call_count == 2

    def test_db_error_propagates(self):
        from pm_collector.db import upsert_rotator_target
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("disk full")
        with pytest.raises(Exception, match="disk full"):
            upsert_rotator_target(
                mock_conn,
                series_prefix="x",
                bucket_ts=0,
                slug="s",
                event_start=None,
                asset_ids=[],
            )
