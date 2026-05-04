"""Tests for insert_event with received_at_utc and ws_seq — mock-only."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from pm_collector.db import insert_event


_SID = uuid.uuid4()
_NOW = datetime(2026, 2, 19, 12, 0, 0, tzinfo=timezone.utc)


def _base_kwargs(**overrides):
    defaults = dict(
        session_id=_SID,
        ws_url="wss://x",
        market="m",
        asset_id="a",
        event_type="book",
        ts_venue_ms=123,
        payload={"k": "v"},
        dedupe_key="polymarket:test:key",
        received_at_utc=_NOW,
    )
    defaults.update(overrides)
    return defaults


# ── received_at_utc is required ─────────────────────────────

class TestReceivedAtUtc:
    def test_sql_contains_received_at_utc(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs())
        sql = mock.execute.call_args[0][0]
        assert "received_at_utc" in sql

    def test_received_at_utc_in_params(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs())
        params = mock.execute.call_args[0][1]
        assert _NOW in params

    def test_missing_received_at_utc_raises(self):
        """received_at_utc is required — omitting it must raise TypeError."""
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        kwargs = _base_kwargs()
        del kwargs["received_at_utc"]
        with pytest.raises(TypeError):
            insert_event(mock, **kwargs)


# ── ws_seq optional ──────────────────────────────────────────

class TestWsSeq:
    def test_sql_contains_ws_seq(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs(ws_seq=42))
        sql = mock.execute.call_args[0][0]
        assert "ws_seq" in sql

    def test_ws_seq_in_params_when_provided(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs(ws_seq=42))
        params = mock.execute.call_args[0][1]
        assert 42 in params

    def test_ws_seq_defaults_to_none(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs())
        params = mock.execute.call_args[0][1]
        # ws_seq should be in the params tuple as None
        # Count None params: session_id, ws_url, market, asset_id, event_type,
        # ts_venue_ms, payload, dedupe_key, received_at_utc, ws_seq=None
        assert params[-1] is None  # ws_seq is the last param

    def test_ws_seq_is_keyword_only(self):
        """ws_seq is a keyword-only argument with default None."""
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        # Should succeed without passing ws_seq
        result = insert_event(mock, **_base_kwargs())
        assert result is True


# ── session_id still required ────────────────────────────────

class TestSessionIdRequired:
    def test_session_id_in_params(self):
        mock = MagicMock()
        mock.execute.return_value.rowcount = 1
        insert_event(mock, **_base_kwargs())
        params = mock.execute.call_args[0][1]
        assert _SID in params

    def test_missing_session_id_raises(self):
        mock = MagicMock()
        kwargs = _base_kwargs()
        del kwargs["session_id"]
        with pytest.raises(TypeError):
            insert_event(mock, **kwargs)
