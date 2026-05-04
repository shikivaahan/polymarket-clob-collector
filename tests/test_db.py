"""Tests for pm_collector.db — happy paths + failure paths (mock-only)."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch, call

import pytest

from pm_collector.db import (
    get_connection,
    init_schema,
    create_session,
    end_session,
    insert_event,
)


# ── get_connection ───────────────────────────────────────────

class TestGetConnection:
    @patch("pm_collector.db.psycopg.connect")
    def test_passes_autocommit(self, mock_connect):
        mock_connect.return_value = MagicMock()
        conn = get_connection("postgresql://test")
        mock_connect.assert_called_once_with("postgresql://test", autocommit=True)
        assert conn is mock_connect.return_value

    @patch("pm_collector.db.psycopg.connect")
    def test_connection_refused_propagates(self, mock_connect):
        """If Postgres is down, psycopg.OperationalError propagates."""
        mock_connect.side_effect = Exception("connection refused")
        with pytest.raises(Exception, match="connection refused"):
            get_connection("postgresql://bad")

    @patch("pm_collector.db.psycopg.connect")
    def test_auth_failure_propagates(self, mock_connect):
        """Bad password → psycopg raises, must propagate (no try/except in source)."""
        mock_connect.side_effect = Exception("password authentication failed")
        with pytest.raises(Exception, match="password authentication failed"):
            get_connection("postgresql://bad_auth")


# ── init_schema ──────────────────────────────────────────────

class TestInitSchema:
    @patch("pm_collector.db.importlib.resources.files")
    def test_reads_and_executes_schema(self, mock_files):
        mock_files.return_value.joinpath.return_value.read_text.return_value = (
            "CREATE TABLE test_table ();"
        )
        mock_conn = MagicMock()
        init_schema(mock_conn)
        mock_conn.execute.assert_called_once()
        sql_arg = mock_conn.execute.call_args[0][0]
        assert "test_table" in sql_arg.as_string(mock_conn)

    @patch("pm_collector.db.importlib.resources.files")
    def test_schema_file_missing_propagates(self, mock_files):
        """If schema.sql is missing from the package, FileNotFoundError propagates."""
        mock_files.return_value.joinpath.return_value.read_text.side_effect = (
            FileNotFoundError("schema.sql not found")
        )
        mock_conn = MagicMock()
        with pytest.raises(FileNotFoundError, match="schema.sql"):
            init_schema(mock_conn)

    @patch("pm_collector.db.importlib.resources.files")
    def test_execute_failure_propagates(self, mock_files):
        """DB error during schema execution propagates (no try/except)."""
        mock_files.return_value.joinpath.return_value.read_text.return_value = "BAD SQL"
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("syntax error")
        with pytest.raises(Exception, match="syntax error"):
            init_schema(mock_conn)


# ── create_session ───────────────────────────────────────────

class TestCreateSession:
    def test_returns_uuid(self):
        uid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (uid,)
        result = create_session(mock_conn, "wss://x", "mkt", "asst")
        assert result == uid

    def test_sql_contains_insert(self):
        uid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (uid,)
        create_session(mock_conn, "wss://x", None, "asst")
        sql = mock_conn.execute.call_args[0][0]
        assert "INSERT INTO collector_session" in sql

    def test_passes_params(self):
        uid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (uid,)
        create_session(mock_conn, "wss://ws", "m1", "a1")
        params = mock_conn.execute.call_args[0][1]
        assert params == ("wss://ws", "m1", "a1")

    def test_raises_on_no_row_returned(self):
        """If fetchone returns None (shouldn't with RETURNING but guard exists), AssertionError fires."""
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = None
        with pytest.raises(AssertionError):
            create_session(mock_conn, "wss://x", None, "asst")

    def test_db_error_during_insert_propagates(self):
        """DB error during INSERT propagates (no try/except)."""
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("unique violation")
        with pytest.raises(Exception, match="unique violation"):
            create_session(mock_conn, "wss://x", None, "asst")


# ── end_session ──────────────────────────────────────────────

class TestEndSession:
    def test_executes_update(self):
        sid = uuid.uuid4()
        mock_conn = MagicMock()
        end_session(mock_conn, sid)
        sql = mock_conn.execute.call_args[0][0]
        assert "UPDATE collector_session" in sql
        assert (sid,) == mock_conn.execute.call_args[0][1]

    def test_db_error_during_update_propagates(self):
        """DB error during UPDATE propagates (no try/except)."""
        sid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("connection lost")
        with pytest.raises(Exception, match="connection lost"):
            end_session(mock_conn, sid)


# ── insert_event ─────────────────────────────────────────────

class TestInsertEvent:
    _BASE_KWARGS = dict(
        session_id=uuid.uuid4(),
        ws_url="wss://x",
        market="m",
        asset_id="a",
        event_type="book",
        ts_venue_ms=123,
        payload={"key": "val"},
        dedupe_key="polymarket:test:key",
        received_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )

    def test_returns_true_on_insert(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.rowcount = 1
        assert insert_event(mock_conn, **self._BASE_KWARGS) is True

    def test_returns_false_on_duplicate(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.rowcount = 0
        assert insert_event(mock_conn, **self._BASE_KWARGS) is False

    def test_sql_has_on_conflict(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.rowcount = 1
        insert_event(mock_conn, **self._BASE_KWARGS)
        sql = mock_conn.execute.call_args[0][0]
        assert "ON CONFLICT" in sql and "DO NOTHING" in sql

    def test_none_market_and_ts(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.rowcount = 1
        kwargs = {**self._BASE_KWARGS, "market": None, "ts_venue_ms": None}
        assert insert_event(mock_conn, **kwargs) is True

    def test_db_error_during_insert_propagates(self):
        """DB error during execute propagates (no try/except in source)."""
        mock_conn = MagicMock()
        mock_conn.execute.side_effect = Exception("connection reset")
        with pytest.raises(Exception, match="connection reset"):
            insert_event(mock_conn, **self._BASE_KWARGS)
