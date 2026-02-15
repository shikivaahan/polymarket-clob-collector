"""Tests for db.py – database helpers (mock-only, no real Postgres)."""
from __future__ import annotations

import uuid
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
    def test_autocommit_true(self, mock_connect):
        mock_connect.return_value = MagicMock()
        get_connection("postgresql://localhost/test")
        mock_connect.assert_called_once_with(
            "postgresql://localhost/test", autocommit=True
        )

    @patch("pm_collector.db.psycopg.connect")
    def test_returns_connection(self, mock_connect):
        sentinel = MagicMock()
        mock_connect.return_value = sentinel
        assert get_connection("postgresql://localhost/test") is sentinel


# ── init_schema ──────────────────────────────────────────────

class TestInitSchema:
    @patch("pm_collector.db.importlib.resources.files")
    def test_reads_and_executes_schema_sql(self, mock_files):
        # Arrange: make importlib.resources return a fake SQL string
        mock_joinpath = MagicMock()
        mock_joinpath.read_text.return_value = "CREATE TABLE test ();"
        mock_files.return_value.joinpath.return_value = mock_joinpath

        mock_conn = MagicMock()

        # Act
        init_schema(mock_conn)

        # Assert
        mock_files.assert_called_once_with("pm_collector")
        mock_files.return_value.joinpath.assert_called_once_with("schema.sql")
        mock_joinpath.read_text.assert_called_once_with(encoding="utf-8")
        mock_conn.execute.assert_called_once()  # executed the SQL

    @patch("pm_collector.db.importlib.resources.files")
    def test_schema_sql_read_with_utf8(self, mock_files):
        mock_joinpath = MagicMock()
        mock_joinpath.read_text.return_value = ""
        mock_files.return_value.joinpath.return_value = mock_joinpath
        mock_conn = MagicMock()

        init_schema(mock_conn)

        mock_joinpath.read_text.assert_called_once_with(encoding="utf-8")


# ── create_session ───────────────────────────────────────────

class TestCreateSession:
    def test_returns_uuid(self):
        sid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (sid,)

        result = create_session(mock_conn, "wss://ws", "mkt", "asset-1")

        assert result == sid

    def test_insert_sql_contains_correct_params(self):
        sid = uuid.uuid4()
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = (sid,)

        create_session(mock_conn, "wss://ws", "mkt-1", "asset-2")

        args = mock_conn.execute.call_args
        sql = args[0][0]
        params = args[0][1]
        assert "INSERT INTO collector_session" in sql
        assert "RETURNING session_id" in sql
        assert params == ("wss://ws", "mkt-1", "asset-2")

    def test_raises_on_no_row_returned(self):
        mock_conn = MagicMock()
        mock_conn.execute.return_value.fetchone.return_value = None

        with pytest.raises(AssertionError):
            create_session(mock_conn, "wss://ws", "mkt", "asset")


# ── end_session ──────────────────────────────────────────────

class TestEndSession:
    def test_updates_with_session_id(self):
        sid = uuid.uuid4()
        mock_conn = MagicMock()

        end_session(mock_conn, sid)

        args = mock_conn.execute.call_args
        sql = args[0][0]
        params = args[0][1]
        assert "UPDATE collector_session" in sql
        assert "ended_at" in sql
        assert params == (sid,)


# ── insert_event ─────────────────────────────────────────────

class TestInsertEvent:
    def _make_conn(self, rowcount: int) -> MagicMock:
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_cur.rowcount = rowcount
        mock_conn.execute.return_value = mock_cur
        return mock_conn

    def test_returns_true_on_insert(self):
        conn = self._make_conn(rowcount=1)
        result = insert_event(
            conn,
            session_id=uuid.uuid4(),
            ws_url="wss://ws",
            market="mkt",
            asset_id="asset",
            event_type="book",
            ts_venue_ms=123456,
            payload={"key": "val"},
            dedupe_key="dk-1",
        )
        assert result is True

    def test_returns_false_on_duplicate(self):
        conn = self._make_conn(rowcount=0)
        result = insert_event(
            conn,
            session_id=uuid.uuid4(),
            ws_url="wss://ws",
            market="mkt",
            asset_id="asset",
            event_type="book",
            ts_venue_ms=123456,
            payload={"key": "val"},
            dedupe_key="dk-1",
        )
        assert result is False

    def test_sql_contains_on_conflict(self):
        conn = self._make_conn(rowcount=1)
        insert_event(
            conn,
            session_id=uuid.uuid4(),
            ws_url="wss://ws",
            market=None,
            asset_id=None,
            event_type="system",
            ts_venue_ms=None,
            payload={"kind": "connect"},
            dedupe_key="dk-sys",
        )
        sql = conn.execute.call_args[0][0]
        assert "ON CONFLICT" in sql
        assert "DO NOTHING" in sql

    def test_passes_all_params(self):
        sid = uuid.uuid4()
        conn = self._make_conn(rowcount=1)

        insert_event(
            conn,
            session_id=sid,
            ws_url="wss://example",
            market="mkt-x",
            asset_id="asset-y",
            event_type="price_change",
            ts_venue_ms=999,
            payload={"p": 1},
            dedupe_key="dk-pc",
        )

        params = conn.execute.call_args[0][1]
        assert params[0] == sid
        assert params[1] == "wss://example"
        assert params[2] == "mkt-x"
        assert params[3] == "asset-y"
        assert params[4] == "price_change"
        assert params[5] == 999
        # params[6] is Jsonb(payload)
        assert params[7] == "dk-pc"

    def test_none_market_and_asset_id(self):
        conn = self._make_conn(rowcount=1)
        insert_event(
            conn,
            session_id=uuid.uuid4(),
            ws_url="wss://ws",
            market=None,
            asset_id=None,
            event_type="system",
            ts_venue_ms=None,
            payload={},
            dedupe_key="dk-null",
        )
        params = conn.execute.call_args[0][1]
        assert params[2] is None  # market
        assert params[3] is None  # asset_id
        assert params[5] is None  # ts_venue_ms
