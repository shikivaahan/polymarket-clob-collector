"""Tests for ensure_schema_up_to_date — mock-only, no real Postgres."""
from __future__ import annotations

from unittest.mock import MagicMock, call

import pytest

from pm_collector.db import ensure_schema_up_to_date


# ── Helpers ──────────────────────────────────────────────────

def _mock_conn_columns_exist(existing_columns: set[str]) -> MagicMock:
    """Build a mock conn where information_schema returns *existing_columns*."""
    mock_conn = MagicMock()

    def _execute_side_effect(sql, params=None):
        # Detect the column-existence check
        if "information_schema.columns" in sql:
            col_name = params[1] if params else None
            row = (1,) if col_name in existing_columns else None
            cursor = MagicMock()
            cursor.fetchone.return_value = row
            return cursor
        # DDL statement — return a dummy cursor
        cursor = MagicMock()
        return cursor

    mock_conn.execute.side_effect = _execute_side_effect
    return mock_conn


# ── When columns are missing ────────────────────────────────

class TestMissingColumns:
    def test_adds_received_at_utc_when_missing(self):
        conn = _mock_conn_columns_exist(set())
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s and "received_at_utc" in s]
        assert len(alter_sqls) == 1
        assert "TIMESTAMPTZ" in alter_sqls[0]

    def test_adds_ws_seq_when_missing(self):
        conn = _mock_conn_columns_exist(set())
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s and "ws_seq" in s]
        assert len(alter_sqls) == 1
        assert "BIGINT" in alter_sqls[0]

    def test_received_at_utc_not_null(self):
        """received_at_utc column should have a DEFAULT so NOT NULL works for existing rows."""
        conn = _mock_conn_columns_exist(set())
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s and "received_at_utc" in s]
        assert any("DEFAULT" in s for s in alter_sqls)

    def test_ws_seq_allows_null(self):
        """ws_seq should allow NULL (no NOT NULL constraint)."""
        conn = _mock_conn_columns_exist(set())
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s and "ws_seq" in s]
        assert all("NOT NULL" not in s for s in alter_sqls)


# ── When columns already exist ──────────────────────────────

class TestColumnsExist:
    def test_no_alter_when_both_exist(self):
        conn = _mock_conn_columns_exist({"received_at_utc", "ws_seq"})
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s]
        assert alter_sqls == []

    def test_only_received_at_utc_exists(self):
        conn = _mock_conn_columns_exist({"received_at_utc"})
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s]
        assert len(alter_sqls) == 1
        assert "ws_seq" in alter_sqls[0]

    def test_only_ws_seq_exists(self):
        conn = _mock_conn_columns_exist({"ws_seq"})
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s]
        assert len(alter_sqls) == 1
        assert "received_at_utc" in alter_sqls[0]


# ── Idempotency ─────────────────────────────────────────────

class TestIdempotency:
    def test_safe_to_call_twice(self):
        """Calling twice with columns present should not error or ALTER."""
        conn = _mock_conn_columns_exist({"received_at_utc", "ws_seq"})
        ensure_schema_up_to_date(conn)
        ensure_schema_up_to_date(conn)
        sqls = [str(c.args[0]) for c in conn.execute.call_args_list]
        alter_sqls = [s for s in sqls if "ALTER TABLE" in s]
        assert alter_sqls == []

    def test_db_error_propagates(self):
        conn = MagicMock()
        conn.execute.side_effect = Exception("connection lost")
        with pytest.raises(Exception, match="connection lost"):
            ensure_schema_up_to_date(conn)
