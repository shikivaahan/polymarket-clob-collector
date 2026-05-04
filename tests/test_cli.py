"""Tests for cli.py – entry point wiring and lifecycle.

NOTE: cli.py uses *lazy imports* inside init_db() and collect(), so we must
patch the functions at their *source* modules (pm_collector.db, pm_collector.config,
pm_collector.collector) rather than on pm_collector.cli.
"""
from __future__ import annotations

import logging
import os
import uuid
from unittest.mock import MagicMock, patch, call

import pytest

from pm_collector.cli import _setup_logging, init_db, collect


# ── _setup_logging ───────────────────────────────────────────

class TestSetupLogging:
    @patch("pm_collector.cli.logging.basicConfig")
    def test_configures_info_level(self, mock_basic):
        _setup_logging()
        mock_basic.assert_called_once()
        kwargs = mock_basic.call_args[1]
        assert kwargs["level"] == logging.INFO

    @patch("pm_collector.cli.logging.basicConfig")
    def test_logs_to_stdout(self, mock_basic):
        import sys
        _setup_logging()
        kwargs = mock_basic.call_args[1]
        assert kwargs["stream"] is sys.stdout


# ── init_db ──────────────────────────────────────────────────

class TestInitDb:
    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.init_schema")
    @patch("pm_collector.db.get_connection")
    @patch("dotenv.load_dotenv")
    @patch.dict(os.environ, {"DATABASE_URL": "postgresql://test/db"}, clear=True)
    def test_creates_connection_and_inits_schema(
        self, mock_dotenv, mock_conn, mock_schema, mock_logging
    ):
        mock_conn_instance = MagicMock()
        mock_conn.return_value = mock_conn_instance

        init_db()

        mock_conn.assert_called_once_with("postgresql://test/db")
        mock_schema.assert_called_once_with(mock_conn_instance)
        mock_conn_instance.close.assert_called_once()

    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.init_schema")
    @patch("pm_collector.db.get_connection")
    @patch("dotenv.load_dotenv")
    @patch.dict(os.environ, {}, clear=True)
    def test_uses_default_database_url(
        self, mock_dotenv, mock_conn, mock_schema, mock_logging
    ):
        mock_conn.return_value = MagicMock()

        init_db()

        mock_conn.assert_called_once_with(
            "postgresql://pm_collector:zxcv@localhost:5432/pm_data"
        )

    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.init_schema", side_effect=RuntimeError("schema error"))
    @patch("pm_collector.db.get_connection")
    @patch("dotenv.load_dotenv")
    @patch.dict(os.environ, {"DATABASE_URL": "postgresql://test/db"}, clear=True)
    def test_closes_connection_on_error(
        self, mock_dotenv, mock_conn, mock_schema, mock_logging
    ):
        mock_conn_instance = MagicMock()
        mock_conn.return_value = mock_conn_instance

        with pytest.raises(RuntimeError, match="schema error"):
            init_db()

        # Connection must be closed even on error (finally block)
        mock_conn_instance.close.assert_called_once()


# ── collect ──────────────────────────────────────────────────

class TestCollect:
    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.collector.run_collector")
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_full_lifecycle(
        self, mock_cfg, mock_conn, mock_create, mock_run, mock_end, mock_logging
    ):
        mock_cfg.return_value = MagicMock(
            database_url="pg://test", ws_url="wss://ws", market="m", asset_id="a"
        )
        conn_inst = MagicMock()
        mock_conn.return_value = conn_inst
        sid = mock_create.return_value

        collect()

        mock_cfg.assert_called_once()
        mock_conn.assert_called_once_with("pg://test")
        mock_create.assert_called_once_with(conn_inst, "wss://ws", "m", "a")
        mock_end.assert_called_once_with(conn_inst, sid)
        conn_inst.close.assert_called_once()

    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.collector.run_collector", new_callable=MagicMock)
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    @patch("pm_collector.cli.asyncio.run", side_effect=KeyboardInterrupt)
    def test_keyboard_interrupt_ends_session(
        self, mock_run_async, mock_cfg, mock_conn, mock_create,
        mock_run, mock_end, mock_logging
    ):
        mock_cfg.return_value = MagicMock(
            database_url="pg://test", ws_url="wss://ws", market="m", asset_id="a"
        )
        conn_inst = MagicMock()
        mock_conn.return_value = conn_inst
        sid = mock_create.return_value

        collect()  # should not raise

        # Session must be ended even after KeyboardInterrupt
        mock_end.assert_called_once_with(conn_inst, sid)
        conn_inst.close.assert_called_once()

    @patch("pm_collector.cli._setup_logging")
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.collector.run_collector", new_callable=MagicMock)
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    @patch("pm_collector.cli.asyncio.run", side_effect=RuntimeError("boom"))
    def test_exception_still_ends_session(
        self, mock_run_async, mock_cfg, mock_conn, mock_create,
        mock_run, mock_end, mock_logging
    ):
        mock_cfg.return_value = MagicMock(
            database_url="pg://test", ws_url="wss://ws", market="m", asset_id="a"
        )
        conn_inst = MagicMock()
        mock_conn.return_value = conn_inst
        sid = mock_create.return_value

        with pytest.raises(RuntimeError, match="boom"):
            collect()

        mock_end.assert_called_once_with(conn_inst, sid)
        conn_inst.close.assert_called_once()
