"""Tests for pm_collector.cli — happy paths + failure paths."""
from __future__ import annotations

import logging
import sys
import uuid
from unittest.mock import MagicMock, patch

import pytest

from pm_collector.cli import _setup_logging, init_db, collect


# ── _setup_logging ───────────────────────────────────────────

class TestSetupLogging:
    def test_configures_root_logger(self):
        with patch("pm_collector.cli.logging.basicConfig") as mock_bc:
            _setup_logging()
        mock_bc.assert_called_once()
        kwargs = mock_bc.call_args.kwargs
        assert kwargs["level"] == logging.INFO
        assert kwargs["stream"] is sys.stdout


# ── init_db – happy paths ───────────────────────────────────

class TestInitDb:
    @patch("pm_collector.db.init_schema")
    @patch("pm_collector.db.get_connection")
    @patch("dotenv.load_dotenv")
    def test_connects_and_inits_schema(self, mock_dotenv, mock_get_conn, mock_init):
        mock_conn = MagicMock()
        mock_get_conn.return_value = mock_conn
        init_db()
        mock_get_conn.assert_called_once()
        mock_init.assert_called_once_with(mock_conn)
        mock_conn.close.assert_called_once()

    @patch("pm_collector.db.init_schema", side_effect=Exception("bad SQL"))
    @patch("pm_collector.db.get_connection")
    @patch("dotenv.load_dotenv")
    def test_closes_connection_on_error(self, mock_dotenv, mock_get_conn, mock_init):
        mock_conn = MagicMock()
        mock_get_conn.return_value = mock_conn
        with pytest.raises(Exception, match="bad SQL"):
            init_db()
        mock_conn.close.assert_called_once()  # finally block


# ── init_db – failure paths ──────────────────────────────────

class TestInitDbFailures:
    @patch("pm_collector.db.get_connection", side_effect=Exception("connection refused"))
    @patch("dotenv.load_dotenv")
    def test_get_connection_failure_propagates(self, mock_dotenv, mock_get_conn):
        with pytest.raises(Exception, match="connection refused"):
            init_db()


# ── collect – happy paths ───────────────────────────────────

class TestCollect:
    @patch("pm_collector.collector.run_with_rotation", new_callable=MagicMock)
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_normal_flow(self, mock_cfg, mock_conn, mock_create, mock_end, mock_run):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        mock_conn.return_value = conn_obj

        with patch("pm_collector.cli.asyncio.run"):
            collect()

        mock_end.assert_called_once()
        conn_obj.close.assert_called_once()

    @patch("pm_collector.collector.run_with_rotation", new_callable=MagicMock)
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_keyboard_interrupt_ends_session(
        self, mock_cfg, mock_conn, mock_create, mock_end, mock_run
    ):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        mock_conn.return_value = conn_obj

        with patch("pm_collector.cli.asyncio.run", side_effect=KeyboardInterrupt):
            collect()

        mock_end.assert_called_once()
        conn_obj.close.assert_called_once()

    @patch("pm_collector.collector.run_with_rotation", new_callable=MagicMock)
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_exception_still_ends_session(
        self, mock_cfg, mock_conn, mock_create, mock_end, mock_run
    ):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        mock_conn.return_value = conn_obj

        with patch("pm_collector.cli.asyncio.run", side_effect=RuntimeError("boom")):
            with pytest.raises(RuntimeError, match="boom"):
                collect()

        mock_end.assert_called_once()
        conn_obj.close.assert_called_once()


# ── collect – failure paths ──────────────────────────────────

class TestCollectFailures:
    @patch("pm_collector.db.get_connection", side_effect=Exception("DB down"))
    @patch("pm_collector.config.load_config")
    def test_get_connection_failure_propagates(self, mock_cfg, mock_conn):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        with pytest.raises(Exception, match="DB down"):
            collect()

    @patch("pm_collector.db.create_session", side_effect=Exception("constraint error"))
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_create_session_failure_propagates(self, mock_cfg, mock_conn, mock_create):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        mock_conn.return_value = conn_obj

        with pytest.raises(Exception, match="constraint error"):
            collect()

        conn_obj.close.assert_not_called()

    @patch("pm_collector.collector.run_with_rotation", new_callable=MagicMock)
    @patch("pm_collector.db.end_session", side_effect=Exception("end failed"))
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_end_session_failure_in_finally(
        self, mock_cfg, mock_conn, mock_create, mock_end, mock_run
    ):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        mock_conn.return_value = conn_obj

        with patch("pm_collector.cli.asyncio.run"):
            with pytest.raises(Exception, match="end failed"):
                collect()

        conn_obj.close.assert_not_called()

    @patch("pm_collector.collector.run_with_rotation", new_callable=MagicMock)
    @patch("pm_collector.db.end_session")
    @patch("pm_collector.db.create_session", return_value=uuid.uuid4())
    @patch("pm_collector.db.get_connection")
    @patch("pm_collector.config.load_config")
    def test_conn_close_failure_propagates(
        self, mock_cfg, mock_conn, mock_create, mock_end, mock_run
    ):
        from pm_collector.config import Config
        mock_cfg.return_value = Config(
            database_url="x", ws_url="wss://x",
        )
        conn_obj = MagicMock()
        conn_obj.close.side_effect = Exception("close failed")
        mock_conn.return_value = conn_obj

        with patch("pm_collector.cli.asyncio.run"):
            with pytest.raises(Exception, match="close failed"):
                collect()
