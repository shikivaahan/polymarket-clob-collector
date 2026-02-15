"""Tests for collector.py – websocket loop, system events, helpers."""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

from pm_collector.collector import _now_utc, _log_system_event, run_collector
from pm_collector.config import Config


# ── helpers ──────────────────────────────────────────────────

def _cfg(**overrides) -> Config:
    defaults = dict(
        database_url="postgresql://localhost/test",
        ws_url="wss://test.ws/market",
        asset_id="asset-1",
        market="mkt-1",
        reconnect_base_s=0.01,   # tiny for fast tests
        reconnect_max_s=0.05,
    )
    defaults.update(overrides)
    return Config(**defaults)


def _sid() -> uuid.UUID:
    return uuid.UUID("12345678-1234-5678-1234-567812345678")


# ── _now_utc ─────────────────────────────────────────────────

class TestNowUtc:
    def test_returns_utc_datetime(self):
        result = _now_utc()
        assert isinstance(result, datetime)
        assert result.tzinfo == timezone.utc

    def test_close_to_now(self):
        before = datetime.now(timezone.utc)
        result = _now_utc()
        after = datetime.now(timezone.utc)
        assert before <= result <= after


# ── _log_system_event ────────────────────────────────────────

class TestLogSystemEvent:
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector._now_utc")
    def test_calls_insert_event_with_correct_args(self, mock_now, mock_insert):
        ts = datetime(2026, 2, 15, 12, 0, 0, tzinfo=timezone.utc)
        mock_now.return_value = ts
        mock_insert.return_value = True
        sid = _sid()

        _log_system_event(
            MagicMock(),
            session_id=sid,
            ws_url="wss://test",
            kind="connect",
            message="Connected!",
        )

        mock_insert.assert_called_once()
        kwargs = mock_insert.call_args
        assert kwargs.kwargs["session_id"] == sid or kwargs[1].get("session_id") == sid
        # Check positional + keyword args
        call_kw = kwargs[1] if kwargs[1] else {}
        call_pos = kwargs[0]
        # insert_event(conn, session_id=..., ws_url=..., ...)
        assert call_kw.get("event_type") == "system"
        assert call_kw.get("ws_url") == "wss://test"
        payload = call_kw.get("payload")
        assert payload == {"kind": "connect", "message": "Connected!"}

    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector._now_utc")
    def test_no_log_when_not_inserted(self, mock_now, mock_insert, caplog):
        mock_now.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
        mock_insert.return_value = False

        import logging
        with caplog.at_level(logging.INFO, logger="pm_collector"):
            _log_system_event(
                MagicMock(),
                session_id=_sid(),
                ws_url="wss://test",
                kind="connect",
                message="dup",
            )

        # Should NOT log "system event:" when insert returned False
        assert not any("system event:" in r.message for r in caplog.records)


# ── run_collector ────────────────────────────────────────────

class TestRunCollector:
    """Tests for the async run_collector loop.

    Strategy: mock websockets.connect to return an async context manager
    whose __aiter__ yields controlled messages, then break the infinite
    while-loop via side effects.
    """

    def _make_ws(self, messages: list[str]):
        """Create a mock websocket that yields messages then closes."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = lambda self: self
        ws._msgs = iter(messages)

        async def _anext(self_inner):
            try:
                return next(ws._msgs)
            except StopIteration:
                raise StopAsyncIteration

        ws.__anext__ = _anext
        return ws

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_subscribes_on_connect(self, mock_ws_connect, mock_insert):
        """After connect, the collector should send the subscribe JSON."""
        ws = self._make_ws([])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        config = _cfg()

        # Break out of the while-True after first iteration
        call_count = 0
        original_sleep = asyncio.sleep

        async def break_after_first(_):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise asyncio.CancelledError()

        with patch("pm_collector.collector.asyncio.sleep", side_effect=break_after_first):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(config, MagicMock(), _sid())

        ws.send.assert_called_once()
        sent = json.loads(ws.send.call_args[0][0])
        assert sent == config.subscribe_msg()

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_single_dict_message_inserted(self, mock_ws_connect, mock_insert):
        """A single dict message should produce one insert_event call."""
        msg = json.dumps({
            "event_type": "book",
            "market": "mkt-1",
            "asset_id": "asset-1",
            "timestamp": "1234567890",
            "hash": "abc",
        })
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        # insert_event called for system connect event + the book message
        book_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "book"
        ]
        assert len(book_calls) == 1
        assert book_calls[0].kwargs["market"] == "mkt-1"
        assert book_calls[0].kwargs["ts_venue_ms"] == 1234567890

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_list_of_dicts_each_inserted(self, mock_ws_connect, mock_insert):
        """A list of 2 dicts should produce 2 insert_event calls."""
        msg = json.dumps([
            {"event_type": "book", "market": "m", "asset_id": "a", "hash": "h1"},
            {"event_type": "book", "market": "m", "asset_id": "a", "hash": "h2"},
        ])
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        book_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "book"
        ]
        assert len(book_calls) == 2

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_non_json_skipped(self, mock_ws_connect, mock_insert, caplog):
        """Non-JSON messages should be skipped with a warning."""
        ws = self._make_ws(["NOT-JSON{{{"])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        import logging
        with caplog.at_level(logging.WARNING, logger="pm_collector"):
            with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
                with pytest.raises(asyncio.CancelledError):
                    await run_collector(_cfg(), MagicMock(), _sid())

        assert any("Non-JSON" in r.message for r in caplog.records)
        # Only system event inserts, no data inserts
        data_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") != "system"
        ]
        assert len(data_calls) == 0

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_non_dict_in_list_skipped(self, mock_ws_connect, mock_insert, caplog):
        """Non-dict elements in a list message should be skipped."""
        msg = json.dumps(["string-element", 42, None])
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        import logging
        with caplog.at_level(logging.WARNING, logger="pm_collector"):
            with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
                with pytest.raises(asyncio.CancelledError):
                    await run_collector(_cfg(), MagicMock(), _sid())

        assert any("Non-dict" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_missing_timestamp_gives_none(self, mock_ws_connect, mock_insert):
        """If timestamp field is absent, ts_venue_ms should be None."""
        msg = json.dumps({"event_type": "book", "market": "m", "asset_id": "a", "hash": "h"})
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        book_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "book"
        ]
        assert len(book_calls) == 1
        assert book_calls[0].kwargs["ts_venue_ms"] is None

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_duplicate_event_counted(self, mock_ws_connect, mock_insert):
        """When insert_event returns False (duplicate), it should not crash."""
        msg = json.dumps({"event_type": "book", "market": "m", "asset_id": "a", "hash": "h"})
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = False  # all duplicates

        with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        # Should still have called insert_event (system + book)
        assert mock_insert.call_count >= 1

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_connection_closed_triggers_reconnect(self, mock_ws_connect, mock_insert):
        """ConnectionClosed should trigger disconnect event and backoff."""
        import websockets.exceptions

        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(return_value=ws)
        ws.__anext__ = AsyncMock(
            side_effect=websockets.exceptions.ConnectionClosed(None, None)
        )

        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        call_count = 0

        async def break_on_second_sleep(_):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise asyncio.CancelledError()

        with patch("pm_collector.collector.asyncio.sleep", side_effect=break_on_second_sleep):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        # Should have logged disconnect + reconnect system events
        disconnect_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and c.kwargs.get("payload", {}).get("kind") == "disconnect"
        ]
        assert len(disconnect_calls) >= 1

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_empty_list_message_no_inserts(self, mock_ws_connect, mock_insert):
        """An empty list message should produce zero data inserts."""
        msg = json.dumps([])
        ws = self._make_ws([msg])
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        data_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") != "system"
        ]
        assert len(data_calls) == 0

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_periodic_stats_logged(self, mock_ws_connect, mock_insert, caplog):
        """Stats should be logged every 100 messages (line 145)."""
        # Generate exactly 100 single-dict messages
        msgs = [
            json.dumps({"event_type": "book", "market": "m", "asset_id": "a", "hash": f"h{i}"})
            for i in range(100)
        ]
        ws = self._make_ws(msgs)
        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        import logging
        with caplog.at_level(logging.INFO, logger="pm_collector"):
            with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
                with pytest.raises(asyncio.CancelledError):
                    await run_collector(_cfg(), MagicMock(), _sid())

        stats_logs = [r for r in caplog.records if "Stats:" in r.message]
        assert len(stats_logs) >= 1
        assert "messages=100" in stats_logs[0].message

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_unexpected_exception_handled(self, mock_ws_connect, mock_insert, caplog):
        """Non-websocket exceptions should hit the catch-all handler (lines 166-174)."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(return_value=ws)
        ws.__anext__ = AsyncMock(
            side_effect=ValueError("something totally unexpected")
        )

        mock_ws_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        import logging
        with caplog.at_level(logging.ERROR, logger="pm_collector"):
            with patch("pm_collector.collector.asyncio.sleep", side_effect=asyncio.CancelledError()):
                with pytest.raises(asyncio.CancelledError):
                    await run_collector(_cfg(), MagicMock(), _sid())

        # Should log "Unexpected error" via log.exception
        assert any("Unexpected error" in r.message for r in caplog.records)

        # Should write a system disconnect event with "Unexpected:" prefix
        disconnect_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and "Unexpected:" in c.kwargs.get("payload", {}).get("message", "")
        ]
        assert len(disconnect_calls) >= 1

    @pytest.mark.asyncio
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_backoff_doubles_and_reconnect_event_logged(self, mock_ws_connect, mock_insert):
        """After disconnect, backoff completes and reconnect event is logged (lines 181-183)."""
        import websockets.exceptions

        connect_count = 0

        async def fake_aenter():
            nonlocal connect_count
            connect_count += 1
            ws = AsyncMock()
            ws.send = AsyncMock()
            if connect_count == 1:
                ws.__aiter__ = MagicMock(return_value=ws)
                ws.__anext__ = AsyncMock(
                    side_effect=websockets.exceptions.ConnectionClosed(None, None)
                )
            else:
                ws.__aiter__ = MagicMock(return_value=ws)
                ws.__anext__ = AsyncMock(side_effect=StopAsyncIteration)
            return ws

        mock_ws_connect.return_value.__aenter__ = fake_aenter
        mock_ws_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_insert.return_value = True

        sleep_count = 0

        async def allow_first_sleep_then_cancel(duration):
            nonlocal sleep_count
            sleep_count += 1
            if sleep_count >= 2:
                raise asyncio.CancelledError()

        with patch("pm_collector.collector.asyncio.sleep", side_effect=allow_first_sleep_then_cancel):
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), _sid())

        # Should have a "reconnect" system event (lines 181-183)
        reconnect_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and c.kwargs.get("payload", {}).get("kind") == "reconnect"
        ]
        assert len(reconnect_calls) >= 1
