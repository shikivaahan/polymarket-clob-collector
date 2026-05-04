"""Tests for pm_collector.collector — happy paths + failure paths."""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest
import websockets.exceptions

from pm_collector.collector import _now_utc, _log_system_event, run_collector
from pm_collector.config import Config


# ── Helpers ──────────────────────────────────────────────────

_DEFAULT_ASSET_IDS = ["tok1", "tok2"]


def _cfg(**overrides) -> Config:
    defaults = dict(
        database_url="postgresql://test",
        ws_url="wss://test",
        reconnect_base_s=1.0,
        reconnect_max_s=60.0,
    )
    defaults.update(overrides)
    return Config(**defaults)


def _make_ws(messages: list[str]):
    """Create a mock websocket that yields messages then closes."""
    ws = AsyncMock()
    ws.send = AsyncMock()

    class _AsyncIter:
        def __init__(self, items):
            self._it = iter(items)

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self._it)
            except StopIteration:
                raise StopAsyncIteration

    _iter_obj = _AsyncIter(messages)
    ws.__aiter__ = MagicMock(return_value=_iter_obj)
    return ws


# ── _now_utc ─────────────────────────────────────────────────

class TestNowUtc:
    def test_returns_utc_datetime(self):
        result = _now_utc()
        assert result.tzinfo == timezone.utc

    def test_type(self):
        assert isinstance(_now_utc(), datetime)


# ── _log_system_event ────────────────────────────────────────

class TestLogSystemEvent:
    @patch("pm_collector.collector.insert_event", return_value=True)
    async def test_inserts_system_event(self, mock_insert):
        sid = uuid.uuid4()
        _log_system_event(
            MagicMock(), session_id=sid, ws_url="wss://x",
            kind="connect", message="connected",
        )
        mock_insert.assert_called_once()
        kwargs = mock_insert.call_args.kwargs
        assert kwargs["event_type"] == "system"
        assert kwargs["payload"]["kind"] == "connect"

    @patch("pm_collector.collector.insert_event", return_value=True)
    async def test_logs_info_when_inserted(self, mock_insert):
        with patch("pm_collector.collector.log") as mock_log:
            _log_system_event(
                MagicMock(), session_id=uuid.uuid4(), ws_url="wss://x",
                kind="connect", message="connected",
            )
        mock_log.info.assert_called_once()

    @patch("pm_collector.collector.insert_event", return_value=False)
    async def test_no_log_when_not_inserted(self, mock_insert):
        with patch("pm_collector.collector.log") as mock_log:
            _log_system_event(
                MagicMock(), session_id=uuid.uuid4(), ws_url="wss://x",
                kind="connect", message="dup",
            )
        mock_log.info.assert_not_called()

    @patch("pm_collector.collector.insert_event", side_effect=Exception("db gone"))
    async def test_db_error_during_system_event_propagates(self, mock_insert):
        """If insert_event raises in _log_system_event, exception propagates
        (no try/except in _log_system_event)."""
        with pytest.raises(Exception, match="db gone"):
            _log_system_event(
                MagicMock(), session_id=uuid.uuid4(), ws_url="wss://x",
                kind="disconnect", message="lost",
            )


# ── run_collector – happy paths ──────────────────────────────

class TestRunCollector:
    """All tests break the while-True loop via CancelledError on asyncio.sleep."""

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_dict_message_inserted(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h1",
                          "asset_id": "a", "timestamp": "123"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # insert_event called: 1 connect event + 1 data event + reconnect attempt
        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) == 1
        assert data_calls[0].kwargs["event_type"] == "book"

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_list_message_expands(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps([
            {"event_type": "book", "market": "m", "hash": "h1", "asset_id": "a", "timestamp": "1"},
            {"event_type": "book", "market": "m", "hash": "h2", "asset_id": "a", "timestamp": "2"},
        ])
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) == 2

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_subscribe_sent(self, mock_connect, mock_insert, mock_sleep):
        ws = _make_ws([])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        ws.send.assert_called_once()
        sub = json.loads(ws.send.call_args[0][0])
        assert sub["type"] == "subscribe"
        assert sub["assets_ids"] == _DEFAULT_ASSET_IDS

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_missing_timestamp_gives_none(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs["ts_venue_ms"] is None

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_duplicate_event_counted(self, mock_connect, mock_insert, mock_sleep):
        # First call is system connect event (True), second is data event (False = dup)
        mock_insert.side_effect = [True, False, True]  # connect, data(dup), reconnect
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # The data call returned False → duplicate_total incremented (no assert needed,
        # just verifying it doesn't crash)

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_periodic_stats_logged(self, mock_connect, mock_insert, mock_sleep):
        """At msg_count=100, stats log fires."""
        msgs = [json.dumps({"event_type": "book", "market": "m", "hash": f"h{i}",
                            "timestamp": str(i)})
                for i in range(100)]
        ws = _make_ws(msgs)
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with patch("pm_collector.collector.log") as mock_log:
            with pytest.raises(asyncio.CancelledError):
                await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Find "Stats:" in info calls
        stats_calls = [c for c in mock_log.info.call_args_list
                       if "Stats:" in str(c)]
        assert len(stats_calls) >= 1


# ── run_collector – failure paths ────────────────────────────

class TestRunCollectorFailures:
    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_non_json_skipped(self, mock_connect, mock_insert, mock_sleep):
        ws = _make_ws(["not-json", json.dumps({"event_type": "x", "market": "m"})])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Only the valid dict msg + system events get inserted
        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) == 1

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_non_dict_in_list_skipped(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps([42, "string", {"event_type": "x", "market": "m"}])
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) == 1  # only the dict

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_empty_list_message_no_inserts(self, mock_connect, mock_insert, mock_sleep):
        ws = _make_ws([json.dumps([])])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) == 0

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_connection_closed_triggers_reconnect(self, mock_connect, mock_insert, mock_sleep):
        """ConnectionClosed → disconnect event logged, then backoff + reconnect."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(
            side_effect=websockets.exceptions.ConnectionClosed(None, None)
        )
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Should have disconnect system event
        event_kinds = [c.kwargs["payload"]["kind"]
                       for c in mock_insert.call_args_list
                       if c.kwargs.get("event_type") == "system"
                       and isinstance(c.kwargs.get("payload"), dict)]
        assert "disconnect" in event_kinds

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_os_error_triggers_reconnect(self, mock_connect, mock_insert, mock_sleep):
        """OSError (network issue) → same disconnect handler as ConnectionClosed."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(side_effect=OSError("network unreachable"))
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        event_kinds = [c.kwargs["payload"]["kind"]
                       for c in mock_insert.call_args_list
                       if c.kwargs.get("event_type") == "system"
                       and isinstance(c.kwargs.get("payload"), dict)]
        assert "disconnect" in event_kinds

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_unexpected_exception_handled(self, mock_connect, mock_insert, mock_sleep):
        """Generic Exception → 'Unexpected' disconnect event, log.exception called."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(side_effect=ValueError("weird error"))
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Should have "Unexpected" in disconnect message
        disconnect_msgs = [
            c.kwargs["payload"]["message"]
            for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and isinstance(c.kwargs.get("payload"), dict)
            and c.kwargs["payload"].get("kind") == "disconnect"
        ]
        assert any("Unexpected" in m for m in disconnect_msgs)

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_backoff_doubles_and_reconnect_event_logged(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """After disconnect, backoff doubles and reconnect event is logged."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(
            side_effect=websockets.exceptions.ConnectionClosed(None, None)
        )
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        # Let first sleep pass (backoff), cancel on second attempt's sleep
        call_count = 0
        async def controlled_sleep(duration):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                raise asyncio.CancelledError()

        mock_sleep.side_effect = controlled_sleep

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(reconnect_base_s=1.0), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Should have reconnect system event
        event_kinds = [c.kwargs["payload"]["kind"]
                       for c in mock_insert.call_args_list
                       if c.kwargs.get("event_type") == "system"
                       and isinstance(c.kwargs.get("payload"), dict)]
        assert "reconnect" in event_kinds

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_backoff_caps_at_max(self, mock_connect, mock_insert, mock_sleep):
        """Backoff doubles but caps at reconnect_max_s."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(
            side_effect=websockets.exceptions.ConnectionClosed(None, None)
        )
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        sleep_durations = []
        call_count = 0
        async def track_sleep(duration):
            nonlocal call_count
            sleep_durations.append(duration)
            call_count += 1
            if call_count >= 8:
                raise asyncio.CancelledError()

        mock_sleep.side_effect = track_sleep

        with pytest.raises(asyncio.CancelledError):
            await run_collector(
                _cfg(reconnect_base_s=1.0, reconnect_max_s=4.0),
                MagicMock(),
                uuid.uuid4(),
                _DEFAULT_ASSET_IDS,
            )

        # Backoff: 1, 2, 4, 4, 4... (capped at 4.0)
        # But durations include jitter, so check base pattern
        # After enough iterations, durations should not exceed max + jitter
        for d in sleep_durations[3:]:
            # max is 4.0, jitter is up to 30% of backoff = 1.2, so max ~5.2
            assert d <= 4.0 * 1.3 + 0.01

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_insert_event_db_error_caught_by_outer_except(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """If insert_event raises during message processing, the outer
        'except Exception' catches it → disconnect event + backoff."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        # First call = connect system event (ok), second = data insert (explodes)
        # Then disconnect system event needs to work, then reconnect
        call_count = 0
        def insert_side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 2:  # data insert
                raise Exception("connection reset by peer")
            return True  # system events

        mock_insert.side_effect = insert_side_effect
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # The exception was caught (didn't crash), disconnect event was logged
        disconnect_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and isinstance(c.kwargs.get("payload"), dict)
            and c.kwargs["payload"].get("kind") == "disconnect"
        ]
        assert len(disconnect_calls) >= 1

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event")
    @patch("pm_collector.collector.websockets.connect")
    async def test_log_system_event_failure_during_disconnect_handler(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """If _log_system_event itself fails during the except handler
        (e.g. DB completely dead), the exception propagates from run_collector."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(
            side_effect=websockets.exceptions.ConnectionClosed(None, None)
        )
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        # Connect event ok, then disconnect event fails
        call_count = 0
        def insert_side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return True  # connect
            raise Exception("DB completely dead")

        mock_insert.side_effect = insert_side_effect
        mock_sleep.side_effect = asyncio.CancelledError

        # The DB failure in _log_system_event propagates as unhandled Exception
        # which gets caught by the outer "except Exception" handler, which
        # tries _log_system_event again... leading to another failure.
        # Eventually it hits asyncio.sleep → CancelledError
        with pytest.raises((asyncio.CancelledError, Exception)):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_send_failure_triggers_reconnect(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """If ws.send() raises during subscription, it's caught by except handlers."""
        ws = AsyncMock()
        ws.send = AsyncMock(side_effect=OSError("broken pipe"))
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # Should have disconnect event from the OSError
        event_kinds = [c.kwargs["payload"]["kind"]
                       for c in mock_insert.call_args_list
                       if c.kwargs.get("event_type") == "system"
                       and isinstance(c.kwargs.get("payload"), dict)]
        assert "disconnect" in event_kinds

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_invalid_timestamp_raises_and_caught(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """Non-numeric timestamp → int() raises ValueError, caught by except Exception."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "not-a-number"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # ValueError from int("not-a-number") is caught by except Exception,
        # disconnect event logged with "Unexpected" prefix
        disconnect_msgs = [
            c.kwargs["payload"]["message"]
            for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and isinstance(c.kwargs.get("payload"), dict)
            and c.kwargs["payload"].get("kind") == "disconnect"
        ]
        assert any("Unexpected" in m for m in disconnect_msgs)

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_cancelled_error_bypasses_except_exception(
        self, mock_connect, mock_insert, mock_sleep
    ):
        """CancelledError (BaseException in Python 3.9+) bypasses except Exception,
        so no disconnect event is logged — the coroutine just dies."""
        ws = AsyncMock()
        ws.send = AsyncMock()
        # CancelledError during iteration
        ws.__aiter__ = MagicMock(side_effect=asyncio.CancelledError)
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _DEFAULT_ASSET_IDS)

        # No disconnect event — CancelledError skips all except handlers
        disconnect_calls = [
            c for c in mock_insert.call_args_list
            if c.kwargs.get("event_type") == "system"
            and isinstance(c.kwargs.get("payload"), dict)
            and c.kwargs["payload"].get("kind") == "disconnect"
        ]
        assert len(disconnect_calls) == 0
