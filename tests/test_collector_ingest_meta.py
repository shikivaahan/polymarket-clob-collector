"""Tests that collector passes received_at_utc and ws_seq to insert_event — mock-only."""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pm_collector.collector import run_collector, _log_system_event
from pm_collector.config import Config


# ── Helpers ──────────────────────────────────────────────────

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

    ws.__aiter__ = MagicMock(return_value=_AsyncIter(messages))
    return ws


_ASSET_IDS = ["tok1"]


# ── received_at_utc passed for data messages ─────────────────

class TestReceivedAtUtcPassed:
    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_data_msg_has_received_at_utc(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "asset_id": "a", "timestamp": "100"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) >= 1
        kwargs = data_calls[0].kwargs
        assert "received_at_utc" in kwargs
        assert isinstance(kwargs["received_at_utc"], datetime)
        assert kwargs["received_at_utc"].tzinfo is not None

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_system_event_has_received_at_utc(self, mock_connect, mock_insert, mock_sleep):
        """System events (connect/disconnect) should also pass received_at_utc."""
        ws = _make_ws([])  # no data messages — only connect event
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        system_calls = [c for c in mock_insert.call_args_list
                        if c.kwargs.get("event_type") == "system"]
        assert len(system_calls) >= 1
        kwargs = system_calls[0].kwargs
        assert "received_at_utc" in kwargs
        assert isinstance(kwargs["received_at_utc"], datetime)


# ── session_id passed ────────────────────────────────────────

class TestSessionIdPassed:
    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_data_msg_has_session_id(self, mock_connect, mock_insert, mock_sleep):
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        sid = uuid.uuid4()
        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), sid, _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert len(data_calls) >= 1
        assert data_calls[0].kwargs["session_id"] == sid


# ── ws_seq extraction ────────────────────────────────────────

class TestWsSeqExtraction:
    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_seq_none_when_absent(self, mock_connect, mock_insert, mock_sleep):
        """When no seq/sequence/offset key exists, ws_seq should be None."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs.get("ws_seq") is None

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_seq_extracted_from_seq(self, mock_connect, mock_insert, mock_sleep):
        """If msg has 'seq' key, extract it as ws_seq."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1", "seq": 42})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs["ws_seq"] == 42

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_seq_extracted_from_sequence(self, mock_connect, mock_insert, mock_sleep):
        """If msg has 'sequence' key, extract it as ws_seq."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1", "sequence": 99})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs["ws_seq"] == 99

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_seq_extracted_from_offset(self, mock_connect, mock_insert, mock_sleep):
        """If msg has 'offset' key, extract it as ws_seq."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1", "offset": 7})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs["ws_seq"] == 7

    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_ws_seq_non_int_stays_none(self, mock_connect, mock_insert, mock_sleep):
        """If seq key exists but value is not int-like, ws_seq should be None."""
        msg = json.dumps({"event_type": "book", "market": "m", "hash": "h",
                          "timestamp": "1", "seq": "not_a_number"})
        ws = _make_ws([msg])
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)
        mock_sleep.side_effect = asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await run_collector(_cfg(), MagicMock(), uuid.uuid4(), _ASSET_IDS)

        data_calls = [c for c in mock_insert.call_args_list
                      if c.kwargs.get("event_type") != "system"]
        assert data_calls[0].kwargs.get("ws_seq") is None
