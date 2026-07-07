"""Tests for the stop_event-driven early-return paths in run_collector.

The default test pattern for run_collector uses asyncio.CancelledError on
asyncio.sleep to break the while-True loop. Those tests never exercise
the defensive `stop_event.is_set()` early returns at three points in the
function (top of loop, mid-stream, before reconnect). These tests set
the stop_event before invoking run_collector and assert that the
function returns normally without raising.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import websockets.exceptions

from pm_collector.collector import run_collector
from pm_collector.config import Config


def _cfg(**overrides) -> Config:
    defaults = dict(
        database_url="postgresql://test",
        ws_url="wss://test",
        reconnect_base_s=1.0,
        reconnect_max_s=60.0,
    )
    defaults.update(overrides)
    return Config(**defaults)


# ── top-of-loop early return ─────────────────────────────────


class TestStopEventBeforeConnect:
    @patch("pm_collector.collector.websockets.connect")
    async def test_returns_cleanly_when_stop_set_before_run(self, mock_connect):
        stop = asyncio.Event()
        stop.set()
        # Should never even try to connect.
        await run_collector(_cfg(), MagicMock(), uuid.uuid4(), ["t1"], stop_event=stop)
        mock_connect.assert_not_called()


# ── mid-stream early return ──────────────────────────────────


def _make_ws(messages: list[str]) -> AsyncMock:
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


class TestStopEventMidStream:
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_returns_cleanly_when_stop_set_after_first_message(
        self, mock_connect, mock_insert,
    ):
        """insert_event sets the stop event on the first data message;
        the loop must exit on the next stop_event check."""
        stop = asyncio.Event()
        msgs = [json.dumps({"event_type": "book", "market": "m", "hash": "h1",
                            "timestamp": "1"})]

        def insert_then_stop(*args, **kwargs):
            stop.set()
            return True

        mock_insert.side_effect = insert_then_stop
        ws = _make_ws(msgs)
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        await run_collector(_cfg(), MagicMock(), uuid.uuid4(), ["t1"], stop_event=stop)
        # insert_event was called once (for the first message).
        assert mock_insert.call_count == 1


# ── pre-reconnect early return ────────────────────────────────


class TestStopEventBeforeReconnect:
    @patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock)
    @patch("pm_collector.collector.insert_event", return_value=True)
    @patch("pm_collector.collector.websockets.connect")
    async def test_returns_cleanly_when_stop_set_before_reconnect(
        self, mock_connect, mock_insert, mock_sleep,
    ):
        """When the WS raises ConnectionClosed, the backoff loop checks
        stop_event before sleeping; if set, the function must return
        without sleeping or re-connecting."""
        stop = asyncio.Event()

        # First connect yields one message then raises ConnectionClosed.
        class _AsyncIter:
            def __init__(self):
                self._yields = 0

            def __aiter__(self):
                return self

            async def __anext__(self):
                self._yields += 1
                if self._yields == 1:
                    return json.dumps({"event_type": "book", "market": "m",
                                       "hash": "h1", "timestamp": "1"})
                raise websockets.exceptions.ConnectionClosed(None, None)

        ws = AsyncMock()
        ws.send = AsyncMock()
        ws.__aiter__ = MagicMock(return_value=_AsyncIter())
        mock_connect.return_value.__aenter__ = AsyncMock(return_value=ws)
        mock_connect.return_value.__aexit__ = AsyncMock(return_value=False)

        # After the first connect cycle, set stop so the pre-reconnect
        # guard fires.
        call_state = {"n": 0}

        def connect_maybe_stop(*args, **kwargs):
            call_state["n"] += 1
            # Set stop only after the first insert has happened; we
            # arrange this by also hooking mock_insert.
            return mock_connect.return_value

        mock_connect.side_effect = connect_maybe_stop
        mock_insert.side_effect = lambda *a, **kw: (stop.set() or True)

        await run_collector(_cfg(), MagicMock(), uuid.uuid4(), ["t1"], stop_event=stop)
        # We should have connected exactly once; no reconnect attempts.
        assert mock_connect.call_count == 1
        # And never slept for backoff because stop was set.
        mock_sleep.assert_not_called()
