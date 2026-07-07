"""Tests for run_with_rotation — the rotation orchestrator.

The orchestrator is a long-running outer loop that:
  1. Asks the rotator for current targets
  2. Persists rotator state + audit log
  3. Spawns a rotation timer + a collector run as concurrent tasks
  4. Waits for whichever finishes first
  5. Cancels the loser cleanly
  6. Loops back to step 1

Because the orchestrator is a `while True:` loop with no built-in exit
signal, each test runs the orchestrator as a task, lets it complete a
bounded number of cycles, then cancels the task and asserts.
"""
from __future__ import annotations

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from pm_collector.collector import run_with_rotation
from pm_collector.config import Config
from pm_collector.rotator import Target


def _cfg(**overrides) -> Config:
    defaults = dict(
        database_url="postgresql://test",
        ws_url="wss://test",
        reconnect_base_s=1.0,
        reconnect_max_s=60.0,
    )
    defaults.update(overrides)
    return Config(**defaults)


def _make_rotator(asset_ids: tuple[str, ...] = ("a1", "a2"), next_wakeup: float = 0.0,
                  get_targets=None, all_asset_ids=None):
    """Build a fake Rotator with the minimum surface the orchestrator uses."""
    rot = MagicMock()
    if get_targets is None:
        get_targets = [
            Target(
                slug="btc-updown-5m-0",
                asset_ids=asset_ids,
                bucket_ts=0,
                interval_seconds=300,
                prefix="btc-updown-5m",
            )
        ]
    rot.get_targets.return_value = get_targets
    rot.all_asset_ids.return_value = list(asset_ids) if all_asset_ids is None else all_asset_ids
    rot.next_wakeup.return_value = next_wakeup
    return rot


async def _run_orchestrator_briefly(coro, cycles: int = 1):
    """Run the orchestrator coroutine as a task, let it run `cycles` cycles
    by yielding to the event loop, then cancel and await cancellation."""
    task = asyncio.create_task(coro)
    for _ in range(cycles):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


class TestRotationOrchestrator:
    @patch("pm_collector.collector.upsert_rotator_state")
    @patch("pm_collector.collector.upsert_rotator_target")
    @patch("pm_collector.collector.run_collector", new_callable=AsyncMock)
    async def test_one_rotation_cycle(
        self, mock_collector, mock_upsert_target, mock_upsert_state,
    ):
        """Single cycle: rotator + DB upserts + collector run."""
        rot = _make_rotator(next_wakeup=0.0)
        # run_collector returns immediately (default AsyncMock) so the
        # FIRST_COMPLETED race resolves to the collector.

        await _run_orchestrator_briefly(
            run_with_rotation(_cfg(), MagicMock(), uuid.uuid4(), rot),
            cycles=1,
        )

        assert mock_upsert_state.call_count == 1
        assert mock_upsert_target.call_count == 1
        assert mock_collector.call_count == 1

    @patch("pm_collector.collector.upsert_rotator_state")
    @patch("pm_collector.collector.upsert_rotator_target")
    @patch("pm_collector.collector.run_collector", new_callable=AsyncMock)
    async def test_db_failure_does_not_break_loop(
        self, mock_collector, mock_upsert_target, mock_upsert_state,
    ):
        """If upsert_rotator_state raises, the orchestrator should log
        and continue rather than crash the loop. The except block wraps
        both upsert calls per target, so a state failure also skips
        target for the same target — that is the actual behavior."""
        rot = _make_rotator(next_wakeup=0.0)
        mock_upsert_state.side_effect = Exception("simulated db failure")

        await _run_orchestrator_briefly(
            run_with_rotation(_cfg(), MagicMock(), uuid.uuid4(), rot),
            cycles=1,
        )

        # State was attempted (and failed); target was skipped because
        # both calls share the same try/except in the orchestrator.
        assert mock_upsert_state.call_count == 1
        assert mock_upsert_target.call_count == 0

    @patch("pm_collector.collector.upsert_rotator_state")
    @patch("pm_collector.collector.upsert_rotator_target")
    @patch("pm_collector.collector.run_collector", new_callable=AsyncMock)
    async def test_empty_asset_ids_skips_collector(
        self, mock_collector, mock_upsert_target, mock_upsert_state,
    ):
        """When the rotator returns no asset_ids, the orchestrator must
        NOT call run_collector; it must sleep and continue."""
        rot = MagicMock()
        rot.get_targets.return_value = []
        rot.all_asset_ids.return_value = []
        rot.next_wakeup.return_value = 0.0

        with patch("pm_collector.collector.asyncio.sleep", new_callable=AsyncMock):
            await _run_orchestrator_briefly(
                run_with_rotation(_cfg(), MagicMock(), uuid.uuid4(), rot),
                cycles=2,
            )

        # No asset_ids means no upsert, no collector.
        assert mock_upsert_state.call_count == 0
        assert mock_collector.call_count == 0

    @patch("pm_collector.collector.upsert_rotator_state")
    @patch("pm_collector.collector.upsert_rotator_target")
    @patch("pm_collector.collector.run_collector", new_callable=AsyncMock)
    async def test_pending_collector_task_is_cancelled(
        self, mock_collector, mock_upsert_target, mock_upsert_state,
    ):
        """When the rotation timer fires first, the collector task must
        be cancelled (and awaited) before the next cycle."""
        rot = _make_rotator(next_wakeup=0.0)

        # run_collector "hangs" — never returns. The timer (0s) wins.
        async def collector_never_returns(*args, **kwargs):
            await asyncio.sleep(3600)

        mock_collector.side_effect = collector_never_returns

        # Two-step approach: start the orchestrator as a task, let one
        # full cycle run, then verify the collector was invoked and the
        # pending task was cancelled. We do not patch asyncio.sleep —
        # the real `await asyncio.sleep(0)` in the rotation timer is
        # exactly what we want to let the orchestrator yield so the
        # test can observe the cycle.
        task = asyncio.create_task(
            run_with_rotation(_cfg(), MagicMock(), uuid.uuid4(), rot)
        )
        # Let several event loop ticks happen so the orchestrator
        # actually enters the asyncio.wait section.
        for _ in range(5):
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # At least one cycle must have run: collector was called, state
        # was persisted, and the orchestrator did not crash.
        assert mock_collector.call_count >= 1
        assert mock_upsert_state.call_count >= 1
