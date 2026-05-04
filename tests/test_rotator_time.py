"""Tests for rotator time/bucket computation — pure functions, no I/O."""
from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from pm_collector.rotator import compute_bucket_start, bucket_start_to_utc_unix

ET = ZoneInfo("America/New_York")


class TestComputeBucketStart:
    """compute_bucket_start(now, interval_seconds) -> int  (UTC unix timestamp floored to interval)."""

    def test_5m_exact_boundary(self):
        # 2026-02-19 15:40:00 ET  == 2026-02-19 20:40:00 UTC == unix 1771533600
        now = datetime(2026, 2, 19, 15, 40, 0, tzinfo=ET)
        assert compute_bucket_start(now, 300) == 1771533600

    def test_5m_mid_bucket(self):
        # 2026-02-19 15:42:30 ET  → should floor to 15:40:00 ET == 1771533600
        now = datetime(2026, 2, 19, 15, 42, 30, tzinfo=ET)
        assert compute_bucket_start(now, 300) == 1771533600

    def test_5m_one_second_before_boundary(self):
        # 2026-02-19 15:44:59 ET  → still floors to 1771533600
        now = datetime(2026, 2, 19, 15, 44, 59, tzinfo=ET)
        assert compute_bucket_start(now, 300) == 1771533600

    def test_5m_next_boundary(self):
        # 2026-02-19 15:45:00 ET  → next bucket: 1771533600 + 300 = 1771533900
        now = datetime(2026, 2, 19, 15, 45, 0, tzinfo=ET)
        assert compute_bucket_start(now, 300) == 1771533900

    def test_15m_boundary(self):
        # 1771533600 / 900 = 1968370.666... → floor * 900 = 1771533600? Let's verify:
        # 1771533600 // 900 = 1968370, * 900 = 1771533000  (15:30 ET)
        # Actually: 1771533600 / 900 = 1968370.666...  floor = 1968370  * 900 = 1771533000
        # So at 15:40 ET (1771533600) the 15m bucket starts at 1771533000 (15:30 ET)
        now = datetime(2026, 2, 19, 15, 40, 0, tzinfo=ET)
        assert compute_bucket_start(now, 900) == 1771533000

    def test_15m_next_boundary(self):
        # 15:45 ET → 1771533900 // 900 = 1968371 * 900 = 1771533900  (15:45 ET)
        now = datetime(2026, 2, 19, 15, 45, 0, tzinfo=ET)
        assert compute_bucket_start(now, 900) == 1771533900

    def test_60m_boundary(self):
        # 1771533600 // 3600 = 492092 * 3600 = 1771531200  (15:00 ET = 20:00 UTC)
        now = datetime(2026, 2, 19, 15, 40, 0, tzinfo=ET)
        assert compute_bucket_start(now, 3600) == 1771531200

    def test_60m_at_hour_start(self):
        # 15:00:00 ET = 20:00:00 UTC = 1771531200
        now = datetime(2026, 2, 19, 15, 0, 0, tzinfo=ET)
        assert compute_bucket_start(now, 3600) == 1771531200

    def test_daily_bucket(self):
        # 86400-second bucket. 1771533600 // 86400 = 20504 * 86400 = 1771545600? No:
        # 20504 * 86400 = 1771545600; but 1771533600 // 86400 = 20504 (int div)
        # Wait: 20504 * 86400 = 1,771,545,600. But 1771533600 < 1771545600 → must be 20503
        # 20503 * 86400 = 1,771,459,200
        # Check: 1771533600 / 86400 = 20503.861... → floor = 20503 → * 86400 = 1771459200
        now = datetime(2026, 2, 19, 15, 40, 0, tzinfo=ET)
        assert compute_bucket_start(now, 86400) == 1771459200


class TestComputeBucketStartDST:
    """Verify DST transitions don't break bucket computation.

    Spring forward 2026: March 8, 2:00 AM ET → 3:00 AM ET.
    At 2:30 AM ET the clock doesn't exist, but if we use a time just after:
    Mar 8 2026 03:01 ET  == Mar 8 2026 07:01 UTC.
    """

    def test_spring_forward_after_transition(self):
        # 2026-03-08 03:01:00 EDT (UTC-4)
        now = datetime(2026, 3, 8, 3, 1, 0, tzinfo=ET)
        bucket = compute_bucket_start(now, 300)
        # Should be floored to 03:00 EDT == 07:00 UTC
        expected_utc = datetime(2026, 3, 8, 7, 0, 0, tzinfo=timezone.utc)
        assert bucket == int(expected_utc.timestamp())

    def test_fall_back_before_transition(self):
        # Fall back 2026: Nov 1, 2:00 AM EDT → 1:00 AM EST
        # Use 1:30 AM EDT (still in EDT, UTC-4)
        # Nov 1 2026, 01:30 EDT = 05:30 UTC
        now = datetime(2026, 11, 1, 1, 30, 0, tzinfo=ET)
        bucket = compute_bucket_start(now, 3600)
        # Floor to 01:00 → 05:00 UTC = 1793678400? Let's compute:
        utc_now = now.astimezone(timezone.utc)
        expected = (int(utc_now.timestamp()) // 3600) * 3600
        assert bucket == expected

    def test_bucket_is_always_utc_aligned(self):
        """Bucket floor should be the same whether we pass ET or UTC datetime."""
        now_et = datetime(2026, 2, 19, 15, 42, 30, tzinfo=ET)
        now_utc = now_et.astimezone(timezone.utc)
        assert compute_bucket_start(now_et, 300) == compute_bucket_start(now_utc, 300)


class TestBucketStartToUtcUnix:
    def test_known_timestamp(self):
        # 2026-02-19 15:40:00 ET
        dt = datetime(2026, 2, 19, 15, 40, 0, tzinfo=ET)
        assert bucket_start_to_utc_unix(dt) == 1771533600

    def test_utc_input(self):
        dt = datetime(2026, 2, 19, 20, 40, 0, tzinfo=timezone.utc)
        assert bucket_start_to_utc_unix(dt) == 1771533600
