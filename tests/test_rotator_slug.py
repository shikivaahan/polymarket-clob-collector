"""Tests for slug generation — pure functions, no I/O."""
from __future__ import annotations

import pytest

from pm_collector.rotator import slug_for_bucket


class TestSlugForBucket:
    def test_5m_timestamped(self):
        assert slug_for_bucket("btc-updown-5m", 1771533600) == "btc-updown-5m-1771533600"

    def test_15m_timestamped(self):
        assert slug_for_bucket("btc-updown-15m", 1771533900) == "btc-updown-15m-1771533900"

    def test_60m_timestamped(self):
        assert slug_for_bucket("btc-updown-60m", 1771531200) == "btc-updown-60m-1771531200"

    def test_different_timestamp(self):
        assert slug_for_bucket("btc-updown-5m", 9999999999) == "btc-updown-5m-9999999999"

    def test_zero_timestamp(self):
        assert slug_for_bucket("btc-updown-5m", 0) == "btc-updown-5m-0"


class TestSlugForBucketFixedPrefix:
    """For daily/1D markets that don't use timestamp suffix."""

    def test_fixed_slug_returns_prefix(self):
        assert (
            slug_for_bucket("bitcoin-up-or-down-on-february-19", 0, timestamp_suffix=False)
            == "bitcoin-up-or-down-on-february-19"
        )

    def test_fixed_slug_ignores_bucket_ts(self):
        assert (
            slug_for_bucket("bitcoin-up-or-down-on-february-19", 1771533600, timestamp_suffix=False)
            == "bitcoin-up-or-down-on-february-19"
        )

    def test_timestamp_suffix_default_is_true(self):
        """Default should be timestamp_suffix=True."""
        result = slug_for_bucket("btc-updown-5m", 1771533600)
        assert result == "btc-updown-5m-1771533600"
