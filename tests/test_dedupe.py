"""Tests for dedupe key generation using real Polymarket payloads."""
from __future__ import annotations

from pm_collector.dedupe import canonical_json, dedupe_key, sha256_hex, system_dedupe_key
from datetime import datetime, timezone


# ── book event ───────────────────────────────────────────────

class TestBookDedupeKey:
    def test_format(self, book_snapshot):
        dk = dedupe_key(book_snapshot)
        assert dk.startswith("polymarket:book:")
        # Must include market, asset_id, and hash
        assert "0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d" in dk
        assert "7173875324758658474547951408328956289902716140758358219064853304977257381370" in dk
        assert "5507e83fc6074ead276bad90f1ea0f57cac9347f" in dk

    def test_exact_key(self, book_snapshot):
        dk = dedupe_key(book_snapshot)
        expected = (
            "polymarket:book:"
            "0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d:"
            "7173875324758658474547951408328956289902716140758358219064853304977257381370:"
            "5507e83fc6074ead276bad90f1ea0f57cac9347f"
        )
        assert dk == expected

    def test_deterministic(self, book_snapshot):
        assert dedupe_key(book_snapshot) == dedupe_key(book_snapshot)


# ── price_change event ───────────────────────────────────────

class TestPriceChangeDedupeKey:
    def test_format(self, price_change):
        dk = dedupe_key(price_change)
        assert dk.startswith("polymarket:price_change:")
        # Must contain market and timestamp
        assert "0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d" in dk
        assert "1771177150647" in dk

    def test_uses_sorted_inner_hashes(self, price_change):
        dk = dedupe_key(price_change)
        # The two inner hashes sorted: 08016a... < b14988...
        inner_hashes = sorted([
            "08016aba168ec2888c67b0b2596bbc9bacd6a576",
            "b14988e9bb9c4f040165adb543d3cf38dfa6ddc7",
        ])
        joined = ",".join(inner_hashes)
        digest = sha256_hex(joined)
        expected = f"polymarket:price_change:0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d:1771177150647:{digest}"
        assert dk == expected

    def test_deterministic(self, price_change):
        assert dedupe_key(price_change) == dedupe_key(price_change)

    def test_hash_order_independent(self, price_change):
        """Swapping price_changes order must produce the same dedupe key."""
        import copy
        swapped = copy.deepcopy(price_change)
        swapped["price_changes"] = list(reversed(swapped["price_changes"]))
        assert dedupe_key(price_change) == dedupe_key(swapped)


# ── fallback events (last_trade_price, tick_size_change) ─────

class TestFallbackDedupeKey:
    def test_last_trade_price_format(self, last_trade_price):
        dk = dedupe_key(last_trade_price)
        assert dk.startswith("polymarket:last_trade_price:")
        assert "0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d" in dk

    def test_last_trade_price_uses_canonical_hash(self, last_trade_price):
        dk = dedupe_key(last_trade_price)
        digest = sha256_hex(canonical_json(last_trade_price))
        expected = f"polymarket:last_trade_price:0x045427c15fc87ae618d7d4e92043f2c94a5d4752d1f65a51cf8ca47d4f99fe8d:{digest}"
        assert dk == expected

    def test_tick_size_change_format(self, tick_size_change):
        dk = dedupe_key(tick_size_change)
        assert dk.startswith("polymarket:tick_size_change:")

    def test_tick_size_change_deterministic(self, tick_size_change):
        assert dedupe_key(tick_size_change) == dedupe_key(tick_size_change)


# ── system events ────────────────────────────────────────────

class TestSystemDedupeKey:
    def test_format(self):
        ts = datetime(2026, 2, 15, 18, 49, 0, tzinfo=timezone.utc)
        dk = system_dedupe_key("connect", "abc-123", ts)
        assert dk == "polymarket:system:connect:abc-123:20260215T184900"

    def test_truncates_to_second(self):
        ts1 = datetime(2026, 2, 15, 18, 49, 0, 100000, tzinfo=timezone.utc)
        ts2 = datetime(2026, 2, 15, 18, 49, 0, 999999, tzinfo=timezone.utc)
        assert system_dedupe_key("connect", "s1", ts1) == system_dedupe_key("connect", "s1", ts2)

    def test_different_seconds_differ(self):
        ts1 = datetime(2026, 2, 15, 18, 49, 0, tzinfo=timezone.utc)
        ts2 = datetime(2026, 2, 15, 18, 49, 1, tzinfo=timezone.utc)
        assert system_dedupe_key("connect", "s1", ts1) != system_dedupe_key("connect", "s1", ts2)


# ── canonical_json ───────────────────────────────────────────

class TestCanonicalJson:
    def test_sorted_keys(self):
        result = canonical_json({"b": 2, "a": 1})
        assert result == '{"a":1,"b":2}'

    def test_no_spaces(self):
        result = canonical_json({"key": "value"})
        assert " " not in result

    def test_deterministic(self, book_snapshot):
        assert canonical_json(book_snapshot) == canonical_json(book_snapshot)


# ── sha256_hex direct tests ──────────────────────────────────

class TestSha256Hex:
    def test_known_digest(self):
        # SHA-256 of empty string
        assert sha256_hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

    def test_known_input(self):
        result = sha256_hex("hello")
        assert result == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"

    def test_deterministic(self):
        assert sha256_hex("test") == sha256_hex("test")


# ── dedupe_key edge cases ────────────────────────────────────

class TestDedupeKeyEdgeCases:
    def test_book_without_hash_falls_to_fallback(self):
        """A 'book' event without 'hash' key should use the fallback path."""
        msg = {"event_type": "book", "market": "m1", "asset_id": "a1"}
        dk = dedupe_key(msg)
        # Should NOT start with polymarket:book: (that requires hash)
        # Wait — actually the code checks `event_type == "book" and "hash" in msg`
        # Without hash, it falls through to fallback
        assert dk.startswith("polymarket:book:m1:")
        # But it should use sha256(canonical_json) — so check it matches fallback
        digest = sha256_hex(canonical_json(msg))
        assert dk == f"polymarket:book:m1:{digest}"

    def test_price_change_without_price_changes_key(self):
        """price_change event without 'price_changes' list → fallback."""
        msg = {"event_type": "price_change", "market": "m2"}
        dk = dedupe_key(msg)
        digest = sha256_hex(canonical_json(msg))
        assert dk == f"polymarket:price_change:m2:{digest}"

    def test_no_event_type_uses_unknown(self):
        """Missing event_type should default to 'unknown'."""
        msg = {"market": "m3", "data": 42}
        dk = dedupe_key(msg)
        assert dk.startswith("polymarket:unknown:m3:")

    def test_no_market_uses_empty_string(self):
        """Missing market should default to ''."""
        msg = {"event_type": "tick", "data": 1}
        dk = dedupe_key(msg)
        assert "polymarket:tick::" in dk

    def test_price_changes_with_missing_hash_entries(self):
        """Inner price_changes entries without 'hash' should be skipped."""
        msg = {
            "event_type": "price_change",
            "market": "m4",
            "timestamp": "999",
            "price_changes": [
                {"hash": "abc123"},
                {"no_hash": True},
                {"hash": "def456"},
            ],
        }
        dk = dedupe_key(msg)
        # Only abc123 and def456 are used, sorted
        inner = sorted(["abc123", "def456"])
        digest = sha256_hex(",".join(inner))
        assert dk == f"polymarket:price_change:m4:999:{digest}"

    def test_price_changes_all_missing_hash(self):
        """If all inner entries lack 'hash', digest is sha256 of empty string."""
        msg = {
            "event_type": "price_change",
            "market": "m5",
            "timestamp": "111",
            "price_changes": [{"no_hash": True}],
        }
        dk = dedupe_key(msg)
        digest = sha256_hex("")  # joined empty list
        assert dk == f"polymarket:price_change:m5:111:{digest}"


# ── empty array handling ─────────────────────────────────────

class TestEmptyArray:
    def test_empty_array_is_list(self, empty_array):
        assert isinstance(empty_array, list)
        assert len(empty_array) == 0
