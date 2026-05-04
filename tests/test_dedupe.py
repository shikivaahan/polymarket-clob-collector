"""Tests for pm_collector.dedupe — happy paths + failure paths."""
from __future__ import annotations

import hashlib
import json

import pytest

from pm_collector.dedupe import canonical_json, sha256_hex, dedupe_key, system_dedupe_key
from datetime import datetime, timezone


# ── canonical_json ───────────────────────────────────────────

class TestCanonicalJson:
    def test_sorted_keys(self):
        assert canonical_json({"b": 2, "a": 1}) == '{"a":1,"b":2}'

    def test_no_whitespace(self):
        result = canonical_json({"key": "value"})
        assert " " not in result

    def test_nested_sorted(self):
        obj = {"z": {"b": 2, "a": 1}, "a": 0}
        result = canonical_json(obj)
        parsed = json.loads(result)
        assert list(parsed.keys()) == ["a", "z"]

    def test_non_serialisable_raises_type_error(self):
        """datetime objects aren't JSON-serialisable → TypeError propagates."""
        with pytest.raises(TypeError):
            canonical_json({"ts": datetime.now()})

    def test_bytes_not_serialisable(self):
        with pytest.raises(TypeError):
            canonical_json({"data": b"raw bytes"})


# ── sha256_hex ───────────────────────────────────────────────

class TestSha256Hex:
    def test_known_hash(self):
        expected = hashlib.sha256(b"hello").hexdigest()
        assert sha256_hex("hello") == expected

    def test_empty_string(self):
        expected = hashlib.sha256(b"").hexdigest()
        assert sha256_hex("") == expected

    def test_unicode(self):
        expected = hashlib.sha256("café".encode("utf-8")).hexdigest()
        assert sha256_hex("café") == expected


# ── dedupe_key – book events ────────────────────────────────

class TestDedupeKeyBook:
    def test_book_with_hash(self, book_snapshot):
        key = dedupe_key(book_snapshot)
        assert key == "polymarket:book:0xabc:tok1:h1"

    def test_book_without_hash_falls_to_fallback(self):
        msg = {"event_type": "book", "market": "0xm", "asset_id": "a1"}
        key = dedupe_key(msg)
        assert key.startswith("polymarket:book:0xm:")
        # Falls through to generic hash-of-payload
        assert len(key.split(":")) == 4  # polymarket:book:market:sha256

    def test_book_empty_hash(self):
        """Hash key present but empty string → uses book path (hash is in msg)."""
        msg = {"event_type": "book", "market": "m", "asset_id": "a", "hash": ""}
        key = dedupe_key(msg)
        assert key == "polymarket:book:m:a:"


# ── dedupe_key – price_change events ─────────────────────────

class TestDedupeKeyPriceChange:
    def test_price_change_sorted_hashes(self, price_change):
        key = dedupe_key(price_change)
        # Inner hashes sorted: pc1 < pc2
        joined = ",".join(sorted(["pc1", "pc2"]))
        digest = sha256_hex(joined)
        assert key == f"polymarket:price_change:0xabc:1700000000001:{digest}"

    def test_price_change_without_price_changes_key(self):
        msg = {"event_type": "price_change", "market": "m", "timestamp": "123"}
        key = dedupe_key(msg)
        # Falls to generic fallback
        assert key.startswith("polymarket:price_change:m:")
        assert "sha256" not in key  # just the hex digest

    def test_price_changes_with_missing_hash_entries(self):
        msg = {
            "event_type": "price_change",
            "market": "m",
            "timestamp": "1",
            "price_changes": [
                {"hash": "h1", "price": "0.5"},
                {"price": "0.6"},  # no hash
                {"hash": "h3"},
            ],
        }
        key = dedupe_key(msg)
        joined = ",".join(sorted(["h1", "h3"]))
        digest = sha256_hex(joined)
        assert key == f"polymarket:price_change:m:1:{digest}"

    def test_price_changes_all_missing_hash(self):
        msg = {
            "event_type": "price_change",
            "market": "m",
            "timestamp": "1",
            "price_changes": [{"price": "0.5"}, {"price": "0.6"}],
        }
        key = dedupe_key(msg)
        digest = sha256_hex("")  # empty joined string
        assert key == f"polymarket:price_change:m:1:{digest}"

    def test_price_changes_non_dict_entry(self):
        """Non-dict entry in price_changes → 'hash' in pc check raises TypeError."""
        msg = {
            "event_type": "price_change",
            "market": "m",
            "timestamp": "1",
            "price_changes": ["not-a-dict", 42],
        }
        # "hash" in "not-a-dict" returns True (substring check), but
        # pc["hash"] will raise TypeError for int. Let's see actual behavior:
        # For string: "hash" in "not-a-dict" → True, then pc["hash"] would
        # try string subscription → TypeError
        with pytest.raises(TypeError):
            dedupe_key(msg)


# ── dedupe_key – fallback / other ────────────────────────────

class TestDedupeKeyFallback:
    def test_tick_size_change_uses_fallback(self, tick_size_change):
        key = dedupe_key(tick_size_change)
        digest = sha256_hex(canonical_json(tick_size_change))
        assert key == f"polymarket:tick_size_change:0xabc:{digest}"

    def test_last_trade_price_uses_fallback(self, last_trade_price):
        key = dedupe_key(last_trade_price)
        digest = sha256_hex(canonical_json(last_trade_price))
        assert key == f"polymarket:last_trade_price:0xabc:{digest}"

    def test_no_event_type_uses_unknown(self):
        msg = {"market": "m", "data": "something"}
        key = dedupe_key(msg)
        assert key.startswith("polymarket:unknown:m:")

    def test_no_market_uses_empty_string(self):
        msg = {"event_type": "custom", "data": 1}
        key = dedupe_key(msg)
        assert key.startswith("polymarket:custom::")

    def test_empty_dict(self):
        key = dedupe_key({})
        assert key.startswith("polymarket:unknown::")

    def test_non_dict_msg_raises_attribute_error(self):
        """dedupe_key expects a dict; passing non-dict raises AttributeError on .get()."""
        with pytest.raises(AttributeError):
            dedupe_key("not a dict")  # type: ignore[arg-type]

        with pytest.raises(AttributeError):
            dedupe_key(None)  # type: ignore[arg-type]


# ── system_dedupe_key ────────────────────────────────────────

class TestSystemDedupeKey:
    def test_format(self):
        ts = datetime(2024, 1, 15, 10, 30, 45, tzinfo=timezone.utc)
        key = system_dedupe_key("connect", "sid-123", ts)
        assert key == "polymarket:system:connect:sid-123:20240115T103045"

    def test_truncation_strips_microseconds(self):
        ts1 = datetime(2024, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)
        ts2 = datetime(2024, 1, 1, 0, 0, 0, 999999, tzinfo=timezone.utc)
        assert system_dedupe_key("x", "s", ts1) == system_dedupe_key("x", "s", ts2)

    def test_different_seconds_different_keys(self):
        ts1 = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        ts2 = datetime(2024, 1, 1, 0, 0, 1, tzinfo=timezone.utc)
        assert system_dedupe_key("x", "s", ts1) != system_dedupe_key("x", "s", ts2)
