"""Shared fixtures for pm_collector tests."""
from __future__ import annotations

import pytest


@pytest.fixture()
def book_snapshot() -> dict:
    return {
        "event_type": "book",
        "market": "0xabc",
        "asset_id": "tok1",
        "hash": "h1",
        "timestamp": "1700000000000",
        "bids": [],
        "asks": [],
    }


@pytest.fixture()
def price_change() -> dict:
    return {
        "event_type": "price_change",
        "market": "0xabc",
        "timestamp": "1700000000001",
        "price_changes": [
            {"hash": "pc1", "price": "0.50"},
            {"hash": "pc2", "price": "0.60"},
        ],
    }


@pytest.fixture()
def tick_size_change() -> dict:
    return {
        "event_type": "tick_size_change",
        "market": "0xabc",
        "timestamp": "1700000000002",
        "tick_size": "0.01",
    }


@pytest.fixture()
def last_trade_price() -> dict:
    return {
        "event_type": "last_trade_price",
        "market": "0xabc",
        "asset_id": "tok1",
        "timestamp": "1700000000003",
        "last_trade_price": "0.55",
    }
