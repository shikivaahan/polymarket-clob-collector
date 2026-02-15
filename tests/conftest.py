"""Shared test fixtures. Loads JSON payloads from tests/fixtures/."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def _load(name: str) -> dict | list:
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


@pytest.fixture
def book_snapshot() -> dict:
    return _load("book_snapshot.json")


@pytest.fixture
def price_change() -> dict:
    return _load("price_change.json")


@pytest.fixture
def last_trade_price() -> dict:
    return _load("last_trade_price.json")


@pytest.fixture
def tick_size_change() -> dict:
    return _load("tick_size_change.json")


@pytest.fixture
def empty_array() -> list:
    return _load("empty_array.json")
