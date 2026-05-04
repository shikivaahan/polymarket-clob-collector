"""Tests that schema.sql contains the expected DDL statements.

These are *content* assertions — they verify the SQL text, not a live DB.
"""
from __future__ import annotations

import importlib.resources

import pytest


@pytest.fixture(scope="module")
def schema_sql() -> str:
    """Read the bundled schema.sql file once for the whole module."""
    return (
        importlib.resources.files("pm_collector")
        .joinpath("schema.sql")
        .read_text(encoding="utf-8")
    )


# ── raw_ws_event table ─────────────────────────────────────


class TestRawWsEventTable:
    def test_create_table_present(self, schema_sql: str):
        assert "CREATE TABLE IF NOT EXISTS raw_ws_event" in schema_sql

    def test_dedupe_key_not_null(self, schema_sql: str):
        assert "dedupe_key" in schema_sql
        # Either inline NOT NULL or as part of column definition
        assert "dedupe_key   TEXT NOT NULL" in schema_sql or \
               "dedupe_key TEXT NOT NULL" in schema_sql

    def test_payload_jsonb_not_null(self, schema_sql: str):
        assert "payload      JSONB NOT NULL" in schema_sql or \
               "payload JSONB NOT NULL" in schema_sql

    def test_unique_dedupe_key_index(self, schema_sql: str):
        assert "uq_raw_ws_event_dedupe_key" in schema_sql
        assert "UNIQUE INDEX" in schema_sql.upper() or \
               "UNIQUE" in schema_sql.upper()

    def test_inserted_at_column(self, schema_sql: str):
        """inserted_at timestamptz default now() must exist (added via ALTER)."""
        assert "inserted_at" in schema_sql


class TestRawWsEventIndexes:
    """Verify the required query indexes exist in schema.sql."""

    def test_index_ts_venue_ms(self, schema_sql: str):
        assert "ix_raw_ws_event_ts_venue_ms" in schema_sql

    def test_index_asset_id_ts_venue_ms(self, schema_sql: str):
        assert "ix_raw_ws_event_asset_ts_venue" in schema_sql

    def test_index_market_ts_venue_ms(self, schema_sql: str):
        assert "ix_raw_ws_event_market_ts_venue" in schema_sql

    def test_index_event_type_ts_venue_ms(self, schema_sql: str):
        assert "ix_raw_ws_event_evtype_ts_venue" in schema_sql


# ── rotator_state table ────────────────────────────────────


class TestRotatorStateTable:
    def test_create_table_present(self, schema_sql: str):
        assert "CREATE TABLE IF NOT EXISTS rotator_state" in schema_sql

    def test_series_prefix_pk(self, schema_sql: str):
        assert "series_prefix" in schema_sql
        assert "PRIMARY KEY" in schema_sql


# ── rotator_targets table ──────────────────────────────────


class TestRotatorTargetsTable:
    def test_create_table_present(self, schema_sql: str):
        assert "CREATE TABLE IF NOT EXISTS rotator_targets" in schema_sql

    def test_composite_pk(self, schema_sql: str):
        """PK should be (series_prefix, bucket_ts)."""
        assert "PRIMARY KEY (series_prefix, bucket_ts)" in schema_sql or \
               "PRIMARY KEY(series_prefix, bucket_ts)" in schema_sql

    def test_has_slug_column(self, schema_sql: str):
        # Must contain 'slug' column in the table section
        lines = schema_sql.split("\n")
        in_targets = False
        found_slug = False
        for line in lines:
            if "rotator_targets" in line and "CREATE" in line:
                in_targets = True
            if in_targets and "slug" in line.lower() and "TEXT" in line:
                found_slug = True
            if in_targets and ");" in line:
                break
        assert found_slug, "rotator_targets should have a slug TEXT column"

    def test_has_asset_ids_jsonb(self, schema_sql: str):
        lines = schema_sql.split("\n")
        in_targets = False
        found = False
        for line in lines:
            if "rotator_targets" in line and "CREATE" in line:
                in_targets = True
            if in_targets and "asset_ids" in line and "JSONB" in line:
                found = True
            if in_targets and ");" in line:
                break
        assert found, "rotator_targets should have an asset_ids JSONB column"
