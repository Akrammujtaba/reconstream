"""Debezium connector config, checked against the Postgres init script and the stream.

These files are only read by a live stack, so a typo in one shows up as a failed
connector or a slowly filling disk. Checking them here moves that to CI.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from reconstream.config import Settings
from reconstream.stream_processor import source_topics, subscribed_topics

ROOT = Path(__file__).resolve().parents[1]
CONNECTOR = json.loads((ROOT / "infra/debezium/bookings-connector.json").read_text())
INIT_SQL = (ROOT / "infra/postgres/01-init.sql").read_text()

HEARTBEAT_TABLE = "public.debezium_heartbeat"


def included_tables() -> list[str]:
    return [t.strip() for t in CONNECTOR["table.include.list"].split(",")]


def published_tables() -> list[str]:
    m = re.search(r"CREATE PUBLICATION\s+(\w+)\s+FOR TABLE\s+([^;]+);", INIT_SQL, re.I)
    assert m, "init script must create the publication"
    assert m.group(1) == CONNECTOR["publication.name"]
    return [t.strip() for t in m.group(2).split(",")]


def created_tables() -> set[str]:
    return set(re.findall(r"CREATE TABLE\s+([\w.]+)", INIT_SQL, re.I))


def heartbeat_topics() -> list[str]:
    """Topics Debezium writes heartbeat traffic to: its own heartbeat records
    (`topic.heartbeat.prefix` defaults to `__debezium-heartbeat`) and the change
    events for the heartbeat table."""
    prefix = CONNECTOR["topic.prefix"]
    hb_prefix = CONNECTOR.get("topic.heartbeat.prefix", "__debezium-heartbeat")
    return [f"{hb_prefix}.{prefix}", f"{prefix}.{HEARTBEAT_TABLE}"]


def test_heartbeat_interval_is_set():
    # Without it Debezium never runs the action query below.
    assert int(CONNECTOR["heartbeat.interval.ms"]) > 0


def test_heartbeat_action_query_writes_the_heartbeat_table():
    query = CONNECTOR["heartbeat.action.query"]
    assert re.match(rf"INSERT INTO {re.escape(HEARTBEAT_TABLE)}\b", query, re.I)
    # An upsert of one row, so the table stays one row however long it runs.
    assert "ON CONFLICT (id) DO UPDATE" in query


def test_heartbeat_table_is_created_and_seeded():
    assert HEARTBEAT_TABLE in created_tables()
    assert re.search(rf"INSERT INTO {re.escape(HEARTBEAT_TABLE)}\b", INIT_SQL, re.I)


def test_every_captured_table_exists_and_is_published():
    # publication.autocreate.mode is disabled, so Debezium won't add tables itself.
    # pgoutput sends nothing for a write to an unpublished table, so a heartbeat
    # table missing here would leave the slot (and WAL) exactly where it was.
    assert CONNECTOR["publication.autocreate.mode"] == "disabled"
    assert HEARTBEAT_TABLE in included_tables()
    assert set(included_tables()) <= created_tables()
    assert set(included_tables()) == set(published_tables())


def test_stream_reads_only_the_heartbeat_table_topic(monkeypatch):
    for var in ("BOOKINGS_TOPIC", "PAYMENTS_TOPIC", "BOOKINGS_HEARTBEAT_TOPIC"):
        monkeypatch.delenv(var, raising=False)
    settings = Settings.from_env()
    data = source_topics(settings)
    assert data == [f"{CONNECTOR['topic.prefix']}.public.bookings", "payments.raw"]
    assert not set(data) & set(heartbeat_topics()), "heartbeats are never parsed as data"
    # The heartbeat table's change topic is subscribed for the watermark; Debezium's
    # own heartbeat topic is not (its ts_ms doesn't prove the connector is caught up).
    table_topic = f"{CONNECTOR['topic.prefix']}.{HEARTBEAT_TABLE}"
    assert settings.bookings_heartbeat_topic == table_topic
    assert subscribed_topics(settings) == [*data, table_topic]


def test_heartbeat_table_watermark_can_be_turned_off(monkeypatch):
    monkeypatch.setenv("BOOKINGS_HEARTBEAT_TOPIC", "")
    settings = Settings.from_env()
    assert subscribed_topics(settings) == source_topics(settings)
