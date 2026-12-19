import sqlite3
from datetime import timezone

import pytest

from sql_replay.model import WorkloadEvent
from sql_replay.storage import EventStore
from sql_replay.xe import create_session_sql, parse_event_xml, quote_identifier


EVENT_XML = """<event name="sql_batch_completed" timestamp="2026-10-20T21:00:00.0000000Z">
  <data name="statement"><value>SELECT 1</value></data>
  <action name="database_name"><value>app</value></action>
</event>"""


def test_parse_xe_event():
    event = parse_event_xml(EVENT_XML, "capture_0.xel", 12)
    assert event.event_name == "sql_batch_completed"
    assert event.sql_text == "SELECT 1"
    assert event.fields["statement"] == "SELECT 1"
    assert event.timestamp_utc.tzinfo == timezone.utc
    assert event.replayable


def test_store_is_idempotent(tmp_path):
    store = EventStore(str(tmp_path / "events.sqlite"))
    event = parse_event_xml(EVENT_XML, "capture_0.xel", 12)
    assert store.add(event)
    assert not store.add(event)
    assert list(store.events()) == [event]
    assert store.connection.execute("SELECT sql_text FROM events").fetchone()[0] == "SELECT 1"
    store.close()


def test_non_replayable_events_are_retained():
    event = parse_event_xml('<event name="error_reported" timestamp="2026-10-20T21:00:00Z"/>')
    assert not event.replayable
    assert event.sql_text is None


def test_precise_start_requires_start_event():
    event = parse_event_xml(EVENT_XML)
    with pytest.raises(ValueError, match="starting event"):
        event.start_time


def test_identifier_validation():
    assert quote_identifier("sql_replay") == "[sql_replay]"
    with pytest.raises(ValueError):
        quote_identifier("bad; DROP EVENT SESSION x")


def test_session_sql_contains_expected_events():
    sql = create_session_sql("sql_replay", "/var/opt/mssql/log/sql_replay")
    assert "sql_batch_completed" in sql
    assert "rpc_completed" in sql
    assert "event_file" in sql
    assert "[sqlserver].[client_app_name] <> N'sql-replay'" in sql


def test_replay_only_events_match_full_events_for_replay(tmp_path):
    from datetime import datetime, timezone
    store = EventStore(str(tmp_path / "events.sqlite"))
    t0 = datetime(2026, 11, 26, 8, 10, 33, tzinfo=timezone.utc)
    store.add(WorkloadEvent("s1", "rpc_starting", t0, None, None,
                            {"session_id": 51, "statement": "SELECT 1"}, "<xml/>"))
    store.add(WorkloadEvent("c1", "rpc_completed", t0.replace(second=34), None, None,
                            {"session_id": 51, "statement": "SELECT 1", "duration": 5}, "<xml>big</xml>"))
    store.add(WorkloadEvent("s2", "sql_batch_starting", t0, None, None,
                            {"session_id": 52, "batch_text": "SELECT 2"}, "<xml/>"))
    store.add(WorkloadEvent("c2", "sql_batch_completed", t0.replace(second=35), None, None,
                            {"session_id": 52, "batch_text": "SELECT 2"}, "<xml/>"))
    full = [e for e in store.events() if e.replayable]
    light = [e for e in store.events(replay_only=True) if e.replayable]
    assert [(e.event_id, e.event_name, e.timestamp_utc, e.start_time, e.fields.get("session_id"), e.sql_text)
            for e in light] == \
           [(e.event_id, e.event_name, e.timestamp_utc, e.start_time, e.fields.get("session_id"), e.sql_text)
            for e in full]
    assert all(e.raw_xml == "" for e in light)
