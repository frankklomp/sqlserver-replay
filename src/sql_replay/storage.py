import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Iterable, Iterator

from .model import WorkloadEvent


SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    event_name TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    file_name TEXT,
    file_offset INTEGER,
    sql_text TEXT,
    start_timestamp_utc TEXT,
    fields_json TEXT NOT NULL,
    raw_xml TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_events_timestamp ON events(timestamp_utc);
"""


class EventStore:
    def __init__(self, path: str):
        Path(path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path)
        self.connection.executescript(SCHEMA)
        columns = {row[1] for row in self.connection.execute("PRAGMA table_info(events)")}
        if "sql_text" not in columns:
            self.connection.execute("ALTER TABLE events ADD COLUMN sql_text TEXT")
            rows = self.connection.execute(
                "SELECT event_id, event_name, fields_json FROM events WHERE sql_text IS NULL"
            ).fetchall()
            for event_id, event_name, fields_json in rows:
                fields = json.loads(fields_json)
                sql_text = WorkloadEvent(
                    event_id, event_name, datetime.now(), None, None, fields, ""
                ).sql_text
                self.connection.execute(
                    "UPDATE events SET sql_text = ? WHERE event_id = ?", (sql_text, event_id)
                )
        if "start_timestamp_utc" not in columns:
            self.connection.execute("ALTER TABLE events ADD COLUMN start_timestamp_utc TEXT")
        self.connection.commit()

    def add(self, event: WorkloadEvent) -> bool:
        cursor = self.connection.execute(
            """INSERT OR IGNORE INTO events
               (event_id, event_name, timestamp_utc, file_name, file_offset, sql_text, start_timestamp_utc, fields_json, raw_xml)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (event.event_id, event.event_name, event.timestamp_utc.isoformat(),
             event.file_name, event.file_offset, event.sql_text,
             event.start_timestamp_utc.isoformat() if event.start_timestamp_utc else None,
             json.dumps(event.fields), event.raw_xml),
        )
        self.connection.commit()
        return cursor.rowcount == 1

    def add_many(self, events: Iterable[WorkloadEvent]) -> int:
        inserted = sum(self.add(event) for event in events)
        return inserted

    def events(self, replay_only: bool = False) -> Iterator[WorkloadEvent]:
        """Yield events in time order, matching each completed event to its start.

        With ``replay_only`` the raw XML and the full field set are not loaded: each
        event carries only ``session_id`` and its SQL text, which is all that replay
        and analysis use. A large capture then fits in a fraction of the memory.
        Rows are streamed from SQLite in both modes.
        """
        order = (
            "ORDER BY timestamp_utc, "
            "CASE WHEN event_name IN ('sql_batch_starting', 'rpc_starting') THEN 0 ELSE 1 END, "
            "event_id"
        )
        if replay_only:
            rows = self.connection.execute(
                "SELECT event_id, event_name, timestamp_utc, file_name, file_offset, sql_text, "
                "start_timestamp_utc, json_extract(fields_json, '$.session_id') "
                f"FROM events {order}"
            )
            events = (
                WorkloadEvent(
                    row[0], row[1], datetime.fromisoformat(row[2]), row[3], row[4],
                    _replay_fields(row[7], row[5]), "",
                    datetime.fromisoformat(row[6]) if row[6] else None,
                )
                for row in rows
            )
        else:
            rows = self.connection.execute(
                "SELECT event_id, event_name, timestamp_utc, file_name, file_offset, sql_text, "
                f"start_timestamp_utc, fields_json, raw_xml FROM events {order}"
            )
            events = (
                WorkloadEvent(
                    row[0], row[1], datetime.fromisoformat(row[2]), row[3], row[4],
                    json.loads(row[7]), row[8],
                    datetime.fromisoformat(row[6]) if row[6] else None,
                )
                for row in rows
            )
        pending = {}
        start_names = {
            "sql_batch_starting": "sql_batch_completed",
            "rpc_starting": "rpc_completed",
        }
        for event in events:
            if event.event_name in start_names:
                key = (event.fields.get("session_id"), start_names[event.event_name])
                pending.setdefault(key, []).append(event.timestamp_utc)
            elif event.event_name in {"sql_batch_completed", "rpc_completed"}:
                key = (event.fields.get("session_id"), event.event_name)
                starts = pending.get(key, [])
                if starts and event.start_timestamp_utc is None:
                    event = WorkloadEvent(
                        event.event_id, event.event_name, event.timestamp_utc,
                        event.file_name, event.file_offset, event.fields, event.raw_xml,
                        starts.pop(0),
                    )
            yield event

    def close(self) -> None:
        self.connection.close()


def _replay_fields(session_id, sql_text):
    """The fields replay needs. ``sql_text`` is the stored WorkloadEvent.sql_text, so
    storing it under "statement" makes the property return the same text for every
    event type."""
    fields = {}
    if session_id is not None:
        fields["session_id"] = session_id
    if sql_text is not None:
        fields["statement"] = sql_text
    return fields
