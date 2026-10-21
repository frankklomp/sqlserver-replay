import time
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from typing import Iterable, List, Tuple

from .model import WorkloadEvent


_BEGIN_TRANSACTION = re.compile(r"^\s*(?:begin|begin\s+transaction)\b", re.IGNORECASE)
_COMMIT_TRANSACTION = re.compile(r"^\s*commit(?:\s+transaction)?\b", re.IGNORECASE)
_ROLLBACK_TRANSACTION = re.compile(r"^\s*rollback(?:\s+transaction)?\b", re.IGNORECASE)


def _transaction_action(sql_text: str) -> str:
    if _BEGIN_TRANSACTION.match(sql_text):
        return "begin"
    if _COMMIT_TRANSACTION.match(sql_text):
        return "commit"
    if _ROLLBACK_TRANSACTION.match(sql_text):
        return "rollback"
    return "statement"


def concurrency_stats(events: Iterable[WorkloadEvent]) -> dict:
    intervals = []
    for event in events:
        if not event.replayable:
            continue
        if event.start_timestamp_utc is None:
            raise ValueError(
                f"Event {event.event_id} has no matching starting event; "
                "re-capture with starting XE events before analysis"
            )
        session_id = str(event.fields.get("session_id") or event.event_id)
        intervals.append((event.start_time, event.timestamp_utc, session_id))
    points = []
    for start, end, session_id in intervals:
        points.append((start, 1, session_id))
        points.append((end, -1, session_id))
    points.sort(key=lambda point: (point[0], point[1]))
    active = set()
    peak = 0
    peak_at = None
    for timestamp, change, session_id in points:
        if change > 0:
            active.add(session_id)
            if len(active) > peak:
                peak = len(active)
                peak_at = timestamp
        else:
            active.discard(session_id)
    first_start = min(interval[0] for interval in intervals)
    return {
        "replayable_events": len(intervals),
        "captured_sessions": len({item[2] for item in intervals}),
        "restore_before_utc": first_start,
        "peak_concurrent_sessions": peak,
        "peak_at_utc": peak_at,
        "recommended_workers": max(1, peak),
    }


def replay_events(
    events: Iterable[WorkloadEvent],
    connection_string: str,
    speed: float = 1.0,
    workers: int = 16,
) -> Tuple[int, List[str]]:
    if speed <= 0:
        raise ValueError("speed must be greater than zero")
    if workers <= 0:
        raise ValueError("workers must be greater than zero")
    from .capture import connect
    replayable = [event for event in events if event.replayable]
    if not replayable:
        return 0, []
    incomplete = [event.event_id for event in replayable if event.start_timestamp_utc is None]
    if incomplete:
        raise ValueError(
            f"{len(incomplete)} replayable events have no matching starting event; "
            "re-capture with starting XE events before replay"
        )

    def session_key(event: WorkloadEvent) -> str:
        return str(event.fields.get("session_id") or event.event_id)

    def start_time(event: WorkloadEvent):
        return event.start_time

    sessions = {}
    for event in replayable:
        sessions.setdefault(session_key(event), []).append(event)
    for session_events in sessions.values():
        session_events.sort(key=lambda event: (start_time(event), event.timestamp_utc, event.event_id))

    origin = min(start_time(event) for event in replayable)
    wall_start = time.monotonic()

    def replay_session(session_events):
        connection = connect(
            connection_string,
            application_name="sql-replay-replay",
            autocommit=False,
        )
        count = 0
        session_errors: List[str] = []
        transaction_open = False
        try:
            for event in session_events:
                target_delay = (start_time(event) - origin).total_seconds() / speed
                remaining = target_delay - (time.monotonic() - wall_start)
                if remaining > 0:
                    time.sleep(remaining)
                try:
                    connection.execute(event.sql_text)
                    action = _transaction_action(event.sql_text)
                    if action == "begin":
                        transaction_open = True
                    elif action in {"commit", "rollback"}:
                        connection.commit()
                        transaction_open = False
                    elif not transaction_open:
                        connection.commit()
                    count += 1
                except Exception as exc:
                    session_errors.append(f"{event.event_id}: {exc}")
                    connection.rollback()
                    transaction_open = False
        finally:
            if transaction_open:
                connection.rollback()
            connection.close()
        return count, session_errors

    replayed = 0
    errors: List[str] = []
    with ThreadPoolExecutor(max_workers=min(workers, len(sessions))) as executor:
        futures = [executor.submit(replay_session, session_events) for session_events in sessions.values()]
        for future in as_completed(futures):
            count, session_errors = future.result()
            replayed += count
            errors.extend(session_errors)
    return replayed, errors
