import csv
import time
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Iterable, List, Optional, Sequence, Tuple

from .model import WorkloadEvent


@dataclass(frozen=True)
class ReplayResult:
    """Timing of one replayed statement.

    ``scheduled_s`` is the captured start offset from the first replayable event,
    divided by the replay speed. ``start_lag_s`` is how much later than scheduled the
    statement was sent. ``duration_s`` covers execute, draining all result sets and
    the commit that follows an autocommitted statement. ``captured_duration_s`` is
    the duration recorded by the capture on the source server.
    """

    event_id: str
    session_id: str
    event_name: str
    scheduled_s: float
    start_lag_s: float
    duration_s: float
    captured_duration_s: float
    rows: int
    ok: bool
    error: str = ""


RESULT_FIELDS = (
    "event_id", "session_id", "event_name", "scheduled_s", "start_lag_s",
    "duration_s", "captured_duration_s", "rows", "ok", "error",
)


def write_results_csv(path: str, results: Sequence[ReplayResult]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(RESULT_FIELDS)
        for result in sorted(results, key=lambda item: (item.scheduled_s, item.event_id)):
            writer.writerow([
                result.event_id, result.session_id, result.event_name,
                f"{result.scheduled_s:.6f}", f"{result.start_lag_s:.6f}",
                f"{result.duration_s:.6f}", f"{result.captured_duration_s:.6f}",
                result.rows, int(result.ok), result.error,
            ])


def _percentile(sorted_values: Sequence[float], fraction: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(len(sorted_values) - 1, max(0, int(round(fraction * (len(sorted_values) - 1)))))
    return sorted_values[index]


def summarize(results: Sequence[ReplayResult], wall_s: float) -> dict:
    """Aggregate replay timings into a flat, printable dictionary (milliseconds)."""
    summary = {
        "wall_s": round(wall_s, 3),
        "statements": len(results),
        "succeeded": sum(1 for result in results if result.ok),
        "failed": sum(1 for result in results if not result.ok),
    }
    series = {
        "duration": sorted(result.duration_s for result in results),
        "captured_duration": sorted(result.captured_duration_s for result in results),
        "start_lag": sorted(result.start_lag_s for result in results),
    }
    for name, values in series.items():
        summary[f"{name}_sum_s"] = round(sum(values), 3)
        for label, fraction in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1.0)):
            summary[f"{name}_{label}_ms"] = round(_percentile(values, fraction) * 1000, 3)
    ok_durations = sorted(result.duration_s for result in results if result.ok)
    for label, fraction in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99)):
        summary[f"ok_duration_{label}_ms"] = round(_percentile(ok_durations, fraction) * 1000, 3)
    return summary


def _drain(cursor) -> int:
    rows = 0
    while True:
        if cursor.description is not None:
            rows += len(cursor.fetchall())
        if not cursor.nextset():
            return rows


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


@dataclass(frozen=True)
class _Item:
    """The part of an event that replay needs; small enough to send to worker processes."""

    event_id: str
    session_id: str
    event_name: str
    sql_text: str
    offset_s: float
    captured_duration_s: float


# Session groups per worker process. Set before forking so children inherit them
# instead of receiving them pickled.
_FORK_GROUPS: List[List[List[_Item]]] = []


TRANSACTION_MODES = ("per-statement", "captured")


def _replay_session(items: List[_Item], connection_string: str, speed: float,
                    start_epoch: float, collect: bool, transactions: str = "per-statement"):
    """Replay one session's statements in order, on one connection.

    ``transactions="per-statement"`` (the default) commits after every statement that
    is outside an explicit BEGIN/COMMIT, which costs an extra round trip per statement.
    ``transactions="captured"`` runs the connection in autocommit and sends no commits
    of its own: transactions are opened and closed only by the captured statements,
    such as a JDBC driver's ``set implicit_transactions on`` and
    ``IF @@TRANCOUNT > 0 COMMIT TRAN``. Statements of clients whose transaction
    control is not captured (TDS transaction requests) then autocommit.
    """
    from . import capture

    if transactions == "captured":
        return _replay_session_captured(items, connection_string, speed, start_epoch, collect)
    connection = capture.connect(connection_string, application_name="sql-replay-replay", autocommit=False)
    count = 0
    session_errors: List[str] = []
    session_results: List[ReplayResult] = []
    transaction_open = False
    try:
        for item in items:
            target_delay = item.offset_s / speed
            remaining = start_epoch + target_delay - time.time()
            if remaining > 0:
                time.sleep(remaining)
            sent_wall = time.time()
            sent = time.perf_counter()
            rows = 0
            error = ""
            try:
                rows = _drain(connection.execute(item.sql_text))
                action = _transaction_action(item.sql_text)
                if action == "begin":
                    transaction_open = True
                elif action in {"commit", "rollback"}:
                    connection.commit()
                    transaction_open = False
                elif not transaction_open:
                    connection.commit()
                count += 1
            except Exception as exc:
                error = str(exc)
                session_errors.append(f"{item.event_id}: {exc}")
                connection.rollback()
                transaction_open = False
            finished = time.perf_counter()
            if collect:
                session_results.append(ReplayResult(
                    event_id=item.event_id,
                    session_id=item.session_id,
                    event_name=item.event_name,
                    scheduled_s=target_delay,
                    start_lag_s=(sent_wall - start_epoch) - target_delay,
                    duration_s=finished - sent,
                    captured_duration_s=item.captured_duration_s,
                    rows=rows,
                    ok=not error,
                    error=error,
                ))
    finally:
        if transaction_open:
            connection.rollback()
        connection.close()
    return count, session_errors, session_results


def _replay_session_captured(items: List[_Item], connection_string: str, speed: float,
                             start_epoch: float, collect: bool):
    from . import capture

    connection = capture.connect(connection_string, application_name="sql-replay-replay", autocommit=True)
    count = 0
    session_errors: List[str] = []
    session_results: List[ReplayResult] = []
    try:
        for item in items:
            target_delay = item.offset_s / speed
            remaining = start_epoch + target_delay - time.time()
            if remaining > 0:
                time.sleep(remaining)
            sent_wall = time.time()
            sent = time.perf_counter()
            rows = 0
            error = ""
            try:
                rows = _drain(connection.execute(item.sql_text))
                count += 1
            except Exception as exc:
                error = str(exc)
                session_errors.append(f"{item.event_id}: {exc}")
            finished = time.perf_counter()
            if error:
                # A transaction that can no longer commit would make every following
                # statement of the session fail; the application would roll it back.
                try:
                    connection.execute("IF XACT_STATE() = -1 ROLLBACK TRAN")
                except Exception:
                    pass
            if collect:
                session_results.append(ReplayResult(
                    event_id=item.event_id,
                    session_id=item.session_id,
                    event_name=item.event_name,
                    scheduled_s=target_delay,
                    start_lag_s=(sent_wall - start_epoch) - target_delay,
                    duration_s=finished - sent,
                    captured_duration_s=item.captured_duration_s,
                    rows=rows,
                    ok=not error,
                    error=error,
                ))
    finally:
        try:
            connection.execute("IF @@TRANCOUNT > 0 ROLLBACK TRAN")
        except Exception:
            pass
        connection.close()
    return count, session_errors, session_results


def _replay_group(sessions: List[List[_Item]], connection_string: str, speed: float,
                  start_epoch: float, collect: bool, threads: int, transactions: str = "per-statement"):
    """Replay a group of sessions, each on its own connection, ``threads`` at a time."""
    replayed = 0
    errors: List[str] = []
    results: List[ReplayResult] = []
    if not sessions:
        return replayed, errors, results
    with ThreadPoolExecutor(max_workers=max(1, min(threads, len(sessions)))) as executor:
        futures = [
            executor.submit(_replay_session, items, connection_string, speed, start_epoch, collect, transactions)
            for items in sessions
        ]
        for future in as_completed(futures):
            count, session_errors, session_results = future.result()
            replayed += count
            errors.extend(session_errors)
            results.extend(session_results)
    return replayed, errors, results


def _replay_fork_group(index: int, connection_string: str, speed: float, start_epoch: float,
                       collect: bool, threads: int, transactions: str = "per-statement"):
    return _replay_group(_FORK_GROUPS[index], connection_string, speed, start_epoch, collect, threads,
                         transactions)


def _assign_groups(sessions: List[List[_Item]], groups: int) -> List[List[List[_Item]]]:
    """Distribute sessions over groups, largest first, so event counts are balanced."""
    assigned: List[List[List[_Item]]] = [[] for _ in range(groups)]
    load = [0] * groups
    for items in sorted(sessions, key=lambda value: (-len(value), value[0].session_id)):
        target = load.index(min(load))
        assigned[target].append(items)
        load[target] += len(items)
    return [group for group in assigned if group]


def replay_events(
    events: Iterable[WorkloadEvent],
    connection_string: str,
    speed: float = 1.0,
    workers: int = 16,
    results: Optional[List[ReplayResult]] = None,
    processes: int = 1,
    startup_delay_s: float = 2.0,
    transactions: str = "per-statement",
) -> Tuple[int, List[str]]:
    """Replay events; if ``results`` is given, append one ReplayResult per statement.

    Each captured session gets its own connection and thread. With ``processes`` > 1
    the sessions are spread over that many worker processes, so the Python
    interpreter lock of one process does not limit the replay. All processes share
    one wall-clock start time. ``workers`` caps the number of sessions replayed;
    sessions beyond the cap would start late, so set it to the number of sessions.
    """
    if speed <= 0:
        raise ValueError("speed must be greater than zero")
    if workers <= 0:
        raise ValueError("workers must be greater than zero")
    if processes <= 0:
        raise ValueError("processes must be greater than zero")
    if transactions not in TRANSACTION_MODES:
        raise ValueError(f"transactions must be one of {', '.join(TRANSACTION_MODES)}")
    replayable = [event for event in events if event.replayable]
    if not replayable:
        return 0, []
    incomplete = [event.event_id for event in replayable if event.start_timestamp_utc is None]
    if incomplete:
        raise ValueError(
            f"{len(incomplete)} replayable events have no matching starting event; "
            "re-capture with starting XE events before replay"
        )

    origin = min(event.start_time for event in replayable)
    by_session = {}
    for event in sorted(replayable, key=lambda event: (event.start_time, event.timestamp_utc, event.event_id)):
        session_id = str(event.fields.get("session_id") or event.event_id)
        by_session.setdefault(session_id, []).append(_Item(
            event_id=event.event_id,
            session_id=session_id,
            event_name=event.event_name,
            sql_text=event.sql_text,
            offset_s=(event.start_time - origin).total_seconds(),
            captured_duration_s=(event.timestamp_utc - event.start_time).total_seconds(),
        ))
    sessions = list(by_session.values())
    # Only the small _Item copies are needed from here on. Dropping the full events
    # and freezing the garbage collector keeps forked workers from copying them.
    del replayable, by_session
    import gc
    gc.collect()
    collect = results is not None
    groups = _assign_groups(sessions, min(processes, len(sessions)))
    # At most `workers` sessions run at once in total; each process gets its share.
    threads = [max(1, -(-workers * len(group) // len(sessions))) for group in groups]
    start_epoch = time.time() + startup_delay_s

    replayed = 0
    errors: List[str] = []
    if len(groups) == 1:
        outcomes = [_replay_group(groups[0], connection_string, speed, start_epoch, collect, threads[0],
                                  transactions)]
    else:
        import multiprocessing
        from concurrent.futures import ProcessPoolExecutor

        global _FORK_GROUPS
        if "fork" in multiprocessing.get_all_start_methods():
            _FORK_GROUPS = groups
            gc.freeze()
            context = multiprocessing.get_context("fork")
            try:
                with ProcessPoolExecutor(max_workers=len(groups), mp_context=context) as executor:
                    futures = [
                        executor.submit(_replay_fork_group, index, connection_string, speed, start_epoch,
                                        collect, threads[index], transactions)
                        for index in range(len(groups))
                    ]
                    outcomes = [future.result() for future in futures]
            finally:
                _FORK_GROUPS = []
                gc.unfreeze()
        else:
            with ProcessPoolExecutor(max_workers=len(groups)) as executor:
                futures = [
                    executor.submit(_replay_group, group, connection_string, speed, start_epoch,
                                    collect, threads[index], transactions)
                    for index, group in enumerate(groups)
                ]
                outcomes = [future.result() for future in futures]
    for count, group_errors, group_results in outcomes:
        replayed += count
        errors.extend(group_errors)
        if results is not None:
            results.extend(group_results)
    return replayed, errors
