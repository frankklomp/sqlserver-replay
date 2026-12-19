import csv
from datetime import datetime, timedelta, timezone

import pytest

import sql_replay.capture as capture
from sql_replay.model import WorkloadEvent
from sql_replay.replay import ReplayResult, replay_events, summarize, write_results_csv

T0 = datetime(2026, 10, 21, 7, 50, 6, tzinfo=timezone.utc)


def make_event(event_id, session_id, start_offset_ms, duration_ms, sql):
    start = T0 + timedelta(milliseconds=start_offset_ms)
    return WorkloadEvent(
        event_id=event_id,
        event_name="rpc_completed",
        timestamp_utc=start + timedelta(milliseconds=duration_ms),
        file_name=None,
        file_offset=None,
        fields={"statement": sql, "session_id": session_id},
        raw_xml="",
        start_timestamp_utc=start,
    )


class FakeCursor:
    def __init__(self, result_sets):
        self._sets = list(result_sets)
        self.description = [("c",)] if self._sets and self._sets[0] is not None else None

    def fetchall(self):
        return self._sets[0]

    def nextset(self):
        self._sets.pop(0)
        if not self._sets:
            return False
        self.description = [("c",)] if self._sets[0] is not None else None
        return True


class FakeConnection:
    log = []

    def execute(self, sql):
        FakeConnection.log.append(("execute", sql))
        if sql.startswith("FAIL"):
            raise RuntimeError("boom")
        if sql.startswith("SELECT"):
            return FakeCursor([[(1,), (2,)], None, [(3,)]])
        return FakeCursor([None])

    def commit(self):
        FakeConnection.log.append(("commit", None))

    def rollback(self):
        FakeConnection.log.append(("rollback", None))

    def close(self):
        pass


@pytest.fixture
def fake_connect(monkeypatch):
    FakeConnection.log = []
    monkeypatch.setattr(capture, "connect", lambda *args, **kwargs: FakeConnection())


def test_replay_records_one_result_per_statement(fake_connect):
    events = [
        make_event("a", 1, 0, 5, "SELECT 1"),
        make_event("b", 1, 20, 7, "UPDATE t SET x = 1"),
        make_event("c", 2, 10, 3, "FAIL please"),
    ]
    results = []
    replayed, errors = replay_events(events, "DSN=fake", speed=10.0, workers=4, results=results, startup_delay_s=0)

    assert replayed == 2
    assert len(errors) == 1 and errors[0].startswith("c: ")
    by_id = {result.event_id: result for result in results}
    assert set(by_id) == {"a", "b", "c"}
    assert by_id["a"].rows == 3  # all result sets are drained
    assert by_id["a"].ok and by_id["b"].ok
    assert not by_id["c"].ok and by_id["c"].error == "boom"
    assert by_id["b"].scheduled_s == pytest.approx(0.002)  # 20 ms at speed 10
    assert by_id["b"].captured_duration_s == pytest.approx(0.007)
    assert by_id["a"].session_id == "1" and by_id["c"].session_id == "2"
    assert all(result.duration_s >= 0 for result in results)


def test_replay_without_results_list_keeps_old_behaviour(fake_connect):
    events = [make_event("a", 1, 0, 1, "SELECT 1")]
    assert replay_events(events, "DSN=fake", speed=100.0, startup_delay_s=0) == (1, [])


def test_explicit_transaction_commits_once(fake_connect):
    events = [
        make_event("a", 1, 0, 1, "BEGIN TRANSACTION"),
        make_event("b", 1, 1, 1, "UPDATE t SET x = 1"),
        make_event("c", 1, 2, 1, "COMMIT"),
    ]
    replay_events(events, "DSN=fake", speed=100.0, results=[], startup_delay_s=0)
    assert [entry[0] for entry in FakeConnection.log].count("commit") == 1


def test_summarize_and_csv(tmp_path):
    results = [
        ReplayResult("a", "1", "rpc_completed", 0.0, 0.001, 0.010, 0.002, 0, True),
        ReplayResult("b", "1", "rpc_completed", 0.1, 0.003, 0.030, 0.004, 1, True),
        ReplayResult("c", "2", "rpc_completed", 0.2, 0.002, 0.020, 0.003, 0, False, "boom"),
    ]
    summary = summarize(results, wall_s=1.23456)
    assert summary["wall_s"] == 1.235
    assert summary["statements"] == 3 and summary["succeeded"] == 2 and summary["failed"] == 1
    assert summary["duration_p50_ms"] == 20.0
    assert summary["duration_max_ms"] == 30.0
    assert summary["start_lag_max_ms"] == 3.0
    assert summary["ok_duration_p50_ms"] in (10.0, 30.0)
    assert summary["duration_sum_s"] == 0.06

    path = tmp_path / "results.csv"
    write_results_csv(str(path), results)
    rows = list(csv.DictReader(path.open()))
    assert [row["event_id"] for row in rows] == ["a", "b", "c"]
    assert rows[2]["ok"] == "0" and rows[2]["error"] == "boom"


def test_summarize_empty():
    summary = summarize([], wall_s=0.0)
    assert summary["statements"] == 0 and summary["duration_p95_ms"] == 0.0


def test_multiple_processes_replay_every_session_once(fake_connect):
    events = [
        make_event(f"e{session}-{index}", session, index * 2, 1, f"SELECT {session}")
        for session in range(1, 6)
        for index in range(4)
    ]
    results = []
    replayed, errors = replay_events(events, "DSN=fake", speed=50.0, workers=5, results=results,
                                     processes=3, startup_delay_s=0.2)
    assert (replayed, errors) == (20, [])
    assert sorted(result.event_id for result in results) == sorted(event.event_id for event in events)
    by_session = {}
    for result in results:
        by_session.setdefault(result.session_id, []).append(result.scheduled_s)
    assert all(times == sorted(times) for times in by_session.values())


def test_assign_groups_balances_event_counts():
    from sql_replay.replay import _Item, _assign_groups

    def session(name, size):
        return [_Item(f"{name}{i}", name, "rpc_completed", "SELECT 1", float(i), 0.0) for i in range(size)]

    groups = _assign_groups([session("a", 10), session("b", 6), session("c", 5), session("d", 1)], 2)
    loads = sorted(sum(len(items) for items in group) for group in groups)
    assert loads == [11, 11]


def test_captured_transactions_send_no_commits_of_their_own(monkeypatch):
    FakeConnection.log = []
    opened = []

    def connect(*args, **kwargs):
        opened.append(kwargs.get("autocommit"))
        return FakeConnection()

    monkeypatch.setattr(capture, "connect", connect)
    events = [
        make_event("a", 1, 0, 1, "set implicit_transactions on "),
        make_event("b", 1, 1, 1, "UPDATE T SET X = 1"),
        make_event("c", 1, 2, 1, "IF @@TRANCOUNT > 0 COMMIT TRAN"),
    ]
    results = []
    replayed, errors = replay_events(events, "conn", speed=1000.0, workers=1, results=results,
                                     startup_delay_s=0, transactions="captured")
    assert replayed == 3 and errors == []
    assert opened == [True]
    assert ("commit", None) not in FakeConnection.log
    executed = [sql for kind, sql in FakeConnection.log if kind == "execute"]
    assert executed == [
        "set implicit_transactions on ", "UPDATE T SET X = 1", "IF @@TRANCOUNT > 0 COMMIT TRAN",
        "IF @@TRANCOUNT > 0 ROLLBACK TRAN",
    ]


def test_captured_transactions_roll_back_a_doomed_transaction_after_an_error(fake_connect):
    events = [make_event("a", 1, 0, 1, "FAIL now"), make_event("b", 1, 1, 1, "SELECT 1")]
    results = []
    replayed, errors = replay_events(events, "conn", speed=1000.0, workers=1, results=results,
                                     startup_delay_s=0, transactions="captured")
    assert replayed == 1 and len(errors) == 1
    executed = [sql for kind, sql in FakeConnection.log if kind == "execute"]
    assert executed == ["FAIL now", "IF XACT_STATE() = -1 ROLLBACK TRAN", "SELECT 1",
                        "IF @@TRANCOUNT > 0 ROLLBACK TRAN"]
    assert [r.ok for r in sorted(results, key=lambda r: r.event_id)] == [False, True]


def test_unknown_transaction_mode_is_rejected(fake_connect):
    with pytest.raises(ValueError):
        replay_events([make_event("a", 1, 0, 1, "SELECT 1")], "conn", transactions="sometimes")
