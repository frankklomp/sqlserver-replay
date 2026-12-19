import argparse
import os
import sys
import time

from .capture import capture_loop, capture_once, manage_session
from .config import load_settings
from .replay import concurrency_stats, replay_events, summarize, write_results_csv
from .storage import EventStore
from .xe import create_session_sql, drop_session_sql, stop_session_sql


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="sql-replay")
    parser.add_argument("--env-file", default=".env", help="configuration file (default: .env)")
    sub = parser.add_subparsers(dest="command", required=True)

    init_db = sub.add_parser("init-db")
    init_db.add_argument("database", nargs="?")

    create = sub.add_parser("create-session")
    create.add_argument("--connection-string")
    create.add_argument("--session-name")
    create.add_argument("--file-prefix")

    drop = sub.add_parser("drop-session")
    drop.add_argument("--connection-string")
    drop.add_argument("--session-name")

    stop = sub.add_parser("stop-session")
    stop.add_argument("--connection-string")
    stop.add_argument("--session-name")

    capture = sub.add_parser("capture")
    capture.add_argument("--connection-string")
    capture.add_argument("--file-pattern")
    capture.add_argument("--database")
    capture.add_argument("--interval", type=float)

    archive = sub.add_parser("import-xel", help="import existing XE files and exit")
    archive.add_argument("--connection-string")
    archive.add_argument("--file-pattern")
    archive.add_argument("--database")

    replay = sub.add_parser("replay")
    replay.add_argument("database", nargs="?")
    replay.add_argument("--connection-string")
    replay.add_argument("--speed", type=float, default=1.0)
    replay.add_argument("--workers", type=int, default=16)
    replay.add_argument("--processes", type=int, default=1,
                        help="spread the sessions over this many worker processes (default: 1)")
    replay.add_argument("--results", help="write per-statement timings to this CSV file")
    replay.add_argument("--label", default="", help="name of the replay target, printed with the summary")
    replay.add_argument("--quiet-errors", action="store_true",
                        help="do not print each failed statement to stderr (they remain in --results)")
    replay.add_argument("--transactions", choices=("per-statement", "captured"), default="per-statement",
                        help="per-statement: commit after each statement outside BEGIN/COMMIT (default); "
                             "captured: autocommit connection, transactions only as the captured "
                             "statements open and close them")

    analyze = sub.add_parser("analyze", help="report workload concurrency")
    analyze.add_argument("database", nargs="?")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "init-db":
        database = args.database
        if database is None:
            database = str(load_settings(args.env_file).database_file)
        store = EventStore(database)
        store.close()
        return 0
    settings = load_settings(args.env_file)
    if args.command == "create-session":
        manage_session(
            args.connection_string or settings.production_connection_string,
            create_session_sql(args.session_name or settings.xe_session_name,
                               args.file_prefix or settings.xe_file_prefix),
        )
        return 0
    if args.command == "drop-session":
        manage_session(
            args.connection_string or settings.production_connection_string,
            drop_session_sql(args.session_name or settings.xe_session_name),
        )
        return 0
    if args.command == "stop-session":
        manage_session(
            args.connection_string or settings.production_connection_string,
            stop_session_sql(args.session_name or settings.xe_session_name),
        )
        return 0
    if args.command == "capture":
        try:
            capture_loop(
                args.connection_string or settings.production_connection_string,
                args.file_pattern or settings.xe_file_pattern,
                args.database or str(settings.database_file),
                args.interval if args.interval is not None else settings.capture_interval,
            )
        except KeyboardInterrupt:
            return 0
        return 0
    if args.command == "import-xel":
        imported = capture_once(
            args.connection_string or settings.production_connection_string,
            args.file_pattern or settings.xe_file_pattern,
            args.database or str(settings.database_file),
        )
        print(f"imported={imported}")
        return 0
    if args.command == "replay":
        store = EventStore(args.database or str(settings.database_file))
        results = []
        started = time.monotonic()
        cpu_before = os.times()
        try:
            # Events are streamed from SQLite; replay_events keeps only what it needs.
            replayed, errors = replay_events(
                store.events(replay_only=True), args.connection_string or settings.replay_connection_string,
                args.speed, args.workers, results=results, processes=args.processes,
                transactions=args.transactions,
            )
        except ValueError as exc:
            print(f"replay rejected: {exc}", file=sys.stderr)
            return 1
        finally:
            store.close()
        wall_s = time.monotonic() - started
        cpu_after = os.times()
        client_cpu_s = sum(
            getattr(cpu_after, name) - getattr(cpu_before, name)
            for name in ("user", "system", "children_user", "children_system")
        )
        if args.results:
            write_results_csv(args.results, results)
        if args.label:
            print(f"label={args.label}")
        print(f"replayed={replayed} errors={len(errors)}")
        print(f"speed={args.speed} workers={args.workers} processes={args.processes} "
              f"transactions={args.transactions}")
        for key, value in summarize(results, wall_s).items():
            print(f"{key}={value}")
        # Average number of CPU cores the client used; close to its CPU limit means the
        # client, not the server, limited the replay.
        print(f"client_cpu_s={client_cpu_s:.1f}")
        print(f"client_cores_avg={client_cpu_s / wall_s if wall_s > 0 else 0:.2f}")
        if not args.quiet_errors:
            for error in errors:
                print(error, file=sys.stderr)
        return 1 if errors else 0
    if args.command == "analyze":
        store = EventStore(args.database or str(settings.database_file))
        try:
            try:
                stats = concurrency_stats(store.events(replay_only=True))
            except ValueError as exc:
                print(f"analysis rejected: {exc}", file=sys.stderr)
                return 1
            for key, value in stats.items():
                print(f"{key}={value}")
        finally:
            store.close()
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
