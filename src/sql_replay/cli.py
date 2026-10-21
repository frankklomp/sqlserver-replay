import argparse
import sys

from .capture import capture_loop, capture_once, manage_session
from .config import load_settings
from .replay import concurrency_stats, replay_events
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
        try:
            try:
                replayed, errors = replay_events(
                    store.events(), args.connection_string or settings.replay_connection_string,
                    args.speed, args.workers
                )
            except ValueError as exc:
                print(f"replay rejected: {exc}", file=sys.stderr)
                return 1
        finally:
            store.close()
        print(f"replayed={replayed} errors={len(errors)}")
        for error in errors:
            print(error, file=sys.stderr)
        return 1 if errors else 0
    if args.command == "analyze":
        store = EventStore(args.database or str(settings.database_file))
        try:
            try:
                stats = concurrency_stats(store.events())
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
