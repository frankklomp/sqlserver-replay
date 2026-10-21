# sql-replay for MS SQL Server

Portable, core-only SQL Server workload capture and replay.

The tool creates a dedicated Extended Events session with an `event_file` target,
reads the target through `sys.fn_xe_file_target_read_file`, stores normalized
events in SQLite, and can replay supported batches against a restored database.
It does not parse `.xel` files locally and does not include reporting or a GUI.

The design is inspired by
[spaghettidba/WorkloadTools](https://github.com/spaghettidba/WorkloadTools),
which provides SQL Server workload collection, analysis, and replay tooling.
This project is an independent, portable implementation focused only on the
capture and replay core; it does not copy the original project's Windows
implementation or its analysis and visualization components.

## Status

This is an MVP. `sql_batch_completed` and `rpc_completed` events with recoverable
SQL text are replayable. Events without SQL text are retained but reported as
non-replayable. Exact RPC parameter and session-state fidelity depends on what
the SQL Server version and client expose in the event payload.

## Development

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[test,sqlserver]'
pytest
```

`pyodbc` and a Microsoft SQL Server ODBC driver are only needed for live capture
or replay. SQLite and the parser have no external runtime dependencies.

On macOS, the Python package also needs the native ODBC manager and Microsoft
driver. With Homebrew these are typically installed with:

```bash
brew install unixodbc
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18
python3 -c 'import pyodbc; print(pyodbc.drivers())'
```

The output should include `ODBC Driver 18 for SQL Server`. Installing the
Python `pyodbc` package alone is not sufficient because it loads the native
ODBC libraries at runtime.

## Configuration

Copy [`.env.example`](./.env.example) to `.env` and set the production and
replay connection strings. Commands read `.env` automatically:

```bash
cp .env.example .env
sql-replay create-session
sql-replay capture
sql-replay replay
```

Use another configuration file with `--env-file` before the command:

```bash
sql-replay --env-file ./production.env capture
```

Command-line options override values from the environment file. The capture
directory and SQLite database path are local to the machine running the tool.

## Commands

Create a capture database:

```bash
sql-replay init-db capture.sqlite
```

Create/drop a capture session (the SQL Server account needs
`ALTER ANY EVENT SESSION`):

```bash
sql-replay create-session \
  --connection-string 'DRIVER={ODBC Driver 18 for SQL Server};SERVER=prod;DATABASE=master;Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes' \
  --session-name sql_replay \
  --file-prefix '/var/opt/mssql/log/sql_replay'

sql-replay drop-session --connection-string '...' --session-name sql_replay
```

Stop an active session while keeping its server-side definition:

```bash
sql-replay --env-file .env stop-session
```

Use `drop-session` when the session definition and its active capture should
both be removed. Neither command removes the `.xel` files already written by
SQL Server. Those files remain on the production host and must be reviewed and
removed manually by an operator with filesystem access, after confirming that
they are no longer needed:

```bash
# Run on the production SQL Server host, after reviewing the exact files.
rm /var/opt/mssql/log/sql_replay_*.xel
```

`sql-replay` intentionally does not provide automatic XE-file deletion.
`STOP` and `DROP EVENT SESSION` stop/remove the session definition, but they do
not safely delete its files. A mistaken file prefix could otherwise delete
unrelated production data or diagnostic files.

Poll event files and persist new events:

```bash
sql-replay capture \
  --connection-string '...' \
  --file-pattern '/var/opt/mssql/log/sql_replay*.xel' \
  --database capture.sqlite \
  --interval 5
```

Import existing production XE files once and exit:

```bash
sql-replay --env-file .env.prod import-xel
```

This does not create or start an XE session. SQL Server reads the existing
files through `sys.fn_xe_file_target_read_file`, and the Python process writes
the events to the local SQLite database. The file pattern must be a path as
seen by the production SQL Server host, and the SQL Server account must be
allowed to read the files through that function.

Replay batches concurrently, using one target connection per captured SQL
Server session (up to 16 in parallel by default), while preserving relative
start timing:

```bash
sql-replay replay capture.sqlite \
  --connection-string 'DRIVER={ODBC Driver 18 for SQL Server};SERVER=restore;DATABASE=app;...' \
  --speed 1.0 \
  --workers 16
```

The replay scheduler uses the captured event start timestamp. Events with the
same captured `session_id` remain ordered on one replay connection; different
session IDs run concurrently.
Replay connections are not autocommit connections: ordinary statements are
committed individually, while explicit `BEGIN TRANSACTION` / `COMMIT` /
`ROLLBACK` sequences remain on the same connection and preserve their
transaction boundary. A failed statement rolls back that replay session's
open transaction and is reported.

New captures include `sql_batch_starting` and `rpc_starting`. Replay requires a
matching starting event for every replayable completion event and uses the
actual starting timestamp. Incomplete captures are rejected rather than being
replayed with an estimated timestamp.

Analyze the captured workload before replaying:

```bash
sql-replay --env-file .env.prod analyze
```

Analysis and replay require a capture imported after the session was created
with both starting and completed events. If the configured SQLite database
contains an older capture, create a new database file before importing:

```text
SQL_REPLAY_DATABASE_FILE=events-precise.sqlite
```

This reports the number of replayable events, captured sessions, peak
concurrent sessions, a recommended restore boundary, and a worker count
recommendation. `restore_before_utc` is the earliest captured execution start;
restore the replay database to a point at or immediately before that timestamp.
The worker recommendation is a workload-derived upper bound for reproducing
observed session concurrency, not a claim that the replay target can safely
handle that many connections.
Use a lower value if the restored server has fewer worker threads, connection
limits, CPU capacity, or connection-pool limits.

The event-file path is interpreted by SQL Server, not by the Python process.
The SQL Server service account must be able to create and rotate those files on
the production database host. The Python process does **not** need filesystem
access to that directory: it reads the events through
`sys.fn_xe_file_target_read_file` over the database connection. The replay
target does not need an XE file or filesystem access; it only needs database
connectivity. The captured events are stored in the local SQLite file by the
Python process.

In other words:

```text
production SQL Server ──writes──> production XE files
        ▲
        │ database connection
        │
sql-replay ──writes──> local capture.sqlite ──database connection──> restored SQL Server
```

The capture connection identifies itself as `sql-replay`, and the generated XE
session excludes that application name so the tool does not capture its own
control queries.
