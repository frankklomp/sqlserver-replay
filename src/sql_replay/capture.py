import time
from typing import Any, Dict, Iterable

from .storage import EventStore
from .xe import row_to_event


def connect(connection_string: str, application_name: str = "sql-replay", autocommit: bool = True) -> Any:
    try:
        import pyodbc
    except ModuleNotFoundError as exc:
        raise RuntimeError("Live SQL Server operations require the optional 'pyodbc' dependency") from exc
    except ImportError as exc:
        raise RuntimeError(
            "pyodbc is installed but its native ODBC library could not be loaded. "
            "Install unixODBC and the Microsoft ODBC Driver 18 for SQL Server, "
            "then verify that pyodbc.drivers() lists 'ODBC Driver 18 for SQL Server'."
        ) from exc
    separator = "" if connection_string.rstrip().endswith(";") else ";"
    return pyodbc.connect(
        f"{connection_string}{separator}APP={application_name}",
        autocommit=autocommit,
    )


def manage_session(connection_string: str, sql: str) -> None:
    connection = connect(connection_string)
    try:
        connection.execute(sql)
    finally:
        connection.close()


def read_event_rows(connection: Any, file_pattern: str) -> Iterable[Dict[str, Any]]:
    cursor = connection.execute(
        """SELECT file_name, file_offset, CAST(event_data AS nvarchar(max)) AS event_data
           FROM sys.fn_xe_file_target_read_file(?, NULL, NULL, NULL)""",
        file_pattern,
    )
    columns = [column[0] for column in cursor.description]
    return (dict(zip(columns, row)) for row in cursor)


def capture_once(connection_string: str, file_pattern: str, database: str) -> int:
    connection = connect(connection_string)
    store = EventStore(database)
    try:
        return store.add_many(row_to_event(row) for row in read_event_rows(connection, file_pattern))
    finally:
        store.close()
        connection.close()


def capture_loop(connection_string: str, file_pattern: str, database: str, interval: float = 5.0) -> None:
    if interval <= 0:
        raise ValueError("interval must be greater than zero")
    while True:
        capture_once(connection_string, file_pattern, database)
        time.sleep(interval)
