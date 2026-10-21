import hashlib
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional

from .model import WorkloadEvent


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError("SQL identifier must contain only letters, digits, and underscores")
    return "[" + value + "]"


def create_session_sql(session_name: str, file_prefix: str) -> str:
    name = quote_identifier(session_name)
    escaped_prefix = file_prefix.replace("'", "''")
    return f"""
IF EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name = N'{session_name.replace("'", "''")}')
    DROP EVENT SESSION {name} ON SERVER;
CREATE EVENT SESSION {name} ON SERVER
ADD EVENT sqlserver.sql_batch_completed(
    ACTION(sqlserver.client_app_name, sqlserver.client_hostname, sqlserver.database_name,
           sqlserver nt_username, sqlserver.session_id, sqlserver.sql_text, sqlserver.username)
    WHERE ([sqlserver].[client_app_name] <> N'sql-replay')
),
ADD EVENT sqlserver.sql_batch_starting(
    ACTION(sqlserver.client_app_name, sqlserver.client_hostname, sqlserver.database_name,
           sqlserver.nt_username, sqlserver.session_id, sqlserver.sql_text, sqlserver.username)
    WHERE ([sqlserver].[client_app_name] <> N'sql-replay')
),
ADD EVENT sqlserver.rpc_completed(
    ACTION(sqlserver.client_app_name, sqlserver.client_hostname, sqlserver.database_name,
           sqlserver.nt_username, sqlserver.session_id, sqlserver.sql_text, sqlserver.username)
    WHERE ([sqlserver].[client_app_name] <> N'sql-replay')
),
ADD EVENT sqlserver.rpc_starting(
    ACTION(sqlserver.client_app_name, sqlserver.client_hostname, sqlserver.database_name,
           sqlserver.nt_username, sqlserver.session_id, sqlserver.sql_text, sqlserver.username)
    WHERE ([sqlserver].[client_app_name] <> N'sql-replay')
)
ADD TARGET package0.event_file(
    SET filename = N'{escaped_prefix}',
        max_file_size = (256),
        max_rollover_files = (32)
);
ALTER EVENT SESSION {name} ON SERVER STATE = START;
""".replace("sqlserver nt_username", "sqlserver.nt_username")


def drop_session_sql(session_name: str) -> str:
    name = quote_identifier(session_name)
    return f"""
IF EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name = N'{session_name.replace("'", "''")}')
BEGIN
    IF EXISTS (SELECT 1 FROM sys.dm_xe_sessions WHERE name = N'{session_name.replace("'", "''")}')
        ALTER EVENT SESSION {name} ON SERVER STATE = STOP;
    DROP EVENT SESSION {name} ON SERVER;
END;
"""


def stop_session_sql(session_name: str) -> str:
    name = quote_identifier(session_name)
    escaped_name = session_name.replace("'", "''")
    return f"""
IF EXISTS (SELECT 1 FROM sys.dm_xe_sessions WHERE name = N'{escaped_name}')
    ALTER EVENT SESSION {name} ON SERVER STATE = STOP;
"""


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _parse_timestamp(value: Optional[str]) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    normalized = value.replace("Z", "+00:00")
    if "." in normalized:
        prefix, suffix = normalized.split(".", 1)
        fraction, timezone_part = suffix[: suffix.find("+") if "+" in suffix else len(suffix)], suffix[suffix.find("+"):] if "+" in suffix else ""
        normalized = f"{prefix}.{fraction[:6]}{timezone_part}"
    parsed = datetime.fromisoformat(normalized)
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def parse_event_xml(
    event_data: str,
    file_name: Optional[str] = None,
    file_offset: Optional[int] = None,
) -> WorkloadEvent:
    root = ET.fromstring(event_data)
    event_name = _local_name(root.attrib.get("name", "unknown"))
    timestamp = _parse_timestamp(root.attrib.get("timestamp"))
    fields: Dict[str, Any] = {}
    for child in root:
        name = child.attrib.get("name", _local_name(child.tag))
        value = child.attrib.get("value")
        if value is None:
            nested_value = next((node for node in child if _local_name(node.tag) == "value"), None)
            value = nested_value.text if nested_value is not None else (child.text or "")
        fields[name] = value
    for action in root:
        if _local_name(action.tag) == "action":
            nested_value = next((node for node in action if _local_name(node.tag) == "value"), None)
            value = action.attrib.get("value")
            fields[_local_name(action.attrib.get("name", "action"))] = (
                value if value is not None else (nested_value.text if nested_value is not None else action.text or "")
            )
    identity = f"{file_name or ''}:{file_offset if file_offset is not None else ''}:{event_data}"
    event_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    return WorkloadEvent(event_id, event_name, timestamp, file_name, file_offset, fields, event_data)


def row_to_event(row: Mapping[str, Any]) -> WorkloadEvent:
    return parse_event_xml(
        str(row["event_data"]),
        row.get("file_name"),
        int(row["file_offset"]) if row.get("file_offset") is not None else None,
    )
