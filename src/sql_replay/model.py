from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Optional


@dataclass(frozen=True)
class WorkloadEvent:
    event_id: str
    event_name: str
    timestamp_utc: datetime
    file_name: Optional[str]
    file_offset: Optional[int]
    fields: Dict[str, Any]
    raw_xml: str
    start_timestamp_utc: Optional[datetime] = None

    @property
    def sql_text(self) -> Optional[str]:
        keys = ("statement", "batch_text", "sql_text", "text") if self.event_name == "rpc_completed" else (
            "batch_text", "statement", "sql_text", "text"
        )
        for key in keys:
            value = self.fields.get(key)
            if isinstance(value, str) and value.strip():
                return value
        return None

    @property
    def replayable(self) -> bool:
        return self.event_name in {"sql_batch_completed", "rpc_completed"} and self.sql_text is not None

    @property
    def start_time(self) -> datetime:
        if self.start_timestamp_utc is None:
            raise ValueError(
                f"Event {self.event_id} has no matching starting event; "
                "precise replay requires start/completion event pairs"
            )
        return self.start_timestamp_utc
