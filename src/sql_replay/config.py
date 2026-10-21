import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional


@dataclass(frozen=True)
class Settings:
    production_connection_string: str
    replay_connection_string: str
    capture_dir: Path
    database_file: Path
    xe_session_name: str
    xe_file_prefix: str
    xe_file_pattern: str
    capture_interval: float


def _read_dotenv(path: Path) -> Dict[str, str]:
    values: Dict[str, str] = {}
    if not path.exists():
        return values
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "=" not in stripped:
            raise ValueError(f"{path}:{number}: expected KEY=VALUE")
        key, value = stripped.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def load_settings(env_file: str = ".env") -> Settings:
    dotenv = _read_dotenv(Path(env_file))

    def value(name: str, required: bool = True, default: Optional[str] = None) -> str:
        result = os.environ.get(name, dotenv.get(name, default))
        if required and not result:
            raise ValueError(f"Missing {name}; set it in {env_file} or the environment")
        return result or ""

    capture_dir = Path(value("SQL_REPLAY_CAPTURE_DIR", default="./captures")).expanduser()
    database_name = value("SQL_REPLAY_DATABASE_FILE", default="events.sqlite")
    database_file = Path(database_name).expanduser()
    if not database_file.is_absolute():
        database_file = capture_dir / database_file
    return Settings(
        production_connection_string=value("SQL_REPLAY_PROD_CONNECTION_STRING"),
        replay_connection_string=value("SQL_REPLAY_REPLAY_CONNECTION_STRING"),
        capture_dir=capture_dir,
        database_file=database_file,
        xe_session_name=value("SQL_REPLAY_XE_SESSION_NAME", default="sql_replay"),
        xe_file_prefix=value("SQL_REPLAY_XE_FILE_PREFIX"),
        xe_file_pattern=value("SQL_REPLAY_XE_FILE_PATTERN"),
        capture_interval=float(value("SQL_REPLAY_CAPTURE_INTERVAL", default="5")),
    )
