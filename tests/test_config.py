from sql_replay.config import load_settings


def test_load_settings_resolves_database_inside_capture_dir(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "SQL_REPLAY_PROD_CONNECTION_STRING=prod\n"
        "SQL_REPLAY_REPLAY_CONNECTION_STRING=replay\n"
        f"SQL_REPLAY_CAPTURE_DIR={tmp_path / 'captures'}\n"
        "SQL_REPLAY_DATABASE_FILE=events.sqlite\n"
        "SQL_REPLAY_XE_FILE_PREFIX=/var/opt/mssql/log/replay\n"
        "SQL_REPLAY_XE_FILE_PATTERN=/var/opt/mssql/log/replay*.xel\n",
        encoding="utf-8",
    )
    settings = load_settings(str(env_file))
    assert settings.database_file == tmp_path / "captures" / "events.sqlite"
    assert settings.production_connection_string == "prod"
