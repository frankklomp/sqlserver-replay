#!/bin/sh
# Entry point of the in-cluster replay pod.
#
# 1. Wait until run-in-cluster.sh has copied the capture and created $DATA/ready.
# 2. Preflight: refuse to replay unless PREFLIGHT_SQL returns 0 on the target
#    (used to detect a database that was already replayed and not restored again).
# 3. Replay, writing summary.txt, stderr.txt and results.csv to $DATA.
# 4. Write $DATA/exit and keep the pod alive until $DATA/fetched exists, so the
#    results can be copied out.
set -eu

DATA="${DATA_DIR:-/data}"
: "${SQL_SERVER:?}" "${SQL_DATABASE:?}" "${SA_PASSWORD:?}" "${REPLAY_LABEL:?}"

echo "replay pod: waiting for ${DATA}/ready"
while [ ! -f "${DATA}/ready" ]; do sleep 2; done
if [ -f "${DATA}/events.sqlite.gz" ]; then
  echo "replay pod: decompressing capture"
  gunzip -f "${DATA}/events.sqlite.gz"
fi

# ODBC braces protect special characters in the password; a literal } is written as }}.
pwd_escaped=$(printf '%s' "${SA_PASSWORD}" | sed 's/}/}}/g')
export SQL_REPLAY_REPLAY_CONNECTION_STRING="DRIVER={ODBC Driver 18 for SQL Server};SERVER=${SQL_SERVER};DATABASE=${SQL_DATABASE};UID=${SQL_USER:-sa};PWD={${pwd_escaped}};Encrypt=yes;TrustServerCertificate=yes"
# Required by the settings loader but not used by "replay".
export SQL_REPLAY_PROD_CONNECTION_STRING="unused" SQL_REPLAY_XE_FILE_PREFIX="unused" SQL_REPLAY_XE_FILE_PATTERN="unused"

status=0
python - <<'PY' > "${DATA}/preflight.txt" 2>&1 || status=$?
import os, sys
from sql_replay.capture import connect
conn = connect(os.environ["SQL_REPLAY_REPLAY_CONNECTION_STRING"], application_name="sql-replay-preflight")
cur = conn.cursor()
cur.execute("SELECT @@SERVERNAME, DB_NAME(), (SELECT role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1)")
server, database, role = cur.fetchone()
print(f"server={server} database={database} role={role}")
cur.execute("""SELECT TOP 1 rh.restore_date, b.backup_finish_date
               FROM msdb.dbo.restorehistory rh JOIN msdb.dbo.backupset b ON b.backup_set_id = rh.backup_set_id
               WHERE rh.destination_database_name = DB_NAME() ORDER BY rh.restore_date DESC""")
print("last_restore={} backup_finish={}".format(*cur.fetchone()))
if role != "PRIMARY":
    sys.exit(f"preflight: target replica is {role}, not PRIMARY")
check = os.environ.get("PREFLIGHT_SQL", "").strip()
if check:
    cur.execute(check)
    found = cur.fetchone()[0]
    print(f"preflight_check={found}")
    if found != 0:
        sys.exit("preflight: PREFLIGHT_SQL returned non-zero; the database was probably already replayed. Restore it again.")
conn.close()
PY
cat "${DATA}/preflight.txt"
# Preflight failures get their own exit code; sql-replay itself exits 1 when statements fail.
[ "${status}" -eq 0 ] || status=3

if [ "${status}" -eq 0 ]; then
  echo "replay pod: replaying label=${REPLAY_LABEL} speed=${REPLAY_SPEED:-1.0} workers=${REPLAY_WORKERS:-68} processes=${REPLAY_PROCESSES:-8} transactions=${REPLAY_TRANSACTIONS:-per-statement}"
  sql-replay --env-file /nonexistent replay "${DATA}/events.sqlite" \
    --speed "${REPLAY_SPEED:-1.0}" --workers "${REPLAY_WORKERS:-68}" --processes "${REPLAY_PROCESSES:-8}" \
    --transactions "${REPLAY_TRANSACTIONS:-per-statement}" \
    --label "${REPLAY_LABEL}" --results "${DATA}/results.csv" --quiet-errors \
    > "${DATA}/summary.txt" 2> "${DATA}/stderr.txt" || status=$?
  cat "${DATA}/summary.txt"
  gzip -f "${DATA}/results.csv" || true
fi

echo "${status}" > "${DATA}/exit"
echo "replay pod: finished with status ${status}; waiting for ${DATA}/fetched"
while [ ! -f "${DATA}/fetched" ]; do sleep 5; done
