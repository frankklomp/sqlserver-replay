#!/usr/bin/env bash
# Replay a capture from a temporary pod inside the cluster, separate from the target AG.
#
#   SQL_REPLAY_IMAGE=registry.example.com/omd/sql-replay:TAG \
#   SQL_REPLAY_PREFLIGHT_SQL="SELECT COUNT(*) FROM dbo.SOME_TABLE WHERE ID = 123" \
#   k8s/run-in-cluster.sh <qa|production> [speed]
#
# The target is the mssql-ag-listener of the given namespace. Results are copied to
# results/<namespace>-<run>/ and the pod and its network policy are deleted afterwards.
set -euo pipefail

die() { echo "error: $*" >&2; exit 1; }

NS="${1:-}"
SPEED="${2:-1.0}"
case "${NS}" in
  qa|production) ;;
  *) die "usage: $0 <qa|production> [speed]" ;;
esac

IMAGE="${SQL_REPLAY_IMAGE:?set SQL_REPLAY_IMAGE to the replay client image}"
# Keep the replay client on the same worker for comparable QA and production runs.
NODE="worker3"
WORKERS="${SQL_REPLAY_WORKERS:-68}"
PROCESSES="${SQL_REPLAY_PROCESSES:-8}"
# per-statement (commit after each statement) or captured (only the captured
# statements open and close transactions; see sql-replay replay --help).
TRANSACTIONS="${SQL_REPLAY_TRANSACTIONS:-per-statement}"
case "${TRANSACTIONS}" in per-statement|captured) ;; *) die "SQL_REPLAY_TRANSACTIONS must be per-statement or captured" ;; esac
DATABASE="${SQL_REPLAY_TARGET_DATABASE:-omd}"
CAPTURE="${SQL_REPLAY_CAPTURE:-captures/events.sqlite}"
PREFLIGHT_SQL="${SQL_REPLAY_PREFLIGHT_SQL:-}"
TIMEOUT_S="${SQL_REPLAY_TIMEOUT_S:-7200}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"
[ -f "${CAPTURE}" ] || die "capture ${CAPTURE} not found"
case "${PREFLIGHT_SQL}" in *'"'*|*'\'*) die "SQL_REPLAY_PREFLIGHT_SQL must not contain double quotes or backslashes" ;; esac

RUN="$(date +%Y%m%d%H%M%S)"
LABEL="${NS}-${RUN}"
POD="sql-replay-${RUN}"
OUT="results/${LABEL}"
K="kubectl -n ${NS}"

# Compress once; SQL text compresses well, which keeps the copy through the API server small.
if [ ! -f "${CAPTURE}.gz" ] || [ "${CAPTURE}" -nt "${CAPTURE}.gz" ]; then
  echo "compressing ${CAPTURE}"
  gzip -c -6 "${CAPTURE}" > "${CAPTURE}.gz.tmp" && mv "${CAPTURE}.gz.tmp" "${CAPTURE}.gz"
fi

echo "target:   namespace=${NS} listener=mssql-ag-listener database=${DATABASE}"
echo "client:   node=${NODE} image=${IMAGE}"
echo "replay:   speed=${SPEED} workers=${WORKERS} processes=${PROCESSES} transactions=${TRANSACTIONS} label=${LABEL}"
echo "preflight: ${PREFLIGHT_SQL:-<none>}"
if [ "${SQL_REPLAY_YES:-}" != "1" ]; then
  read -r -p "This writes to the ${NS} database. Continue? [y/N] " answer
  [ "${answer}" = "y" ] || die "aborted"
fi

cleanup() {
  echo "cleaning up pod ${POD} and its network policy"
  ${K} delete pod "${POD}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  ${K} delete networkpolicy "sql-replay-${RUN}-egress" --ignore-not-found >/dev/null 2>&1 || true
}
trap cleanup EXIT

sed -e "s|__RUN__|${RUN}|g" -e "s|__NS__|${NS}|g" -e "s|__NODE__|${NODE}|g" \
    -e "s|__IMAGE__|${IMAGE}|g" -e "s|__DATABASE__|${DATABASE}|g" -e "s|__LABEL__|${LABEL}|g" \
    -e "s|__SPEED__|${SPEED}|g" -e "s|__WORKERS__|${WORKERS}|g" -e "s|__PROCESSES__|${PROCESSES}|g" \
    -e "s|__TRANSACTIONS__|${TRANSACTIONS}|g" \
    -e "s|__PREFLIGHT_SQL__|${PREFLIGHT_SQL//|/\\|}|g" \
    k8s/replay-pod.yaml.tmpl | kubectl apply -f -

${K} wait --for=condition=Ready "pod/${POD}" --timeout=300s
echo "copying capture into the pod"
kubectl cp "${CAPTURE}.gz" "${NS}/${POD}:/data/events.sqlite.gz" -c replay
${K} exec "${POD}" -c replay -- touch /data/ready
echo "replay started at $(date '+%H:%M:%S'); following pod log"

${K} logs -f "${POD}" -c replay &
LOGS_PID=$!
waited=0
until ${K} exec "${POD}" -c replay -- test -f /data/exit 2>/dev/null; do
  sleep 10
  waited=$((waited + 10))
  [ "${waited}" -lt "${TIMEOUT_S}" ] || { kill "${LOGS_PID}" 2>/dev/null || true; die "timeout after ${TIMEOUT_S}s"; }
done
kill "${LOGS_PID}" 2>/dev/null || true
wait "${LOGS_PID}" 2>/dev/null || true

mkdir -p "${OUT}"
# Stream files with exec + cat; errors are shown, and the pod is kept until every
# file has been copied (it only exits after /data/fetched exists).
fetch_failed=0
# The API server occasionally times out; retry each step so a single timeout does
# not lose a result file. "present"/"absent" is only trusted from a successful exec.
for file in exit preflight.txt summary.txt stderr.txt results.csv.gz; do
  state=""
  for attempt in 1 2 3 4 5; do
    state="$(${K} exec "${POD}" -c replay -- sh -c "test -f /data/${file} && echo present || echo absent" 2>/dev/null || true)"
    [ -n "${state}" ] && break
    sleep 5
  done
  case "${state}" in
    present)
      copied=0
      # kubectl exec can end a stream early without an error, so compare sizes.
      remote_size="$(${K} exec "${POD}" -c replay -- sh -c "wc -c < /data/${file}" 2>/dev/null | tr -d ' \r' || true)"
      for attempt in 1 2 3 4 5; do
        if ${K} exec "${POD}" -c replay -- cat "/data/${file}" > "${OUT}/${file}" \
           && [ -n "${remote_size}" ] && [ "$(wc -c < "${OUT}/${file}" | tr -d ' ')" = "${remote_size}" ]; then
          copied=1; break
        fi
        echo "note: copying ${file} incomplete (attempt ${attempt}), retrying" >&2
        sleep 5
        [ -n "${remote_size}" ] || remote_size="$(${K} exec "${POD}" -c replay -- sh -c "wc -c < /data/${file}" 2>/dev/null | tr -d ' \r' || true)"
      done
      [ "${copied}" -eq 1 ] || { echo "error: copying ${file} failed" >&2; fetch_failed=1; }
      ;;
    absent) echo "note: ${file} not present" ;;
    *) echo "error: could not check ${file}" >&2; fetch_failed=1 ;;
  esac
done
if [ "${fetch_failed}" -ne 0 ]; then
  if [ "${SQL_REPLAY_YES:-}" = "1" ]; then
    # Unattended: keep the pod so the files can still be copied by hand.
    trap - EXIT
    echo "error: some files could not be copied; pod ${NS}/${POD} and network policy sql-replay-${RUN}-egress are kept." >&2
    echo "Copy them with: kubectl -n ${NS} exec ${POD} -c replay -- cat /data/<file> > ${OUT}/<file>" >&2
    echo "Then delete: kubectl -n ${NS} delete pod ${POD}; kubectl -n ${NS} delete networkpolicy sql-replay-${RUN}-egress" >&2
    exit 1
  fi
  read -r -p "Some files could not be copied; the pod ${NS}/${POD} is still running. Press Enter to clean up. " _
fi
${K} exec "${POD}" -c replay -- touch /data/fetched || true

status="$(cat "${OUT}/exit" 2>/dev/null || echo "?")"
echo
echo "=== ${LABEL} (exit ${status}) ==="
cat "${OUT}/preflight.txt" 2>/dev/null || true
cat "${OUT}/summary.txt" 2>/dev/null || true
echo "results in ${OUT}/"
# sql-replay exits 1 when any statement failed; that is expected for this capture.
case "${status}" in 0|1) exit 0 ;; *) exit 1 ;; esac
