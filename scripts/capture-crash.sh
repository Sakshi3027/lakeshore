#!/usr/bin/env bash
# Run traffic with every schema change while capture is killed twice without warning,
# then check that every transaction was captured exactly once, in order, value for value.
set -euo pipefail
cd "$(dirname "$0")/.."
LAKESHORE=${LAKESHORE:-.venv/bin/lakeshore}
if [ "${FRESH:-0}" = 1 ]; then
  # Start from an empty source so the run goes through every schema change.
  $LAKESHORE down --wipe >/dev/null 2>&1
  $LAKESHORE up >/dev/null
fi
out=runs/crash
rm -rf "$out" && mkdir -p "$out"
# A fresh slot starts at the current position, so it sees exactly this run's traffic.
$LAKESHORE slots --drop crash >/dev/null

start_capture() { ./bin/capture -out "$out/changes.jsonl" -slot crash >>"$out/capture.log" 2>&1 & echo $!; }

pid=$(start_capture)
sleep 2
$LAKESHORE load --txns 1500 --rate 150 --ddl-every 250 --truth "$out/truth.jsonl" --quiet &
load=$!
for pause in 3 4; do
  sleep "$pause"
  kill -9 "$pid"
  sleep 2
  pid=$(start_capture)
done
wait "$load"
sleep 3
kill -TERM "$pid"
wait "$pid" || true
grep -E "streaming|stopped" "$out/capture.log"
$LAKESHORE slots
status=0
$LAKESHORE capture-check --changes "$out/changes.jsonl" --truth "$out/truth.jsonl" || status=$?
$LAKESHORE slots --drop crash >/dev/null
exit $status
