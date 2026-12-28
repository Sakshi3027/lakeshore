#!/usr/bin/env bash
# Capture into Kafka while traffic with schema changes runs, and break things on the way:
# kill capture twice without warning and restart the Kafka broker in between. A small
# supervisor restarts capture whenever it dies, the way a process manager would. Then the
# topics are read back into transactions and checked against the truth log.
set -euo pipefail
cd "$(dirname "$0")/.."
LAKESHORE=${LAKESHORE:-.venv/bin/lakeshore}
if [ "${FRESH:-0}" = 1 ]; then
  # Start from an empty source so the run goes through every schema change.
  $LAKESHORE down --wipe >/dev/null 2>&1
  $LAKESHORE up >/dev/null
fi
out=runs/kafka
rm -rf "$out" && mkdir -p "$out"
$LAKESHORE slots --drop kafka >/dev/null
$LAKESHORE topics --reset >/dev/null

(
  while [ ! -f "$out/stop" ]; do
    ./bin/capture -sink kafka -slot kafka -batch 200 >>"$out/capture.log" 2>&1 || true
    sleep 1
  done
) &
supervisor=$!
sleep 3

$LAKESHORE load --txns 3000 --rate 100 --ddl-every 500 --truth "$out/truth.jsonl" --quiet &
load=$!
sleep 5;  echo "kill capture";   pkill -9 -f "slot kafka" || true
sleep 6;  echo "restart kafka";  docker compose -f lab/compose.yaml restart kafka >/dev/null 2>&1
sleep 8;  echo "kill capture";   pkill -9 -f "slot kafka" || true
wait "$load"

# Let capture catch up with the last transaction, then stop it cleanly.
for _ in $(seq 60); do
  behind=$($LAKESHORE slots | awk '$1=="kafka"{print $5}')
  [ "${behind:-x}" != "x" ] && [ "${behind%.*}" -lt 64 ] 2>/dev/null && break
  sleep 1
done
touch "$out/stop"
pkill -TERM -f "slot kafka" || true
wait "$supervisor" || true

echo "capture started $(grep -c streaming "$out/capture.log") times"
grep -iE "error|kafka:" "$out/capture.log" | tail -3 || true
status=0
$LAKESHORE capture-check --kafka --truth "$out/truth.jsonl" || status=$?
$LAKESHORE slots --drop kafka >/dev/null
exit $status
