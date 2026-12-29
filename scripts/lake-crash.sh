#!/usr/bin/env bash
# The whole pipeline under fire. Traffic with schema changes flows Postgres -> capture ->
# Kafka -> writer -> Iceberg while the writer is made to die right before a commit (its
# data files written, the commit not), the writer and capture are killed without warning,
# and Kafka is restarted. Then the Iceberg changelog is checked against the truth log:
# every change once, nothing lost, nothing doubled.
set -euo pipefail
cd "$(dirname "$0")/.."
LAKESHORE=${LAKESHORE:-.venv/bin/lakeshore}
if [ "${FRESH:-0}" = 1 ]; then
  $LAKESHORE down --wipe >/dev/null 2>&1
  $LAKESHORE up >/dev/null
fi
out=runs/lake
rm -rf "$out" && mkdir -p "$out"
$LAKESHORE slots --drop lake >/dev/null

( while [ ! -f "$out/stop-capture" ]; do
    ./bin/capture -sink kafka -slot lake -batch 200 >>"$out/capture.log" 2>&1 || true
    sleep 1
  done ) &
capture=$!

# Each writer start is told to die before one of its first commits; later starts run clean.
( crashes=(3 1 4 2); i=0
  while [ ! -f "$out/stop-writer" ]; do
    n=${crashes[$i]:-0}; i=$((i + 1))
    $LAKESHORE write --batch 40 --every 0.5 --crash-before-commit "$n" >>"$out/writer.log" 2>&1 || true
    sleep 1
  done ) &
writer=$!
sleep 3

$LAKESHORE load --txns 3000 --rate 100 --ddl-every 500 --truth "$out/truth.jsonl" --quiet &
load=$!
sleep 6;  echo "kill writer";    pkill -9 -f "lakeshore write" || true
sleep 4;  echo "kill capture";   pkill -9 -f "slot lake" || true
sleep 4;  echo "restart kafka";  docker compose -f lab/compose.yaml restart kafka >/dev/null 2>&1
sleep 6;  echo "kill writer";    pkill -9 -f "lakeshore write" || true
wait "$load"

for _ in $(seq 60); do
  behind=$($LAKESHORE slots | awk '$1=="lake"{print $5}')
  [ "${behind%.*}" -lt 64 ] 2>/dev/null && break
  sleep 1
done
touch "$out/stop-capture"; pkill -TERM -f "slot lake" || true; wait "$capture" || true
touch "$out/stop-writer"; pkill -TERM -f "lakeshore write" || true; wait "$writer" || true
# Drain whatever is left, then check.
$LAKESHORE write --idle-exit 8 >>"$out/writer.log" 2>&1

echo "capture started $(grep -c streaming "$out/capture.log") times, writer started $(grep -c resuming "$out/writer.log") times"
echo "writer died before a commit $(grep -c 'crashing before commit' "$out/writer.log") times"
status=0
$LAKESHORE lake-check --truth "$out/truth.jsonl" || status=$?
$LAKESHORE slots --drop lake >/dev/null
exit $status
