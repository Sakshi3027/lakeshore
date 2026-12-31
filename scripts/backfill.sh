#!/usr/bin/env bash
# Backfill: start capture on a database that already has data, while writes keep coming.
# The first capture start is made to die halfway through copying the existing rows; the
# next one must notice the snapshot never finished, start it over, and hand off to the
# stream with no gap and no overlap. Then every promise is checked, plus the backfill
# itself: the copied rows must equal the truth log replayed with exactly the transactions
# the snapshot saw.
set -euo pipefail
cd "$(dirname "$0")/.."
LAKESHORE=${LAKESHORE:-.venv/bin/lakeshore}
if [ "${FRESH:-0}" = 1 ]; then
  $LAKESHORE down --wipe >/dev/null 2>&1
  $LAKESHORE up >/dev/null
fi
out=runs/backfill
rm -rf "$out" && mkdir -p "$out"
$LAKESHORE slots --drop backfill >/dev/null

echo "history before capture exists"
$LAKESHORE load --txns 1200 --rate 400 --ddl-every 400 --truth "$out/truth.jsonl" --quiet

# Writes keep coming while capture starts and copies what is already there.
$LAKESHORE load --txns 2000 --rate 100 --ddl-every 400 --truth "$out/truth.jsonl" --quiet &
load=$!
sleep 2
( first=1
  while [ ! -f "$out/stop" ]; do
    if [ $first = 1 ]; then die=3; first=0; else die=0; fi
    ./bin/capture -sink kafka -slot backfill -snapshot-chunk 100 -die-after-snapshot-chunks $die \
      >>"$out/capture.log" 2>&1 || true
    sleep 1
  done ) &
capture=$!
( while [ ! -f "$out/stop" ]; do $LAKESHORE write --batch 100 --every 0.5 --quiet >>"$out/writer.log" 2>&1 || true; sleep 1; done ) &
writer=$!
( while [ ! -f "$out/stop" ]; do $LAKESHORE mirror --follow 1 >>"$out/mirror.log" 2>&1 || true; sleep 1; done ) &
mirrors=$!
wait "$load"

for _ in $(seq 60); do
  behind=$($LAKESHORE slots | awk '$1=="backfill"{print $5}')
  [ "${behind%.*}" -lt 64 ] 2>/dev/null && break
  sleep 1
done
touch "$out/stop"
pkill -TERM -f "slot backfill" || true; pkill -TERM -f "lakeshore write" || true; pkill -TERM -f "lakeshore mirror" || true
wait "$capture" "$writer" "$mirrors" 2>/dev/null || true
$LAKESHORE write --idle-exit 8 --quiet >>"$out/writer.log" 2>&1
$LAKESHORE mirror >>"$out/mirror.log" 2>&1

grep -E "dying after|no completed snapshot|snapshot at" "$out/capture.log" || true
status=0
$LAKESHORE verify --truth "$out/truth.jsonl" --kafka --source --points 6 --json "$out/verify.json" || status=$?
$LAKESHORE slots --drop backfill >/dev/null
exit $status
