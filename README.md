# lakeshore

Change data capture from Postgres into an Apache Iceberg lakehouse. Every committed change reaches the lake once, in order, through crashes, and a checker proves it against an answer key.

Built step by step. The full write up lands with the last step.

## Running it

```
make venv
make up        # Postgres, Kafka, S3 storage and the Iceberg catalog, all local
make load      # a minute of shop traffic, with schema changes, written to runs/truth.jsonl
make truth     # replay the truth log and check it equals Postgres

make capture         # read the WAL into runs/changes.jsonl, whole transactions at a time
make capture-check   # every captured transaction against the truth log
make capture-crash   # traffic with schema changes while capture is killed twice, then the check
make capture-kafka   # the same capture, into one Kafka topic per table
make kafka-crash     # kill capture twice and restart the broker mid-run, read the topics back, check
make write           # Kafka into the Iceberg changelog, exactly once
make lake-check      # the changelog against the truth log
make lake-crash      # the whole pipeline while the writer dies before commits and everything else is killed
make mirror          # apply the changelog to one typed Iceberg table per source table
make mirror-check    # the mirrors against the truth log replay and against Postgres
make verify          # every promise, one report
make chaos           # the whole pipeline under seeded random faults, five seeds
make maintain        # compact files, expire old snapshots, delete orphan files
make query SQL=...   # SQL over the lake with DuckDB, now or --as-of any moment
make status          # how far behind each stage is, and how fresh the lake is
make dashboard       # a page that replays a chaos run: faults, lag and freshness over time
```

## Capture

`capture/` is a Go service that reads the source through a logical replication slot with `pgoutput`. It buffers each transaction until its commit, writes it to a sink, and only tells Postgres it is done with a position once the sink has made it durable. Killed at any moment, it restarts from the last position it confirmed, drops the transactions it already has, and carries on.

It handles the cases that usually break CDC: large values Postgres doesn't resend on updates that didn't touch them, primary key changes, deletes with the full old row, columns added and renamed mid-stream, money as exact decimals, and timestamps as UTC instants whatever zone they were written in.

See [docs/design.md](docs/design.md) for what lakeshore promises and how each promise is checked.

## Kafka

With `-sink kafka`, each change goes to `shop.<table>`, keyed by primary key, so every change to a row lands on one partition in order. A primary key change goes out as a delete on the old key and an insert on the new one. Every message carries its transaction's commit position, its place in the transaction and how many changes the transaction has, so a reader can put transactions back together across topics. Table shapes are kept on a compacted `shop._schemas` topic and each message names the one it was written with.

Capture only confirms a position to Postgres after Kafka has acknowledged everything up to it, using an idempotent producer. After a crash Postgres resends from there, so Kafka holds every change at least once, and the repeats are dropped by their position. It resumes from the slot rather than from the newest message in Kafka on purpose: a crash in the middle of a batch can leave half a transaction in Kafka, and skipping past it would lose the other half.

## The lake

`lakeshore write` reads the change topics, puts transactions back together, and appends whole transactions to one Iceberg table, `shop.changes`, partitioned by source table. Every commit stores the Kafka offsets to resume from in the same Iceberg snapshot, so the data and the position it was read up to land together or not at all. A crash before a commit leaves only files nothing points to; a crash after it resumes past the batch.

The offsets it stores never pass a transaction that isn't complete yet, so a restart reads those messages again instead of losing them. Anything a restart reads twice, and any repeat capture left in Kafka, is at or below the newest committed source position, and is looked up in the table and dropped before it can be written again.

One changelog table for all source tables is deliberate: Iceberg commits one table at a time, so a transaction that touched orders and payments can only land atomically if both changes go into the same commit.

## Mirrors

`lakeshore mirror` keeps one typed Iceberg table per source table, `shop.customers`, `shop.orders` and `shop.payments`, equal to the source. It reads the changelog rows it hasn't applied yet (the writer stamps each row with its commit number), works out the net effect per primary key in commit order, and commits that together with the commit number it applied up to. A crash before the commit changes nothing, so each change is applied once.

The writer makes this safe by never committing a transaction while an older one is still waiting for messages: every change to a row reaches it after the earlier changes to that row, so each row's history lands in the lake in order.

Schema changes in the source become Iceberg schema changes in the same commit. A renamed column keeps its Iceberg field and its history. An added column is added, and when it came with a default, the rows that already existed are filled in with the value Postgres keeps for them (`attmissingval`), because Postgres never sends a change for those rows. Iceberg can widen a decimal but not change its scale, so every numeric column is stored as `decimal(38, 10)`, and the money column widening from `numeric(12,2)` to `numeric(18,4)` costs nothing.

Postgres only describes a table's new shape alongside that table's next change, so a column added to a table that then goes quiet shows up in the mirror with its next change. The check says so instead of hiding it.

## One report

`lakeshore verify` checks every promise in [docs/design.md](docs/design.md) against one truth log and prints one line each: nothing lost, nothing doubled, each row's changes in commit order, every transaction in one lake commit, the mirrors equal to the truth replay and to Postgres, schema changes in the mirrors, and time travel. For time travel it reads past mirror snapshots, works out from the changelog exactly which source transactions each one had applied, replays the truth log with only those, and compares. `--json` writes the same report for CI, which keeps it as a build artifact.

The time travel check found a real problem the first time it ran. Rewriting a mirror (to fill a new column for old rows) is a delete snapshot followed by an append snapshot in one commit, and both carried the "applied through" tag, so a reader time travelling to the first would see an empty table. Only the final snapshot of a commit is tagged now.

## Chaos

`lakeshore chaos` runs everything at once: the load generator, capture, the writer and the mirrors, each under a supervisor that restarts it when it dies. While a minute of traffic with every schema change flows, a seeded random schedule of faults hits it: processes killed without warning, the writer dying between writing its files and committing them, Kafka restarting, Postgres itself restarting, the Iceberg catalog database restarting mid-commit, and the storage freezing. Then it drains and runs `lakeshore verify`. The same seed always gives the same schedule. [docs/chaos.md](docs/chaos.md) has every run; CI runs a new seed on every push.

It found one real problem. Capture only confirmed positions of transactions it had written, so when Postgres wrote WAL for anything outside the published tables, the slot never moved past it, and Postgres would keep that WAL forever. Capture now also confirms the position a keepalive reports whenever nothing is buffered or unflushed: a keepalive arrives after every message before it, so everything up to it is either durable or wasn't for us.

## Keeping the lake healthy

A lake written every half second ends up with thousands of tiny files, a snapshot for every commit, and files a crashed writer left behind that nothing points to. `lakeshore maintain` deals with all three, safely while the writer and the mirrors keep committing:

- **Compaction** rewrites a table's small files into a few large ones, as an overwrite built on the snapshot it read. If the writer or a mirror commits in the meantime, Iceberg refuses the compaction instead of losing their rows, and it tries again next round. The new snapshot carries the same positions as the one it replaced, because the writer resumes from there.
- **Snapshot expiry** drops snapshots older than the retention window but always keeps the newest few, so time travel still has somewhere to go.
- **Orphan cleanup** deletes data files no live snapshot points to, but never one younger than a safety age: a file the writer is about to commit looks exactly like an orphan until the commit lands. It checks again right before deleting.

The chaos runs keep maintenance going the whole time, much more aggressively than anyone would in production, and every promise still holds.

## Asking the lake questions

`lakeshore query` puts the lake in DuckDB: `changes` is the changelog, and `customers`, `orders` and `payments` are the mirrors. `--as-of` reads every table at the snapshot that was current at that moment.

```
lakeshore query "select count(*) from orders where status = 'paid'"
lakeshore query orders-as-of --as-of 2026-12-28T23:03:51     # orders by status, as the lake had them then
lakeshore query row-history                                   # every change to the busiest order, in commit order
lakeshore query changes-per-minute                            # inserts, updates and deletes per table per minute
lakeshore query examples                                      # the SQL behind those three
```

## Watching it

`lakeshore status` shows every stage on one screen: how much WAL the slot hasn't confirmed, how many Kafka messages the writer hasn't committed, which changelog commit each mirror has applied, and **freshness**: how many seconds each part of the lake trails the newest commit in Postgres. Freshness uses Postgres's own commit timestamps, so it covers the whole path from the source commit to the mirror, and it is zero when the source is idle and the lake has caught up. `--json` and `--prometheus` give the same numbers to machines, `lakeshore metrics` serves them for Prometheus to scrape, and capture serves its own counters with `-metrics :9201`.

Every chaos run samples these once a second, and `lakeshore dashboard` turns a run into a page that replays it:

![a chaos run replayed: capture lag, writer lag and freshness over time, with each fault marked](docs/img/dashboard.png)

In this run the source restart (2) cut capture off for ten seconds and the catalog restart (3) stopped the writer for a few more. Then the backlog drained, freshness stayed within ten seconds through every fault after that, and the lake was fully caught up 3.5 seconds after traffic stopped. Open [docs/dashboard/index.html](docs/dashboard/index.html) locally for the interactive version with a crosshair and the raw samples.
