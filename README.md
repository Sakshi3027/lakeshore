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
