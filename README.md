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
```

## Capture

`capture/` is a Go service that reads the source through a logical replication slot with `pgoutput`. It buffers each transaction until its commit, writes it to a sink, and only tells Postgres it is done with a position once the sink has made it durable. Killed at any moment, it restarts from the last position it confirmed, drops the transactions it already has, and carries on.

It handles the cases that usually break CDC: large values Postgres doesn't resend on updates that didn't touch them, primary key changes, deletes with the full old row, columns added and renamed mid-stream, money as exact decimals, and timestamps as UTC instants whatever zone they were written in.

See [docs/design.md](docs/design.md) for what lakeshore promises and how each promise is checked.
