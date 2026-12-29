# lakeshore

**Copies every change in a live Postgres database into an Apache Iceberg lakehouse, and proves nothing was lost, doubled or reordered on the way.** lakeshore reads the write-ahead log, streams whole transactions through Kafka, writes them into Iceberg exactly once, and keeps typed mirror tables that equal the source, through schema changes, crashes and restarts.

Change data capture is the part of a data platform everyone needs and almost nobody tests properly. Most pipelines are trusted because the dashboard looks right. lakeshore keeps an answer key instead: every change the traffic generator makes is written down before it commits, and one command checks the whole lake against it, promise by promise.

**Every promise holds through chaos.** Each chaos run sends a minute of traffic with every schema change through the whole pipeline while a seeded random schedule kills each process without warning, makes the writer die between writing its files and committing them, restarts Kafka, Postgres and the Iceberg catalog, freezes the storage, and runs compaction and file cleanup underneath it all. Then `lakeshore verify` checks the result against the answer key. [Every run](docs/chaos.md), and CI runs a new seed on every push.

![lakeshore architecture](docs/img/architecture.png)

![A chaos run replayed: capture lag, writer lag and freshness over time, with each fault marked](docs/img/dashboard.png)

*Seed 1. The source restart (2) cuts capture off and the catalog restart (3) stalls the writer; the backlog drains, freshness stays within ten seconds through every fault after that, and the lake is fully caught up 3.5 seconds after traffic stops.*

| | |
|---|---|
| ![verify](docs/img/verify.png) | ![status](docs/img/status.png) |
| `lakeshore verify`: every promise in the design, checked against the answer key, including time travel to past snapshots. | `lakeshore status` mid traffic: what each stage hasn't caught up on yet, and how many seconds the lake trails Postgres. |

## What it does

| Problem | How lakeshore handles it |
|---|---|
| Knowing the copy is right | A truth log written by the traffic generator before each commit, with Postgres asked about any transaction a crash left unmarked. One command checks the lake against it |
| Getting every change out of Postgres | A Go capture service on a logical replication slot with `pgoutput`, holding each transaction until its commit and confirming a position only once it is durable downstream |
| Not losing changes when anything crashes | Postgres resends from the last confirmed position, Kafka holds every change at least once, and repeats are dropped by their position |
| Writing to the lake exactly once | Whole transactions per Iceberg commit, with the Kafka offsets to resume from stored in the same commit |
| A table you can query like the source | Typed mirror tables, one per source table, kept equal to Postgres from the changelog |
| Schema changes mid stream | Added columns, renamed columns and widened types flow into Iceberg without a restart, including filling defaults for rows that existed before |
| The cases that break CDC | Large values Postgres doesn't resend, primary key changes, deletes, money near its limits, timestamps in many zones |
| A lake that grows thousands of small files | Compaction, snapshot expiry and orphan file cleanup that are safe while the writer keeps committing |
| Seeing how far behind it is | Lag per stage and end to end freshness against Postgres's own commit timestamps, as a terminal screen, JSON and Prometheus metrics |
| Proving all of it under failure | A chaos harness with seeded random faults across every component, replayable by seed, in CI on every push |

## Results

**Chaos runs** ([docs/chaos.md](docs/chaos.md)). Nine faults per run, one of each kind, at random moments, with maintenance running throughout.

| Seed | Restarts (capture / writer / mirror / load) | Worst freshness | Caught up after traffic | Verify |
|---|---|---|---|---|
| 1 | 2 / 4 / 3 / 8 | 9.1 s | 3.5 s | every promise holds |
| 2 | 2 / 4 / 1 / 2 | 18.7 s | 3.5 s | every promise holds |
| 3 | 2 / 4 / 1 / 3 | 18.7 s | 6.0 s | every promise holds |
| 4 | 5 / 4 / 2 / 2 | 22.6 s | 2.5 s | every promise holds |
| 5 | 2 / 4 / 2 / 2 | 13.4 s | 3.0 s | every promise holds |

Each run then checks nine promises: nothing lost, nothing doubled, each row's changes in commit order, every transaction in a single lake commit, Kafka complete, the mirrors equal to the truth replay and to Postgres, every schema change in the mirrors, and past mirror snapshots equal to the replay up to what they had applied.

**What the checks caught while building it.** Every one of these was found by a check failing, fixed, and is now covered by a test or a chaos run.

| Found by | What was wrong |
|---|---|
| The truth log check, on the first day | Every generated transaction was running inside one long transaction, so a crash would have thrown away the whole run. The answer key would have been wrong |
| The mirror check | The writer could commit a newer transaction before an older one still waiting for its messages from another partition. Harmless for history, but a mirror could end up with an older value. The writer now never commits past a waiting transaction |
| Time travel, the first time it ran | Rewriting a mirror is a delete snapshot then an append snapshot in one commit, and both were tagged as finished states, so time travel could land on an empty table |
| Time travel again | Replaying the truth log rewrote rows inside the log itself on a column rename, so a second replay saw a different history |
| Chaos, seed 3 | Capture only confirmed positions of transactions it wrote, so WAL for anything outside the published tables was never released and Postgres would keep it forever |
| Chaos, after restarts | The traffic generator's schema change schedule started over on every restart, so some runs never reached the later schema changes |
| Testing Iceberg directly | A compaction racing the writer is refused by Iceberg rather than losing rows, but the writer, the mirrors and maintenance all had to expect that refusal |

## How it works

1. **Traffic.** The load generator runs a small shop: customers, orders and payments, with nulls, emoji, nested JSON, 30 KB notes, money near its column limit, timestamps in nine zones, payments whose primary key changes, and five schema changes along the way. Every transaction goes into the truth log before it commits.
2. **Capture.** A Go service streams the publication from a replication slot. Each transaction is held until its commit, then sent to Kafka, one topic per table, keyed by primary key, with its commit position, its place in the transaction and how many changes the transaction has. Postgres is told a position only after Kafka acknowledges everything up to it.
3. **Write.** The lake writer rebuilds whole transactions across topics, drops repeats, and appends them to the Iceberg changelog in batches, with the Kafka offsets to resume from in the same commit.
4. **Mirror.** For each source table, the net effect of the new changelog rows per primary key is applied in commit order, schema changes included, and committed with the changelog batch it reflects.
5. **Maintain.** Compaction, snapshot expiry and orphan cleanup run alongside, and back off when they lose a race with a writer.
6. **Verify.** `lakeshore verify` replays the truth log and checks the changelog, Kafka, the mirrors, Postgres and past snapshots against it.

## Asking the lake

`lakeshore query` puts the lake in DuckDB: `changes` is the changelog, and `customers`, `orders` and `payments` are the mirrors. `--as-of` reads every table at the snapshot that was current at that moment.

![The same question asked of the lake mid run and now](docs/img/time-travel.png)

`row-history` shows every change to one order in commit order, `changes-per-minute` counts the traffic per table, and any SQL works.

## Key design decisions

- **An answer key before a pipeline.** The truth log came first, and was itself checked against Postgres through a crash, before any of the pipeline existed. Everything after it is graded, not eyeballed.
- **Confirm only what is durable.** Capture resumes from the replication slot, not from the newest message in Kafka: a crash in the middle of a batch can leave half a transaction in Kafka, and skipping past it would lose the other half. Kafka is allowed repeats; the lake is not.
- **One changelog table.** Iceberg commits one table at a time, so a transaction that touched orders and payments can only land atomically if both changes are in the same commit.
- **The position lives in the commit.** The writer stores its Kafka offsets as properties of the Iceberg snapshot that holds the data. There is no second place for them to disagree with.
- **Decimals with a fixed scale.** Iceberg can widen a decimal's precision but never change its scale, so money is stored as `decimal(38, 10)`, and widening `numeric(12,2)` to `numeric(18,4)` in the source costs nothing.
- **Defaults come from Postgres.** A column added with a default changes every existing row without sending a single change. The mirror reads the value Postgres keeps for those rows (`attmissingval`) instead of guessing.
- **Faults by seed.** Chaos schedules are random but seeded, so a failure in CI can be replayed exactly on a laptop.

## Limitations

- **One of everything.** One Postgres, one Kafka broker, one writer and one mirror process. Scaling the writer means splitting the topics between writers, and the transaction reassembly that makes the lake atomic would need to cross them.
- **A quiet table learns about its new columns late.** Postgres only describes a table's new shape alongside that table's next change, so a column added to a table that then sees no writes appears in the mirror with its next change. The checks report this instead of hiding it.
- **Drops and incompatible type changes stop the mirror.** A column changing kind is refused rather than guessed. A dropped column stays in the mirror, empty for new rows.
- **Tables need a primary key**, and `TRUNCATE` on a published table stops capture on purpose.
- **Mirrors are rewritten in place**, copy on write, which is right for tables this size and would move to merge on read with delete files for large ones.
- **Local only.** S3 compatible storage, a SQL catalog and Kafka in Docker, so it runs anywhere for free; the same code points at real S3 and a managed catalog through configuration.

## Tech stack

Go (pglogrepl, pgx, franz-go), Python (psycopg, pyiceberg, PyArrow, confluent-kafka, DuckDB), PostgreSQL 17 logical replication, Apache Kafka in KRaft mode, Apache Iceberg with a SQL catalog, SeaweedFS as S3 compatible storage, Prometheus metrics, Docker Compose, Playwright for the screenshots, GitHub Actions.

## Repository map

| Path | What's there |
|---|---|
| `capture/` | The Go capture service: replication, decoding, file and Kafka sinks, metrics |
| `lakeshore/workload.py`, `loadgen.py`, `truth.py` | The shop's traffic and the answer key |
| `lakeshore/writer.py`, `lake.py` | Kafka into the Iceberg changelog, exactly once |
| `lakeshore/mirror.py` | Typed mirror tables, schema changes included |
| `lakeshore/maintain.py` | Compaction, snapshot expiry, orphan files |
| `lakeshore/checks.py`, `capturecheck.py`, `verify.py`, `topics.py` | Every promise, checked against the answer key |
| `lakeshore/chaos.py` | Seeded faults across the whole pipeline |
| `lakeshore/status.py`, `dashboard.py`, `query.py` | Lag and freshness, the run replay page, DuckDB over the lake |
| `lab/` | Postgres, the catalog database, Kafka and storage in Docker Compose |
| `docs/` | The design, every chaos run, the dashboard and screenshots |

## Run it locally

Needs Docker, Python 3.11+ and Go 1.25+. Everything is local and free.

```bash
make venv && make capture-build
make up              # Postgres, Kafka, S3 storage and the Iceberg catalog, checked usable

make capture-kafka   # in one terminal: the WAL into Kafka
make write           # in another: Kafka into the Iceberg changelog
make mirror          # one typed table per source table
make load            # a minute of shop traffic, written to the truth log

lakeshore verify --kafka --source       # every promise, one report
lakeshore status                         # lag per stage, freshness
lakeshore query orders-as-of --as-of 2026-12-28T23:52:45   # time travel
make chaos                               # five seeded chaos runs, docs/chaos.md
```

## Tests

```bash
pytest -q                       # the planner against a strict fake database, the truth log and its replay,
                                # the capture, Kafka and changelog checks, writer ordering, mirror schema
                                # changes, chaos schedules, status and the dashboard
cd capture && go test ./...     # value decoding, unchanged large values, key changes, the file sink after a torn write
```

CI runs both, then starts the whole lab, checks the truth log through a killed generator, crash tests capture into a file and into Kafka, and runs a chaos seed.

See [docs/design.md](docs/design.md) for the promises and how each is kept.
