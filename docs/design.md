# lakeshore design

lakeshore copies every committed change in a Postgres database into Apache Iceberg tables, while the database keeps taking traffic. This page says what it promises, how each promise is kept, and how each one is checked. Later steps are built to match it.

## The promises

1. **Nothing is lost.** Every committed change in a published table reaches the lake, including changes made while any part of the pipeline was down.
2. **Nothing is doubled.** A change appears in the lake once, however many times a crash makes a part of the pipeline redo work.
3. **Order is kept per row.** The lake applies the changes to a row in the order Postgres committed them. A row updated twice never ends up with the first update.
4. **Transactions stay whole.** A lake reader never sees half of a source transaction.
5. **The mirror is the source.** At any committed lake snapshot, the mirror tables equal the source tables as of one source commit, row for row and value for value.
6. **Schema changes don't stop it.** Added, renamed and widened columns flow through without a restart or a rebuild.

Rows aborted in the source never appear. Changes to tables outside the publication are ignored.

## How each change travels

```
Postgres WAL -> replication slot -> capture -> Kafka -> lake writer -> Iceberg (changelog + mirror)
```

**Capture** reads the publication through a logical replication slot with `pgoutput`. Each change carries the source position (LSN) of its transaction's commit and its place inside that transaction. Capture produces to Kafka with an idempotent producer and only confirms a position back to Postgres after Kafka has acknowledged everything up to it. A crash before the confirm makes Postgres resend from the last confirmed position. That can repeat changes, never skip them. Promise 1 rests on this.

**Kafka** has one topic per source table, keyed by the row's primary key, so every change to a row lands in one partition in order. A primary key change is written as a delete of the old key and an insert of the new one, so both partitions hear about it.

**The lake writer** reads the topics, puts transactions back together, and appends whole transactions in batches to one Iceberg table, `shop.changes`, partitioned by source table. Each commit stores the Kafka offsets to resume from as snapshot properties of the same commit. On restart it reads them from the current snapshot and continues from there. A batch either commits with its offsets or not at all, so a crash can't write it twice. The stored offsets never pass a transaction that isn't complete yet, and anything read again after a restart, or repeated in Kafka by a capture restart, is at or below the newest committed source position and is looked up in the table before writing. Promise 2 rests on these together.

The lake has two kinds of table:

- the **changelog**, `shop.changes`, append only, one row per change with its operation and source position. This is history, and what time travel queries read. It is one table for all source tables because Iceberg commits one table at a time: a transaction that touched orders and payments can only land atomically if both changes are in the same commit.
- the **mirrors**, one per source table, the current state of that table, maintained from the changelog with upserts and deletes (step 5).

The writer only commits whole source transactions. Promise 4.

## The hard cases

These are the places CDC pipelines usually break. The load generator produces every one of them on purpose.

| Case | Why it's hard | What lakeshore does |
|---|---|---|
| Large values stored out of line (TOAST) | An update that doesn't touch a large column sends it as "unchanged", with no value | Keep the last known value from the mirror and fill it in |
| Primary key change | Keying on the new row alone leaves the old row behind forever | Delete the old key, insert the new one |
| Deletes | Without the old row, only the key is known | Tables use replica identity full, so deletes carry the whole row |
| Column added | Rows written before and after have different shapes | Schema versions travel with each change; Iceberg adds the column |
| Column renamed | Looks like a dropped column and a new one | Matched by column position and type across the schema change |
| Numeric widened | `12.30` becomes `12.3000` | Values compare as numbers, Iceberg widens the decimal |
| Timestamps in many zones | Easy to store local time and lose the offset | Everything is stored as UTC instants |
| Money near the column limit | Floats silently round | Decimals end to end, never floats |
| A replication slot nobody reads | Postgres keeps WAL forever and fills its disk | The slot's lag is watched, and the slot is capped |

## Schema changes, backfill and several writers

**Schema changes as data.** Postgres leaves DDL out of logical replication and only describes a table's new shape alongside that table's next change. An event trigger on `ALTER TABLE` writes the change into the published table `lakeshore_ddl`, inside the same transaction, with the table's full column list and the values Postgres keeps for rows that existed before a column was added (`attmissingval`). The change reaches the stream at exactly its own commit, and the mirrors change shape there, even for a table that sees no writes afterwards.

**Backfill.** Creating a slot can export a snapshot of the database at the slot's consistent point. Capture reads the published tables under that snapshot, through a cursor, as `snapshot` changes, then streams from the slot: everything committed before the consistent point is in the snapshot, everything after comes through the slot. A marker in the sink records the snapshot as complete; a capture that finds its slot without one drops the slot and retakes the snapshot, and a mirror that sees a snapshot from a new consistent point replaces its contents with it. The check replays the truth log with exactly the transactions the snapshot saw (by `txid_current_snapshot()`) and compares.

**Several writers.** Workers own a share of the partitions and write Parquet; one coordinator commits. Over a control topic, each round the coordinator asks what the workers hold, takes the transactions whose messages they hold all of between them (nothing newer than one still waiting), drops any already in the lake, has each worker write its share, and adds every file to one Iceberg commit with the merged offsets. An abandoned round leaves only orphan files; the workers offer the messages again. A key change split across two workers is two changelog rows sharing a position, read back as one update.

## The answer key

The load generator writes down every transaction it makes, before committing it, with its transaction id, and marks it once the commit succeeds. A transaction left unmarked by a crash is looked up in Postgres with `pg_xact_status`. Replaying the log from empty must give exactly the tables in Postgres; `lakeshore truth` checks this, and CI runs it after killing the generator mid-run. That is what makes it safe to use as the answer key for everything after it.

The checker (step 6) compares the lake against the answer key: the changelog must hold every committed change once and in order, and every mirror snapshot must equal the replay at that snapshot's source position. The crash tests (step 7) kill capture, Kafka, the writer and Postgres mid-stream, and the checker has to stay clean.

## Out of scope

- Tables without a primary key.
- Exactly-once delivery to readers other than the lake. Kafka topics are at least once by design; the lake is where duplicates are removed.
- Replicating DDL that drops or retypes columns in ways that lose data. lakeshore stops and says so instead of guessing.
