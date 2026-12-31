# Chaos runs

Each run sends traffic with schema changes through the whole pipeline for a minute while a seeded random schedule of faults hits it and lake maintenance (compaction, snapshot expiry, orphan file deletion) runs the whole time, then drains and checks every promise with `lakeshore verify`. Rerun any of them with `lakeshore chaos --seeds <seed>`.

| seed | writers | faults injected | restarts (capture / writers / mirror / load) | catch up | verify |
|---|---|---|---|---|---|
| 1 | 1 | restart-kafka, restart-source, restart-catalog, writer-dies-before-commit, kill-load, kill-capture, pause-storage, kill-writer, kill-mirror | 2 / 4 / 1 / 8 | 1.0s | every promise holds |
| 2 | 1 | kill-load, restart-source, writer-dies-before-commit, restart-kafka, restart-catalog, kill-mirror, pause-storage, kill-writer, kill-capture | 2 / 4 / 2 / 2 | 3.0s | every promise holds |
| 3 | 1 | kill-writer, restart-kafka, restart-source, kill-capture, pause-storage, writer-dies-before-commit, restart-catalog, kill-mirror, kill-load | 1 / 3 / 4 / 5 | 4.5s | every promise holds |
| 4 | 1 | kill-writer, kill-mirror, restart-source, restart-catalog, pause-storage, restart-kafka, kill-capture, writer-dies-before-commit, kill-load | 6 / 4 / 2 / 2 | 3.5s | every promise holds |
| 5 | 1 | kill-mirror, kill-load, kill-writer, kill-capture, pause-storage, restart-catalog, restart-source, restart-kafka, writer-dies-before-commit | 2 / 3 / 1 / 2 | 2.5s | every promise holds |
| 1 | 2 workers + coordinator | restart-kafka, restart-source, restart-catalog, writer-dies-before-commit, kill-load, kill-capture, pause-storage, kill-writer, kill-mirror | 2 / 4 / 3 / 8 | 3.5s | every promise holds |
| 2 | 2 workers + coordinator | kill-load, restart-source, writer-dies-before-commit, restart-kafka, restart-catalog, kill-mirror, pause-storage, kill-writer, kill-capture | 2 / 4 / 2 / 2 | 1.5s | every promise holds |
| 3 | 2 workers + coordinator | kill-writer, restart-kafka, restart-source, kill-capture, pause-storage, writer-dies-before-commit, restart-catalog, kill-mirror, kill-load | 1 / 5 / 2 / 6 | 3.5s | every promise holds |

## What the last run checked

- **nothing lost**: 3669 of 3669 transactions in the changelog, 0 missing, 0 with wrong changes
- **nothing doubled**: 5658 changes, 0 written twice, 0 the source never made
- **order per row**: 2410 rows followed, 0 out of order
- **transactions whole**: 3673 transactions, 0 split across lake commits
- **kafka has everything**: 5658 messages, 0 repeats (allowed, readers drop them), 0 transactions missing, 0 incomplete
- **mirror equals source**: customers 363, orders 784, payments 637 rows equal the truth replay
- **mirror equals postgres**: every row equals Postgres right now
- **schema changes flow**: 4 of 4 captured at their own commit, 4 schema changes in the mirrors
- **backfill exact**: 0 existing rows copied at 0/1961880, equal to the 0 transactions the snapshot saw, 0 copied twice
- **time travel**: 18 past mirror snapshots equal the replay up to what they applied
