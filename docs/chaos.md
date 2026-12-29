# Chaos runs

Each run sends traffic with schema changes through the whole pipeline for a minute while a seeded random schedule of faults hits it and lake maintenance (compaction, snapshot expiry, orphan file deletion) runs the whole time, then drains and checks every promise with `lakeshore verify`. Rerun any of them with `lakeshore chaos --seeds <seed>`.

| seed | faults injected | restarts (capture / writer / mirror / load) | catch up | verify |
|---|---|---|---|---|
| 1 | restart-kafka, restart-source, restart-catalog, writer-dies-before-commit, kill-load, kill-capture, pause-storage, kill-writer, kill-mirror | 2 / 4 / 1 / 8 | 13.0s | every promise holds |
| 2 | kill-load, restart-source, writer-dies-before-commit, restart-kafka, restart-catalog, kill-mirror, pause-storage, kill-writer, kill-capture | 2 / 4 / 2 / 2 | 11.6s | every promise holds |
| 3 | kill-writer, restart-kafka, restart-source, kill-capture, pause-storage, writer-dies-before-commit, restart-catalog, kill-mirror, kill-load | 2 / 4 / 3 / 3 | 12.1s | every promise holds |
| 4 | kill-writer, kill-mirror, restart-source, restart-catalog, pause-storage, restart-kafka, kill-capture, writer-dies-before-commit, kill-load | 6 / 4 / 2 / 2 | 12.5s | every promise holds |
| 5 | kill-mirror, kill-load, kill-writer, kill-capture, pause-storage, restart-catalog, restart-source, restart-kafka, writer-dies-before-commit | 2 / 3 / 1 / 2 | 12.7s | every promise holds |

## What the last run checked

- **nothing lost**: 4308 of 4308 transactions in the changelog, 0 missing, 0 with wrong changes
- **nothing doubled**: 6478 changes, 0 written twice, 0 the source never made
- **order per row**: 2816 rows followed, 0 out of order
- **transactions whole**: 4308 transactions, 0 split across lake commits
- **kafka has everything**: 6603 messages, 0 repeats (allowed, readers drop them), 0 transactions missing, 0 incomplete
- **mirror equals source**: customers 410, orders 935, payments 795 rows equal the truth replay
- **mirror equals postgres**: every row equals Postgres right now
- **schema changes flow**: 5 schema changes in the mirrors
- **time travel**: 18 past mirror snapshots equal the replay up to what they applied
