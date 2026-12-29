# Chaos runs

Each run sends traffic with schema changes through the whole pipeline for a minute while a seeded random schedule of faults hits it, then drains and checks every promise with `lakeshore verify`. Rerun any of them with `lakeshore chaos --seeds <seed>`.

| seed | faults injected | restarts (capture / writer / mirror / load) | catch up | verify |
|---|---|---|---|---|
| 1 | restart-kafka, restart-source, restart-catalog, writer-dies-before-commit, kill-load, kill-capture, pause-storage, kill-writer, kill-mirror | 2 / 4 / 1 / 4 | 11.8s | every promise holds |
| 2 | kill-load, restart-source, writer-dies-before-commit, restart-kafka, restart-catalog, kill-mirror, pause-storage, kill-writer, kill-capture | 2 / 4 / 2 / 2 | 11.8s | every promise holds |
| 3 | kill-writer, restart-kafka, restart-source, kill-capture, pause-storage, writer-dies-before-commit, restart-catalog, kill-mirror, kill-load | 2 / 4 / 1 / 2 | 16.2s | every promise holds |
| 4 | kill-writer, kill-mirror, restart-source, restart-catalog, pause-storage, restart-kafka, kill-capture, writer-dies-before-commit, kill-load | 2 / 4 / 1 / 2 | 11.7s | every promise holds |
| 5 | kill-mirror, kill-load, kill-writer, kill-capture, pause-storage, restart-catalog, restart-source, restart-kafka, writer-dies-before-commit | 2 / 4 / 1 / 2 | 11.9s | every promise holds |

## What the last run checked

- **nothing lost**: 4354 of 4354 transactions in the changelog, 0 missing, 0 with wrong changes
- **nothing doubled**: 6596 changes, 0 written twice, 0 the source never made
- **order per row**: 2793 rows followed, 0 out of order
- **transactions whole**: 4354 transactions, 0 split across lake commits
- **kafka has everything**: 6744 messages, 0 repeats (allowed, readers drop them), 0 transactions missing, 0 incomplete
- **mirror equals source**: customers 397, orders 893, payments 799 rows equal the truth replay
- **mirror equals postgres**: every row equals Postgres right now
- **schema changes flow**: 5 schema changes in the mirrors
- **time travel**: 18 past mirror snapshots equal the replay up to what they applied
