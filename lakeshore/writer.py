"""The lake writer: Kafka change topics into the Iceberg changelog, exactly once.

Messages are gathered into whole source transactions. Complete transactions are
appended in batches, and each commit stores, in the same Iceberg snapshot, the Kafka
offsets to resume from. A crash before the commit leaves only unreferenced files;
a crash after it resumes past the batch. Either way nothing is written twice.

The offsets stored are the *safe* ones: for each partition, the oldest message of any
transaction that isn't complete yet, so a restart reads those messages again instead of
losing them. That means a restart can also re-read messages of transactions already in
the lake, and capture restarts put repeats in Kafka too. Both are dropped: anything at
or below the newest committed source position is looked up in the table first.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import signal
import time
from collections import defaultdict
from dataclasses import dataclass, field

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import In

from . import lake
from .config import Lab

Ident = tuple[int, int]  # (seq, part) inside a transaction


@dataclass
class Pending:
    count: int
    messages: dict[Ident, dict] = field(default_factory=dict)
    offsets: dict[tuple[str, int], int] = field(default_factory=dict)  # earliest offset per partition

    @property
    def complete(self) -> bool:
        return len(self.messages) == self.count


@dataclass
class Stats:
    commits: int = 0
    txns: int = 0
    changes: int = 0
    repeats: int = 0


class Writer:
    def __init__(self, lab: Lab | None = None, prefix: str = "shop", batch: int = 500, every: float = 2.0,
                 crash_before_commit: int = 0, quiet: bool = False) -> None:
        self.lab = lab or Lab()
        self.prefix = prefix
        self.batch = batch
        self.every = every
        self.crash_before_commit = crash_before_commit
        self.quiet = quiet
        self.table = lake.changes_table(lake.catalog(self.lab))
        self.offsets, self.end = lake.position(self.table)
        self.batch_no = int(lake.snapshot_props(self.table).get(lake.BATCH, "0"))
        self.newest = lake.snapshot_props(self.table).get(lake.NEWEST, "")
        self.pending: dict[int, Pending] = {}
        self.ready: list[int] = []
        self.position: dict[tuple[str, int], int] = {}
        self.stats = Stats()
        self.stop = False

    # kafka ------------------------------------------------------------------

    def _consumer(self) -> Consumer:
        consumer = Consumer({"bootstrap.servers": self.lab.kafka, "group.id": "lakeshore-writer",
                             "enable.auto.commit": False, "auto.offset.reset": "earliest", "log_level": 0})
        return consumer

    def _assign(self, consumer: Consumer) -> None:
        meta = consumer.list_topics(timeout=10)
        parts = []
        for name, topic in sorted(meta.topics.items()):
            if not name.startswith(self.prefix + ".") or "._" in name:
                continue
            for p in topic.partitions:
                start = self.offsets.get(f"{name}:{p}", OFFSET_BEGINNING)
                parts.append(TopicPartition(name, p, start))
        consumer.assign(parts)
        self.assigned = {(tp.topic, tp.partition) for tp in parts}

    def run(self, seconds: float | None = None, idle_exit: float | None = None) -> Stats:
        signal.signal(signal.SIGTERM, self._halt)
        signal.signal(signal.SIGINT, self._halt)
        consumer = self._consumer()
        self._assign(consumer)
        self._log(f"resuming at source position {self.end} with {len(self.offsets)} partition offsets")
        started = last_flush = last_data = time.monotonic()
        last_topics = started
        try:
            while not self.stop:
                now = time.monotonic()
                if seconds is not None and now - started > seconds:
                    break
                if idle_exit is not None and not self.pending and not self.ready and now - last_data > idle_exit:
                    break
                if now - last_topics > 10:
                    # Topics appear when capture first sees a table.
                    known = self.assigned
                    self._assign_new(consumer, known)
                    last_topics = now
                msgs = consumer.consume(2000, timeout=0.5)
                for msg in msgs:
                    if msg.error():
                        raise RuntimeError(msg.error())
                    self._take(msg)
                if msgs:
                    last_data = time.monotonic()
                if len(self.ready) >= self.batch or (self.ready and time.monotonic() - last_flush >= self.every):
                    self.flush()
                    last_flush = time.monotonic()
            if self.ready:
                self.flush()
        finally:
            consumer.close()
        self._log(f"stopped: {self.stats.commits} commits, {self.stats.txns} transactions, "
                  f"{self.stats.repeats} repeats dropped")
        return self.stats

    def _assign_new(self, consumer: Consumer, known: set) -> None:
        meta = consumer.list_topics(timeout=10)
        fresh = [TopicPartition(name, p, OFFSET_BEGINNING)
                 for name, topic in meta.topics.items()
                 if name.startswith(self.prefix + ".") and "._" not in name
                 for p in topic.partitions if (name, p) not in known]
        if fresh:
            consumer.incremental_assign(fresh)
            self.assigned |= {(tp.topic, tp.partition) for tp in fresh}

    def _take(self, msg) -> None:
        m = json.loads(msg.value())
        where = (msg.topic(), msg.partition())
        self.position[where] = msg.offset() + 1
        end = m["end"]
        p = self.pending.get(end)
        if p is None:
            p = self.pending[end] = Pending(count=m["count"])
        ident = (m["seq"], m.get("part", 0))
        if ident in p.messages:
            self.stats.repeats += 1
            return
        p.messages[ident] = m
        p.offsets.setdefault(where, msg.offset())
        if p.complete:
            self.ready.append(end)

    # iceberg ----------------------------------------------------------------

    def eligible(self) -> list[int]:
        # Hold back anything newer than a transaction still waiting for messages. A change to
        # a row always reaches us after every earlier change to the same row, so committing in
        # this order means each row's changes land in the lake in commit order.
        waiting = [e for e, p in self.pending.items() if not p.complete]
        limit = min(waiting) if waiting else None
        return sorted(e for e in set(self.ready) if limit is None or e < limit)

    def flush(self) -> None:
        ends = self.eligible()
        if not ends:
            return
        self.ready = [e for e in self.ready if e not in set(ends)]
        done = {e: self.pending.pop(e) for e in ends}
        # Anything at or below what's committed may already be in the lake: a re-read after
        # a restart, or a repeat capture put in Kafka. Look those up once, here.
        maybe = [e for e in ends if e <= self.end]
        if maybe:
            present = set(self.table.scan(row_filter=In("end", maybe), selected_fields=("end",))
                          .to_arrow().column("end").to_pylist())
            for e in present:
                del done[e]
                self.stats.repeats += 1
        rows = self._rows(done, self.batch_no + 1)
        offsets = self._safe_offsets()
        if self.crash_before_commit and self.stats.commits + 1 >= self.crash_before_commit:
            # Fault injection for the crash test: die after the data files exist but before
            # the commit that would make them part of the table.
            self._write_files_then_die(rows)
        if not rows.num_rows and offsets != self.offsets:
            # Only repeats this time: move the offsets past them all the same.
            lake.commit_offsets(self.table, offsets)
            self.offsets = offsets
        if rows.num_rows:
            new_end = max(self.end, max(done))
            newest = max([self.newest] + [t.isoformat() for t in rows.column("commit_time").to_pylist()])
            props = {lake.OFFSETS: json.dumps(offsets), lake.END: str(new_end), lake.BATCH: str(self.batch_no + 1),
                     lake.NEWEST: newest}
            for attempt in range(10):
                txn = self.table.transaction()
                txn.append(rows, snapshot_properties=props)
                try:
                    txn.commit_transaction()
                    break
                except CommitFailedException:
                    # Maintenance rewrote the table under us. Our rows aren't in; add them to
                    # the new state. Nobody else appends here, so there is nothing to merge.
                    if attempt == 9:
                        raise
                    time.sleep(0.5)
                    self.table.refresh()
            self.batch_no += 1
            self.newest = newest
            self.end = new_end
            self.offsets = offsets
            self.stats.commits += 1
            self.stats.txns += len(done)
            self.stats.changes += rows.num_rows
            if not self.quiet and self.stats.commits % 10 == 0:
                self._log(f"{self.stats.commits} commits, {self.stats.txns} transactions, at {self.end}")

    def _write_files_then_die(self, rows: pa.Table) -> None:
        txn = self.table.transaction()
        txn.append(rows)
        self._log("crashing before commit, as asked")
        os._exit(17)

    def _safe_offsets(self) -> dict[str, int]:
        """Per partition: the oldest message still waiting for its transaction, else our position."""
        safe = dict(self.position)
        for p in self.pending.values():
            for where, off in p.offsets.items():
                if off < safe.get(where, off + 1):
                    safe[where] = off
        merged = {f"{t}:{n}": off for (t, n), off in safe.items()}
        # Partitions we haven't read from since the restart keep their stored offset.
        for k, v in self.offsets.items():
            merged.setdefault(k, v)
        return merged

    def _rows(self, done: dict[int, Pending], batch: int) -> pa.Table:
        now = dt.datetime.now(dt.UTC)
        cols: dict[str, list] = defaultdict(list)
        for end in sorted(done):
            p = done[end]
            for seq in sorted({s for s, _ in p.messages}):
                first = p.messages[(seq, 0)]
                if first.get("rekey"):
                    second = p.messages[(seq, 1)]
                    op, key, row, before = "update", first["key"], second["row"], first["row"]
                else:
                    op, key, row, before = first["op"], first["key"], first["row"], first.get("before")
                cols["source_table"].append(first["table"])
                cols["op"].append(op)
                cols["end"].append(end)
                cols["seq"].append(seq)
                cols["xid"].append(first["xid"])
                cols["commit_lsn"].append(first["commit_lsn"])
                cols["commit_time"].append(dt.datetime.fromisoformat(first["commit_time"].replace("Z", "+00:00")))
                cols["key"].append(json.dumps(key, separators=(",", ":"), sort_keys=True))
                cols["row"].append(json.dumps(row, separators=(",", ":"), sort_keys=True, ensure_ascii=False))
                cols["before"].append(None if before is None else
                                      json.dumps(before, separators=(",", ":"), sort_keys=True, ensure_ascii=False))
                cols["schema"].append(first.get("schema"))
                cols["written_at"].append(now)
                cols["batch"].append(batch)
                cols["part"].append(0)
        return pa.Table.from_pydict({f.name: cols.get(f.name, []) for f in lake.ARROW_SCHEMA}, schema=lake.ARROW_SCHEMA)

    def _halt(self, *_):
        self.stop = True

    def _log(self, text: str) -> None:
        if not self.quiet:
            print(f"{dt.datetime.now():%H:%M:%S} {text}", flush=True)
