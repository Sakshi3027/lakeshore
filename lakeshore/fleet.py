"""Several lake writers, one commit: workers split the partitions, a coordinator commits.

One writer reading every partition is the simplest way to land whole transactions, and
the first thing to run out of room. Here each worker owns a share of the partitions, reads
them, and writes Parquet files; a coordinator turns the workers' files into one Iceberg
commit. A transaction spread over partitions owned by different workers still lands in a
single commit, because only the coordinator commits and it only takes complete ones.

They talk over a Kafka topic, `<prefix>._control`, in rounds:

    coordinator  count     round r          what do you hold?
    workers      counts    per position: how many of its messages I hold, and how many it has
    coordinator  write     positions S      write these; drop D, they are already in the lake
    workers      written   files, offsets   files are in storage, nothing is committed yet
    coordinator  committed round r          one Iceberg commit: every file, merged offsets

S is every transaction whose messages the workers hold all of between them, and nothing
newer than one still waiting, the same rule the single writer follows. Each file and the
offsets to resume from land in the same commit, so a crash anywhere is safe:

- a worker that dies before `written`: the round is abandoned, its files are orphans for
  maintenance, and it resumes from the committed offsets of its partitions;
- a round abandoned for any reason: the workers put the messages back and offer them
  again in the next round;
- a coordinator that dies after committing but before saying so: the workers offer the
  messages again, and the coordinator finds them already in the lake and drops them.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import signal
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import In

from . import lake
from .config import Lab


def owner(topic: str, partition: int, workers: int) -> int:
    """Which worker reads a partition. Each topic's partitions go round the workers in turn,
    starting from a point picked by hashing the topic name, so every topic is spread evenly
    and the answer never depends on which other topics exist yet."""
    start = int.from_bytes(hashlib.sha256(topic.encode()).digest()[:8], "big")
    return (start + partition) % workers


class Control:
    """The control topic: one partition, everyone reads from where they joined."""

    def __init__(self, lab: Lab, prefix: str, name: str) -> None:
        self.topic = f"{prefix}._control"
        admin = AdminClient({"bootstrap.servers": lab.kafka, "log_level": 0})
        if self.topic not in admin.list_topics(timeout=10).topics:
            for fut in admin.create_topics([NewTopic(self.topic, 1, 1)]).values():
                try:
                    fut.result()
                except Exception:  # noqa: BLE001 - someone else created it first
                    pass
        self.producer = Producer({"bootstrap.servers": lab.kafka, "enable.idempotence": True, "log_level": 0})
        self.consumer = Consumer({"bootstrap.servers": lab.kafka, "group.id": f"lakeshore-{name}",
                                  "enable.auto.commit": False, "log_level": 0})
        self.consumer.assign([TopicPartition(self.topic, 0, OFFSET_END)])

    def send(self, msg: dict) -> None:
        self.producer.produce(self.topic, json.dumps(msg).encode())
        self.producer.flush(10)

    def poll(self, timeout: float) -> list[dict]:
        out = []
        for m in self.consumer.consume(500, timeout=timeout):
            if not m.error():
                out.append(json.loads(m.value()))
        return out

    def close(self) -> None:
        self.consumer.close()


# --- worker --------------------------------------------------------------------


@dataclass
class Held:
    msg: dict
    where: tuple[str, int]
    offset: int


@dataclass
class Worker:
    index: int
    workers: int
    lab: Lab = field(default_factory=Lab)
    prefix: str = "shop"
    quiet: bool = False

    def __post_init__(self) -> None:
        self.table = lake.changes_table(lake.catalog(self.lab))
        self.offsets, _ = lake.position(self.table)
        self.held: dict[int, dict[tuple[int, int], Held]] = defaultdict(dict)
        self.written: dict[str, dict[int, dict]] = {}  # round -> what it took, until committed
        self.position: dict[tuple[str, int], int] = {}
        self.assigned: set[tuple[str, int]] = set()
        self.stop = False

    def log(self, text: str) -> None:
        if not self.quiet:
            print(f"{dt.datetime.now():%H:%M:%S} worker {self.index}: {text}", flush=True)

    def assign(self, consumer: Consumer) -> None:
        meta = consumer.list_topics(timeout=10)
        fresh = []
        for name, t in sorted(meta.topics.items()):
            if not name.startswith(self.prefix + ".") or "._" in name:
                continue
            for p in t.partitions:
                if (name, p) in self.assigned or owner(name, p, self.workers) != self.index:
                    continue
                fresh.append(TopicPartition(name, p, self.offsets.get(f"{name}:{p}", OFFSET_BEGINNING)))
                self.assigned.add((name, p))
        if fresh:
            consumer.incremental_assign(fresh)
            self.log(f"reading {', '.join(f'{tp.topic}:{tp.partition}' for tp in fresh)}")

    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "stop", True))
        control = Control(self.lab, self.prefix, f"worker-{self.index}-{uuid.uuid4().hex[:6]}")
        consumer = Consumer({"bootstrap.servers": self.lab.kafka, "group.id": f"lakeshore-worker-{self.index}",
                             "enable.auto.commit": False, "log_level": 0})
        self.assign(consumer)
        last_assign = time.monotonic()
        try:
            while not self.stop:
                for m in consumer.consume(2000, timeout=0.2):
                    if m.error():
                        raise RuntimeError(m.error())
                    self.take(m)
                for msg in control.poll(0.05):
                    self.handle(msg, control)
                if time.monotonic() - last_assign > 5:
                    self.assign(consumer)
                    last_assign = time.monotonic()
        finally:
            consumer.close()
            control.close()

    def take(self, m) -> None:
        v = json.loads(m.value())
        where = (m.topic(), m.partition())
        self.position[where] = m.offset() + 1
        self.held[v["end"]].setdefault((v["seq"], v.get("part", 0)), Held(v, where, m.offset()))

    def restore(self) -> None:
        """Put back what an unconfirmed round took: it will be offered again."""
        for taken in self.written.values():
            for end, msgs in taken.items():
                self.held[end].update(msgs)
        self.written.clear()

    def handle(self, msg: dict, control: Control) -> None:
        kind, rnd = msg.get("type"), msg.get("round")
        if kind == "count":
            self.restore()
            counts = {str(e): [len(h), next(iter(h.values())).msg["count"]] for e, h in self.held.items() if h}
            control.send({"type": "counts", "round": rnd, "worker": self.index, "counts": counts})
        elif kind == "write":
            for e in msg["drop"]:
                self.held.pop(e, None)
            taken = {e: self.held.pop(e) for e in msg["ends"] if e in self.held}
            files, newest = self.write_files(taken, msg["batch"])
            self.written[rnd] = taken
            control.send({"type": "written", "round": rnd, "worker": self.index, "files": files,
                          "offsets": self.safe_offsets(), "newest": newest})
        elif kind == "committed":
            self.written.pop(rnd, None)
        elif kind == "abort":
            self.restore()

    def safe_offsets(self) -> dict[str, int]:
        """For each of my partitions: the oldest message not yet written, else my position."""
        safe = dict(self.position)
        pools = list(self.held.values()) + [h for taken in self.written.values() for h in taken.values()]
        for pool in pools:
            for h in pool.values():
                if h.offset < safe.get(h.where, h.offset + 1):
                    safe[h.where] = h.offset
        out = {f"{t}:{p}": off for (t, p), off in safe.items()}
        for k, v in self.offsets.items():
            t, p = k.rsplit(":", 1)
            if (t, int(p)) in self.assigned:
                out.setdefault(k, v)
        return out

    def write_files(self, taken: dict[int, dict], batch: int) -> tuple[list[str], str]:
        now = dt.datetime.now(dt.UTC)
        by_table: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(list))
        newest = ""
        for end in sorted(taken):
            for (seq, part), h in sorted(taken[end].items()):
                m = h.msg
                cols = by_table[m["table"]]
                commit = dt.datetime.fromisoformat(m["commit_time"].replace("Z", "+00:00"))
                newest = max(newest, commit.isoformat())
                for name, value in (
                    ("source_table", m["table"]), ("op", m["op"]), ("end", end), ("seq", seq), ("xid", m["xid"]),
                    ("commit_lsn", m["commit_lsn"]), ("commit_time", commit),
                    ("key", json.dumps(m["key"], separators=(",", ":"), sort_keys=True)),
                    ("row", json.dumps(m["row"], separators=(",", ":"), sort_keys=True, ensure_ascii=False)),
                    ("before", None if m.get("before") is None else
                     json.dumps(m["before"], separators=(",", ":"), sort_keys=True, ensure_ascii=False)),
                    ("schema", m.get("schema")), ("written_at", now), ("batch", batch), ("part", part),
                ):
                    cols[name].append(value)
        files = []
        base = self.table.location().rstrip("/")
        for table, cols in by_table.items():
            data = pa.Table.from_pydict({f.name: cols[f.name] for f in lake.ARROW_SCHEMA}, schema=lake.ARROW_SCHEMA)
            path = f"{base}/data/source_table={table}/w{self.index}-{uuid.uuid4().hex}.parquet"
            with self.table.io.new_output(path).create() as f:
                pq.write_table(data, f)
            files.append(path)
        return files, newest


# --- coordinator ---------------------------------------------------------------


@dataclass
class Coordinator:
    workers: int
    lab: Lab = field(default_factory=Lab)
    prefix: str = "shop"
    every: float = 1.0
    timeout: float = 10.0
    crash_before_commit: int = 0
    quiet: bool = False
    commits: int = 0
    rounds: int = 0
    abandoned: int = 0
    repeats: int = 0

    def __post_init__(self) -> None:
        self.table = lake.changes_table(lake.catalog(self.lab))
        props = lake.snapshot_props(self.table)
        self.offsets = json.loads(props.get(lake.OFFSETS, "{}"))
        self.end = int(props.get(lake.END, "0"))
        self.batch_no = int(props.get(lake.BATCH, "0"))
        self.newest = props.get(lake.NEWEST, "")
        self.id = uuid.uuid4().hex[:8]
        self.stop = False

    def log(self, text: str) -> None:
        if not self.quiet:
            print(f"{dt.datetime.now():%H:%M:%S} coordinator: {text}", flush=True)

    def run(self, seconds: float | None = None, idle_exit: float | None = None) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "stop", True))
        signal.signal(signal.SIGINT, lambda *_: setattr(self, "stop", True))
        self.control = Control(self.lab, self.prefix, f"coordinator-{self.id}")
        started = self.busy = time.monotonic()
        self.log(f"{self.workers} workers, resuming after batch {self.batch_no} at source position {self.end}")
        try:
            while not self.stop and (seconds is None or time.monotonic() - started < seconds):
                if idle_exit is not None and time.monotonic() - self.busy > idle_exit:
                    break
                t0 = time.monotonic()
                self.round()
                time.sleep(max(0.0, self.every - (time.monotonic() - t0)))
        finally:
            self.control.close()
        self.log(f"stopped: {self.commits} commits in {self.rounds} rounds, {self.abandoned} abandoned, "
                 f"{self.repeats} repeats dropped")

    def gather(self, rnd: str, kind: str) -> dict[int, dict] | None:
        got: dict[int, dict] = {}
        deadline = time.monotonic() + self.timeout
        while len(got) < self.workers and time.monotonic() < deadline:
            for m in self.control.poll(0.2):
                if m.get("type") == kind and m.get("round") == rnd:
                    got[m["worker"]] = m
        return got if len(got) == self.workers else None

    def round(self) -> None:
        self.rounds += 1
        rnd = f"{self.id}-{self.rounds}"
        self.control.send({"type": "count", "round": rnd})
        counts = self.gather(rnd, "counts")
        if counts is None:
            self.abandon(rnd, "not every worker answered")
            return
        seen: dict[int, int] = defaultdict(int)
        size: dict[int, int] = {}
        if any(reply["counts"] for reply in counts.values()):
            self.busy = time.monotonic()
        for reply in counts.values():
            for e, (n, total) in reply["counts"].items():
                seen[int(e)] += n
                size[int(e)] = total
        # Anything at or below the newest committed position may already be in the lake: a
        # worker re-reading after a restart, or a repeat capture left in Kafka. Look those up
        # first, whether complete or not, so a stale half can't hold everything else back.
        maybe = [e for e in seen if e <= self.end]
        drop = []
        if maybe:
            self.table.refresh()
            present = set(self.table.scan(row_filter=In("end", maybe), selected_fields=("end",))
                          .to_arrow().column("end").to_pylist())
            drop = sorted(present)
            self.repeats += len(drop)
        live = [e for e in seen if e not in set(drop)]
        waiting = [e for e in live if seen[e] < size[e]]
        limit = min(waiting) if waiting else None
        ready = sorted(e for e in live if seen[e] >= size[e] and (limit is None or e < limit))
        if not ready and not drop:
            if waiting and self.rounds % 5 == 0:
                self.log(f"waiting on {len(waiting)} transactions, oldest at {min(waiting)} "
                         f"({seen[min(waiting)]} of {size[min(waiting)]} messages)")
            return
        ends = ready
        batch = self.batch_no + 1
        self.control.send({"type": "write", "round": rnd, "ends": ends, "drop": drop, "batch": batch})
        written = self.gather(rnd, "written")
        if written is None:
            self.abandon(rnd, "not every worker wrote its files")
            return
        files = [f for w in written.values() for f in w["files"]]
        if not ends:
            # Only repeats: nothing new for the lake, but the offsets move past them, or every
            # restart would read them again and the lag would never reach zero.
            self.checkpoint(rnd, written)
            return
        offsets = dict(self.offsets)
        for w in written.values():
            offsets.update(w["offsets"])
        newest = max([self.newest] + [w["newest"] for w in written.values() if w["newest"]])
        if self.crash_before_commit and self.commits + 1 >= self.crash_before_commit:
            self.log("crashing before commit, as asked")
            os._exit(17)
        props = {lake.OFFSETS: json.dumps(offsets), lake.END: str(max(self.end, max(ends))),
                 lake.BATCH: str(batch), lake.NEWEST: newest}
        for attempt in range(10):
            try:
                txn = self.table.transaction()
                txn.add_files(files, snapshot_properties=props)
                txn.commit_transaction()
                break
            except CommitFailedException:
                if attempt == 9:
                    raise
                time.sleep(0.5)
                self.table.refresh()
        self.offsets, self.end, self.batch_no, self.newest = offsets, int(props[lake.END]), batch, newest
        self.commits += 1
        self.control.send({"type": "committed", "round": rnd})
        if self.commits % 10 == 0:
            self.log(f"{self.commits} commits, batch {batch}, {len(files)} files from {self.workers} workers")

    def checkpoint(self, rnd: str, written: dict[int, dict]) -> None:
        offsets = dict(self.offsets)
        for w in written.values():
            offsets.update(w["offsets"])
        if offsets != self.offsets:
            lake.commit_offsets(self.table, offsets)
            self.offsets = offsets
        self.control.send({"type": "committed", "round": rnd})

    def abandon(self, rnd: str, why: str) -> None:
        self.abandoned += 1
        self.busy = time.monotonic()  # a round that couldn't finish may have left work behind
        self.log(f"round {rnd} abandoned: {why}")
        self.control.send({"type": "abort", "round": rnd})
