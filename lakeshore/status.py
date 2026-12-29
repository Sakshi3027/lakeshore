"""How far behind each stage is, and how fresh the lake is.

    capture   bytes of WAL the slot hasn't confirmed, transactions and changes so far
    kafka     messages per topic, and the writer's lag: messages past its stored offsets
    writer    source position and batch committed, newest source commit in the changelog
    mirrors   batch applied against the changelog's, rows, newest source commit reflected
    freshness how far each part of the lake trails the newest commit in Postgres

Freshness is measured against Postgres's own commit timestamps (track_commit_timestamp),
so it covers the whole path, capture and Kafka included. When the source is idle and the
lake has caught up, it is zero.
"""

from __future__ import annotations

import datetime as dt
import json
import urllib.request
from dataclasses import dataclass, field

import psycopg
from confluent_kafka import Consumer, TopicPartition
from pyiceberg.exceptions import NoSuchTableError

from . import lake, mirror
from .config import TABLES, Lab


def _ts(text: str) -> dt.datetime | None:
    return dt.datetime.fromisoformat(text) if text else None


@dataclass
class Status:
    at: str
    source_newest: str | None = None
    slots: dict[str, dict] = field(default_factory=dict)
    capture: dict[str, float] = field(default_factory=dict)
    topics: dict[str, int] = field(default_factory=dict)
    writer_lag_messages: int | None = None
    writer: dict = field(default_factory=dict)
    mirrors: dict[str, dict] = field(default_factory=dict)
    freshness: dict[str, float | None] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


class Sampler:
    """Holds its connections open, so it can be asked every second."""

    def __init__(self, lab: Lab | None = None, capture_metrics: str | None = "http://localhost:9201/metrics",
                 prefix: str = "shop") -> None:
        self.lab = lab or Lab()
        self.capture_metrics = capture_metrics
        self.prefix = prefix
        self._consumer = None
        self._cat = None

    def consumer(self) -> Consumer:
        if self._consumer is None:
            self._consumer = Consumer({"bootstrap.servers": self.lab.kafka, "group.id": "lakeshore-status",
                                       "enable.auto.commit": False, "log_level": 0})
        return self._consumer

    def catalog(self):
        if self._cat is None:
            self._cat = lake.catalog(self.lab, attempts=1)
        return self._cat

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()

    def sample(self) -> Status:
        now = dt.datetime.now(dt.UTC)
        st = Status(at=now.isoformat(timespec="milliseconds"))
        for part in (self._source, self._capture, self._kafka, self._lake):
            try:
                part(st)
            except Exception as exc:  # noqa: BLE001 - a status page reports what it can't reach
                st.errors.append(f"{part.__name__.strip('_')}: {type(exc).__name__}: {str(exc).splitlines()[0][:120]}")
                if part in (self._lake,):
                    self._cat = None
        src = _ts(st.source_newest) if st.source_newest else None
        if src is not None:
            # The newest source commit may not be ours to carry (a schema change, another
            # table), so a part with nothing waiting upstream of it counts as fresh.
            captured = bool(st.slots) and all(s["behind_bytes"] < 64 * 1024 for s in st.slots.values())
            written = captured and st.writer_lag_messages == 0
            newest = {"changelog": (st.writer.get("newest_commit"), written)}
            newest |= {t: (m.get("newest_commit"), written and m["behind_batches"] == 0)
                       for t, m in st.mirrors.items()}
            for part, (ts, caught_up) in newest.items():
                if caught_up:
                    st.freshness[part] = 0.0
                elif ts:
                    st.freshness[part] = round(max(0.0, (src - _ts(ts)).total_seconds()), 3)
                else:
                    st.freshness[part] = None
        return st

    def _source(self, st: Status) -> None:
        with psycopg.connect(self.lab.source_dsn, connect_timeout=2) as conn, conn.cursor() as cur:
            cur.execute("select timestamp from pg_last_committed_xact()")
            row = cur.fetchone()
            st.source_newest = row[0].astimezone(dt.UTC).isoformat() if row and row[0] else None
            cur.execute("""select slot_name, active, confirmed_flush_lsn::text,
                                  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                           from pg_replication_slots""")
            st.slots = {n: {"active": a, "confirmed": c, "behind_bytes": b} for n, a, c, b in cur.fetchall()}

    def _capture(self, st: Status) -> None:
        if not self.capture_metrics:
            return
        with urllib.request.urlopen(self.capture_metrics, timeout=1) as resp:
            for line in resp.read().decode().splitlines():
                if line and not line.startswith("#"):
                    name, value = line.split()
                    st.capture[name.removeprefix("lakeshore_capture_")] = float(value)

    def _kafka(self, st: Status) -> None:
        c = self.consumer()
        meta = c.list_topics(timeout=2)
        stored = json.loads(lake.snapshot_props(self.catalog().load_table(lake.CHANGES)).get(lake.OFFSETS, "{}")) \
            if self._has_changes() else {}
        lag = 0
        for name, topic in meta.topics.items():
            if not name.startswith(self.prefix + "."):
                continue
            total = 0
            for p in topic.partitions:
                low, high = c.get_watermark_offsets(TopicPartition(name, p), timeout=2, cached=False)
                total += high - low
                if not name.endswith("._schemas"):
                    lag += max(0, high - stored.get(f"{name}:{p}", low))
            st.topics[name] = total
        st.writer_lag_messages = lag

    def _has_changes(self) -> bool:
        try:
            self.catalog().load_table(lake.CHANGES)
            return True
        except NoSuchTableError:
            return False

    def _lake(self, st: Status) -> None:
        cat = self.catalog()
        try:
            changes = cat.load_table(lake.CHANGES)
        except NoSuchTableError:
            return
        snap = changes.current_snapshot()
        props = lake.snapshot_props(changes)
        st.writer = {"batch": int(props.get(lake.BATCH, "0")), "source_position": int(props.get(lake.END, "0")),
                     "newest_commit": props.get(lake.NEWEST) or None,
                     "last_commit": dt.datetime.fromtimestamp(snap.timestamp_ms / 1000, dt.UTC).isoformat()
                     if snap else None,
                     "rows": int(props.get("total-records", "0")), "snapshots": len(changes.snapshots())}
        for t in TABLES:
            try:
                m = cat.load_table(mirror.mirror_name(t))
            except NoSuchTableError:
                continue
            msnap = m.current_snapshot()
            st.mirrors[t] = {"applied_batch": int(m.properties.get(mirror.APPLIED, "0")),
                             "behind_batches": st.writer["batch"] - int(m.properties.get(mirror.APPLIED, "0")),
                             "rows": int(msnap.summary.additional_properties.get("total-records", "0")) if msnap else 0,
                             "newest_commit": m.properties.get(mirror.NEWEST) or None}


def text(st: Status) -> str:
    def secs(v):
        return "-" if v is None else f"{v:.1f}s"

    lines = [f"lakeshore status at {st.at}", ""]
    lines.append(f"source     newest commit {st.source_newest or '-'}")
    for name, s in st.slots.items():
        lines.append(f"  slot {name:<10} {'active' if s['active'] else 'idle':<7} {s['behind_bytes'] / 1024:8.1f} KB "
                     f"behind")
    if st.capture:
        c = st.capture
        lines.append(f"capture    {int(c.get('transactions_total', 0))} transactions, "
                     f"{int(c.get('changes_total', 0))} changes, {int(c.get('resent_skipped_total', 0))} resent "
                     f"and skipped since it started")
    if st.topics:
        lines.append("kafka      " + ", ".join(f"{k} {v}" for k, v in sorted(st.topics.items())))
        lines.append(f"  writer lag {st.writer_lag_messages} messages")
    if st.writer:
        w = st.writer
        lines.append(f"writer     batch {w['batch']}, {w['rows']} changes, source position {w['source_position']}, "
                     f"freshness {secs(st.freshness.get('changelog'))}")
    for t, m in st.mirrors.items():
        lines.append(f"mirror     {t:<10} {m['rows']:>6} rows, {m['behind_batches']} batches behind, "
                     f"freshness {secs(st.freshness.get(t))}")
    for e in st.errors:
        lines.append(f"unreachable {e}")
    return "\n".join(lines)


def prometheus(st: Status) -> str:
    out = []

    def g(name, value, **labels):
        if value is None:
            return
        lab = ",".join(f'{k}="{v}"' for k, v in labels.items())
        out.append(f"lakeshore_{name}{{{lab}}} {value}" if lab else f"lakeshore_{name} {value}")

    for name, s in st.slots.items():
        g("slot_behind_bytes", s["behind_bytes"], slot=name)
    for k, v in st.capture.items():
        g(f"capture_{k}", v)
    for name, n in st.topics.items():
        g("topic_messages", n, topic=name)
    g("writer_lag_messages", st.writer_lag_messages)
    if st.writer:
        g("writer_batch", st.writer["batch"])
        g("writer_changes", st.writer["rows"])
    for t, m in st.mirrors.items():
        g("mirror_rows", m["rows"], table=t)
        g("mirror_behind_batches", m["behind_batches"], table=t)
    for part, v in st.freshness.items():
        g("freshness_seconds", v, part=part)
    g("unreachable_parts", len(st.errors))
    return "\n".join(out) + "\n"
