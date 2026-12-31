"""Read the change topics back into whole transactions.

Kafka holds changes at least once, spread over one topic per table. A transaction is
put back together from every message with its `end` position; `count` says how many to
expect, `(end, seq, part)` identifies each one so repeats from a capture restart are
dropped, and a primary key change (a delete and an insert sharing a seq) becomes one
update again.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field

from confluent_kafka import Consumer, TopicPartition


@dataclass
class TopicRead:
    txns: list[dict] = field(default_factory=list)
    messages: int = 0
    repeats: int = 0                    # duplicate deliveries dropped
    incomplete: list[int] = field(default_factory=list)  # ends with fewer messages than count
    schemas: dict[str, dict] = field(default_factory=dict)


def read_all(brokers: str, prefix: str = "shop", timeout: float = 10.0, only: str | None = None
             ) -> list[tuple[str, dict]]:
    """Every message on <prefix>.* (or just topic `only`) from the start to the current end."""
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "lakeshore-reader", "enable.auto.commit": False,
                         "log_level": 0})
    try:
        meta = consumer.list_topics(timeout=timeout)
        parts = []
        for name, t in meta.topics.items():
            if not name.startswith(prefix + ".") or (only and name != only):
                continue
            for p in t.partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(name, p), timeout=timeout)
                if high > low:
                    parts.append((TopicPartition(name, p, low), high))
        if not parts:
            return []
        consumer.assign([tp for tp, _ in parts])
        remaining = {(tp.topic, tp.partition): high for tp, high in parts}
        out = []
        while remaining:
            batch = consumer.consume(10_000, timeout=timeout)
            if not batch:
                raise TimeoutError(f"no messages for {timeout}s with {len(remaining)} partitions unread")
            for msg in batch:
                if msg.error():
                    raise RuntimeError(msg.error())
                out.append((msg.topic(), json.loads(msg.value())))
                key = (msg.topic(), msg.partition())
                if key in remaining and msg.offset() + 1 >= remaining[key]:
                    del remaining[key]
        return out
    finally:
        consumer.close()


def assemble(messages: list[tuple[str, dict]], schema_topic: str = "shop._schemas") -> TopicRead:
    res = TopicRead()
    by_end: dict[int, dict[tuple, dict]] = defaultdict(dict)
    for topic, m in messages:
        if topic == schema_topic:
            res.schemas[m.get("table", "") + ":" + str(len(m.get("columns", [])))] = m
            continue
        if "._" in topic:
            continue  # capture's own bookkeeping, like the snapshot markers
        res.messages += 1
        ident = (m["seq"], m.get("part", 0))
        if ident in by_end[m["end"]]:
            res.repeats += 1
            continue
        by_end[m["end"]][ident] = m
    for end in sorted(by_end):
        msgs = by_end[end]
        any_msg = next(iter(msgs.values()))
        if len(msgs) != any_msg["count"]:
            res.incomplete.append(end)
            continue
        changes = []
        for seq in sorted({s for s, _ in msgs}):
            first = msgs[(seq, 0)]
            if first.get("rekey"):
                second = msgs[(seq, 1)]
                changes.append({"op": "update", "table": first["table"], "key": first["key"],
                                "row": second["row"], "before": first["row"]})
            else:
                changes.append({k: first[k] for k in ("op", "table", "key", "row") if k in first})
        res.txns.append({"xid": any_msg["xid"], "end": end, "commit_lsn": any_msg["commit_lsn"], "changes": changes})
    return res


def schemas(brokers: str, prefix: str = "shop") -> dict[str, dict]:
    """Schema id -> {"table", "columns"} from the compacted schemas topic."""
    out: dict[str, dict] = {}
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "lakeshore-schemas", "enable.auto.commit": False,
                         "log_level": 0})
    try:
        topic = f"{prefix}._schemas"
        meta = consumer.list_topics(topic, timeout=10)
        if topic not in meta.topics or meta.topics[topic].error:
            return out
        for p in meta.topics[topic].partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if high <= low:
                continue
            consumer.assign([TopicPartition(topic, p, low)])
            while True:
                msg = consumer.poll(10)
                if msg is None:
                    raise TimeoutError("schemas topic stopped answering")
                if msg.error():
                    raise RuntimeError(msg.error())
                out[msg.key().decode()] = json.loads(msg.value())
                if msg.offset() + 1 >= high:
                    break
    finally:
        consumer.close()
    return out


def snapshot_marks(brokers: str, prefix: str = "shop") -> list[dict]:
    """Every completed initial snapshot capture has recorded, newest last."""
    marks = [m for t, m in read_all(brokers, prefix, only=f"{prefix}._capture") if m]
    return sorted(marks, key=lambda m: m.get("at", ""))


def visible(xid: int, snapshot: str) -> bool:
    """Whether a transaction's effects are in a snapshot written as txid_current_snapshot()."""
    xmin, xmax, xip = snapshot.split(":")
    if xid < int(xmin):
        return True
    if xid >= int(xmax):
        return False
    return str(xid) not in set(filter(None, xip.split(",")))
