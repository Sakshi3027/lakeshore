import collections
import json

from lakeshore.fleet import Held, Worker, owner
from lakeshore.lake import as_transactions


def test_each_topic_is_spread_over_the_workers():
    for workers in (2, 3):
        for topic in ("shop.customers", "shop.orders", "shop.payments"):
            counts = collections.Counter(owner(topic, p, workers) for p in range(6))
            assert set(counts) == set(range(workers)) and max(counts.values()) - min(counts.values()) <= 1


class Msg:
    def __init__(self, topic, partition, offset, value):
        self.t, self.p, self.o, self.v = topic, partition, offset, json.dumps(value)

    def topic(self):
        return self.t

    def partition(self):
        return self.p

    def offset(self):
        return self.o

    def value(self):
        return self.v


class FakeControl:
    def __init__(self):
        self.sent = []

    def send(self, msg):
        self.sent.append(msg)


def worker() -> Worker:
    w = Worker.__new__(Worker)
    w.index, w.workers, w.offsets, w.assigned = 0, 2, {}, {("shop.orders", 0)}
    w.held, w.written, w.position = collections.defaultdict(dict), {}, {}
    w.write_files = lambda taken, batch: ([f"s3://lake/f-{batch}.parquet"], "")
    return w


def m(end, seq, count):
    return {"end": end, "seq": seq, "count": count, "table": "orders", "op": "insert"}


def test_a_worker_counts_writes_and_gives_back_on_abort():
    w, c = worker(), FakeControl()
    w.take(Msg("shop.orders", 0, 5, m(100, 0, 2)))
    w.take(Msg("shop.orders", 0, 6, m(200, 0, 1)))
    w.handle({"type": "count", "round": "r1"}, c)
    assert c.sent[-1]["counts"] == {"100": [1, 2], "200": [1, 1]}
    w.handle({"type": "write", "round": "r1", "ends": [200], "drop": [], "batch": 1}, c)
    written = c.sent[-1]
    # Offset 5 still holds part of an unfinished transaction, so that is where to resume.
    assert written["files"] == ["s3://lake/f-1.parquet"] and written["offsets"] == {"shop.orders:0": 5}
    w.handle({"type": "abort", "round": "r1"}, c)
    assert set(w.held) == {100, 200}
    w.handle({"type": "count", "round": "r2"}, c)
    w.handle({"type": "write", "round": "r2", "ends": [200], "drop": [], "batch": 1}, c)
    w.handle({"type": "committed", "round": "r2"}, c)
    assert set(w.held) == {100} and w.written == {}


def test_an_unconfirmed_round_is_offered_again_and_drops_are_forgotten():
    w, c = worker(), FakeControl()
    w.held[300][(0, 0)] = Held(m(300, 0, 1), ("shop.orders", 0), 9)
    w.held[50][(0, 0)] = Held(m(50, 0, 2), ("shop.orders", 0), 1)
    w.handle({"type": "write", "round": "r1", "ends": [300], "drop": [50], "batch": 2}, c)
    w.handle({"type": "count", "round": "r2"}, c)  # no "committed" for r1 arrived
    assert c.sent[-1]["counts"] == {"300": [1, 1]}


def test_a_key_change_written_as_two_rows_reads_back_as_one_update():
    rows = [
        {"source_table": "payments", "op": "delete", "end": 10, "seq": 0, "part": 0, "xid": 1,
         "key": '{"id": 1}', "row": '{"id": 1, "amount": 5}'},
        {"source_table": "payments", "op": "insert", "end": 10, "seq": 0, "part": 1, "xid": 1,
         "key": '{"id": 9}', "row": '{"id": 9, "amount": 5}'},
        {"source_table": "payments", "op": "update", "end": 10, "seq": 1, "part": 0, "xid": 1,
         "key": '{"id": 9}', "row": '{"id": 9, "amount": 6}'},
    ]
    (txn,) = as_transactions(rows)
    assert [c["op"] for c in txn["changes"]] == ["update", "update"]
    assert txn["changes"][0]["key"] == {"id": 1} and txn["changes"][0]["row"] == {"id": 9, "amount": 5}
