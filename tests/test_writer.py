import json

from lakeshore.writer import Stats, Writer


class Msg:
    def __init__(self, topic, partition, offset, value):
        self._t, self._p, self._o, self._v = topic, partition, offset, json.dumps(value)

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def value(self):
        return self._v


def bare_writer() -> Writer:
    w = Writer.__new__(Writer)
    w.offsets, w.end, w.pending, w.ready, w.position, w.stats = {}, 0, {}, [], {}, Stats()
    w.batch_no = 0
    return w


def m(end, seq, count, part=0):
    v = {"end": end, "seq": seq, "count": count, "table": "orders", "op": "insert", "key": {"id": seq},
         "row": {"id": seq}, "xid": end, "commit_lsn": "0/1", "commit_time": "2026-12-28T00:00:00Z"}
    if part:
        v["part"] = part
    return v


def test_a_transaction_is_ready_only_when_every_message_is_in():
    w = bare_writer()
    w._take(Msg("shop.orders", 0, 10, m(100, 0, 2)))
    assert w.ready == []
    w._take(Msg("shop.orders", 1, 4, m(100, 1, 2)))
    assert w.ready == [100]


def test_repeats_inside_a_transaction_are_dropped():
    w = bare_writer()
    w._take(Msg("shop.orders", 0, 10, m(100, 0, 2)))
    w._take(Msg("shop.orders", 0, 11, m(100, 0, 2)))
    assert w.stats.repeats == 1 and w.ready == []


def test_safe_offsets_never_pass_an_unfinished_transaction():
    w = bare_writer()
    w._take(Msg("shop.orders", 0, 10, m(100, 0, 2)))   # waiting for its second half
    w._take(Msg("shop.orders", 0, 11, m(200, 0, 1)))   # complete
    w._take(Msg("shop.orders", 1, 7, m(300, 0, 1)))    # complete
    w.pending.pop(200)
    w.pending.pop(300)
    safe = w._safe_offsets()
    # Partition 0 must be re-read from offset 10, where the unfinished transaction starts.
    assert safe == {"shop.orders:0": 10, "shop.orders:1": 8}


def test_untouched_partitions_keep_their_stored_offset():
    w = bare_writer()
    w.offsets = {"shop.payments:2": 55}
    w._take(Msg("shop.orders", 0, 3, m(100, 0, 1)))
    w.pending.clear()
    assert w._safe_offsets() == {"shop.orders:0": 4, "shop.payments:2": 55}


def test_nothing_newer_than_a_waiting_transaction_is_committed():
    w = bare_writer()
    w._take(Msg("shop.orders", 0, 1, m(150, 0, 2)))     # waiting
    w._take(Msg("shop.orders", 1, 1, m(100, 0, 1)))
    w._take(Msg("shop.orders", 2, 1, m(200, 0, 1)))
    assert w.eligible() == [100]
    w._take(Msg("shop.orders", 2, 2, m(150, 1, 2)))
    assert w.eligible() == [100, 150, 200]
