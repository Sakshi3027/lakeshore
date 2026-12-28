from lakeshore.topics import assemble


def msg(end, seq, count, op="insert", part=0, **kw):
    m = {"xid": end, "end": end, "commit_lsn": f"0/{end:X}", "seq": seq, "count": count, "table": "payments",
         "op": op, "key": {"id": seq}, "row": {"id": seq}}
    if part:
        m["part"] = part
    m.update(kw)
    return ("shop.payments", m)


def test_repeats_are_dropped_and_order_is_by_commit():
    msgs = [msg(200, 0, 1), msg(100, 0, 2), msg(100, 1, 2), msg(100, 0, 2)]
    read = assemble(msgs)
    assert [t["end"] for t in read.txns] == [100, 200]
    assert read.repeats == 1 and not read.incomplete
    assert [c["key"]["id"] for c in read.txns[0]["changes"]] == [0, 1]


def test_a_key_change_comes_back_as_one_update():
    msgs = [
        msg(100, 0, 2, op="delete", rekey=True, key={"id": 1}, row={"id": 1, "amount": 5}),
        msg(100, 0, 2, op="insert", part=1, rekey=True, key={"id": 9}, row={"id": 9, "amount": 5}),
    ]
    (txn,) = assemble(msgs).txns
    assert txn["changes"] == [{"op": "update", "table": "payments", "key": {"id": 1},
                               "row": {"id": 9, "amount": 5}, "before": {"id": 1, "amount": 5}}]


def test_half_a_transaction_is_reported_not_used():
    read = assemble([msg(100, 0, 3), msg(100, 2, 3)])
    assert read.incomplete == [100] and read.txns == []
