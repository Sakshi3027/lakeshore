import json

from lakeshore.capturecheck import check

TRUTH = [
    {"seq": 1, "xid": 2**32 + 10, "ops": [
        {"op": "insert", "table": "orders", "row": {"id": "a", "total": {"$dec": "5.00"}, "note": "x" * 50}}]},
    {"seq": 2, "xid": 2**32 + 11, "ddl": {"kind": "rename_column"}},
    {"seq": 3, "xid": 2**32 + 12, "ops": [
        {"op": "update", "table": "orders", "key": {"id": "a"},
         "row": {"id": "a", "total": {"$dec": "7.00"}, "note": "x" * 50}}]},
]


def cap(xid, end, changes):
    return {"xid": xid, "end": end, "changes": changes}


def write(tmp_path, txns):
    p = tmp_path / "changes.jsonl"
    p.write_text("".join(json.dumps(t) + "\n" for t in txns))
    return p


GOOD = [
    cap(10, 100, [{"op": "insert", "table": "orders", "key": {"id": "a"},
                   "row": {"id": "a", "total": {"$dec": "5.0"}, "note": "x" * 50}}]),
    cap(12, 200, [{"op": "update", "table": "orders", "key": {"id": "a"},
                   "row": {"id": "a", "total": {"$dec": "7.00"}, "note": {"$unchanged": True}}}]),
]


def test_a_faithful_capture_passes(tmp_path):
    rep = check(write(tmp_path, GOOD), TRUTH)
    assert rep.ok, rep.report()
    assert rep.expected == 2 and rep.unresolved == 1


def test_missing_and_duplicated_transactions_are_caught(tmp_path):
    rep = check(write(tmp_path, [GOOD[0], GOOD[0]]), TRUTH)
    assert rep.missing == [3] and rep.duplicated == [10] and not rep.ok


def test_order_and_values_are_checked(tmp_path):
    assert check(write(tmp_path, [GOOD[1], GOOD[0]]), TRUTH).out_of_order == [1]
    bad = json.loads(json.dumps(GOOD))
    bad[1]["changes"][0]["row"]["total"] = {"$dec": "7.01"}
    rep = check(write(tmp_path, bad), TRUTH)
    assert rep.wrong and "total" in rep.wrong[0][1]
