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
    cap(11, 150, [{"op": "insert", "table": "lakeshore_ddl", "key": {"id": 1},
                   "row": {"id": 1, "table_name": "orders", "columns": []}}]),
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
    assert rep.ddl_missing == [2]


def test_order_and_values_are_checked(tmp_path):
    assert check(write(tmp_path, [GOOD[2], GOOD[0]]), TRUTH).out_of_order == [1]
    bad = json.loads(json.dumps(GOOD))
    bad[2]["changes"][0]["row"]["total"] = {"$dec": "7.01"}
    rep = check(write(tmp_path, bad), TRUTH)
    assert rep.wrong and "total" in rep.wrong[0][1]


def test_a_recorded_schema_change_counts_once_and_snapshot_rows_are_set_aside(tmp_path):
    snap = cap(0, 50, [{"op": "snapshot", "table": "orders", "key": {"id": "z"}, "row": {"id": "z"}}])
    rep = check(write(tmp_path, [snap] + GOOD), TRUTH)
    assert rep.ok and rep.ddl_captured == 1 and rep.snapshot_rows == 1
