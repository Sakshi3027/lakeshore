import datetime as dt
import json
import uuid
from decimal import Decimal

import pytest

from lakeshore import truth
from lakeshore.values import canon, canon_row, normal
from lakeshore.verify import compare


def write(path, lines):
    path.write_text("".join(json.dumps(x) + "\n" for x in lines))


def ins(table, row):
    return {"op": "insert", "table": table, "row": row}


def test_canon_handles_the_types_postgres_returns():
    when = dt.datetime(2026, 3, 1, 9, 30, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30)))
    row = canon_row({"id": uuid.UUID(int=1), "total": Decimal("12.30"), "at": when, "j": {"a": [Decimal("1")]}})
    assert row == {"id": "00000000-0000-0000-0000-000000000001", "total": {"$dec": "12.30"},
                   "at": {"$ts": "2026-03-01T04:00:00Z"}, "j": {"a": [{"$dec": "1"}]}}
    with pytest.raises(ValueError):
        canon(dt.datetime(2026, 1, 1))


def test_widened_numeric_is_still_the_same_money():
    assert normal({"$dec": "12.30"}) == normal({"$dec": "12.3000"})
    assert normal({"$dec": "0.00"}) == normal({"$dec": "0"})
    assert normal({"$dec": "100"}) == {"$dec": "100"}


def test_unconfirmed_transactions_are_looked_up(tmp_path):
    p = tmp_path / "t.jsonl"
    write(p, [{"seq": 1, "xid": 10, "ops": [ins("customers", {"id": 1})]}, {"ok": 1},
              {"seq": 2, "xid": 11, "ops": [ins("customers", {"id": 2})]},
              {"seq": 3, "xid": 12, "ops": [ins("customers", {"id": 3})]}])
    with p.open("a") as f:
        f.write('{"seq": 4, "xid": 13, "ops": [')       # torn by a crash
    got = truth.read(p, resolve=lambda xids: {11: "committed", 12: "aborted"})
    assert [t["seq"] for t in got] == [1, 2]
    with pytest.raises(ValueError):
        truth.read(p)


def test_replay_follows_keys_renames_and_new_columns():
    txns = [
        {"ops": [ins("payments", {"id": 1, "amount": {"$dec": "5.00"}})]},
        {"ops": [{"op": "update", "table": "payments", "key": {"id": 1},
                  "row": {"id": 9, "amount": {"$dec": "5.00"}}}]},
        {"ops": [ins("orders", {"id": "a", "notes": "hi"})]},
        {"ddl": {"kind": "rename_column", "table": "orders", "column": "notes", "to": "note"}},
        {"ddl": {"kind": "add_column", "table": "orders", "column": "gift", "default": False}},
    ]
    state = truth.replay(txns)
    assert list(state.tables["payments"]) == [(9,)]
    assert state.tables["orders"][("a",)] == {"id": "a", "note": "hi", "gift": False}


def test_replay_refuses_impossible_histories():
    with pytest.raises(ValueError):
        truth.replay([{"ops": [{"op": "delete", "table": "orders", "key": {"id": "x"}, "row": {"id": "x"}}]}])
    with pytest.raises(ValueError):
        truth.replay([{"ops": [ins("orders", {"id": "x"}), ins("orders", {"id": "x"})]}])


def test_compare_names_every_kind_of_difference():
    exp = {"orders": {("a",): {"v": 1}, ("b",): {"v": 2}}, "customers": {}, "payments": {}}
    act = {"orders": {("a",): {"v": 9}, ("c",): {"v": 3}}, "customers": {}, "payments": {}}
    d = compare(exp, act)
    assert not d.ok
    assert d.missing["orders"] == [("b",)] and d.extra["orders"] == [("c",)] and d.changed["orders"] == [("a",)]
    assert compare(exp, exp).ok


def test_replay_leaves_the_log_untouched():
    txns = [{"ops": [ins("orders", {"id": "a", "notes": "hi"})]},
            {"ddl": {"kind": "rename_column", "table": "orders", "column": "notes", "to": "note"}}]
    truth.replay(txns)
    assert txns[0]["ops"][0]["row"] == {"id": "a", "notes": "hi"}
    truth.replay(txns)  # a second replay must see the same history
