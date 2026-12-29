import datetime as dt
from decimal import Decimal

import pytest

from lakeshore.mirror import diff, from_lake, iceberg_schema, to_lake
from lakeshore.values import normal


def col(name, oid=25, mod=-1):
    return {"name": name, "type": oid, "mod": mod}


def test_rename_keeps_its_place_and_adds_go_on_the_end():
    old = [col("id", 2950), col("notes"), col("total", 1700)]
    new = [col("id", 2950), col("note"), col("total", 1700), col("gift", 16)]
    ev = diff(old, new)
    assert ev.renames == [("notes", "note")]
    assert [c["name"] for c in ev.adds] == ["gift"]


def test_widening_inside_a_kind_needs_nothing():
    ev = diff([col("amount", 1700, 786438)], [col("amount", 1700, 1179652)])
    assert ev.renames == [] and ev.adds == []
    assert diff([col("method", 1043, 20)], [col("method", 25)]).adds == []


def test_a_real_type_change_is_refused():
    with pytest.raises(ValueError):
        diff([col("qty", 23)], [col("qty", 25)])


def test_values_survive_the_round_trip():
    cases = [({"$dec": "9999999999.99"}, "dec"), ({"$ts": "2026-03-01T04:00:00.123456Z"}, "ts"),
             ({"city": "São Paulo", "geo": {"lat": 1.5}}, "json"), (True, "bool"), (42, "int"), ("USD", "str")]
    for value, kind in cases:
        assert normal(from_lake(to_lake(value, kind), kind)) == normal(value), kind
    assert to_lake({"$dec": "12.3"}, "dec") == Decimal("12.3000000000")
    assert to_lake({"$ts": "2026-03-01T04:00:00Z"}, "ts").tzinfo == dt.UTC
    assert to_lake(None, "dec") is None


def test_primary_key_is_required_and_identified():
    s = iceberg_schema([col("id", 20), col("name")], ("id",))
    assert s.find_field("id").required and not s.find_field("name").required
    assert s.identifier_field_ids == [1]


def test_order_and_whole_transactions_are_checked():
    from lakeshore.checks import order_per_row, split_transactions

    def r(end, batch, key, op="update", row=None):
        return {"source_table": "orders", "op": op, "end": end, "seq": 0, "batch": batch,
                "key": f'{{"id": "{key}"}}', "row": f'{{"id": "{row or key}"}}'}

    good = [r(10, 1, "a"), r(20, 1, "b"), r(30, 2, "a")]
    assert order_per_row(good) == [] and split_transactions(good) == []
    late = [r(30, 1, "a"), r(10, 2, "a")]
    assert order_per_row(late) == [("orders", ("a",))]
    assert split_transactions([r(10, 1, "a"), r(10, 2, "b")]) == [10]
    # a key change touches both the old key and the new one
    assert order_per_row([r(30, 1, "b"), r(20, 2, "a", row="b")]) == [("orders", ("b",))]
