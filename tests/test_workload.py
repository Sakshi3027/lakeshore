from collections import Counter

from lakeshore.workload import MIGRATIONS, Planner

from .fakedb import FakeDB


def drive(seed: int, n: int, ddl_every: int = 300) -> tuple[Planner, FakeDB, Counter]:
    planner, db, seen = Planner(seed=seed, ddl_every=ddl_every), FakeDB(), Counter()
    for _ in range(n):
        txn = planner.next()
        db.run(txn)
        seen["ddl" if txn.ddl else "txn"] += 1
        for op in txn.ops:
            seen[f"{op.op} {op.table}"] += 1
    return planner, db, seen


def test_every_statement_is_valid_for_a_long_run():
    for seed in (1, 2, 3):
        drive(seed, 4000)


def test_model_matches_what_was_written():
    planner, db, _ = drive(5, 3000)
    assert set(planner.model.customers) == set(db.rows["customers"])
    assert set(planner.model.orders) == set(db.rows["orders"])
    assert set(planner.model.payments) == set(db.rows["payments"])


def test_the_awkward_cases_actually_happen():
    _, _, seen = drive(9, 3000)
    for kind in ("delete orders", "delete payments", "delete customers", "update payments", "insert orders"):
        assert seen[kind] > 0, kind
    assert seen["ddl"] == len(MIGRATIONS)


def test_same_seed_same_run():
    p1, p2 = Planner(seed=4), Planner(seed=4)
    db1, db2 = FakeDB(), FakeDB()
    for _ in range(500):
        t1, t2 = p1.next(), p2.next()
        assert [(o.sql, o.params) for o in t1.ops] == [(o.sql, o.params) for o in t2.ops]
        db1.run(t1)
        db2.run(t2)


def test_rename_switches_the_column_the_planner_writes():
    planner = Planner(seed=1, ddl_every=1)
    for _ in range(len(MIGRATIONS)):
        planner.next()
    assert planner.model.notes_column == "note"
    assert planner.model.amount_scale == 4
    assert planner.model.has("gift")
