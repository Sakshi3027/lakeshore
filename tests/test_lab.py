import pytest

from lakeshore import lab, loadgen, verify
from lakeshore.config import Lab

pytestmark = pytest.mark.lab


def test_lab_is_usable():
    assert all(r.ok for r in lab.check()), lab.check()


def test_truth_log_matches_the_source_after_traffic(tmp_path):
    path = str(tmp_path / "truth.jsonl")
    dsn = Lab().source_dsn
    before = verify.dump(dsn)
    loadgen.run(dsn, path, txns=300, rate=500, quiet=True, ddl_every=0)
    # The log only covers this run, so replay it on top of what was there before.
    state = verify.truth.replay([])
    state.tables = {t: {k: dict(r) for k, r in rows.items()} for t, rows in before.items()}
    for txn in verify.truth.read(path, resolve=verify.resolver(dsn)):
        state.apply(txn)
    diff = verify.compare(state.normalised(), verify.dump(dsn))
    assert diff.ok, diff.report()
