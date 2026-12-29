from lakeshore.chaos import FAULTS, schedule, summary


def test_same_seed_same_faults_and_every_kind_appears():
    a, b = schedule(7, 60, 9), schedule(7, 60, 9)
    assert a == b
    assert sorted(f.kind for f in a) == sorted(FAULTS)
    assert schedule(8, 60, 9) != a
    times = [f.at for f in a]
    assert times == sorted(times) and times[0] >= 4 and times[-1] < 60


def test_summary_names_what_broke():
    run = {"seed": 3, "faults": [{"at": 5, "kind": "kill-writer"}], "starts": {"writer": 2},
           "catch_up_seconds": 9.0, "ok": False,
           "promises": [{"name": "nothing lost", "ok": False, "detail": "1 missing"}]}
    text = summary([run])
    assert "BROKEN: nothing lost" in text and "kill-writer" in text
