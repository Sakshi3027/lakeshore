from lakeshore.dashboard import render
from lakeshore.status import Status, prometheus, text


def status() -> Status:
    return Status(at="2026-12-29T00:00:00+00:00", source_newest="2026-12-29T00:00:00+00:00",
                  slots={"lakeshore": {"active": True, "confirmed": "0/1", "behind_bytes": 2048}},
                  topics={"shop.orders": 10}, writer_lag_messages=3,
                  writer={"batch": 7, "rows": 100, "source_position": 5, "newest_commit": None},
                  mirrors={"orders": {"rows": 4, "behind_batches": 1, "applied_batch": 6, "newest_commit": None}},
                  freshness={"changelog": 0.5, "orders": 1.25})


def test_text_and_prometheus_carry_the_same_numbers():
    t = text(status())
    assert "2.0 KB behind" in t and "writer lag 3 messages" in t and "freshness 1.2s" in t
    p = prometheus(status())
    assert 'lakeshore_slot_behind_bytes{slot="lakeshore"} 2048' in p
    assert 'lakeshore_freshness_seconds{part="orders"} 1.25' in p
    assert "lakeshore_writer_lag_messages 3" in p


def test_dashboard_embeds_the_run_safely():
    run = {"seed": 4, "faults": [], "samples": [], "promises": [], "ok": True, "catch_up_seconds": 1.0,
           "traffic_end": 10, "note": "</script><b>"}
    page = render(run)
    assert "Chaos run, seed 4" in page and "</script><b>" not in page
