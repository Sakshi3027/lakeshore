"""lakeshore command line."""

from __future__ import annotations

import argparse
import json
import sys

from . import capturecheck, lab, loadgen, topics, truth, verify
from .config import Lab
from .values import normal


def cmd_up(args) -> int:
    lab.compose("up", "-d", "--wait")
    return cmd_check(args)


def cmd_down(args) -> int:
    lab.compose("down", *(["-v"] if args.wipe else []))
    return 0


def cmd_check(args) -> int:
    results = lab.wait(args.timeout) if getattr(args, "timeout", 0) else lab.check()
    for r in results:
        print(f"{'ok  ' if r.ok else 'FAIL'} {r.name:<8} {r.detail}")
    return 0 if all(r.ok for r in results) else 1


def cmd_load(args) -> int:
    stats = loadgen.run(Lab().source_dsn, args.truth, seconds=args.seconds, txns=args.txns, rate=args.rate,
                        seed=args.seed, ddl_every=args.ddl_every, quiet=args.quiet)
    print(f"done: {stats.txns} transactions, {stats.ops} changes, {stats.ddl} schema changes")
    return 0


def cmd_truth(args) -> int:
    try:
        diff = verify.truth_against_source(args.truth, Lab().source_dsn)
    except ValueError as exc:
        print(f"the truth log can't be replayed: {exc}")
        print("a truth log covers the source from empty; `lakeshore down --wipe` starts both over")
        return 1
    print(diff.report())
    print("truth log matches the source" if diff.ok else "truth log and source DISAGREE")
    return 0 if diff.ok else 1


def cmd_capture_check(args) -> int:
    lab_ = Lab()
    expected = truth.read(args.truth, resolve=verify.resolver(lab_.source_dsn))
    if args.kafka:
        read = topics.assemble(topics.read_all(lab_.kafka, args.prefix), schema_topic=f"{args.prefix}._schemas")
        print(f"kafka         {read.messages} messages, {read.repeats} repeats dropped, "
              f"{len(read.incomplete)} incomplete transactions")
        rep = capturecheck.check(read.txns, expected)
        if read.incomplete:
            print(f"incomplete transactions at {read.incomplete[:5]}")
            rep.wrong.append((0, f"{len(read.incomplete)} transactions only partly in kafka"))
    else:
        rep = capturecheck.check(args.changes, expected)
    print(rep.report())
    print("capture matches the truth log" if rep.ok else "capture and truth DISAGREE")
    return 0 if rep.ok else 1


def cmd_slots(args) -> int:
    import psycopg

    with psycopg.connect(Lab().source_dsn, autocommit=True) as conn, conn.cursor() as cur:
        if args.drop:
            cur.execute("select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = %s",
                        (args.drop,))
            print(f"dropped {args.drop}" if cur.rowcount else f"no slot {args.drop}")
            return 0
        cur.execute("""select slot_name, active, confirmed_flush_lsn::text,
                              pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))
                       from pg_replication_slots order by slot_name""")
        for name, active, confirmed, behind in cur.fetchall():
            print(f"{name:<12} {'active' if active else 'idle':<7} confirmed {confirmed:<12} {behind} behind")
    return 0


def cmd_topics(args) -> int:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": Lab().kafka, "log_level": 0})
    names = sorted(t for t in admin.list_topics(timeout=10).topics if t.startswith(args.prefix + "."))
    if args.reset:
        if names:
            for name, fut in admin.delete_topics(names, operation_timeout=30).items():
                fut.result()
                print(f"deleted {name}")
        return 0
    for name in names:
        print(name)
    return 0


def cmd_write(args) -> int:
    from .writer import Writer

    w = Writer(prefix=args.prefix, batch=args.batch, every=args.every,
               crash_before_commit=args.crash_before_commit, quiet=args.quiet)
    w.run(seconds=args.seconds, idle_exit=args.idle_exit)
    return 0


def cmd_lake_check(args) -> int:
    from . import lake

    table = lake.changes_table(lake.catalog())
    expected = truth.read(args.truth, resolve=verify.resolver(Lab().source_dsn))
    rows = table.scan(selected_fields=("end", "seq")).to_arrow()
    pairs = list(zip(rows.column("end").to_pylist(), rows.column("seq").to_pylist(), strict=True))
    doubled = len(pairs) - len(set(pairs))
    _, end = lake.position(table)
    print(f"changelog     {len(pairs)} rows, {len(table.snapshots())} snapshots, committed up to {end}")
    print(f"rows written twice {doubled}")
    rep = capturecheck.check(lake.read_changes(table), expected)
    if doubled:
        rep.wrong.append((0, f"{doubled} rows written twice"))
    print(rep.report())
    print("the lake matches the truth log" if rep.ok else "the lake and the truth log DISAGREE")
    return 0 if rep.ok else 1


def cmd_lake_status(args) -> int:
    from . import lake

    table = lake.changes_table(lake.catalog())
    _, end = lake.position(table)
    snap = table.current_snapshot()
    total = snap.summary.additional_properties.get("total-records", "0") if snap else "0"
    print(f"{lake.CHANGES}: {total} rows, {len(table.snapshots())} snapshots, committed up to source position {end}")
    return 0


def cmd_mirror(args) -> int:
    import time

    from . import mirror

    while True:
        for r in mirror.run(prefix=args.prefix):
            if r.changes or not args.follow:
                extra = ""
                if r.renames or r.adds:
                    extra = f", schema: renamed {r.renames} added {r.adds}" + (" (backfilled)" if r.backfilled else "")
                print(f"{r.table:<10} {r.changes:>6} changes -> {r.upserts} upserts, {r.deletes} deletes, "
                      f"applied through batch {r.applied}{extra}", flush=True)
        if not args.follow:
            return 0
        time.sleep(args.follow)


def cmd_mirror_check(args) -> int:
    from . import mirror

    actual = {t: {k: normal(r) for k, r in rows.items()} for t, rows in mirror.snapshot().items()}
    expected = truth.replay(truth.read(args.truth, resolve=verify.resolver(Lab().source_dsn))).normalised()
    # Postgres sends a table's new shape only with that table's next change, so a column
    # added after the last change isn't in the mirror yet. Say so, and compare the rest.
    pending = {}
    for t, rows in expected.items():
        have = set().union(*actual[t].values()) if actual[t] else set()
        want = set().union(*rows.values()) if rows else set()
        if actual[t] and want - have:
            pending[t] = sorted(want - have)
    for t, cols in pending.items():
        print(f"{t}: {cols} added in the source with no change since; the mirror adds them with the next one")
        for rows in (expected[t],):
            for r in rows.values():
                for c in cols:
                    r.pop(c, None)
    diff = verify.compare(expected, actual)
    print("mirror vs truth log replay")
    print(diff.report())
    ok = diff.ok
    if args.source:
        source = verify.dump(Lab().source_dsn)
        for t, cols in pending.items():
            for r in source[t].values():
                for c in cols:
                    r.pop(c, None)
        diff = verify.compare(source, actual)
        print("mirror vs postgres right now")
        print(diff.report())
        ok = ok and diff.ok
    print("the mirrors match" if ok else "the mirrors DISAGREE")
    return 0 if ok else 1


def cmd_verify(args) -> int:
    from . import checks

    rep = checks.run(args.truth, kafka=args.kafka, source=args.source, points=args.points)
    print(rep.text())
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            f.write(rep.json())
    return 0 if rep.ok else 1


def cmd_chaos(args) -> int:
    import json as json_
    from pathlib import Path

    from . import chaos

    out = Path(args.out)
    ok = True
    for seed in args.seeds:
        print(f"seed {seed}")
        result = chaos.run(seed, seconds=args.seconds, faults=args.faults, rate=args.rate, out=out,
                           fresh=not args.no_fresh, workers=args.workers)
        ok = ok and result.ok
    if args.summary:
        results = [json_.loads(p.read_text()) for p in sorted(out.glob("seed-*.json"))]
        Path(args.summary).write_text(chaos.summary(results))
        print(f"wrote {args.summary}")
    return 0 if ok else 1


def cmd_maintain(args) -> int:
    import time

    from . import maintain

    while True:
        rep = maintain.run(min_files=args.min_files, keep_minutes=args.keep_minutes, keep_last=args.keep_last,
                           min_age_s=args.min_age)
        print(rep.text(), flush=True)
        if not args.every:
            return 0
        time.sleep(args.every)


def cmd_query(args) -> int:
    import datetime as dt_

    from . import query

    as_of = None
    if args.as_of:
        as_of = dt_.datetime.fromisoformat(args.as_of)
        if as_of.tzinfo is None:
            as_of = as_of.astimezone()
    if args.sql == "examples":
        for name, sql in query.EXAMPLES.items():
            print(f"{name}:\n    {' '.join(sql.split())}\n")
        return 0
    import duckdb

    try:
        cols, rows = query.run(args.sql, as_of)
    except duckdb.CatalogException as exc:
        print(f"{str(exc).splitlines()[0]}")
        if as_of:
            print("a table that didn't exist yet at that time has no view; try a later --as-of")
        return 1
    print(query.render(cols, rows, args.limit))
    return 0


def cmd_status(args) -> int:
    import time
    from dataclasses import asdict

    from . import status

    sampler = status.Sampler(capture_metrics=args.capture_metrics or None)
    try:
        while True:
            st = sampler.sample()
            if args.json:
                print(json.dumps(asdict(st), indent=2))
            elif args.prometheus:
                print(status.prometheus(st), end="")
            else:
                print(status.text(st))
            if not args.watch:
                return 0
            time.sleep(args.watch)
            print()
    finally:
        sampler.close()


def cmd_metrics(args) -> int:
    from http.server import BaseHTTPRequestHandler, HTTPServer

    from . import status

    sampler = status.Sampler(capture_metrics=args.capture_metrics or None)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - the http.server name
            body = status.prometheus(sampler.sample()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    print(f"serving prometheus metrics on :{args.port}/metrics")
    HTTPServer(("", args.port), Handler).serve_forever()
    return 0


def cmd_dashboard(args) -> int:
    from . import dashboard

    page = dashboard.write(args.run, args.out)
    print(f"wrote {page}")
    return 0


def cmd_coordinate(args) -> int:
    from .fleet import Coordinator

    Coordinator(workers=args.workers, every=args.every, timeout=args.timeout,
                crash_before_commit=args.crash_before_commit, quiet=args.quiet).run(seconds=args.seconds,
                                                                                    idle_exit=args.idle_exit)
    return 0


def cmd_worker(args) -> int:
    from .fleet import Worker

    Worker(index=args.index, workers=args.workers, quiet=args.quiet).run()
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="lakeshore")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("up", help="start the lab and wait until every part is usable")
    s.add_argument("--timeout", type=float, default=180)
    s.set_defaults(fn=cmd_up)

    s = sub.add_parser("down", help="stop the lab")
    s.add_argument("--wipe", action="store_true", help="also delete its data")
    s.set_defaults(fn=cmd_down)

    s = sub.add_parser("check", help="check every part of the lab")
    s.add_argument("--timeout", type=float, default=0, help="keep trying for this many seconds")
    s.set_defaults(fn=cmd_check)

    s = sub.add_parser("load", help="run the shop's traffic and write the truth log")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.add_argument("--seconds", type=float)
    s.add_argument("--txns", type=int)
    s.add_argument("--rate", type=float, default=20, help="transactions per second")
    s.add_argument("--seed", type=int, default=7)
    s.add_argument("--ddl-every", type=int, default=400, help="a schema change every N transactions, 0 for none")
    s.add_argument("--quiet", action="store_true")
    s.set_defaults(fn=cmd_load)

    s = sub.add_parser("truth", help="replay the truth log and compare it with the source")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.set_defaults(fn=cmd_truth)

    s = sub.add_parser("capture-check", help="compare captured transactions with the truth log")
    s.add_argument("--changes", default="runs/changes.jsonl")
    s.add_argument("--kafka", action="store_true", help="read the change topics instead of a file")
    s.add_argument("--prefix", default="shop")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.set_defaults(fn=cmd_capture_check)

    s = sub.add_parser("slots", help="replication slots and how far behind each is")
    s.add_argument("--drop", metavar="NAME", help="drop a slot so postgres stops keeping wal for it")
    s.set_defaults(fn=cmd_slots)

    s = sub.add_parser("topics", help="list or delete the change topics")
    s.add_argument("--prefix", default="shop")
    s.add_argument("--reset", action="store_true", help="delete every <prefix>.* topic")
    s.set_defaults(fn=cmd_topics)

    s = sub.add_parser("write", help="kafka change topics into the iceberg changelog, exactly once")
    s.add_argument("--prefix", default="shop")
    s.add_argument("--batch", type=int, default=500, help="commit after this many transactions")
    s.add_argument("--every", type=float, default=2.0, help="commit at least this often, in seconds")
    s.add_argument("--seconds", type=float)
    s.add_argument("--idle-exit", type=float, help="stop after this many seconds with nothing to read")
    s.add_argument("--crash-before-commit", type=int, default=0, metavar="N",
                   help="fault injection: die after writing the files of commit N, before committing it")
    s.add_argument("--quiet", action="store_true")
    s.set_defaults(fn=cmd_write)

    s = sub.add_parser("lake-check", help="compare the iceberg changelog with the truth log")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.set_defaults(fn=cmd_lake_check)

    s = sub.add_parser("lake-status", help="how far the lake has got")
    s.set_defaults(fn=cmd_lake_status)

    s = sub.add_parser("mirror", help="apply the changelog to one typed iceberg table per source table")
    s.add_argument("--prefix", default="shop")
    s.add_argument("--follow", type=float, default=0, metavar="SECONDS", help="keep applying, this often")
    s.set_defaults(fn=cmd_mirror)

    s = sub.add_parser("mirror-check", help="compare the mirrors with the truth log replay")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.add_argument("--source", action="store_true", help="also compare with postgres (when no traffic is running)")
    s.set_defaults(fn=cmd_mirror_check)

    s = sub.add_parser("verify", help="check every promise against one truth log, in one report")
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.add_argument("--kafka", action="store_true", help="also check the change topics")
    s.add_argument("--source", action="store_true", help="also compare the mirrors with postgres (no traffic)")
    s.add_argument("--points", type=int, default=5, help="past snapshots per mirror to time travel to")
    s.add_argument("--json", metavar="PATH", help="write the report as JSON too")
    s.set_defaults(fn=cmd_verify)

    s = sub.add_parser("chaos", help="the whole pipeline under a seeded random schedule of faults")
    s.add_argument("--seeds", type=int, nargs="+", default=[1])
    s.add_argument("--seconds", type=float, default=60, help="how long traffic runs")
    s.add_argument("--faults", type=int, default=9)
    s.add_argument("--rate", type=float, default=80)
    s.add_argument("--out", default="runs/chaos")
    s.add_argument("--summary", metavar="PATH", help="write a markdown summary of every run in --out")
    s.add_argument("--no-fresh", action="store_true", help="don't wipe the lab first")
    s.add_argument("--workers", type=int, default=0, help="run that many writer workers and a coordinator")
    s.set_defaults(fn=cmd_chaos)

    s = sub.add_parser("maintain", help="compact files, expire old snapshots, delete orphan files")
    s.add_argument("--min-files", type=int, default=8, help="compact a table with at least this many files")
    s.add_argument("--keep-minutes", type=float, default=60, help="expire snapshots older than this")
    s.add_argument("--keep-last", type=int, default=30, help="but always keep this many")
    s.add_argument("--min-age", type=float, default=600, help="never delete a file younger than this, seconds")
    s.add_argument("--every", type=float, default=0, metavar="SECONDS", help="keep doing it, this often")
    s.set_defaults(fn=cmd_maintain)

    s = sub.add_parser("query", help="sql over the lake with duckdb; views: changes, customers, orders, payments")
    s.add_argument("sql", help="a query, an example name (orders-as-of, row-history, changes-per-minute), "
                               "or 'examples' to list them")
    s.add_argument("--as-of", help="read the mirrors as they were at this time (ISO, local time if no zone)")
    s.add_argument("--limit", type=int, default=50)
    s.set_defaults(fn=cmd_query)

    s = sub.add_parser("status", help="how far behind each stage is and how fresh the lake is")
    s.add_argument("--json", action="store_true")
    s.add_argument("--prometheus", action="store_true")
    s.add_argument("--watch", type=float, default=0, metavar="SECONDS")
    s.add_argument("--capture-metrics", default="http://localhost:9201/metrics", help="'' to skip")
    s.set_defaults(fn=cmd_status)

    s = sub.add_parser("metrics", help="serve the status as prometheus metrics")
    s.add_argument("--port", type=int, default=9300)
    s.add_argument("--capture-metrics", default="http://localhost:9201/metrics")
    s.set_defaults(fn=cmd_metrics)

    s = sub.add_parser("dashboard", help="a static page replaying one chaos run")
    s.add_argument("--run", default="runs/chaos/seed-1.json")
    s.add_argument("--out", default="docs/dashboard")
    s.set_defaults(fn=cmd_dashboard)

    s = sub.add_parser("coordinate", help="commit what several workers write, one iceberg commit per round")
    s.add_argument("--workers", type=int, default=2)
    s.add_argument("--every", type=float, default=1.0, help="seconds between rounds")
    s.add_argument("--timeout", type=float, default=10.0, help="give up on a round after this many seconds")
    s.add_argument("--seconds", type=float)
    s.add_argument("--crash-before-commit", type=int, default=0, metavar="N",
                   help="fault injection: die with commit N's files written, before committing them")
    s.add_argument("--idle-exit", type=float, help="stop once no worker has held anything for this long")
    s.add_argument("--quiet", action="store_true")
    s.set_defaults(fn=cmd_coordinate)

    s = sub.add_parser("worker", help="read a share of the change topics and write files for the coordinator")
    s.add_argument("--index", type=int, required=True)
    s.add_argument("--workers", type=int, default=2)
    s.add_argument("--quiet", action="store_true")
    s.set_defaults(fn=cmd_worker)

    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
