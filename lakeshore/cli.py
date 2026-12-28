"""lakeshore command line."""

from __future__ import annotations

import argparse
import sys

from . import capturecheck, lab, loadgen, verify
from .config import Lab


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
    rep = capturecheck.check_files(args.changes, args.truth, resolve=verify.resolver(Lab().source_dsn))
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
    s.add_argument("--truth", default="runs/truth.jsonl")
    s.set_defaults(fn=cmd_capture_check)

    s = sub.add_parser("slots", help="replication slots and how far behind each is")
    s.add_argument("--drop", metavar="NAME", help="drop a slot so postgres stops keeping wal for it")
    s.set_defaults(fn=cmd_slots)

    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
