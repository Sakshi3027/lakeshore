"""One report for every promise in docs/design.md, checked against one truth log.

    nothing lost          every committed source change is in the changelog
    nothing doubled       no change is in the changelog twice
    order per row         each row's changes are in the changelog in commit order
    transactions whole    every transaction landed in one lake commit, all of it
    mirror equals source  each mirror equals the truth log replay (and Postgres, if quiet)
    schema changes flow   renames and added columns reached the mirrors
    time travel           past mirror snapshots equal the replay up to what they had applied

Optional: the same lost/doubled/order checks on the Kafka topics.
"""

from __future__ import annotations

import json
import random
from dataclasses import asdict, dataclass, field
from typing import Any

from pyiceberg.exceptions import NoSuchTableError

from . import capturecheck, lake, mirror, topics, truth, verify
from .config import KEYS, TABLES, Lab
from .values import normal


@dataclass
class Promise:
    name: str
    ok: bool
    detail: str
    facts: dict[str, Any] = field(default_factory=dict)


@dataclass
class Report:
    promises: list[Promise] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(p.ok for p in self.promises)

    def add(self, name: str, ok: bool, detail: str, **facts) -> None:
        self.promises.append(Promise(name, ok, detail, facts))

    def text(self) -> str:
        width = max(len(p.name) for p in self.promises)
        lines = [f"{'ok  ' if p.ok else 'FAIL'}  {p.name:<{width}}  {p.detail}" for p in self.promises]
        lines.append("")
        lines.append("every promise holds" if self.ok else "a promise is BROKEN")
        return "\n".join(lines)

    def json(self) -> str:
        return json.dumps({"ok": self.ok, "promises": [asdict(p) for p in self.promises]}, indent=2, default=str)


def _changelog(table) -> list[dict]:
    fields = ("source_table", "op", "end", "seq", "part", "batch", "xid", "key", "row")
    rows = table.scan(selected_fields=fields).to_arrow()
    return rows.sort_by([("batch", "ascending"), ("end", "ascending"), ("seq", "ascending"),
                         ("part", "ascending")]).to_pylist()


def order_per_row(rows: list[dict]) -> list[tuple]:
    """Rows whose changes are out of commit order. Commit positions only grow, so per key
    the positions must grow in the order the lake committed them."""
    last: dict[tuple, int] = {}
    bad = []
    for r in rows:
        key = json.loads(r["key"])
        cols = KEYS.get(r["source_table"], ("id",))
        touched = [tuple(key[c] for c in cols)]
        if r["op"] != "delete":
            row = json.loads(r["row"])
            touched.append(tuple(row[c] for c in cols))
        for k in set(touched):
            ident = (r["source_table"], k)
            if ident in last and last[ident] >= r["end"] and last[ident] != r["end"]:
                bad.append(ident)
            last[ident] = r["end"]
    return bad


def split_transactions(rows: list[dict]) -> list[int]:
    """Transactions whose changes are spread over more than one lake commit."""
    batches: dict[int, set] = {}
    for r in rows:
        batches.setdefault(r["end"], set()).add(r["batch"])
    return sorted(e for e, b in batches.items() if len(b) > 1)


def _strip(rows: dict, cols) -> None:
    for r in rows.values():
        for c in cols:
            r.pop(c, None)


def mirror_vs(expected: dict, actual: dict) -> tuple[verify.Diff, dict[str, list[str]]]:
    """Compare, setting aside columns the source added that the mirror hasn't been told about yet."""
    pending = {}
    for t in TABLES:
        exp, act = expected.get(t, {}), actual.get(t, {})
        have = set().union(*act.values()) if act else set()
        want = set().union(*exp.values()) if exp else set()
        if act and want - have:
            pending[t] = sorted(want - have)
            _strip(exp, pending[t])
    return verify.compare(expected, actual), pending


def time_travel(cat, txns: list[dict], rows: list[dict], points: int, seed: int = 1,
                covered: set[int] | None = None) -> tuple[int, list[str]]:
    """Read past mirror snapshots and compare each with the truth replayed up to what it had applied.

    A mirror snapshot records the changelog commit it applied through. The changelog says
    which source transactions each commit holds, so the expected table is the truth log
    replayed with exactly those transactions (and the schema changes that came before them).
    """
    xid_batch = {r["xid"] & 0xFFFFFFFF: r["batch"] for r in rows if r["op"] != "snapshot"}
    # The initial snapshot stands in for every transaction it covers, from the commit that
    # finished writing it. A mirror version taken while it was half written has no single
    # point in the truth log to compare with, so those are skipped.
    snap_batches = [r["batch"] for r in rows if r["op"] == "snapshot"]
    snap_first, snap_last = (min(snap_batches), max(snap_batches)) if snap_batches else (None, None)
    covered = covered or set()
    checked, failures = 0, []
    rng = random.Random(seed)
    for t in TABLES:
        try:
            table = cat.load_table(mirror.mirror_name(t))
        except NoSuchTableError:
            continue
        snaps = [s for s in table.snapshots() if mirror.APPLIED in s.summary.additional_properties]
        for snap in sorted(rng.sample(snaps, min(points, len(snaps))), key=lambda s: s.sequence_number):
            props = snap.summary.additional_properties
            applied = int(props[mirror.APPLIED])
            if snap_first is not None and snap_first <= applied < snap_last:
                continue
            with_snapshot = snap_last is not None and applied >= snap_last
            kinds = {c["name"]: mirror.kind(c) for c in json.loads(props[mirror.COLUMNS])}
            included = {x for x, b in xid_batch.items() if b <= applied}
            if with_snapshot:
                included |= {tx["xid"] & 0xFFFFFFFF for tx in txns if tx["seq"] in covered}
            top = max((tx["seq"] for tx in txns if "ops" in tx and (tx["xid"] & 0xFFFFFFFF) in included), default=0)
            replay = [tx for tx in txns if ("ops" in tx and (tx["xid"] & 0xFFFFFFFF) in included)
                      or ("ddl" in tx and tx["seq"] < top)]
            expected = {o: {} for o in TABLES}
            expected[t] = truth.replay(replay).normalised()[t]
            got = table.scan(snapshot_id=snap.snapshot_id).to_arrow().to_pylist()
            actual = {o: {} for o in TABLES}
            actual[t] = {tuple(r[c] for c in KEYS[t]):
                         normal({k: mirror.from_lake(v, kinds.get(k, "str")) for k, v in r.items()}) for r in got}
            diff, _ = mirror_vs(expected, actual)
            checked += 1
            if not diff.ok:
                failures.append(f"{t} snapshot {snap.snapshot_id} (through commit {applied})")
    return checked, failures


def run(truth_path: str, *, lab: Lab | None = None, kafka: bool = False, source: bool = False,
        points: int = 5) -> Report:
    lab = lab or Lab()
    rep = Report()
    txns = truth.read(truth_path, resolve=verify.resolver(lab.source_dsn))
    cat = lake.catalog(lab)
    changes = lake.changes_table(cat)
    rows = _changelog(changes)
    marks = topics.snapshot_marks(lab.kafka)
    mark = marks[-1] if marks else None
    covered = {t["seq"] for t in txns if mark and topics.visible(t["xid"], mark["snapshot"])}
    cap = capturecheck.check(lake.read_changes(changes), txns, covered)
    pairs = [(r["end"], r["seq"], r["part"] or 0) for r in rows]
    doubled = len(pairs) - len(set(pairs))

    rep.add("nothing lost", not cap.missing and not cap.wrong,
            f"{cap.captured} of {cap.expected} transactions in the changelog, {len(cap.missing)} missing, "
            f"{len(cap.wrong)} with wrong changes", missing=cap.missing[:20], wrong=cap.wrong[:20])
    rep.add("nothing doubled", not doubled and not cap.duplicated and not cap.unknown,
            f"{len(rows)} changes, {doubled} written twice, {len(cap.unknown)} the source never made",
            doubled=doubled)
    bad_order = order_per_row(rows)
    rep.add("order per row", not bad_order,
            f"{len({(r['source_table'], r['key']) for r in rows})} rows followed, {len(bad_order)} out of order",
            out_of_order=[list(x) for x in bad_order[:20]])
    split = split_transactions(rows)
    rep.add("transactions whole", not split and not cap.wrong,
            f"{len({r['end'] for r in rows})} transactions, {len(split)} split across lake commits",
            split=split[:20])

    if kafka:
        read = topics.assemble(topics.read_all(lab.kafka), schema_topic="shop._schemas")
        kc = capturecheck.check(read.txns, txns, covered)
        rep.add("kafka has everything", kc.ok and not read.incomplete,
                f"{read.messages} messages, {read.repeats} repeats (allowed, readers drop them), "
                f"{len(kc.missing)} transactions missing, {len(read.incomplete)} incomplete")

    actual = {t: {k: normal(r) for k, r in rows_.items()} for t, rows_ in mirror.snapshot(lab).items()}
    expected = truth.replay(txns).normalised()
    diff, pending = mirror_vs(expected, {t: dict(v) for t, v in actual.items()})
    counts = ", ".join(f"{t} {len(actual[t])}" for t in TABLES)
    note = f"; waiting on the next change for {pending}" if pending else ""
    rep.add("mirror equals source", diff.ok, f"{counts} rows equal the truth replay{note}",
            report=diff.report() if not diff.ok else "")
    if source:
        src = verify.dump(lab.source_dsn)
        for t, cols in pending.items():
            _strip(src[t], cols)
        sdiff = verify.compare(src, actual)
        rep.add("mirror equals postgres", sdiff.ok, "every row equals Postgres right now" if sdiff.ok else
                sdiff.report())

    rep.promises.append(schema_flow(cat, txns, pending, cap))

    if mark:
        rep.promises.append(backfill(changes, txns, covered, mark))
    checked, failures = time_travel(cat, txns, rows, points, covered=covered)
    rep.add("time travel", not failures, f"{checked} past mirror snapshots equal the replay up to what they applied"
            + (f", {len(failures)} do not: {failures[:3]}" if failures else ""))
    return rep


def schema_flow(cat, txns: list[dict], pending: dict[str, list[str]], cap=None) -> Promise:
    problems, done = [], 0
    for tx in txns:
        ddl = tx.get("ddl")
        if not ddl:
            continue
        try:
            cols = [f.name for f in cat.load_table(mirror.mirror_name(ddl["table"])).schema().fields]
        except NoSuchTableError:
            problems.append(f"no mirror for {ddl['table']}")
            continue
        if ddl["kind"] == "rename_column":
            if ddl["to"] in cols and ddl["column"] not in cols:
                done += 1
            elif ddl["to"] not in pending.get(ddl["table"], []):
                problems.append(f"{ddl['table']}.{ddl['column']} not renamed to {ddl['to']}")
        elif ddl["kind"] == "add_column":
            if ddl["column"] in cols:
                done += 1
            elif ddl["column"] not in pending.get(ddl["table"], []):
                problems.append(f"{ddl['table']}.{ddl['column']} missing")
        else:
            done += 1  # a widened type needs nothing in the mirror; values are already compared
    waiting = sum(len(v) for v in pending.values())
    detail = f"{done} schema changes in the mirrors"
    if cap is not None:
        detail = f"{cap.ddl_captured} of {cap.ddl_expected} captured at their own commit, " + detail
        if cap.ddl_missing:
            problems.append(f"never captured: truth seqs {cap.ddl_missing[:5]}")
    if waiting:
        detail += f", {waiting} waiting on a next change"
    if problems:
        detail += f", problems: {problems}"
    return Promise("schema changes flow", not problems, detail)


def backfill(changes, txns: list[dict], covered: set[int], mark: dict) -> Promise:
    """The initial snapshot must equal the truth log replayed with exactly the transactions
    the snapshot saw: every row once, every value right, nothing from after it."""
    from pyiceberg.expressions import And, EqualTo

    got = changes.scan(row_filter=And(EqualTo("op", "snapshot"), EqualTo("commit_lsn", mark["consistent_point"])),
                       selected_fields=("source_table", "key", "row")).to_arrow().to_pylist()
    actual: dict[str, dict] = {t: {} for t in TABLES}
    doubled = 0
    for r in got:
        if r["source_table"] not in actual:
            continue  # the schema change log is copied too, but describes rather than holds data
        k = tuple(json.loads(r["key"])[c] for c in KEYS[r["source_table"]])
        doubled += k in actual[r["source_table"]]
        actual[r["source_table"]][k] = normal(json.loads(r["row"]))
    expected = truth.replay([t for t in txns if t["seq"] in covered]).normalised()
    diff = verify.compare(expected, actual)
    rows = sum(len(v) for v in actual.values())
    ok = diff.ok and not doubled
    detail = (f"{rows} existing rows copied at {mark['consistent_point']}, equal to the {len(covered)} "
              f"transactions the snapshot saw, {doubled} copied twice")
    if not diff.ok:
        detail += "; " + diff.report().replace("\n", " | ")
    return Promise("backfill exact", ok, detail)
