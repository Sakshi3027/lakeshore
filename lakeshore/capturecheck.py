"""Check what capture read from the WAL against the truth log, transaction by transaction.

Each source transaction must be captured exactly once, in commit order, with the same
changes in the same order and the same values. Large values Postgres didn't resend are
allowed only where capture had no way to know them, and are counted.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from . import truth
from .config import DDL_TABLE
from .values import normal

UNCHANGED = {"$unchanged": True}


@dataclass
class CaptureReport:
    expected: int = 0
    captured: int = 0
    missing: list[int] = field(default_factory=list)       # truth seqs never captured
    duplicated: list[int] = field(default_factory=list)    # xids captured more than once
    unknown: list[int] = field(default_factory=list)       # captured xids the truth log doesn't have
    out_of_order: list[int] = field(default_factory=list)  # truth seqs captured after a later one
    wrong: list[tuple[int, str]] = field(default_factory=list)
    unresolved: int = 0                                    # values left as "unchanged"
    changes: int = 0
    ddl_expected: int = 0                                  # schema changes in the truth log
    ddl_captured: int = 0                                  # ...that arrived as recorded changes
    ddl_missing: list[int] = field(default_factory=list)   # truth seqs of schema changes never captured
    snapshot_rows: int = 0                                 # rows that came from the initial snapshot

    @property
    def ok(self) -> bool:
        return not (self.missing or self.duplicated or self.unknown or self.out_of_order or self.wrong
                    or self.ddl_missing)

    def report(self, limit: int = 5) -> str:
        lines = [
            f"transactions  expected {self.expected}, captured {self.captured}, changes {self.changes}",
            f"missing       {len(self.missing)}",
            f"duplicated    {len(self.duplicated)}",
            f"unknown       {len(self.unknown)}",
            f"out of order  {len(self.out_of_order)}",
            f"wrong values  {len(self.wrong)}",
            f"left unchanged-marked {self.unresolved}",
            f"schema changes captured {self.ddl_captured} of {self.ddl_expected}",
        ]
        if self.snapshot_rows:
            lines.append(f"rows from the initial snapshot {self.snapshot_rows} (checked separately)")
        for seq, why in self.wrong[:limit]:
            lines.append(f"    seq {seq}: {why}")
        for seq in self.missing[:limit]:
            lines.append(f"    missing seq {seq}")
        return "\n".join(lines)


def load_captured(path: str | Path) -> list[dict]:
    out = []
    with Path(path).open(encoding="utf-8") as f:
        for raw in f:
            if raw.endswith("\n"):
                line = json.loads(raw)
                if "changes" in line:
                    out.append(line)
    return out


def _cmp(captured: dict, expected: dict) -> tuple[dict, int]:
    """Captured row with unchanged markers swapped for the expected value, and how many there were."""
    filled, n = {}, 0
    for k, v in captured.items():
        if v == UNCHANGED:
            filled[k] = expected.get(k)
            n += 1
        else:
            filled[k] = v
    return filled, n


def check(captured: str | Path | list[dict], txns: list[dict], covered: set[int] | None = None) -> CaptureReport:
    """`covered` is the truth seqs already in the initial snapshot: those arrive as snapshot
    rows, not as transactions, and are checked by the backfill check instead."""
    rep = CaptureReport()
    covered = covered or set()
    wanted = {t["xid"] & 0xFFFFFFFF: t for t in txns if "ops" in t and t["seq"] not in covered}
    ddl_wanted = {t["xid"] & 0xFFFFFFFF: t for t in txns if "ddl" in t and t["seq"] not in covered}
    rep.expected = len(wanted)
    rep.ddl_expected = len(ddl_wanted)
    seen: set[int] = set()
    ddl_seen: set[int] = set()
    last_seq = 0
    for cap in captured if isinstance(captured, list) else load_captured(captured):
        # Rows from the initial snapshot and recorded schema changes aren't row changes the
        # truth log made; they are checked on their own.
        snap = [c for c in cap["changes"] if c["op"] == "snapshot"]
        ddl = [c for c in cap["changes"] if c["table"] == DDL_TABLE and c["op"] != "snapshot"]
        changes = [c for c in cap["changes"] if c["op"] != "snapshot" and c["table"] != DDL_TABLE]
        rep.snapshot_rows += len(snap)
        if ddl and cap["xid"] in ddl_wanted:
            if cap["xid"] in ddl_seen:
                rep.duplicated.append(cap["xid"])
            ddl_seen.add(cap["xid"])
            rep.ddl_captured += 1
        if not changes:
            if ddl and cap["xid"] not in ddl_wanted:
                rep.unknown.append(cap["xid"])
            continue
        cap = dict(cap, changes=changes)
        rep.captured += 1
        rep.changes += len(cap["changes"])
        xid = cap["xid"]
        if xid in seen:
            rep.duplicated.append(xid)
            continue
        seen.add(xid)
        exp = wanted.get(xid)
        if exp is None:
            rep.unknown.append(xid)
            continue
        if exp["seq"] < last_seq:
            rep.out_of_order.append(exp["seq"])
        last_seq = max(last_seq, exp["seq"])
        if len(cap["changes"]) != len(exp["ops"]):
            rep.wrong.append((exp["seq"], f"{len(cap['changes'])} changes, expected {len(exp['ops'])}"))
            continue
        for i, (c, e) in enumerate(zip(cap["changes"], exp["ops"], strict=True)):
            if (c["op"], c["table"]) != (e["op"], e["table"]):
                rep.wrong.append((exp["seq"], f"change {i}: {c['op']} {c['table']}, expected {e['op']} {e['table']}"))
                break
            key = e.get("key") or {k: e["row"][k] for k in c["key"]}
            if normal(c["key"]) != normal(key):
                rep.wrong.append((exp["seq"], f"change {i}: key {c['key']} expected {key}"))
                break
            row, n = _cmp(c["row"], e["row"])
            rep.unresolved += n
            if normal(row) != normal(e["row"]):
                cols = sorted(k for k in set(row) | set(e["row"]) if normal(row.get(k)) != normal(e["row"].get(k)))
                rep.wrong.append((exp["seq"], f"change {i} on {e['table']}: columns {cols} differ"))
                break
    rep.missing = sorted(t["seq"] for x, t in wanted.items() if x not in seen)
    rep.ddl_missing = sorted(t["seq"] for x, t in ddl_wanted.items() if x not in ddl_seen)
    return rep


def check_files(captured_path: str, truth_path: str, resolve=None) -> CaptureReport:
    return check(captured_path, truth.read(truth_path, resolve=resolve))
