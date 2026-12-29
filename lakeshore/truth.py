"""The answer key: every change the load generator made, in commit order.

Each transaction is written down *before* it commits, with its transaction id, and an
`ok` line follows once Postgres confirms the commit. If the generator dies between the
two, the transaction's fate is unknown from the file alone, so it is looked up in
Postgres with pg_xact_status. That way a crash in the generator can never make the
answer key wrong, only slower to read.

Lines look like:
    {"seq": 12, "xid": 5021, "at": "...", "ops": [{"op": "update", "table": "orders", "key": {...}, "row": {...}}]}
    {"seq": 13, "xid": 5022, "at": "...", "ddl": {"kind": "rename_column", ...}}
    {"ok": 12}
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import KEYS
from .values import normal


class TruthLog:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._f = self.path.open("a", encoding="utf-8")
        self._since_sync = 0

    def intend(self, record: dict[str, Any]) -> None:
        self._write(record)
        self._f.flush()
        os.fsync(self._f.fileno())

    def committed(self, seq: int) -> None:
        self._write({"ok": seq})
        self._since_sync += 1
        if self._since_sync >= 50:
            self._f.flush()
            self._since_sync = 0

    def close(self) -> None:
        self._f.flush()
        os.fsync(self._f.fileno())
        self._f.close()

    def _write(self, record: dict[str, Any]) -> None:
        self._f.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")


def read(path: str | Path, resolve: Callable[[list[int]], dict[int, str]] | None = None) -> list[dict[str, Any]]:
    """Committed transactions in order. `resolve` maps xids to pg_xact_status for unconfirmed ones."""
    records: dict[int, dict] = {}
    ok: set[int] = set()
    for line in _lines(path):
        if "ok" in line:
            ok.add(line["ok"])
        else:
            records[line["seq"]] = line
    unsure = [r for s, r in records.items() if s not in ok]
    if unsure:
        if resolve is None:
            raise ValueError(f"{len(unsure)} transactions have no commit mark and nothing to resolve them with")
        status = resolve([r["xid"] for r in unsure])
        for r in unsure:
            state = status.get(r["xid"])
            if state == "committed":
                ok.add(r["seq"])
            elif state not in ("aborted", None):
                raise ValueError(f"transaction {r['xid']} is still {state}")
    return [records[s] for s in sorted(records) if s in ok]


def _lines(path: str | Path) -> Iterator[dict[str, Any]]:
    with Path(path).open(encoding="utf-8") as f:
        for raw in f:
            try:
                yield json.loads(raw)
            except json.JSONDecodeError:
                # A torn last line from a crash mid-write. Its transaction never got an ok.
                continue


@dataclass
class State:
    """Tables as the truth log says they should be, built by replaying it."""

    tables: dict[str, dict[tuple, dict]] = field(default_factory=lambda: {t: {} for t in KEYS})

    def apply(self, txn: dict[str, Any]) -> None:
        if "ddl" in txn:
            self._ddl(txn["ddl"])
            return
        for op in txn["ops"]:
            rows = self.tables[op["table"]]
            cols = KEYS[op["table"]]
            if op["op"] in ("update", "delete"):
                old = tuple(op["key"][c] for c in cols)
                if old not in rows:
                    raise ValueError(f"{op['op']} of missing {op['table']} row {old}")
                del rows[old]
            if op["op"] in ("insert", "update"):
                new = tuple(op["row"][c] for c in cols)
                if new in rows:
                    raise ValueError(f"duplicate {op['table']} row {new}")
                rows[new] = dict(op["row"])  # own copy: schema changes rewrite rows in place

    def _ddl(self, ddl: dict[str, Any]) -> None:
        rows = self.tables[ddl["table"]]
        if ddl["kind"] == "add_column":
            for row in rows.values():
                row[ddl["column"]] = ddl["default"]
        elif ddl["kind"] == "rename_column":
            for row in rows.values():
                row[ddl["to"]] = row.pop(ddl["column"])
        # alter_type keeps values: wider numerics and text compare equal after normalising.

    def normalised(self) -> dict[str, dict[tuple, dict]]:
        return {t: {k: normal(r) for k, r in rows.items()} for t, rows in self.tables.items()}


def replay(txns: list[dict[str, Any]]) -> State:
    state = State()
    for txn in txns:
        state.apply(txn)
    return state
