"""Compare two versions of the same tables and say exactly where they differ."""

from __future__ import annotations

from dataclasses import dataclass, field

import psycopg
from psycopg.rows import dict_row

from . import truth
from .config import KEYS
from .values import canon_row, key_of, normal

Tables = dict[str, dict[tuple, dict]]


@dataclass
class Diff:
    missing: dict[str, list[tuple]] = field(default_factory=dict)    # in expected, not in actual
    extra: dict[str, list[tuple]] = field(default_factory=dict)      # in actual, not in expected
    changed: dict[str, list[tuple]] = field(default_factory=dict)    # same key, different values
    rows: dict[str, int] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not any(self.missing.values()) and not any(self.extra.values()) and not any(self.changed.values())

    def report(self, limit: int = 5) -> str:
        lines = []
        for table, n in self.rows.items():
            bad = len(self.missing.get(table, [])) + len(self.extra.get(table, [])) + len(self.changed.get(table, []))
            lines.append(f"{table:<10} {n:>7} rows  {'match' if not bad else f'{bad} differ'}")
            for label, found in (("missing", self.missing), ("extra", self.extra), ("changed", self.changed)):
                for key in found.get(table, [])[:limit]:
                    lines.append(f"    {label}: {key}")
        return "\n".join(lines)


def compare(expected: Tables, actual: Tables) -> Diff:
    diff = Diff()
    for table in KEYS:
        exp, act = expected.get(table, {}), actual.get(table, {})
        diff.rows[table] = len(act)
        diff.missing[table] = sorted(k for k in exp if k not in act)
        diff.extra[table] = sorted(k for k in act if k not in exp)
        diff.changed[table] = sorted(k for k in exp if k in act and exp[k] != act[k])
    return diff


def dump(dsn: str) -> Tables:
    """The source tables right now, in the normalised form."""
    out: Tables = {}
    with psycopg.connect(dsn, row_factory=dict_row) as conn, conn.cursor() as cur:
        cur.execute("begin isolation level repeatable read read only")
        for table, cols in KEYS.items():
            cur.execute(f"select * from {table}")
            out[table] = {key_of(r, cols): normal(canon_row(r)) for r in cur.fetchall()}
        cur.execute("commit")
    return out


def resolver(dsn: str):
    def resolve(xids: list[int]) -> dict[int, str]:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute("select x, pg_xact_status(x::text::xid8) from unnest(%s::bigint[]) as x", (xids,))
            return {x: s for x, s in cur.fetchall()}
    return resolve


def truth_against_source(truth_path: str, dsn: str) -> Diff:
    """Replaying the truth log must give exactly what is in Postgres. If not, the answer key is wrong."""
    txns = truth.read(truth_path, resolve=resolver(dsn))
    return compare(truth.replay(txns).normalised(), dump(dsn))
