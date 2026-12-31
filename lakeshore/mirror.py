"""Mirror tables: one typed Iceberg table per source table, equal to the source.

The mirror reads the changelog rows it hasn't applied yet (the writer stamps every row
with its commit number), works out the net effect per primary key in commit order, and
commits it in one Iceberg transaction together with the commit number it has applied
up to. A crash before that commit changes nothing; a restart picks up from the stored
number. So each changelog row is applied exactly once.

Schema changes in the source arrive as new column lists. They become Iceberg schema
changes in the same commit: a renamed column keeps its Iceberg field (and its history),
an added column is added, and a column added with a default is filled in for the rows
that already existed, using the value Postgres itself keeps for them (attmissingval),
because no row change is ever sent for those rows.

Iceberg can widen a decimal's precision but never change its scale, so every numeric
column is stored as decimal(38, 10). numeric(12,2) widened to numeric(18,4) then needs
no rewrite at all.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import psycopg
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError, ValidationException
from pyiceberg.expressions import AlwaysTrue, And, GreaterThan, In
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import (
    BooleanType,
    DecimalType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from . import lake, topics
from .config import DDL_TABLE, KEYS, TABLES, Lab

APPLIED = "lakeshore.applied-batch"
NEWEST = "lakeshore.newest-commit"     # source commit time of the newest change the mirror reflects
SNAPSHOT = "lakeshore.snapshot"        # consistent point of the initial snapshot the mirror holds
COLUMNS = "lakeshore.columns"
UNCHANGED = {"$unchanged": True}
SCALE = Decimal(1).scaleb(-10)

KIND_BY_OID = {16: "bool", 20: "int", 21: "int", 23: "int", 1700: "dec", 1184: "ts", 114: "json", 3802: "json"}
ICEBERG = {"bool": BooleanType(), "int": LongType(), "dec": DecimalType(38, 10), "ts": TimestamptzType(),
           "json": StringType(), "str": StringType()}
ARROW = {"bool": pa.bool_(), "int": pa.int64(), "dec": pa.decimal128(38, 10), "ts": pa.timestamp("us", tz="UTC"),
         "json": pa.string(), "str": pa.string()}


def kind(col: dict) -> str:
    return KIND_BY_OID.get(col["type"], "str")


def mirror_name(table: str) -> str:
    return f"{lake.NAMESPACE}.{table}"


# value conversion ---------------------------------------------------------------

def to_lake(value: Any, k: str) -> Any:
    if value is None:
        return None
    if k == "dec":
        return Decimal(value["$dec"]).quantize(SCALE)
    if k == "ts":
        return dt.datetime.fromisoformat(value["$ts"].replace("Z", "+00:00"))
    if k == "json":
        return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return value


def from_lake(value: Any, k: str) -> Any:
    if value is None:
        return None
    if k == "dec":
        return {"$dec": str(value)}
    if k == "ts":
        return {"$ts": value.astimezone(dt.UTC).isoformat()}
    if k == "json":
        return json.loads(value)
    return value


# schema changes -----------------------------------------------------------------

@dataclass
class Evolution:
    renames: list[tuple[str, str]] = field(default_factory=list)
    adds: list[dict] = field(default_factory=list)


def diff(old: list[dict], new: list[dict]) -> Evolution:
    """How the source table's columns changed. Renames keep their position in the list."""
    ev = Evolution()
    old_names = [c["name"] for c in old]
    new_names = [c["name"] for c in new]
    renamed = {}
    for o, n in zip(old, new, strict=False):
        if o["name"] != n["name"] and o["name"] not in new_names and n["name"] not in old_names:
            if kind(o) != kind(n):
                raise ValueError(f"{o['name']} became {n['name']} with another type; refusing to guess")
            ev.renames.append((o["name"], n["name"]))
            renamed[n["name"]] = o["name"]
    by_name = {c["name"]: c for c in old}
    for c in new:
        if c["name"] in renamed:
            continue
        if c["name"] not in by_name:
            ev.adds.append(c)
        elif kind(by_name[c["name"]]) != kind(c):
            raise ValueError(f"{c['name']} changed from {kind(by_name[c['name']])} to {kind(c)}; refusing to guess")
    # A dropped column stays in the mirror, nullable, and new rows leave it empty.
    return ev


def missing_value(dsn: str, table: str, col: dict, recorded: dict | None = None) -> Any:
    """The value Postgres gives rows that existed before a column was added with a default.

    The DDL event trigger records it at the moment of the change; asking Postgres now is
    the fallback for a change that arrived without that record."""
    if recorded is not None:
        text = recorded.get(col["name"])
        if text is None:
            return None
    else:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute("select atthasmissing, attmissingval::text from pg_attribute "
                        "where attrelid = %s::regclass and attname = %s", (f"public.{table}", col["name"]))
            got = cur.fetchone()
        if not got or not got[0]:
            return None
        text = got[1]
    text = text.strip("{}").strip('"')
    k = kind(col)
    if k == "bool":
        return text == "t"
    if k == "int":
        return int(text)
    if k == "dec":
        return {"$dec": text}
    return text


# applying -----------------------------------------------------------------------

@dataclass
class Result:
    table: str
    changes: int = 0
    upserts: int = 0
    deletes: int = 0
    renames: list = field(default_factory=list)
    adds: list = field(default_factory=list)
    backfilled: bool = False
    applied: int = 0


def iceberg_schema(cols: list[dict], key: tuple[str, ...]) -> Schema:
    fields = [NestedField(i + 1, c["name"], ICEBERG[kind(c)], required=c["name"] in key) for i, c in enumerate(cols)]
    ids = [f.field_id for f in fields if f.name in key]
    return Schema(*fields, identifier_field_ids=ids)


def arrow_rows(rows: list[dict], cols: list[dict], key: tuple[str, ...]) -> pa.Table:
    schema = pa.schema([pa.field(c["name"], ARROW[kind(c)], nullable=c["name"] not in key) for c in cols])
    data = {c["name"]: [to_lake(r.get(c["name"]), kind(c)) for r in rows] for c in cols}
    return pa.Table.from_pydict(data, schema=schema)


def read_mirror(table: Table, cols: list[dict], row_filter=None) -> list[dict]:
    kinds = {c["name"]: kind(c) for c in cols}
    scan = table.scan(row_filter=row_filter) if row_filter is not None else table.scan()
    return [{k: from_lake(v, kinds.get(k, "str")) for k, v in r.items()} for r in scan.to_arrow().to_pylist()]


def apply_table(cat, changes: Table, schemas: dict[str, dict], name: str, lab: Lab) -> Result:
    res = Result(name)
    key = KEYS[name]
    try:
        mirror: Table | None = cat.load_table(mirror_name(name))
        props = mirror.properties
        applied = int(props.get(APPLIED, "0"))
        cols: list[dict] | None = json.loads(props[COLUMNS])
    except NoSuchTableError:
        mirror, applied, cols = None, 0, None
    res.applied = applied
    # Work from one changelog snapshot: everything up to its batch is applied, even batches
    # that didn't touch this table, so "caught up to" means the same thing for every mirror.
    base = changes.current_snapshot()
    if base is None:
        return res
    upto = int(base.summary.additional_properties.get(lake.BATCH, "0"))
    newest = base.summary.additional_properties.get(lake.NEWEST, "")
    if upto <= applied:
        return res
    rows = changes.scan(snapshot_id=base.snapshot_id,
                        row_filter=And(In("source_table", [name, DDL_TABLE]), GreaterThan("batch", applied)),
                        selected_fields=("source_table", "op", "end", "seq", "part", "key", "row", "schema",
                                         "batch", "commit_lsn"),
                        ).to_arrow()
    rows = rows.sort_by([("batch", "ascending"), ("end", "ascending"), ("seq", "ascending"),
                         ("part", "ascending")]).to_pylist()
    rows = [r for r in rows if r["source_table"] == name or json.loads(r["row"]).get("table_name") == name]
    if not rows:
        if mirror is not None:
            txn = mirror.transaction()
            txn.set_properties({APPLIED: str(upto), NEWEST: newest})
            txn.commit_transaction()
            res.applied = upto
        return res
    first_cols = cols
    state: dict[tuple, dict | None] = {}
    backfill: dict[str, Any] = {}
    # A snapshot is a whole picture of the table. When one from a new consistent point
    # starts (the first one, or a retake after capture died mid snapshot), everything the
    # mirror held before is replaced by it: a row deleted while no slot existed must not
    # survive from an older, half written picture.
    snapshot_cp = mirror.properties.get(SNAPSHOT) if mirror is not None else None
    reset = False

    def current(k: tuple) -> dict | None:
        if k in state:
            return state[k]
        if mirror is None or cols is None or reset:
            return None
        found = read_mirror(mirror, cols, In(key[0], [k[0]]))
        return found[0] if found else None

    for r in rows:
        recorded = None
        if r["source_table"] == DDL_TABLE:
            # A schema change, at the commit where it happened, with the table's new columns.
            ddl = json.loads(r["row"])
            if r["op"] != "insert":
                continue
            new_cols, recorded = ddl["columns"], ddl.get("missing") or {}
        else:
            new_cols = schemas[r["schema"]]["columns"]
        if cols is None:
            cols = new_cols
        elif new_cols != cols:
            ev = diff(cols, new_cols)
            for old, new in ev.renames:
                for row in state.values():
                    if row is not None and old in row:
                        row[new] = row.pop(old)
                backfill = {new if c == old else c: v for c, v in backfill.items()}
            for c in ev.adds:
                value = missing_value(lab.source_dsn, name, c, recorded)
                if value is not None:
                    backfill[c["name"]] = value
                    for row in state.values():
                        if row is not None and c["name"] not in row:
                            row[c["name"]] = value
            res.renames += ev.renames
            res.adds += [c["name"] for c in ev.adds]
            cols = new_cols
        if recorded is not None:
            continue
        res.changes += 1
        if r["op"] == "snapshot" and r["commit_lsn"] != snapshot_cp:
            snapshot_cp, reset = r["commit_lsn"], True
            state.clear()
            backfill.clear()
        k = tuple(json.loads(r["key"])[c] for c in key)
        if r["op"] == "delete":
            state[k] = None
            continue
        row = json.loads(r["row"])
        new_k = tuple(row[c] for c in key)
        before = None
        if any(v == UNCHANGED for v in row.values()):
            before = current(k)
        if new_k != k:
            state[k] = None
        for c, v in list(row.items()):
            if v == UNCHANGED:
                if before is None or before.get(c) == UNCHANGED:
                    raise ValueError(f"{name} {k}: no earlier value for unchanged column {c}")
                row[c] = before[c]
        state[new_k] = row

    batch = upto
    upserts = [r for r in state.values() if r is not None]
    res.upserts = len(upserts)
    res.deletes = sum(1 for r in state.values() if r is None)
    new_props = {APPLIED: str(batch), COLUMNS: json.dumps(cols), NEWEST: newest}
    if snapshot_cp:
        new_props[SNAPSHOT] = snapshot_cp

    if mirror is None:
        mirror = cat.create_table(mirror_name(name), schema=iceberg_schema(cols, key),
                                  properties=new_props | lake.METADATA_RETENTION)
        if upserts:
            txn = mirror.transaction()
            txn.append(arrow_rows(upserts, cols, key), snapshot_properties=new_props)
            txn.set_properties(new_props)
            txn.commit_transaction()
        res.applied = batch
        return res

    txn = mirror.transaction()
    if res.renames or res.adds:
        with txn.update_schema() as us:
            for old, new in res.renames:
                us.rename_column(old, new)
            for c in [c for c in cols if c["name"] in res.adds]:
                us.add_column(c["name"], ICEBERG[kind(c)])
    if reset:
        res.backfilled = True
        txn.delete(AlwaysTrue())
        txn.append(arrow_rows(upserts, cols, key), snapshot_properties=new_props)
    elif backfill and first_cols is not None:
        # Rows that existed before the column was added never get a change of their own.
        res.backfilled = True
        renamed = dict(res.renames)
        everything = []
        for row in read_mirror(mirror, first_cols):
            row = {renamed.get(c, c): v for c, v in row.items()}
            k = tuple(row[c] for c in key)
            if k in state:
                continue
            for c, v in backfill.items():
                if row.get(c) is None:
                    row[c] = v
            everything.append(row)
        # An overwrite is a delete snapshot then an append snapshot. Only the append is a state
        # a reader should ever time travel to, so only it is tagged with what was applied.
        txn.delete(AlwaysTrue())
        txn.append(arrow_rows(everything + upserts, cols, key), snapshot_properties=new_props)
    else:
        # The last snapshot of the commit carries what it applied, so a time travel read of
        # any mirror snapshot knows which changelog commits it reflects.
        keys = [k[0] for k in state]
        txn.delete(In(key[0], keys), snapshot_properties={} if upserts else new_props)
        if upserts:
            txn.append(arrow_rows(upserts, cols, key), snapshot_properties=new_props)
    txn.set_properties(new_props)
    txn.commit_transaction()
    res.applied = batch
    return res


def run(lab: Lab | None = None, prefix: str = "shop") -> list[Result]:
    lab = lab or Lab()
    cat = lake.catalog(lab)
    changes = lake.changes_table(cat)
    schemas = topics.schemas(lab.kafka, prefix)
    results = []
    for t in TABLES:
        try:
            results.append(apply_table(cat, changes, schemas, t, lab))
        except (CommitFailedException, ValidationException):
            # Maintenance rewrote the mirror while we worked. Nothing of ours landed; the next
            # round starts again from the batch the mirror says it has applied.
            results.append(Result(t))
    return results


def snapshot(lab: Lab | None = None) -> dict[str, dict[tuple, dict]]:
    """Every mirror, keyed like verify.dump, values in the canonical form."""
    lab = lab or Lab()
    cat = lake.catalog(lab)
    out = {}
    for t in TABLES:
        try:
            table = cat.load_table(mirror_name(t))
        except NoSuchTableError:
            out[t] = {}
            continue
        cols = json.loads(table.properties[COLUMNS])
        out[t] = {tuple(r[c] for c in KEYS[t]): r for r in read_mirror(table, cols)}
    return out
