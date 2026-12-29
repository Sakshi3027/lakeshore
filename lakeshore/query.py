"""SQL over the lake with DuckDB, now or as of any moment.

The Iceberg tables are read through pyiceberg into Arrow and handed to DuckDB as views:
`changes` (the changelog) and `customers`, `orders`, `payments` (the mirrors). With
`as_of`, each mirror is read at the snapshot that was current at that moment, which is
time travel: the tables exactly as the lake had them then.
"""

from __future__ import annotations

import datetime as dt

import duckdb
from pyiceberg.exceptions import NoSuchTableError

from . import lake, mirror
from .config import TABLES, Lab

EXAMPLES = {
    "orders-as-of": "select status, count(*) as orders, sum(total) as value from orders group by 1 order by 2 desc",
    "row-history": """
        select end_position, op, commit_time, json_extract_string("row", '$.status') as status,
               json_extract_string("row", '$.total."$dec"') as total
        from (select "end" as end_position, op, commit_time, "row" from changes
              where source_table = 'orders' and json_extract_string(key, '$.id') = (
                  select json_extract_string(key, '$.id') from changes where source_table = 'orders'
                  group by 1 order by count(*) desc limit 1))
        order by end_position""",
    "changes-per-minute": """
        select date_trunc('minute', commit_time) as minute, source_table, op, count(*) as changes
        from changes group by all order by 1, 2, 3""",
}


def connect(as_of: dt.datetime | None = None, lab: Lab | None = None) -> duckdb.DuckDBPyConnection:
    cat = lake.catalog(lab or Lab())
    con = duckdb.connect()
    tables = {"changes": lake.CHANGES} | {t: mirror.mirror_name(t) for t in TABLES}
    for view, name in tables.items():
        try:
            table = cat.load_table(name)
        except NoSuchTableError:
            continue
        snapshot_id = None
        if as_of is not None:
            snap = table.snapshot_as_of_timestamp(int(as_of.timestamp() * 1000))
            if snap is None:
                continue  # the table didn't exist yet
            snapshot_id = snap.snapshot_id
        data = table.scan(snapshot_id=snapshot_id).to_arrow()
        con.register(f"_{view}", data)
        con.execute(f"create view {view} as select * from _{view}")
    return con


def run(sql: str, as_of: dt.datetime | None = None) -> tuple[list[str], list[tuple]]:
    con = connect(as_of)
    sql = EXAMPLES.get(sql, sql)
    cur = con.execute(sql)
    return [d[0] for d in cur.description], cur.fetchall()


def render(columns: list[str], rows: list[tuple], limit: int = 50) -> str:
    shown = [tuple("" if v is None else str(v) for v in r) for r in rows[:limit]]
    widths = [max([len(c)] + [len(r[i]) for r in shown]) for i, c in enumerate(columns)]
    out = ["  ".join(c.ljust(w) for c, w in zip(columns, widths, strict=True)),
           "  ".join("-" * w for w in widths)]
    out += ["  ".join(v.ljust(w) for v, w in zip(r, widths, strict=True)) for r in shown]
    if len(rows) > limit:
        out.append(f"... {len(rows) - limit} more rows")
    return "\n".join(out)
