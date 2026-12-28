"""A tiny stand-in for the source database, strict about keys and references.

It understands exactly the statements the planner writes, so a planner bug that would
make Postgres reject a statement fails here too, without docker.
"""

from __future__ import annotations

import re

from lakeshore.workload import Op, Txn

INSERT = re.compile(r"insert into (\w+) \((.+?)\) values")
UPDATE = re.compile(r"update (\w+) set (\w+) = %s where id = %s")
DELETE = re.compile(r"delete from (\w+) where id = %s")


class FakeDB:
    def __init__(self) -> None:
        self.rows: dict[str, dict] = {"customers": {}, "orders": {}, "payments": {}}
        self.next_customer = 1
        self.columns = {"orders": {"notes"}}

    def run(self, txn: Txn) -> None:
        if txn.ddl:
            d = txn.ddl
            if d["kind"] == "rename_column":
                for row in self.rows[d["table"]].values():
                    row[d["to"]] = row.pop(d["column"], None)
            return
        for op in txn.ops:
            rows = self.execute(op)
            assert rows, f"{op.op} on {op.table} touched nothing"
            if op.learn:
                op.learn(rows)

    def execute(self, op: Op) -> list[dict]:
        if m := INSERT.match(op.sql):
            table, cols = m.group(1), [c.strip() for c in m.group(2).split(",")]
            row = dict(zip(cols, op.params, strict=True))
            if table == "customers":
                row["id"] = self.next_customer
                self.next_customer += 1
            if table == "orders":
                assert row["customer_id"] in self.rows["customers"], "order for a missing customer"
            if table == "payments":
                assert row["order_id"] in self.rows["orders"], "payment for a missing order"
            assert row["id"] not in self.rows[table], f"duplicate {table} {row['id']}"
            self.rows[table][row["id"]] = row
            return [dict(row)]
        if m := UPDATE.match(op.sql):
            table, col = m.groups()
            value, key = op.params
            row = self.rows[table].get(key)
            if row is None:
                return []
            if col == "id":
                assert value not in self.rows[table], f"rekey onto existing {table} {value}"
                del self.rows[table][key]
                self.rows[table][value] = row
            row[col] = value
            return [dict(row)]
        if m := DELETE.match(op.sql):
            table = m.group(1)
            (key,) = op.params
            if table == "orders":
                assert not any(p["order_id"] == key for p in self.rows["payments"].values()), "order still paid"
            if table == "customers":
                assert not any(o["customer_id"] == key for o in self.rows["orders"].values()), "customer has orders"
            row = self.rows[table].pop(key, None)
            return [row] if row else []
        raise AssertionError(f"statement the fake doesn't know: {op.sql}")
