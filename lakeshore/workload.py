"""What the shop does all day, as transactions.

The planner keeps a small model of what exists (customers, their orders, the payments
on those orders) and picks the next transaction from it, so every statement is valid:
no payment for an order that was deleted, no deleting a customer who still has orders.
It never talks to the database. The load generator runs what it plans and reports back
the rows Postgres returned, which is how the model learns ids the database chose.

The data is deliberately awkward. Names with emoji and quotes, missing values, nested
JSON, large text that Postgres stores out of line, money near the column's limit,
timestamps written in many zones, payments whose primary key changes, and the schema
itself changing while all of this runs.
"""

from __future__ import annotations

import datetime as dt
import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

ZONES = [dt.timezone(dt.timedelta(hours=h, minutes=m)) for h, m in
         [(0, 0), (-8, 0), (-5, 0), (1, 0), (5, 30), (9, 0), (13, 45), (-3, -30), (12, 0)]]

NAMES = ["Ana", "Bo", "Chloé", "D'Arcy", "Émile", "Fatima", "Gu Wei", "Hana", "Ines", "Jürgen",
         "Kwame", "Lea", "Mateo", "Nnamdi", "O'Neil", "Priya", "Quinn", "Rūta", "Søren", "Tomás"]
CITIES = ["Lisbon", "Pune", "São Paulo", "Zürich", "Osaka", "Lagos", "Boston", "Kraków"]
SKUS = [f"SKU-{n:04d}" for n in range(1, 60)]
CURRENCIES = ["USD", "EUR", "INR", "JPY", "GBP"]
METHODS = ["card", "ach", "wallet", "bank_transfer"]
NEXT_STATUS = {"placed": ["paid", "cancelled"], "paid": ["shipped", "refunded"],
               "shipped": ["delivered"], "delivered": [], "cancelled": [], "refunded": []}

# Schema changes, applied in this order while traffic keeps flowing.
MIGRATIONS: list[dict[str, Any]] = [
    {"kind": "add_column", "table": "customers", "column": "loyalty_points", "type": "integer",
     "default": None, "sql": "alter table customers add column loyalty_points integer"},
    {"kind": "alter_type", "table": "payments", "column": "amount", "type": "numeric(18,4)",
     "sql": "alter table payments alter column amount type numeric(18,4)"},
    {"kind": "rename_column", "table": "orders", "column": "notes", "to": "note",
     "sql": "alter table orders rename column notes to note"},
    {"kind": "add_column", "table": "orders", "column": "gift", "type": "boolean", "default": False,
     "sql": "alter table orders add column gift boolean not null default false"},
    {"kind": "alter_type", "table": "payments", "column": "method", "type": "text",
     "sql": "alter table payments alter column method type text"},
]


@dataclass
class Op:
    """One statement. `key` is the row's key before the statement, for updates and deletes."""

    op: str
    table: str
    sql: str
    params: tuple = ()
    key: dict[str, Any] | None = None
    learn: Callable[[list[dict[str, Any]]], None] | None = None


@dataclass
class Txn:
    ops: list[Op] = field(default_factory=list)
    ddl: dict[str, Any] | None = None


@dataclass
class Model:
    customers: dict[int, set] = field(default_factory=dict)     # id -> order ids
    orders: dict[str, dict] = field(default_factory=dict)       # id -> customer, status, payments
    payments: dict[int, dict] = field(default_factory=dict)     # id -> order, captured
    applied: int = 0                                            # migrations done
    next_payment: int = 10_000_000

    def has(self, column: str) -> bool:
        return any(m.get("column") == column and m["kind"] == "add_column" for m in MIGRATIONS[: self.applied])

    @property
    def notes_column(self) -> str:
        return "note" if self.applied >= 3 else "notes"

    @property
    def amount_scale(self) -> int:
        return 4 if self.applied >= 2 else 2


class Planner:
    def __init__(self, seed: int = 7, ddl_every: int = 400) -> None:
        self.rng = random.Random(seed)
        self.model = Model()
        self.ddl_every = ddl_every
        self.planned = 0

    # messy values -----------------------------------------------------------

    def when(self) -> dt.datetime:
        base = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
        moment = base + dt.timedelta(seconds=self.rng.randrange(0, 365 * 86400), microseconds=self.rng.randrange(10**6))
        return moment.astimezone(self.rng.choice(ZONES))

    def name(self) -> str | None:
        r = self.rng.random()
        if r < 0.08:
            return None
        if r < 0.10:
            return ""
        first = self.rng.choice(NAMES)
        return first + (" 🛒" if self.rng.random() < 0.05 else "")

    def address(self) -> dict | None:
        if self.rng.random() < 0.15:
            return None
        addr: dict[str, Any] = {"city": self.rng.choice(CITIES), "lines": [f"{self.rng.randrange(1, 999)} Main St"]}
        if self.rng.random() < 0.3:
            addr["geo"] = {"lat": round(self.rng.uniform(-60, 60), 5), "lng": round(self.rng.uniform(-180, 180), 5)}
        if self.rng.random() < 0.1:
            addr["instructions"] = "leave it with the neighbour, \"blue door\" \\ side gate"
        return addr

    def money(self, scale: int = 2, big: bool = False) -> Decimal:
        top = 9_999_999_999 if big else 2_000
        cents = self.rng.randrange(1, top * 10**scale)
        return Decimal(cents).scaleb(-scale)

    def items(self) -> list[dict]:
        n = 200 if self.rng.random() < 0.02 else self.rng.randrange(1, 6)
        return [{"sku": self.rng.choice(SKUS), "qty": self.rng.randrange(1, 4),
                 "price": str(self.money())} for _ in range(n)]

    def note(self) -> str | None:
        r = self.rng.random()
        if r < 0.6:
            return None
        if r < 0.97:
            return self.rng.choice(["ring twice", "no plastic", "gift wrap ✨", "call on arrival"])
        # Big enough that Postgres stores it out of line (TOAST), the classic CDC trap.
        return "x" * 30_000

    # transactions -----------------------------------------------------------

    def next(self) -> Txn:
        self.planned += 1
        m = self.model
        if self.ddl_every and self.planned % self.ddl_every == 0 and m.applied < len(MIGRATIONS):
            return self.migrate()
        if len(m.customers) < 5:
            return Txn([self.new_customer()])
        choices: list[tuple[Callable[[], list[Op] | Op | None], int]] = [
            (self.new_customer, 8), (self.update_customer, 12), (self.new_order, 18),
            (self.advance_order, 14), (self.delete_order, 4), (self.new_payment, 10),
            (self.capture_payment, 10), (self.rekey_payment, 2), (self.delete_customer, 2),
            (self.edit_note, 4),
        ]
        if m.has("loyalty_points"):
            choices.append((self.loyalty, 6))
        ops: list[Op] = []
        for _ in range(1 if self.rng.random() < 0.75 else self.rng.randrange(2, 4)):
            pick = self.rng.choices([c for c, _ in choices], weights=[w for _, w in choices])[0]
            got = pick()
            if got is None:
                continue
            ops.extend(got if isinstance(got, list) else [got])
        return Txn(ops or [self.new_customer()])

    def migrate(self) -> Txn:
        migration = MIGRATIONS[self.model.applied]
        self.model.applied += 1
        return Txn(ddl=migration)

    def new_customer(self) -> Op:
        email = f"c{self.rng.getrandbits(40):x}@example.com"
        cols = ["email", "name", "address", "tier", "created_at"]
        vals: list[Any] = [email, self.name(), self.address(), self.rng.choice(["standard", "gold"]), self.when()]
        if self.model.has("loyalty_points") and self.rng.random() < 0.5:
            cols.append("loyalty_points")
            vals.append(self.rng.randrange(0, 5000))

        def learn(rows: list[dict]) -> None:
            self.model.customers[rows[0]["id"]] = set()

        return Op("insert", "customers", _insert("customers", cols), tuple(vals), learn=learn)

    def update_customer(self) -> Op:
        cid = self.rng.choice(sorted(self.model.customers))
        field_ = self.rng.choice(["name", "address", "tier"])
        value = {"name": self.name, "address": self.address,
                 "tier": lambda: self.rng.choice(["standard", "gold", "platinum"])}[field_]()
        return Op("update", "customers", f"update customers set {field_} = %s where id = %s returning *",
                  (value, cid), key={"id": cid})

    def loyalty(self) -> Op:
        cid = self.rng.choice(sorted(self.model.customers))
        value = None if self.rng.random() < 0.1 else self.rng.randrange(0, 100_000)
        return Op("update", "customers", "update customers set loyalty_points = %s where id = %s returning *",
                  (value, cid), key={"id": cid})

    def delete_customer(self) -> Op | None:
        idle = sorted(c for c, orders in self.model.customers.items() if not orders)
        if len(self.model.customers) < 6 or not idle:
            return None
        cid = self.rng.choice(idle)
        del self.model.customers[cid]
        return Op("delete", "customers", "delete from customers where id = %s returning *", (cid,), key={"id": cid})

    def new_order(self) -> list[Op]:
        m = self.model
        cid = self.rng.choice(sorted(m.customers))
        oid = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))
        items = self.items()
        total = sum((Decimal(i["price"]) * i["qty"] for i in items), Decimal(0))
        if self.rng.random() < 0.01:
            total = self.money(big=True)
        cols = ["id", "customer_id", "status", "total", "items", m.notes_column, "placed_at"]
        vals: list[Any] = [oid, cid, "placed", total, items, self.note(), self.when()]
        if m.has("gift"):
            cols.append("gift")
            vals.append(self.rng.random() < 0.1)
        m.customers[cid].add(oid)
        m.orders[oid] = {"customer": cid, "status": "placed", "payments": set()}
        ops = [Op("insert", "orders", _insert("orders", cols), tuple(vals))]
        if self.rng.random() < 0.3:
            ops.append(self.pay(oid))
        return ops

    def advance_order(self) -> Op | None:
        moving = sorted(o for o, v in self.model.orders.items() if NEXT_STATUS[v["status"]])
        if not moving:
            return None
        oid = self.rng.choice(moving)
        status = self.rng.choice(NEXT_STATUS[self.model.orders[oid]["status"]])
        self.model.orders[oid]["status"] = status
        return Op("update", "orders", "update orders set status = %s where id = %s returning *",
                  (status, oid), key={"id": oid})

    def edit_note(self) -> Op | None:
        if not self.model.orders:
            return None
        oid = self.rng.choice(sorted(self.model.orders))
        col = self.model.notes_column
        return Op("update", "orders", f"update orders set {col} = %s where id = %s returning *",
                  (self.note(), oid), key={"id": oid})

    def delete_order(self) -> list[Op] | None:
        m = self.model
        if len(m.orders) < 10:
            return None
        oid = self.rng.choice(sorted(m.orders))
        order = m.orders.pop(oid)
        m.customers[order["customer"]].discard(oid)
        ops = []
        for pid in sorted(order["payments"]):
            m.payments.pop(pid, None)
            ops.append(Op("delete", "payments", "delete from payments where id = %s returning *",
                          (pid,), key={"id": pid}))
        ops.append(Op("delete", "orders", "delete from orders where id = %s returning *", (oid,), key={"id": oid}))
        return ops

    def pay(self, oid: str) -> Op:
        m = self.model
        m.next_payment += self.rng.randrange(1, 50)
        pid = m.next_payment
        m.payments[pid] = {"order": oid, "captured": False}
        m.orders[oid]["payments"].add(pid)
        captured = self.when() if self.rng.random() < 0.2 else None
        vals = (pid, oid, self.money(m.amount_scale), self.rng.choice(CURRENCIES), self.rng.choice(METHODS), captured)
        return Op("insert", "payments",
                  _insert("payments", ["id", "order_id", "amount", "currency", "method", "captured_at"]), vals)

    def new_payment(self) -> Op | None:
        if not self.model.orders:
            return None
        return self.pay(self.rng.choice(sorted(self.model.orders)))

    def capture_payment(self) -> Op | None:
        open_ = sorted(p for p, v in self.model.payments.items() if not v["captured"])
        if not open_:
            return None
        pid = self.rng.choice(open_)
        self.model.payments[pid]["captured"] = True
        return Op("update", "payments", "update payments set captured_at = %s where id = %s returning *",
                  (self.when(), pid), key={"id": pid})

    def rekey_payment(self) -> Op | None:
        """Change a payment's primary key. A CDC pipeline that keys on the new row alone loses the old one."""
        m = self.model
        if not m.payments:
            return None
        old = self.rng.choice(sorted(m.payments))
        m.next_payment += 1_000
        new = m.next_payment
        payment = m.payments.pop(old)
        m.payments[new] = payment
        order = m.orders[payment["order"]]
        order["payments"].discard(old)
        order["payments"].add(new)
        return Op("update", "payments", "update payments set id = %s where id = %s returning *",
                  (new, old), key={"id": old})


def _insert(table: str, cols: list[str]) -> str:
    return f"insert into {table} ({', '.join(cols)}) values ({', '.join(['%s'] * len(cols))}) returning *"
