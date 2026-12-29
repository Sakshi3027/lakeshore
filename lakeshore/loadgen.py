"""Runs the planner's transactions against the source and writes the truth log."""

from __future__ import annotations

import datetime as dt
import json
import signal
import time
from dataclasses import dataclass

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .config import KEYS
from .truth import TruthLog
from .values import canon_row
from .workload import Planner, Txn


def _param(value):
    return Jsonb(value) if isinstance(value, (dict, list)) else value


@dataclass
class Stats:
    txns: int = 0
    ops: int = 0
    ddl: int = 0


def run(dsn: str, truth_path: str, *, seconds: float | None = None, txns: int | None = None,
        rate: float = 20.0, seed: int = 7, ddl_every: int = 400, quiet: bool = False) -> Stats:
    base = last_seq(truth_path)
    planner = Planner(seed=seed, ddl_every=ddl_every)
    log = TruthLog(truth_path)
    stats = Stats()
    stop = False

    def halt(*_):
        nonlocal stop
        stop = True

    previous = signal.signal(signal.SIGINT, halt)
    signal.signal(signal.SIGTERM, halt)
    started = time.monotonic()
    try:
        # Autocommit, so conn.transaction() is a real transaction and not a savepoint inside
        # one long transaction that only commits when the run ends.
        with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
            _sync_model(conn, planner)
            # A run on top of earlier data must not repeat the earlier run's choices (same emails,
            # same order ids), so the seed also depends on where this run starts.
            m = planner.model
            # Schema changes are scheduled by position in the whole log, so restarts keep the pace.
            planner.planned = base
            planner.rng.seed(f"{seed}:{base}:{len(m.customers)}:{len(m.orders)}:{m.next_payment}")
            while not stop:
                if seconds is not None and time.monotonic() - started >= seconds:
                    break
                if txns is not None and stats.txns >= txns:
                    break
                txn = planner.next()
                _execute(conn, log, base + stats.txns + 1, txn)
                stats.txns += 1
                stats.ops += len(txn.ops)
                stats.ddl += txn.ddl is not None
                due = started + stats.txns / rate
                if (wait := due - time.monotonic()) > 0:
                    time.sleep(wait)
                if not quiet and stats.txns % 200 == 0:
                    print(f"{stats.txns} transactions, {stats.ops} changes, {stats.ddl} schema changes", flush=True)
    finally:
        log.close()
        signal.signal(signal.SIGINT, previous)
    return stats


def last_seq(path: str) -> int:
    """Sequence numbers keep counting across runs that append to the same log."""
    last = 0
    try:
        with open(path, encoding="utf-8") as f:
            for raw in f:
                try:
                    line = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                last = max(last, line.get("seq", line.get("ok", 0)))
    except FileNotFoundError:
        pass
    return last


def _execute(conn: psycopg.Connection, log: TruthLog, seq: int, txn: Txn) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("select pg_current_xact_id()::text::bigint as xid")
            xid = cur.fetchone()["xid"]
            record: dict = {"seq": seq, "xid": xid, "at": dt.datetime.now(dt.UTC).isoformat()}
            if txn.ddl is not None:
                cur.execute(txn.ddl["sql"])
                record["ddl"] = {k: v for k, v in txn.ddl.items() if k != "sql"}
            else:
                ops = []
                for op in txn.ops:
                    cur.execute(op.sql, tuple(_param(p) for p in op.params))
                    rows = cur.fetchall()
                    if not rows:
                        raise RuntimeError(f"{op.op} on {op.table} touched nothing: model and database disagree")
                    if op.learn:
                        op.learn(rows)
                    for row in rows:
                        entry = {"op": op.op, "table": op.table, "row": canon_row(row)}
                        if op.op in ("update", "delete"):
                            key = op.key or {c: row[c] for c in KEYS[op.table]}
                            entry["key"] = canon_row(key)
                        ops.append(entry)
                record["ops"] = ops
            log.intend(record)
    log.committed(seq)


def _sync_model(conn: psycopg.Connection, planner: Planner) -> None:
    """Start from what is already in the database, so runs can follow each other."""
    m = planner.model
    with conn.cursor() as cur:
        cur.execute("select column_name, table_name from information_schema.columns where table_schema = 'public'")
        columns = {(r["table_name"], r["column_name"]) for r in cur.fetchall()}
        cur.execute("select data_type from information_schema.columns "
                    "where table_name = 'payments' and column_name = 'method'")
        method = cur.fetchone()["data_type"]
        cur.execute("select numeric_scale from information_schema.columns "
                    "where table_name = 'payments' and column_name = 'amount'")
        scale = cur.fetchone()["numeric_scale"]
        applied = [("customers", "loyalty_points") in columns, scale == 4, ("orders", "note") in columns,
                   ("orders", "gift") in columns, method == "text"]
        m.applied = 0
        while m.applied < len(applied) and applied[m.applied]:
            m.applied += 1
        planner.planned = 0
        cur.execute("select id from customers")
        m.customers = {r["id"]: set() for r in cur.fetchall()}
        cur.execute("select id::text as id, customer_id, status from orders")
        for r in cur.fetchall():
            m.orders[r["id"]] = {"customer": r["customer_id"], "status": r["status"], "payments": set()}
            m.customers[r["customer_id"]].add(r["id"])
        cur.execute("select id, order_id::text as order_id, captured_at is not null as captured from payments")
        for r in cur.fetchall():
            m.payments[r["id"]] = {"order": r["order_id"], "captured": r["captured"]}
            m.orders[r["order_id"]]["payments"].add(r["id"])
        if m.payments:
            m.next_payment = max(m.payments) + 1
