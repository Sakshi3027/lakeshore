"""The Iceberg side: catalog, the changelog table, and reading it back."""

from __future__ import annotations

import json
import time
from typing import Any

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestamptzType

from .config import Lab

NAMESPACE = "shop"
CHANGES = f"{NAMESPACE}.changes"

# Snapshot properties the writer keeps with every commit. They are what makes a restart
# exactly once: the data and the position it was read up to land in one atomic commit.
OFFSETS = "lakeshore.offsets"
END = "lakeshore.end"
BATCH = "lakeshore.batch"   # the writer's commit counter, stamped on every row it commits
NEWEST = "lakeshore.newest-commit"  # source commit time of the newest change committed so far

# Every commit writes a new metadata file. Keep only the recent ones.
METADATA_RETENTION = {"write.metadata.delete-after-commit.enabled": "true",
                      "write.metadata.previous-versions-max": "50"}

CHANGES_SCHEMA = Schema(
    NestedField(1, "source_table", StringType(), required=True),
    NestedField(2, "op", StringType(), required=True),
    NestedField(3, "end", LongType(), required=True),
    NestedField(4, "seq", IntegerType(), required=True),
    NestedField(5, "xid", LongType(), required=True),
    NestedField(6, "commit_lsn", StringType(), required=True),
    NestedField(7, "commit_time", TimestamptzType(), required=True),
    NestedField(8, "key", StringType(), required=True),
    NestedField(9, "row", StringType(), required=True),
    NestedField(10, "before", StringType(), required=False),
    NestedField(11, "schema", StringType(), required=False),
    NestedField(12, "written_at", TimestamptzType(), required=True),
    NestedField(13, "batch", LongType(), required=True),
    NestedField(14, "part", IntegerType(), required=False),  # 1 for the insert half of a key change
)

ARROW_SCHEMA = pa.schema([
    pa.field("source_table", pa.string(), nullable=False),
    pa.field("op", pa.string(), nullable=False),
    pa.field("end", pa.int64(), nullable=False),
    pa.field("seq", pa.int32(), nullable=False),
    pa.field("xid", pa.int64(), nullable=False),
    pa.field("commit_lsn", pa.string(), nullable=False),
    pa.field("commit_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("key", pa.string(), nullable=False),
    pa.field("row", pa.string(), nullable=False),
    pa.field("before", pa.string()),
    pa.field("schema", pa.string()),
    pa.field("written_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("batch", pa.int64(), nullable=False),
    pa.field("part", pa.int32()),
])


def catalog(lab: Lab | None = None, attempts: int = 5) -> SqlCatalog:
    """The SQL catalog. Opening it creates its own tables on first use, and two processes
    doing that at once on a fresh catalog collide, so a failed open is retried."""
    from sqlalchemy.exc import DBAPIError

    for attempt in range(attempts):
        try:
            return _catalog(lab or Lab())
        except DBAPIError:
            if attempt == attempts - 1:
                raise
            time.sleep(1 + attempt)
    raise AssertionError("unreachable")


def _catalog(lab: Lab) -> SqlCatalog:
    uri = lab.catalog_dsn.replace("postgresql://", "postgresql+psycopg2://", 1)
    return SqlCatalog("lake", uri=uri, warehouse=f"s3://{lab.bucket}/warehouse", **{
        "s3.endpoint": lab.s3_endpoint, "s3.access-key-id": lab.s3_key,
        "s3.secret-access-key": lab.s3_secret, "s3.region": "us-east-1",
    })


def changes_table(cat: SqlCatalog) -> Table:
    cat.create_namespace_if_not_exists(NAMESPACE)
    return cat.create_table_if_not_exists(
        CHANGES, schema=CHANGES_SCHEMA,
        partition_spec=PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "source_table")),
        sort_order=SortOrder(SortField(3), SortField(4)),
        properties={"write.target-file-size-bytes": str(64 << 20)} | METADATA_RETENTION,
    )


def position(table: Table) -> tuple[dict[str, int], int]:
    """Kafka offsets and the newest source position committed with the current snapshot."""
    props = snapshot_props(table)
    return json.loads(props.get(OFFSETS, "{}")), int(props.get(END, "0"))


def snapshot_props(table: Table) -> dict[str, str]:
    snap = table.current_snapshot()
    return dict(snap.summary.additional_properties) if snap else {}


def read_changes(table: Table) -> list[dict[str, Any]]:
    """The changelog as transactions, in the shape capturecheck compares against the truth log.

    A key change written by two workers is two rows, a delete of the old key and an insert
    of the new one, sharing a position; they are put back together as one update here."""
    rows = table.scan(selected_fields=("source_table", "op", "end", "seq", "part", "xid", "key", "row")).to_arrow()
    return as_transactions(rows.sort_by([("end", "ascending"), ("seq", "ascending"), ("part", "ascending")])
                           .to_pylist())


def as_transactions(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Changelog rows, ordered by position, grouped back into transactions."""
    txns: list[dict] = []
    for r in rows:
        if not txns or txns[-1]["end"] != r["end"]:
            txns.append({"xid": r["xid"], "end": r["end"], "changes": []})
        change = {"op": r["op"], "table": r["source_table"], "key": json.loads(r["key"]), "row": json.loads(r["row"])}
        prev = txns[-1]["changes"][-1] if txns[-1]["changes"] else None
        if r["part"] == 1 and prev is not None and prev.get("_seq") == r["seq"]:
            prev.update(op="update", row=change["row"])
            continue
        change["_seq"] = r["seq"]
        txns[-1]["changes"].append(change)
    for t in txns:
        for c in t["changes"]:
            c.pop("_seq", None)
    return txns


def commit_offsets(table: Table, offsets: dict[str, int]) -> None:
    """A commit with no rows that only moves the Kafka offsets, keeping every other position."""
    props = {k: v for k, v in snapshot_props(table).items() if k.startswith("lakeshore.")}
    props[OFFSETS] = json.dumps(offsets)
    empty = pa.Table.from_pydict({f.name: [] for f in ARROW_SCHEMA}, schema=ARROW_SCHEMA)
    for attempt in range(10):
        try:
            txn = table.transaction()
            txn.append(empty, snapshot_properties=props)
            txn.commit_transaction()
            return
        except CommitFailedException:
            if attempt == 9:
                raise
            time.sleep(0.5)
            table.refresh()
