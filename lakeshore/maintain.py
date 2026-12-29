"""Keeping the lake healthy while it is being written: compaction, snapshot expiry, orphans.

Compaction rewrites a table's many small files as a few large ones. It is an overwrite
built on the snapshot it read, so if the writer or a mirror commits in the meantime,
Iceberg refuses the compaction's commit instead of losing their rows; it just tries again
on the next round. The rewritten snapshot carries the same lakeshore.* properties as the
one it replaced, because the writer and the time travel check read their positions from
there.

Expiry drops snapshots older than the retention window but always keeps the newest few,
so time travel still has somewhere to go.

Orphans are data files nothing points to: files a writer wrote and then died before
committing, and files only expired snapshots used. Anything referenced by a live
snapshot is kept, and so is anything younger than a safety age, because a file a writer
is about to commit looks exactly like an orphan until the commit lands.
"""

from __future__ import annotations

import datetime as dt
import time
from dataclasses import dataclass, field
from urllib.parse import urlparse

from pyiceberg.exceptions import CommitFailedException, NoSuchTableError, ValidationException
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.table import Table

from . import lab, lake, mirror
from .config import TABLES, Lab


@dataclass
class TableReport:
    name: str
    files_before: int = 0
    files_after: int = 0
    compacted: bool = False
    skipped: str = ""
    expired: int = 0
    orphans_deleted: int = 0
    orphans_young: int = 0


@dataclass
class Report:
    tables: list[TableReport] = field(default_factory=list)

    def text(self) -> str:
        lines = []
        for t in self.tables:
            what = (f"compacted {t.files_before} -> {t.files_after} files" if t.compacted
                    else f"{t.files_before} files, {t.skipped or 'left as is'}")
            lines.append(f"{t.name:<16} {what}; expired {t.expired} snapshots; deleted {t.orphans_deleted} "
                         f"orphan files ({t.orphans_young} too young to touch)")
        return "\n".join(lines)


def data_files(table: Table) -> int:
    snap = table.current_snapshot()
    return int(snap.summary.additional_properties.get("total-data-files", "0")) if snap else 0


def compact(table: Table, min_files: int, attempts: int = 3) -> tuple[bool, str]:
    for _ in range(attempts):
        table.refresh()
        if data_files(table) < min_files:
            return False, f"fewer than {min_files} files"
        base = table.current_snapshot()
        props = {k: v for k, v in base.summary.additional_properties.items() if k.startswith("lakeshore.")}
        rows = table.scan(snapshot_id=base.snapshot_id).to_arrow()
        if table.sort_order().fields:
            rows = rows.sort_by([(table.schema().find_column_name(f.source_id), "ascending")
                                 for f in table.sort_order().fields])
        txn = table.transaction()
        # Delete then append, both against `base`. Only the append carries the positions,
        # so time travel never lands on the empty moment in between.
        txn.delete(AlwaysTrue())
        txn.append(rows, snapshot_properties=props)
        try:
            txn.commit_transaction()
            return True, ""
        except (CommitFailedException, ValidationException):
            time.sleep(1)  # someone else committed first; their rows are safe, try again
    return False, "kept losing the race with the writer, next round"


def expire(table: Table, keep_minutes: float, keep_last: int) -> int:
    table.refresh()
    snaps = sorted(table.snapshots(), key=lambda s: s.timestamp_ms)
    cutoff = (time.time() - keep_minutes * 60) * 1000
    current = table.current_snapshot().snapshot_id if table.current_snapshot() else None
    old = [s.snapshot_id for s in snaps[:-keep_last] if s.timestamp_ms < cutoff and s.snapshot_id != current]
    if not old:
        return 0
    try:
        table.maintenance.expire_snapshots().by_ids(old).commit()
    except CommitFailedException:
        return 0
    return len(old)


def referenced(table: Table) -> set[str]:
    """Every data file any live snapshot points to."""
    table.refresh()
    files = set()
    for snap in table.snapshots():
        for manifest in snap.manifests(table.io):
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
                files.add(entry.data_file.file_path)
    return files


def remove_orphans(table: Table, lab_: Lab, min_age_s: float) -> tuple[int, int]:
    loc = urlparse(table.location())
    prefix = loc.path.lstrip("/") + "/data/"
    s3 = lab.s3(lab_)
    keep = referenced(table)
    now = dt.datetime.now(dt.UTC)
    young = 0
    candidates = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=loc.netloc, Prefix=prefix):
        for obj in page.get("Contents", []):
            path = f"s3://{loc.netloc}/{obj['Key']}"
            if path in keep:
                continue
            if (now - obj["LastModified"]).total_seconds() < min_age_s:
                young += 1
                continue
            candidates.append((path, obj["Key"]))
    # Look again right before deleting: a commit may have landed since the first look.
    keep = referenced(table)
    deleted = 0
    for path, key in candidates:
        if path not in keep:
            s3.delete_object(Bucket=loc.netloc, Key=key)
            deleted += 1
    return deleted, young


def run(lab_: Lab | None = None, *, min_files: int = 8, keep_minutes: float = 60, keep_last: int = 30,
        min_age_s: float = 600) -> Report:
    lab_ = lab_ or Lab()
    cat = lake.catalog(lab_)
    names = [lake.CHANGES] + [mirror.mirror_name(t) for t in TABLES]
    rep = Report()
    for name in names:
        try:
            table = cat.load_table(name)
        except NoSuchTableError:
            continue
        tr = TableReport(name, files_before=data_files(table))
        tr.compacted, tr.skipped = compact(table, min_files)
        tr.files_after = data_files(table)
        tr.expired = expire(table, keep_minutes, keep_last)
        tr.orphans_deleted, tr.orphans_young = remove_orphans(table, lab_, min_age_s)
        rep.tables.append(tr)
    return rep
