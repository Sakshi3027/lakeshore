"""Bring the lab up and prove every part of it is usable, not just running."""

from __future__ import annotations

import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import boto3
import psycopg
from botocore.config import Config
from confluent_kafka.admin import AdminClient

from .config import TABLES, Lab

COMPOSE = Path(__file__).resolve().parent.parent / "lab" / "compose.yaml"


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", "-f", str(COMPOSE), *args], check=True)


def s3(lab: Lab):
    return boto3.client("s3", endpoint_url=lab.s3_endpoint, aws_access_key_id=lab.s3_key,
                        aws_secret_access_key=lab.s3_secret, region_name="us-east-1",
                        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 2}))


@dataclass
class Check:
    name: str
    ok: bool
    detail: str


def check_source(lab: Lab) -> Check:
    with psycopg.connect(lab.source_dsn, connect_timeout=3) as conn, conn.cursor() as cur:
        cur.execute("show wal_level")
        wal = cur.fetchone()[0]
        cur.execute("select count(*) from pg_publication_tables where pubname = %s", (lab.publication,))
        published = cur.fetchone()[0]
        cur.execute("select count(*) from pg_class where relname = any(%s) and relreplident = 'f'", (list(TABLES),))
        full = cur.fetchone()[0]
        cur.execute("select count(*) from pg_event_trigger where evtname = 'lakeshore_ddl' and evtenabled <> 'D'")
        ddl = cur.fetchone()[0]
    ok = wal == "logical" and published >= len(TABLES) and full == len(TABLES) and ddl == 1
    return Check("source", ok, f"wal_level={wal}, {published} tables published, {full} with full replica identity, "
                               f"{'schema changes recorded' if ddl else 'NO ddl trigger'}")


def check_catalog(lab: Lab) -> Check:
    with psycopg.connect(lab.catalog_dsn, connect_timeout=3) as conn, conn.cursor() as cur:
        cur.execute("select version()")
        version = cur.fetchone()[0].split(" on ")[0]
    return Check("catalog", True, version)


def check_kafka(lab: Lab) -> Check:
    meta = AdminClient({"bootstrap.servers": lab.kafka, "log_level": 0}).list_topics(timeout=5)
    return Check("kafka", bool(meta.brokers), f"{len(meta.brokers)} broker, {len(meta.topics)} topics")


def check_s3(lab: Lab) -> Check:
    client = s3(lab)
    names = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if lab.bucket not in names:
        client.create_bucket(Bucket=lab.bucket)
    # A bucket that lists but can't take a write is no use to a lake.
    client.put_object(Bucket=lab.bucket, Key="_health", Body=b"ok")
    body = client.get_object(Bucket=lab.bucket, Key="_health")["Body"].read()
    client.delete_object(Bucket=lab.bucket, Key="_health")
    return Check("s3", body == b"ok", f"bucket {lab.bucket} writable")


CHECKS = (check_source, check_catalog, check_kafka, check_s3)


def check(lab: Lab | None = None) -> list[Check]:
    lab = lab or Lab()
    results = []
    for fn in CHECKS:
        try:
            results.append(fn(lab))
        except Exception as exc:  # noqa: BLE001 - a health check reports, it doesn't crash
            results.append(Check(fn.__name__.removeprefix("check_"), False, f"{type(exc).__name__}: {exc}"))
    return results


def wait(timeout: float = 180, lab: Lab | None = None) -> list[Check]:
    deadline = time.monotonic() + timeout
    while True:
        results = check(lab)
        if all(r.ok for r in results) or time.monotonic() > deadline:
            return results
        time.sleep(2)
