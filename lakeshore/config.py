"""Where the lab lives. Every endpoint can be moved with an environment variable."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Lab:
    source_dsn: str = _env("LAKESHORE_SOURCE", "postgresql://shop:shop@localhost:15432/shop")
    catalog_dsn: str = _env("LAKESHORE_CATALOG", "postgresql://catalog:catalog@localhost:15433/catalog")
    kafka: str = _env("LAKESHORE_KAFKA", "localhost:19092")
    s3_endpoint: str = _env("LAKESHORE_S3", "http://localhost:18333")
    s3_key: str = _env("LAKESHORE_S3_KEY", "lakeshore")
    s3_secret: str = _env("LAKESHORE_S3_SECRET", "lakeshore-local")
    bucket: str = _env("LAKESHORE_BUCKET", "lake")
    publication: str = "lakeshore"


TABLES = ("customers", "orders", "payments")

# Primary key columns per table. Keys are what a row is, everything else is what it says.
KEYS = {"customers": ("id",), "orders": ("id",), "payments": ("id",)}

# Schema changes recorded by the event trigger in lab/postgres/init.sql. Published and
# captured like any table, but describes the other tables rather than being one of them.
DDL_TABLE = "lakeshore_ddl"
