"""One way to write a row down, so rows from different places can be compared.

Postgres hands back Decimals, aware datetimes, UUIDs and parsed JSON. The truth log,
Kafka and the lake each store them differently. Everything is turned into plain JSON
with a small tag for the types JSON can't hold, then normalised before comparing.
"""

from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal
from typing import Any


def canon(value: Any) -> Any:
    if isinstance(value, Decimal):
        return {"$dec": str(value)}
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            raise ValueError(f"naive timestamp {value!r}: every timestamp in the source has a zone")
        return {"$ts": value.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")}
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {k: canon(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canon(v) for v in value]
    return value


def canon_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: canon(v) for k, v in row.items()}


def _dec(text: str) -> str:
    d = Decimal(text)
    return "0" if d == 0 else format(d.normalize(), "f")


def normal(value: Any) -> Any:
    """The form two rows are compared in. 12.30 and 12.3000 are the same amount of money."""
    if isinstance(value, dict):
        if set(value) == {"$dec"}:
            return {"$dec": _dec(value["$dec"])}
        if set(value) == {"$ts"}:
            parsed = dt.datetime.fromisoformat(value["$ts"].replace("Z", "+00:00"))
            return {"$ts": parsed.astimezone(dt.UTC).isoformat()}
        return {k: normal(v) for k, v in value.items()}
    if isinstance(value, list):
        return [normal(v) for v in value]
    return value


def key_of(row: dict[str, Any], columns: tuple[str, ...]) -> tuple:
    return tuple(canon(row[c]) for c in columns)
