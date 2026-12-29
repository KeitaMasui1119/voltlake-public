"""Shared DuckDB connection helper for bronze-to-silver transformations.

Both JEPX and OCCTO scan their bronze Iceberg table directly from DuckDB via
the httpfs/iceberg extensions, so the S3 endpoint/credential wiring is
identical across datasets and lives here once instead of per-module.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import duckdb

# Bucket, then path segments of letters, digits and . _ - = / only: enough
# for every table location, and nothing that can close the SQL string.
_TABLE_LOCATION = re.compile(r"s3://[A-Za-z0-9.\-]+(/[A-Za-z0-9._\-=]+)+/?")


def iceberg_scan_relation(location: str) -> str:
    """``iceberg_scan('<location>')`` for a table location, checked first.

    The location is interpolated into SQL and can come from a CLI argument
    (``--bronze-location``), so anything but a plain s3:// path is refused
    rather than quoted: a quote or space in a table location is a mistake.
    """
    if not _TABLE_LOCATION.fullmatch(location):
        raise ValueError(f"Not a plain s3:// table location: {location!r}")
    return f"iceberg_scan('{location}')"


def fetch_row(
    conn: duckdb.DuckDBPyConnection, query: str, params: list[object] | None = None
) -> tuple[Any, ...] | None:
    """Run ``query`` and return its first row, or None when it has none.

    Use this instead of ``execute().fetchone()``: since DuckDB 2 results
    stream, and a result that was not read to its end makes the next ``sql()``
    or ``register()`` on the connection raise ResourceInUseException.
    """
    rows = conn.execute(query, params).fetchall()
    return rows[0] if rows else None


def _split_endpoint(endpoint_url: str) -> tuple[str, bool]:
    """Split an endpoint URL into a DuckDB host:port and a TLS flag."""
    parsed = urlparse(endpoint_url)
    if parsed.netloc:
        return parsed.netloc, parsed.scheme == "https"
    return endpoint_url, False


def _read_s3_env() -> tuple[str, str, str]:
    """Return the endpoint URL and credentials, raising if any is unset."""
    endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
    if not endpoint_url:
        raise ValueError("AWS_ENDPOINT_URL is required to read the bronze table")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if not access_key or not secret_key:
        raise ValueError(
            "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required "
            "to read the bronze table"
        )
    return endpoint_url, access_key, secret_key


def create_duckdb_connection(
    *, configure_s3: bool = True, database: str | Path = ":memory:"
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection prepared for reading an Iceberg table.

    ``database`` is a DuckDB file to open instead of an in-memory database (the
    gold build hands one to dbt; see orchestration/pl_gold.py).

    ``icu`` is statically linked into DuckDB and auto-loads, so no extension
    install is needed for ``AT TIME ZONE``. Pass ``configure_s3=False`` to
    read from a locally registered relation instead of object storage.

    Every setting is GLOBAL so that ``conn.cursor()`` inherits it: a thread
    needs its own cursor, because since DuckDB 2 using a connection whose
    result is still being read raises ResourceInUseException.

    The session timezone is pinned to UTC because DuckDB stamps it onto every
    TIMESTAMPTZ it hands to Polars. The instant is identical either way, but
    the dtype is not: an unpinned connection yields ``Datetime(time_zone="UTC")``
    inside the UTC container and ``Datetime(time_zone="Asia/Tokyo")`` on a JST
    workstation, so the same transform produced a different frame per machine.
    No pipeline query reads ``now()`` or ``CURRENT_*``, and every JST
    conversion names its zone explicitly, so pinning changes rendering only.
    """
    # Validated before connecting: INSTALL downloads the extensions, so a
    # missing variable would otherwise surface as a network error offline.
    s3_env = _read_s3_env() if configure_s3 else None

    conn = duckdb.connect(str(database))
    conn.execute("SET GLOBAL TimeZone = 'UTC';")
    if s3_env is None:
        return conn

    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute("SET GLOBAL unsafe_enable_version_guessing = true;")

    endpoint_url, access_key, secret_key = s3_env
    endpoint, use_ssl = _split_endpoint(endpoint_url)
    conn.execute("SET GLOBAL s3_endpoint = ?;", [endpoint])
    conn.execute("SET GLOBAL s3_use_ssl = ?;", [use_ssl])
    conn.execute("SET GLOBAL s3_url_style = 'path';")
    conn.execute(
        "SET GLOBAL s3_region = ?;", [os.environ.get("AWS_REGION", "us-east-1")]
    )
    conn.execute("SET GLOBAL s3_access_key_id = ?;", [access_key])
    conn.execute("SET GLOBAL s3_secret_access_key = ?;", [secret_key])
    return conn
