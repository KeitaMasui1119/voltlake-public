"""Basin Catalog proof of concept: one bronze table on a REST catalog.

Run from the repo root with `src` on the path:

    PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py <command> ...

Every command works against the REST catalog `dlh_basin_poc` and refuses any
catalog that is SQLite or shares a bucket with one, so nothing here can write
to a pipeline bucket. The PoC bucket has its own S3 token
(BASIN_POC_S3_ACCESS_KEY_ID / _SECRET_ACCESS_KEY), which replaces the AWS_*
keys at start-up; the dev keys are kept only for copy-raw's reads.
docs/design/basin-catalog-poc.md has the plan, the run order and the results.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import CommitFailedException

from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.iceberg.catalog import (
    CATALOG_CONFIG_PATH,
    build_catalog_properties,
    configured_warehouse_buckets,
    get_catalog,
    is_sql_catalog,
    provision_table,
    warehouse_bucket,
)
from common.storage_client import ObjectStorageClient, ObjectStorageConfig
from common.target_env import STAGE1_DEFAULT_CATALOG
from pipeline.power_usage.power_usage_common import AREAS
from pipeline.power_usage.raw_to_bronze_power_usage import (
    bronze_tables,
    run_raw_to_bronze_power_usage,
)

logger = logging.getLogger("basin_poc")

POC_CATALOG = "dlh_basin_poc"
AREA = "hokkaido"
CONCURRENCY_TABLE = "bronze.basin_poc_concurrency"
POC_CREDENTIALS = {
    "AWS_ACCESS_KEY_ID": "BASIN_POC_S3_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY": "BASIN_POC_S3_SECRET_ACCESS_KEY",
}
_PLAIN_NAME = re.compile(r"[A-Za-z0-9_]+")
_TARGET_DATE = re.compile(r"/target_date=(\d{4}-\d{2}-\d{2})/ingested_at=")


# --- guards and pure helpers -------------------------------------------------


def require_poc_catalog(
    catalog_name: str, *, config_path: Path = CATALOG_CONFIG_PATH
) -> str:
    """Return the catalog's bucket, or refuse a catalog the PoC must not touch.

    The catalog must be a REST one, and its bucket must be none of the SQLite
    catalogs' buckets -- the pipeline's production and sandbox data.
    """
    if is_sql_catalog(catalog_name, config_path=config_path):
        raise ValueError(f"'{catalog_name}' is not a REST catalog; refusing")
    bucket = warehouse_bucket(catalog_name, {}, config_path=config_path)
    if bucket in configured_warehouse_buckets(config_path=config_path):
        raise ValueError(
            f"'{catalog_name}' points at {bucket}, a pipeline bucket; refusing"
        )
    return bucket


def use_poc_credentials(environ: MutableMapping[str, str]) -> dict[str, str]:
    """Swap the AWS_* keys for the PoC bucket's; return the ones replaced.

    Every client (boto3, PyIceberg's s3.*, DuckDB) reads AWS_*, and the dev
    token in .env is scoped to the production bucket. Missing PoC keys stop
    the run rather than fall back to the dev token.
    """
    missing = [name for name in POC_CREDENTIALS.values() if not environ.get(name)]
    if missing:
        raise ValueError(f"Set {', '.join(missing)} (the PoC bucket's S3 token)")
    original = {aws: environ.get(aws, "") for aws in POC_CREDENTIALS}
    for aws, poc in POC_CREDENTIALS.items():
        environ[aws] = environ[poc]
    return original


def day_prefix(raw_prefix: str, target_date: date) -> str:
    return f"{raw_prefix}/target_date={target_date.isoformat()}/"


def latest_snapshot_per_day(
    keys: Iterable[str], raw_prefix: str, start: date, end: date
) -> dict[date, str]:
    """The newest raw snapshot CSV of each day in [start, end].

    ingested_at is %Y%m%dT%H%M%S, so the newest sorts last. The daily
    pipeline also takes one snapshot per day, so the row counts compare.
    """
    latest: dict[date, str] = {}
    for key in sorted(keys):
        # A snapshot folder holds the CSV and a metadata.json; only the CSV
        # is the snapshot, and metadata.json would sort after it.
        if not key.startswith(f"{raw_prefix}/target_date=") or not key.endswith(".csv"):
            continue
        match = _TARGET_DATE.search(key)
        if match is None:
            continue
        day = date.fromisoformat(match.group(1))
        if start <= day <= end:
            latest[day] = key
    return dict(sorted(latest.items()))


def split_table_name(name: str) -> tuple[str, str]:
    """`namespace.table`, both plain names: they end up in SQL and paths."""
    parts = name.split(".")
    if len(parts) != 2 or not all(_PLAIN_NAME.fullmatch(part) for part in parts):
        raise ValueError(f"Expected <namespace>.<table> with plain names: {name!r}")
    return parts[0], parts[1]


def _days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


# --- concurrent append ------------------------------------------------------


class _Appendable(Protocol):
    def append(self, df: Any, /) -> None: ...


@dataclass(frozen=True)
class AppendOutcome:
    committed: bool
    conflicts: int
    error_types: tuple[str, ...]
    seconds: float


def append_with_retry(
    load_table: Callable[[], _Appendable], rows: Any, retries: int
) -> AppendOutcome:
    """Append once, re-reading the table and trying again after a lost race.

    Only a commit conflict is retried. With retries=0 the conflict is counted
    and reported, so the run shows whether PyIceberg itself retries.
    """
    errors: list[str] = []
    started = time.monotonic()
    for _attempt in range(retries + 1):
        try:
            load_table().append(rows)
        except CommitFailedException as error:
            errors.append(type(error).__name__)
            continue
        return AppendOutcome(
            True, len(errors), tuple(errors), time.monotonic() - started
        )
    return AppendOutcome(False, len(errors), tuple(errors), time.monotonic() - started)


_CONCURRENCY_SCHEMA = pa.schema(
    [
        pa.field("writer", pa.string(), nullable=False),
        pa.field("seq", pa.int32(), nullable=False),
        pa.field("written_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def _concurrency_row(writer: str, seq: int) -> pa.Table:
    return pa.Table.from_pylist(
        [{"writer": writer, "seq": seq, "written_at": datetime.now(UTC)}],
        schema=_CONCURRENCY_SCHEMA,
    )


# --- commands ---------------------------------------------------------------


def _catalog(args: argparse.Namespace) -> Catalog:
    require_poc_catalog(args.catalog)
    return get_catalog(args.catalog)


def cmd_copy_raw(args: argparse.Namespace, dev_keys: Mapping[str, str]) -> None:
    """Copy the area's raw snapshots of the days from production to the PoC bucket.

    Production is only read, with the dev token; the copy keeps the same keys.
    """
    poc_bucket = require_poc_catalog(args.catalog)
    source_bucket = warehouse_bucket(STAGE1_DEFAULT_CATALOG, {})
    endpoint = os.environ["AWS_ENDPOINT_URL"]
    region = os.environ.get("AWS_REGION", "us-east-1")
    source = ObjectStorageClient(
        ObjectStorageConfig(
            endpoint,
            dev_keys["AWS_ACCESS_KEY_ID"],
            dev_keys["AWS_SECRET_ACCESS_KEY"],
            region,
        )
    )
    target = ObjectStorageClient()
    raw_prefix = AREAS[AREA].object_prefix
    copied = 0
    for day in _days(args.from_date, args.to_date):
        for key in source.list_keys(source_bucket, day_prefix(raw_prefix, day)):
            target.upload_bytes(poc_bucket, key, source.get_object(source_bucket, key))
            copied += 1
    logger.info("Copied %d object(s) from %s to %s", copied, source_bucket, poc_bucket)


def cmd_ingest(args: argparse.Namespace) -> None:
    """Ingest one snapshot per day through the pipeline's own bronze function."""
    bucket = require_poc_catalog(args.catalog)
    config = AREAS[AREA]
    catalog = get_catalog(args.catalog)
    for name, identifier in bronze_tables(config).items():
        provision_table(catalog, identifier, config.schema_path("bronze", name))

    client = ObjectStorageClient()
    keys = client.list_keys(bucket, f"{config.object_prefix}/target_date=")
    snapshots = latest_snapshot_per_day(
        keys, config.object_prefix, args.from_date, args.to_date
    )
    for day in _days(args.from_date, args.to_date):
        if day not in snapshots:
            logger.warning("No raw snapshot for %s", day)
    for day, key in snapshots.items():
        started = time.monotonic()
        counts = run_raw_to_bronze_power_usage(
            client=client,
            bucket_name=bucket,
            object_key=key,
            source_file_name=None,
            catalog_name=args.catalog,
            target_date=day,
            use_ingestion_log=False,
            update_ingestion_log_status=False,
            area=AREA,
        )
        logger.info(
            "%s: %s in %.2fs (3 commits)", day, counts, time.monotonic() - started
        )


def cmd_append_concurrent(args: argparse.Namespace) -> None:
    catalog = _catalog(args)
    namespace, _ = split_table_name(CONCURRENCY_TABLE)
    catalog.create_namespace_if_not_exists(namespace)
    catalog.create_table_if_not_exists(CONCURRENCY_TABLE, schema=_CONCURRENCY_SCHEMA)

    outcomes = [
        append_with_retry(
            lambda: catalog.load_table(CONCURRENCY_TABLE),
            _concurrency_row(args.writer, seq),
            args.retries,
        )
        for seq in range(args.count)
    ]
    rows = catalog.load_table(CONCURRENCY_TABLE).scan().to_arrow().num_rows
    logger.info(
        "writer=%s committed=%d/%d conflicts=%d errors=%s mean=%.2fs table_rows=%d",
        args.writer,
        sum(o.committed for o in outcomes),
        len(outcomes),
        sum(o.conflicts for o in outcomes),
        sorted({e for o in outcomes for e in o.error_types}),
        sum(o.seconds for o in outcomes) / max(len(outcomes), 1),
        rows,
    )


def cmd_register_test(args: argparse.Namespace) -> None:
    """Make a table the SQLite way on the PoC bucket, then register it in Basin."""
    bucket = require_poc_catalog(args.catalog)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    namespace, table = "register_test", f"t_{stamp}"
    properties = build_catalog_properties(args.catalog, os.environ)
    with tempfile.TemporaryDirectory() as scratch:
        sql_catalog = load_catalog(
            "register_source",
            type="sql",
            uri=f"sqlite:///{Path(scratch) / 'source.db'}",
            warehouse=f"s3://{bucket}",
            **{k: v for k, v in properties.items() if k.startswith("s3.")},
        )
        sql_catalog.create_namespace_if_not_exists(namespace)
        source = sql_catalog.create_table(
            f"{namespace}.{table}", schema=_CONCURRENCY_SCHEMA
        )
        source.append(_concurrency_row("register-test", 0))
        source.append(_concurrency_row("register-test", 1))
        metadata_location = source.metadata_location
        expected = source.scan().to_arrow().num_rows

    basin = get_catalog(args.catalog)
    basin.create_namespace_if_not_exists(namespace)
    registered = basin.register_table(f"{namespace}.{table}", metadata_location)
    rows = registered.scan().to_arrow().num_rows
    logger.info(
        "register_table %s.%s from %s: rows %d (expected %d) -> %s",
        namespace,
        table,
        metadata_location,
        rows,
        expected,
        "OK" if rows == expected else "MISMATCH",
    )


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def cmd_compare_reads(args: argparse.Namespace) -> None:
    """Row counts through PyIceberg, DuckDB ATTACH (REST) and iceberg_scan (path)."""
    namespace, table_name = split_table_name(args.table)
    catalog = _catalog(args)
    table = catalog.load_table(args.table)
    counts: dict[str, int | str] = {"pyiceberg": table.scan().to_arrow().num_rows}

    properties = build_catalog_properties(args.catalog, os.environ)
    conn = create_duckdb_connection()
    try:
        conn.execute(
            "CREATE SECRET basin_poc (TYPE ICEBERG, TOKEN "
            f"{_sql_literal(properties['token'])})"
        )
        conn.execute(
            f"ATTACH {_sql_literal(properties['warehouse'])} AS basin_poc "
            f"(TYPE ICEBERG, ENDPOINT {_sql_literal(properties['uri'])}, "
            "SECRET basin_poc)"
        )
        counts["duckdb_attach"] = _count(conn, f"basin_poc.{namespace}.{table_name}")
    except Exception as error:
        counts["duckdb_attach"] = f"failed: {error}"
    try:
        counts["iceberg_scan_path"] = _count(
            conn, iceberg_scan_relation(table.location())
        )
    except Exception as error:
        counts["iceberg_scan_path"] = f"failed: {error}"
    finally:
        conn.close()
    logger.info("%s metadata: %s", args.table, table.metadata_location)
    logger.info("%s row counts: %s", args.table, counts)


def _count(conn: Any, relation: str) -> int:
    row = conn.execute(f"SELECT count(*) FROM {relation}").fetchall()[0]
    return int(row[0])


def cmd_snapshots(args: argparse.Namespace) -> None:
    split_table_name(args.table)
    table = _catalog(args).load_table(args.table)
    snapshots = table.snapshots()
    newest = max((s.timestamp_ms for s in snapshots), default=None)
    logger.info(
        "%s: %d snapshot(s), newest %s, metadata %s",
        args.table,
        len(snapshots),
        datetime.fromtimestamp(newest / 1000, UTC).isoformat() if newest else "-",
        table.metadata_location,
    )


# --- entry point ------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Basin Catalog proof of concept on one bronze table."
    )
    parser.add_argument("--catalog", default=POC_CATALOG)
    commands = parser.add_subparsers(dest="command", required=True)

    for name in ("copy-raw", "ingest"):
        sub = commands.add_parser(name)
        sub.add_argument("--from-date", type=date.fromisoformat, required=True)
        sub.add_argument("--to-date", type=date.fromisoformat, required=True)

    concurrent = commands.add_parser("append-concurrent")
    concurrent.add_argument("--writer", required=True)
    concurrent.add_argument("--count", type=int, default=20)
    concurrent.add_argument("--retries", type=int, default=0)

    commands.add_parser("register-test")
    for name in ("compare-reads", "snapshots"):
        commands.add_parser(name).add_argument("--table", required=True)
    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    args = build_parser().parse_args(argv)
    dev_keys = use_poc_credentials(os.environ)
    handlers: dict[str, Callable[[argparse.Namespace], None]] = {
        "copy-raw": lambda a: cmd_copy_raw(a, dev_keys),
        "ingest": cmd_ingest,
        "append-concurrent": cmd_append_concurrent,
        "register-test": cmd_register_test,
        "compare-reads": cmd_compare_reads,
        "snapshots": cmd_snapshots,
    }
    handlers[args.command](args)


if __name__ == "__main__":
    main()
