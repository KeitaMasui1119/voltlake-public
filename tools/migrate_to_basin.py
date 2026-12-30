"""Copy every Iceberg table from the SQLite catalog to the Basin Catalog.

Run from the repo root with `src` on the path:

    PYTHONPATH=src uv run --env-file .env python tools/migrate_to_basin.py plan
    ... copy [--table NS.NAME ...] --apply
    ... verify [--table NS.NAME ...] [--report report.json]

Basin refuses register_table for metadata outside __r2_data_catalog/, so each
table is rewritten: created in the target from the source table's own schema,
partition spec, sort order and properties, then filled with the source's live
rows in one transaction (one commit per table). Only `copy --apply` writes,
and only to the target; the source is read through its catalog's current
metadata file, never through a guessed path. A table already in the target
that verifies is skipped; one that does not is purged through the catalog and
copied again. docs/design/basin-catalog-migration.md has the design and the
cutover steps.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from itertools import batched
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import ArrowScan, schema_to_pyarrow
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.sorting import SortOrder
from pyiceberg.types import IcebergType, ListType, MapType, StructType

from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.iceberg.catalog import (
    CATALOG_CONFIG_PATH,
    get_catalog,
    is_sql_catalog,
    warehouse_bucket,
)
from common.target_env import STAGE1_DEFAULT_CATALOG

logger = logging.getLogger("migrate_to_basin")

# Named, not taken from the default: the cutover moves the default to the target.
SOURCE_CATALOG = "dlh_dev"
TARGET_CATALOG = "dlh_basin"
NAMESPACES = ("bronze", "silver", "gold", "metadata")
# Where the source wrote its files; the target decides its own locations.
LOCATION_PROPERTIES = ("write.data.path", "write.metadata.path")
LOCATION_PREFIXES = ("write.object-storage.",)
BATCH_BYTES = 128 * 1024 * 1024
# How many data files are read ahead of the writer (see _read_batches).
FILES_PER_READ = 16

Checksum = Callable[[Table], tuple[int, int]]


# --- guards -----------------------------------------------------------------


def require_migration_pair(
    source_name: str, target_name: str, *, config_path: Path = CATALOG_CONFIG_PATH
) -> str:
    """Return the shared bucket, or refuse a pair this script must not run on.

    The source must be the SQL catalog, the target a REST one, and both must
    be on the same bucket: the migration moves the catalog, not the data's
    bucket, and a REST catalog anywhere else is not the one being cut over to.
    """
    if not is_sql_catalog(source_name, config_path=config_path):
        raise ValueError(f"Source '{source_name}' is not a SQL catalog; refusing")
    if is_sql_catalog(target_name, config_path=config_path):
        raise ValueError(f"Target '{target_name}' is a SQL catalog; refusing")
    source_bucket = warehouse_bucket(source_name, {}, config_path=config_path)
    target_bucket = warehouse_bucket(target_name, {}, config_path=config_path)
    if source_bucket != target_bucket:
        raise ValueError(
            f"Source is on {source_bucket} but target is on {target_bucket}; refusing"
        )
    return source_bucket


def require_before_cutover(target_name: str) -> None:
    """Refuse to copy into the catalog that is already in production.

    After the cutover the pipelines write the target, so its tables hold rows
    the source never got. A copy would find them "not verified", purge them and
    write the source's old rows back. A rollback (reverting the cutover) moves
    the default back to the source, and copying is allowed again.
    """
    if target_name == STAGE1_DEFAULT_CATALOG:
        raise ValueError(
            f"Target '{target_name}' is already the production catalog; copying "
            "would replace its newer rows with the source's old ones; refusing"
        )


def purge_target(catalog: Catalog, identifier: str) -> None:
    """Drop a target table and its files, through its catalog only.

    Refuses a SqlCatalog whatever the caller checked before: the SQL catalog
    here is production, and a purge deletes its data files.
    """
    if isinstance(catalog, SqlCatalog):
        raise ValueError(f"Refusing to purge {identifier} in a SQL catalog")
    catalog.purge_table(identifier)


def target_properties(properties: Mapping[str, str]) -> dict[str, str]:
    """The source's table properties without the ones that pin file locations."""
    return {
        key: value
        for key, value in properties.items()
        if key not in LOCATION_PROPERTIES and not key.startswith(LOCATION_PREFIXES)
    }


# --- listing and plan -------------------------------------------------------


def list_tables(catalog: Catalog) -> list[str]:
    """Every table in the migrated namespaces, as `namespace.table`."""
    present = {ns[0] for ns in catalog.list_namespaces() if len(ns) == 1}
    return sorted(
        ".".join(identifier)
        for namespace in NAMESPACES
        if namespace in present
        for identifier in catalog.list_tables(namespace)
    )


@dataclass(frozen=True)
class TablePlan:
    identifier: str
    rows: int
    data_files: int
    data_bytes: int
    partition: str
    in_target: bool | None


def plan_tables(
    source: Catalog, target: Catalog | None, identifiers: Iterable[str]
) -> list[TablePlan]:
    """Live rows, data files and bytes of each table's current snapshot.

    Counted from the snapshot's files, not by listing the prefix, which also
    holds expired files. `in_target` is None when the target is not reachable.
    """
    plans = []
    for identifier in identifiers:
        table = source.load_table(identifier)
        tasks = list(table.scan().plan_files())
        plans.append(
            TablePlan(
                identifier=identifier,
                rows=sum(task.file.record_count for task in tasks),
                data_files=len(tasks),
                data_bytes=sum(task.file.file_size_in_bytes for task in tasks),
                partition=", ".join(_partition_signature(table.spec(), table.schema())),
                in_target=None if target is None else target.table_exists(identifier),
            )
        )
    return plans


# --- signatures, for comparing a table with its copy ------------------------


def _type_signature(field_type: IcebergType) -> str:
    """The type without field ids, which the target assigns afresh."""
    if isinstance(field_type, StructType):
        inner = ", ".join(
            f"{f.name}: {'required' if f.required else 'optional'} "
            f"{_type_signature(f.field_type)}"
            for f in field_type.fields
        )
        return f"struct<{inner}>"
    if isinstance(field_type, ListType):
        return f"list<{_type_signature(field_type.element_type)}>"
    if isinstance(field_type, MapType):
        return (
            f"map<{_type_signature(field_type.key_type)}, "
            f"{_type_signature(field_type.value_type)}>"
        )
    return str(field_type)


def _schema_signature(schema: Schema) -> list[str]:
    return [
        f"{f.name} {'required' if f.required else 'optional'} "
        f"{_type_signature(f.field_type)}"
        for f in schema.fields
    ]


def _partition_signature(spec: PartitionSpec, schema: Schema) -> list[str]:
    return [
        f"{f.name}={f.transform}({schema.find_column_name(f.source_id)})"
        for f in spec.fields
    ]


def _sort_signature(order: SortOrder, schema: Schema) -> list[str]:
    return [
        f"{f.transform}({schema.find_column_name(f.source_id)}) "
        f"{f.direction} {f.null_order}"
        for f in order.fields
    ]


# --- verify -----------------------------------------------------------------


def content_checksum(conn: Any, relation: str) -> tuple[int, int]:
    """Row count and an order-independent sum of row hashes over a relation."""
    row = conn.execute(
        f"SELECT count(*), coalesce(sum(hash(t)::HUGEINT), 0) FROM {relation} t"
    ).fetchall()[0]
    return int(row[0]), int(row[1])


def duckdb_checksum(conn: Any) -> Checksum:
    """Checksum a table through its catalog's current metadata file."""
    return lambda table: content_checksum(
        conn, iceberg_scan_relation(table.metadata_location)
    )


@dataclass(frozen=True)
class TableCheck:
    identifier: str
    rows_source: int
    rows_target: int | None
    problems: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems


def verify_table(
    source: Catalog, target: Catalog, identifier: str, *, checksum: Checksum
) -> TableCheck:
    """Compare a table with its copy: rows, schema, partitioning, order, content."""
    src = source.load_table(identifier)
    src_sum = checksum(src)
    if not target.table_exists(identifier):
        return TableCheck(identifier, src_sum[0], None, ["missing in the target"])
    dst = target.load_table(identifier)
    dst_sum = checksum(dst)

    problems = []
    if src_sum[0] != dst_sum[0]:
        problems.append(f"row count {src_sum[0]} != {dst_sum[0]}")
    comparisons = {
        "schema": (_schema_signature(src.schema()), _schema_signature(dst.schema())),
        "partition spec": (
            _partition_signature(src.spec(), src.schema()),
            _partition_signature(dst.spec(), dst.schema()),
        ),
        "sort order": (
            _sort_signature(src.sort_order(), src.schema()),
            _sort_signature(dst.sort_order(), dst.schema()),
        ),
    }
    for what, (expected, actual) in comparisons.items():
        if expected != actual:
            problems.append(f"{what} {expected} != {actual}")
    if src_sum[1] != dst_sum[1]:
        problems.append("checksum differs")
    return TableCheck(identifier, src_sum[0], dst_sum[0], problems)


# --- copy -------------------------------------------------------------------


@dataclass(frozen=True)
class CopyResult:
    identifier: str
    status: str  # copied | skipped | failed
    rows: int = 0
    detail: str = ""


class SourceMovedError(RuntimeError):
    """The source table was written to while it was being copied."""


_MOVED = "{identifier} changed during the copy; stop the writers and run again"


def _source_moved(source: Catalog, identifier: str, pinned: str) -> bool:
    return source.load_table(identifier).metadata_location != pinned


def _read_batches(table: Table) -> pa.RecordBatchReader:
    """Stream a table's live rows, reading a few data files at a time.

    PyIceberg's own to_arrow_batch_reader() starts reading every file at once
    and keeps what the writer has not taken yet, so a table whose rows are read
    faster than they are written ends up in memory whole:
    silver.occto_unit_generation_actuals (38 MB on storage, 7 GB as Arrow)
    peaked at 10.8 GB, on a runner that has 16. Handing it the files in groups
    keeps at most one group in memory.
    """
    scan = table.scan()
    projection = scan.projection()
    arrow_scan = ArrowScan(
        table.metadata, table.io, projection, scan.row_filter, scan.case_sensitive
    )
    schema = schema_to_pyarrow(projection)
    batches = (
        batch
        for tasks in batched(scan.plan_files(), FILES_PER_READ, strict=False)
        for batch in arrow_scan.to_record_batches(tasks)
    )
    return pa.RecordBatchReader.from_batches(schema, batches).cast(schema)


def _chunks(reader: pa.RecordBatchReader, batch_bytes: int) -> Iterator[pa.Table]:
    """Group record batches into tables of about batch_bytes each."""
    pending: list[pa.RecordBatch] = []
    size = 0
    for batch in reader:
        pending.append(batch)
        size += batch.nbytes
        if size >= batch_bytes:
            yield pa.Table.from_batches(pending, schema=reader.schema)
            pending, size = [], 0
    if pending:
        yield pa.Table.from_batches(pending, schema=reader.schema)


def _rewrite(
    source: Catalog, target: Catalog, identifier: str, batch_bytes: int
) -> int:
    src = source.load_table(identifier)
    pinned = src.metadata_location
    target.create_namespace_if_not_exists(identifier.split(".")[0])
    dst = target.create_table(
        identifier,
        schema=src.schema(),
        partition_spec=src.spec(),
        sort_order=src.sort_order(),
        properties=target_properties(src.properties),
    )
    txn = dst.transaction()
    rows = 0
    for chunk in _chunks(_read_batches(src), batch_bytes):
        txn.append(chunk)
        rows += chunk.num_rows
    if _source_moved(source, identifier, pinned):
        raise SourceMovedError(_MOVED.format(identifier=identifier))
    txn.commit_transaction()
    # A writer may land between the check above and the commit. Checking again
    # afterwards closes that window: the copy just committed is then stale, so
    # it is purged rather than left to look finished.
    if _source_moved(source, identifier, pinned):
        purge_target(target, identifier)
        raise SourceMovedError(_MOVED.format(identifier=identifier))
    return rows


def copy_table(
    source: Catalog,
    target: Catalog,
    identifier: str,
    *,
    checksum: Checksum,
    batch_bytes: int = BATCH_BYTES,
) -> CopyResult:
    """Copy one table, or skip it if its copy already verifies.

    A failure leaves the target table empty or absent, never half full: the
    rows go in one commit at the end. The next run purges it and starts over.
    """
    try:
        if target.table_exists(identifier):
            if verify_table(source, target, identifier, checksum=checksum).ok:
                return CopyResult(identifier, "skipped", detail="already verified")
            logger.info("%s is in the target but does not verify; purging", identifier)
            purge_target(target, identifier)
        rows = _rewrite(source, target, identifier, batch_bytes)
    except Exception as error:
        logger.exception("Copy of %s failed", identifier)
        return CopyResult(
            identifier, "failed", detail=f"{type(error).__name__}: {error}"
        )
    return CopyResult(identifier, "copied", rows=rows)


# --- report and commands ----------------------------------------------------


def write_report(path: Path, action: str, results: Sequence[Any]) -> None:
    entries = []
    for result in results:
        entry = asdict(result)
        if isinstance(result, TableCheck):
            entry["ok"] = result.ok
        entries.append(entry)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "action": action,
                "generated_at": datetime.now(UTC).isoformat(),
                "tables": entries,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


def _selected(source: Catalog, tables: list[str] | None) -> list[str]:
    return sorted(tables) if tables else list_tables(source)


def cmd_plan(args: argparse.Namespace) -> list[Any]:
    source = get_catalog(args.source)
    try:
        target: Catalog | None = get_catalog(args.target)
    except ValueError as error:
        logger.warning("Target not reachable, existence not checked: %s", error)
        target = None
    plans = plan_tables(source, target, _selected(source, args.table))
    for plan in plans:
        logger.info(
            "%s rows=%d files=%d bytes=%d partition=[%s] in_target=%s",
            plan.identifier,
            plan.rows,
            plan.data_files,
            plan.data_bytes,
            plan.partition,
            plan.in_target,
        )
    logger.info(
        "%d table(s), %d rows, %d bytes",
        len(plans),
        sum(p.rows for p in plans),
        sum(p.data_bytes for p in plans),
    )
    return plans


def cmd_copy(args: argparse.Namespace) -> list[Any]:
    source = get_catalog(args.source)
    target = get_catalog(args.target)
    identifiers = _selected(source, args.table)
    if not args.apply:
        for identifier in identifiers:
            state = (
                "exists (verify, then skip or replace)"
                if target.table_exists(identifier)
                else "would be created"
            )
            logger.info("%s: %s", identifier, state)
        logger.info("Dry run: nothing written. Pass --apply to copy.")
        return []
    conn = create_duckdb_connection()
    try:
        results = [
            copy_table(source, target, identifier, checksum=duckdb_checksum(conn))
            for identifier in identifiers
        ]
    finally:
        conn.close()
    for result in results:
        logger.info("%s: %s %s", result.identifier, result.status, result.detail)
    return results


def cmd_verify(args: argparse.Namespace) -> list[Any]:
    source = get_catalog(args.source)
    target = get_catalog(args.target)
    conn = create_duckdb_connection()
    try:
        checks = [
            verify_table(source, target, identifier, checksum=duckdb_checksum(conn))
            for identifier in _selected(source, args.table)
        ]
    finally:
        conn.close()
    for check in checks:
        logger.info(
            "%s: %s rows %s/%s %s",
            check.identifier,
            "OK" if check.ok else "FAIL",
            check.rows_source,
            check.rows_target,
            "; ".join(check.problems),
        )
    logger.info("%d/%d table(s) verified", sum(c.ok for c in checks), len(checks))
    return checks


def _failed(results: Sequence[Any]) -> bool:
    return any(
        (isinstance(r, TableCheck) and not r.ok)
        or (isinstance(r, CopyResult) and r.status == "failed")
        for r in results
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Copy the Iceberg tables from the SQLite catalog to Basin."
    )
    parser.add_argument("--source", default=SOURCE_CATALOG)
    parser.add_argument("--target", default=TARGET_CATALOG)
    parser.add_argument("--report", type=Path, default=None, help="Write a JSON report")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "copy", "verify"):
        sub = commands.add_parser(name)
        sub.add_argument(
            "--table",
            action="append",
            default=None,
            help="namespace.table; repeat for several (default: all)",
        )
        if name == "copy":
            sub.add_argument("--apply", action="store_true", help="Write for real")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    args = build_parser().parse_args(argv)
    require_migration_pair(args.source, args.target)
    if args.command == "copy" and args.apply:
        require_before_cutover(args.target)
    handlers: dict[str, Callable[[argparse.Namespace], list[Any]]] = {
        "plan": cmd_plan,
        "copy": cmd_copy,
        "verify": cmd_verify,
    }
    results = handlers[args.command](args)
    if args.report is not None:
        write_report(args.report, args.command, results)
    return 1 if _failed(results) else 0


if __name__ == "__main__":
    sys.exit(main())
