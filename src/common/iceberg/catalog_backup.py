"""Back up the SQLite Iceberg catalog to object storage, and check it against it.

The catalog DB is not in git (see common/repo_paths.py), so the local file is
its only copy. Losing it does not fail loudly: the next silver write calls
provision_table(), which creates an empty table at the same location, the run
succeeds, and find_orphan_data_files() then sees every earlier data file as an
orphan. Two halves guard against that:

- backup/restore: after each successful catalog command, the DB is copied to
  ``metadata/catalog_backup/<catalog>/`` in its own warehouse bucket, as a
  timestamped copy plus ``latest.db``.
- check/repair: a backup is only as new as the last run that managed to take
  one, and restoring an older one silently rewinds tables to stale snapshots.
  check_catalog() compares each table's metadata pointer with the newest
  ``NNNNN-<uuid>.metadata.json`` on storage -- the data's source of truth --
  and repair_catalog() repoints the tables that are behind.

repair_catalog() is explicit, never automatic: a commit that wrote its metadata
file but failed before updating the catalog leaves a newer, uncommitted file
behind, and "newest on storage" would then be wrong.
"""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pyiceberg.catalog import Catalog

from common.iceberg.catalog import warehouse_bucket
from common.repo_paths import ICEBERG_CATALOG_DIR
from common.storage_client import ObjectStorageClient
from common.utils import get_logger, get_now_utc

logger = get_logger(__name__)

BACKUP_PREFIX = "metadata/catalog_backup"
_METADATA_FILE = re.compile(r"^(?P<version>\d+)-[^/]+\.metadata\.json$")
_TIMESTAMP = "%Y%m%dT%H%M%SZ"


def _db_path(catalog_dir: Path, catalog_name: str) -> Path:
    return catalog_dir / f"{catalog_name}.db"


def latest_backup_key(catalog_name: str) -> str:
    return f"{BACKUP_PREFIX}/{catalog_name}/latest.db"


def _snapshot_bytes(db_path: Path) -> bytes:
    """A consistent copy via SQLite's backup API, safe even mid-write."""
    if not db_path.is_file():
        raise FileNotFoundError(f"Catalog DB not found: {db_path}")
    with tempfile.TemporaryDirectory() as tmp:
        copy_path = Path(tmp) / db_path.name
        source = sqlite3.connect(db_path)
        try:
            target = sqlite3.connect(copy_path)
            try:
                source.backup(target)
            finally:
                target.close()
        finally:
            source.close()
        return copy_path.read_bytes()


def backup_catalog(
    client: ObjectStorageClient,
    bucket: str,
    catalog_name: str,
    *,
    catalog_dir: Path = ICEBERG_CATALOG_DIR,
    taken_at: datetime | None = None,
) -> str:
    """Upload the catalog DB as a timestamped copy and as latest.db.

    Returns the timestamped key.
    """
    body = _snapshot_bytes(_db_path(catalog_dir, catalog_name))
    stamp = (taken_at or get_now_utc()).strftime(_TIMESTAMP)
    key = f"{BACKUP_PREFIX}/{catalog_name}/{stamp}.db"
    for object_name in (key, latest_backup_key(catalog_name)):
        client.upload_bytes(
            bucket_name=bucket,
            object_name=object_name,
            body=body,
            content_type="application/vnd.sqlite3",
        )
    return key


def backup_catalog_to_warehouse(catalog_name: str) -> str:
    """Back up a catalog to its own warehouse bucket; returns the timestamped key."""
    bucket = warehouse_bucket(catalog_name, os.environ)
    return backup_catalog(ObjectStorageClient(), bucket, catalog_name)


def try_backup_catalog(catalog_name: str, after: str) -> str | None:
    """backup_catalog_to_warehouse(), logging instead of raising on failure.

    For callers that have already changed the catalog: the change stands
    whether or not its backup can be taken, so a failed backup must not turn
    a successful command into a failed one -- the same rule
    record_pipeline_run() follows for the run log.
    """
    try:
        key = backup_catalog_to_warehouse(catalog_name)
    except Exception:
        logger.exception(
            "Catalog backup failed for '%s' after %s; the command itself "
            "succeeded. Run backup-catalog once storage is reachable.",
            catalog_name,
            after,
        )
        return None
    logger.info("Backed up catalog '%s' to %s", catalog_name, key)
    return key


def restore_catalog(
    client: ObjectStorageClient,
    bucket: str,
    catalog_name: str,
    *,
    catalog_dir: Path = ICEBERG_CATALOG_DIR,
    source_key: str | None = None,
    force: bool = False,
    now: datetime | None = None,
) -> Path:
    """Download a backup (latest.db unless source_key) into the catalog dir.

    Refuses to replace an existing DB unless force; a replaced DB is kept
    beside it as ``<name>.db.replaced-<timestamp>``. Run check_catalog()
    afterwards -- a backup can be older than the last run.
    """
    db_path = _db_path(catalog_dir, catalog_name)
    if db_path.exists() and not force:
        raise FileExistsError(
            f"{db_path} exists; pass force=True to replace it (it is kept as a copy)"
        )
    body = client.get_object(bucket, source_key or latest_backup_key(catalog_name))

    catalog_dir.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        stamp = (now or get_now_utc()).strftime(_TIMESTAMP)
        db_path.rename(db_path.with_name(f"{db_path.name}.replaced-{stamp}"))
    partial = db_path.with_name(f"{db_path.name}.restoring")
    partial.write_bytes(body)
    partial.replace(db_path)
    return db_path


def find_latest_metadata(client: ObjectStorageClient, bucket: str) -> dict[str, str]:
    """Map each table directory on storage to its newest metadata file URI.

    Table directory means the key prefix before ``/metadata/``, e.g.
    ``silver/jepx_spot_price_base``.
    """
    newest: dict[str, tuple[int, str]] = {}
    for key in client.list_keys(bucket):
        table_dir, sep, file_name = key.rpartition("/metadata/")
        match = _METADATA_FILE.match(file_name) if sep else None
        if not match:
            continue
        version = int(match["version"])
        if table_dir not in newest or version > newest[table_dir][0]:
            newest[table_dir] = (version, key)
    return {table_dir: f"s3://{bucket}/{key}" for table_dir, (_, key) in newest.items()}


@dataclass(frozen=True)
class TableDrift:
    identifier: str
    catalog_metadata: str | None
    latest_metadata: str | None
    reason: str = ""


@dataclass(frozen=True)
class CatalogCheck:
    in_sync: tuple[str, ...]
    behind: tuple[TableDrift, ...]
    unreadable: tuple[TableDrift, ...]
    unregistered: tuple[str, ...]

    @property
    def ok(self) -> bool:
        """Unregistered directories are reported but do not fail the check."""
        return not self.behind and not self.unreadable


def _version_of(metadata_uri: str) -> int:
    match = _METADATA_FILE.match(metadata_uri.rsplit("/", 1)[-1])
    return int(match["version"]) if match else -1


def _table_dir(metadata_uri: str, bucket: str) -> str:
    return metadata_uri.removeprefix(f"s3://{bucket}/").rpartition("/metadata/")[0]


def check_catalog(
    catalog: Catalog, client: ObjectStorageClient, bucket: str
) -> CatalogCheck:
    """Compare every catalog table's metadata pointer with the newest on storage."""
    latest = find_latest_metadata(client, bucket)
    in_sync: list[str] = []
    behind: list[TableDrift] = []
    unreadable: list[TableDrift] = []
    registered_dirs: set[str] = set()

    for namespace in catalog.list_namespaces():
        for ident in catalog.list_tables(namespace):
            identifier = ".".join(ident)
            try:
                current = catalog.load_table(identifier).metadata_location
            except Exception as error:
                unreadable.append(TableDrift(identifier, None, None, reason=str(error)))
                # Its pointer is unknown, so assume the warehouse's default
                # <namespace>/<table> layout -- every table here uses it -- to
                # avoid reporting the same table again as unregistered.
                registered_dirs.add("/".join(ident))
                continue
            table_dir = _table_dir(current, bucket)
            registered_dirs.add(table_dir)
            newest = latest.get(table_dir)
            if newest is None:
                unreadable.append(
                    TableDrift(
                        identifier, current, None, reason="no metadata on storage"
                    )
                )
            elif _version_of(current) < _version_of(newest):
                behind.append(TableDrift(identifier, current, newest))
            else:
                in_sync.append(identifier)

    return CatalogCheck(
        in_sync=tuple(in_sync),
        behind=tuple(behind),
        unreadable=tuple(unreadable),
        unregistered=tuple(sorted(set(latest) - registered_dirs)),
    )


def repair_catalog(catalog: Catalog, check: CatalogCheck) -> list[str]:
    """Repoint every table that is behind at the newest metadata on storage.

    Both calls change only the catalog row: drop_table() does not delete
    files (purge_table() would), and register_table() records a pointer.
    """
    repaired: list[str] = []
    for drift in check.behind:
        if drift.latest_metadata is None:
            continue
        catalog.drop_table(drift.identifier)
        catalog.register_table(drift.identifier, drift.latest_metadata)
        logger.info(
            "Repointed %s: %s -> %s",
            drift.identifier,
            drift.catalog_metadata,
            drift.latest_metadata,
        )
        repaired.append(drift.identifier)
    return repaired
