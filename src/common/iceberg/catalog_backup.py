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

latest.db is written conditionally. Each machine restores it, writes, and
uploads it again, and the scheduled workflows queue on one concurrency group,
but a manual run on WSL is outside that group: a whole-file upload from a copy
restored before someone else's backup would silently erase their catalog
updates (2026-12-18: a local backfill and the 13:20 JEPX run). So restore
records latest.db's ETag beside the DB (``<name>.db.latest-etag``), and backup
replaces latest.db only while it still has that ETag (``If-Match``; with no
ETag recorded, only if latest.db does not exist yet, ``If-None-Match: *``).
A writer working from a stale copy gets CatalogBackupConflictError instead of
overwriting newer state; its timestamped copy is still uploaded first, so
nothing it wrote is lost from the backup history.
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

from common.iceberg.catalog import is_sql_catalog, warehouse_bucket
from common.repo_paths import ICEBERG_CATALOG_DIR
from common.storage_client import ObjectStorageClient, PreconditionFailedError
from common.utils import get_logger, get_now_utc

logger = get_logger(__name__)

BACKUP_PREFIX = "metadata/catalog_backup"
_METADATA_FILE = re.compile(r"^(?P<version>\d+)-[^/]+\.metadata\.json$")
_TIMESTAMP = "%Y%m%dT%H%M%SZ"
_CONTENT_TYPE = "application/vnd.sqlite3"


class CatalogBackupConflictError(Exception):
    """latest.db changed since this catalog DB was restored or last backed up."""


def _db_path(catalog_dir: Path, catalog_name: str) -> Path:
    return catalog_dir / f"{catalog_name}.db"


def _etag_path(catalog_dir: Path, catalog_name: str) -> Path:
    """Where the ETag of the latest.db this DB is based on is kept."""
    return catalog_dir / f"{catalog_name}.db.latest-etag"


def _read_etag(path: Path) -> str | None:
    if not path.is_file():
        return None
    return path.read_text(encoding="utf-8").strip() or None


def _write_etag(path: Path, etag: str | None) -> None:
    if etag is None:
        path.unlink(missing_ok=True)
        return
    partial = path.with_name(f"{path.name}.writing")
    partial.write_text(f"{etag}\n", encoding="utf-8")
    partial.replace(path)


def _conflict_message(
    bucket: str, catalog_name: str, saved_key: str, *, had_etag: bool
) -> str:
    latest = f"s3://{bucket}/{latest_backup_key(catalog_name)}"
    cause = (
        "changed since this catalog DB was restored or last backed up "
        "(another machine or an Actions run backed it up in between)"
        if had_etag
        else "already exists, and this catalog DB was never restored from it "
        f"(no {catalog_name}.db.latest-etag beside it)"
    )
    return (
        f"Not overwriting {latest}: it {cause}. Overwriting it would erase "
        f"the other writer's catalog updates. This DB was saved as "
        f"s3://{bucket}/{saved_key}. To recover, once no catalog-writing "
        f"workflow is running: `restore-catalog --force` (it reports BEHIND "
        f"for the tables written here -- expected), then "
        f"`verify-catalog --repair`."
    )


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

    latest.db is replaced only if it is still the one this DB was restored
    from or last backed up to; otherwise CatalogBackupConflictError (the
    timestamped copy is uploaded either way). Returns the timestamped key.
    """
    body = _snapshot_bytes(_db_path(catalog_dir, catalog_name))
    stamp = (taken_at or get_now_utc()).strftime(_TIMESTAMP)
    key = f"{BACKUP_PREFIX}/{catalog_name}/{stamp}.db"
    # The timestamped copy first and unconditionally: its key is new, and it
    # keeps this DB even when latest.db below refuses it.
    client.upload_bytes(
        bucket_name=bucket, object_name=key, body=body, content_type=_CONTENT_TYPE
    )
    etag_path = _etag_path(catalog_dir, catalog_name)
    expected = _read_etag(etag_path)
    try:
        new_etag = client.put_object_if_unchanged(
            bucket,
            latest_backup_key(catalog_name),
            body,
            etag=expected,
            content_type=_CONTENT_TYPE,
        )
    except PreconditionFailedError as error:
        raise CatalogBackupConflictError(
            _conflict_message(bucket, catalog_name, key, had_etag=expected is not None)
        ) from error
    _write_etag(etag_path, new_etag)
    return key


def require_sql_catalog(catalog_name: str) -> None:
    """Refuse a REST catalog: it has no SQLite DB to back up, restore or verify.

    dlh_basin (Basin Catalog) shares the production bucket, so a backup of it
    would upload an empty DB there (docs/design/basin-catalog-migration.md, P3).
    """
    if not is_sql_catalog(catalog_name):
        raise ValueError(
            f"'{catalog_name}' is a REST catalog: there is no catalog DB to "
            "back up, restore or verify; the service keeps the catalog"
        )


def backup_catalog_to_warehouse(catalog_name: str) -> str:
    """Back up a catalog to its own warehouse bucket; returns the timestamped key."""
    require_sql_catalog(catalog_name)
    bucket = warehouse_bucket(catalog_name, os.environ)
    return backup_catalog(ObjectStorageClient(), bucket, catalog_name)


def try_backup_catalog(catalog_name: str, after: str) -> str | None:
    """backup_catalog_to_warehouse(), logging instead of raising on failure.

    For callers that have already changed the catalog: the change stands
    whether or not its backup can be taken, so a failed backup must not turn
    a successful command into a failed one -- the same rule
    record_pipeline_run() follows for the run log. The exception is
    CatalogBackupConflictError, which is raised: it means latest.db moved on
    under this machine, and the caller must stop and recover, not carry on.
    A REST catalog has nothing to back up and is skipped.
    """
    if not is_sql_catalog(catalog_name):
        logger.info("Catalog '%s' is a REST catalog; no backup to take", catalog_name)
        return None
    try:
        key = backup_catalog_to_warehouse(catalog_name)
    except CatalogBackupConflictError:
        # Not a storage hiccup: this machine's catalog has fallen behind
        # someone else's. Going on would write more through it, so stop.
        raise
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
    beside it as ``<name>.db.replaced-<timestamp>``. Records latest.db's ETag
    beside the DB, which backup_catalog() requires before replacing latest.db.
    Run check_catalog() afterwards -- a backup can be older than the last run.
    """
    db_path = _db_path(catalog_dir, catalog_name)
    if db_path.exists() and not force:
        raise FileExistsError(
            f"{db_path} exists; pass force=True to replace it (it is kept as a copy)"
        )
    latest_key = latest_backup_key(catalog_name)
    source = source_key or latest_key
    found = client.get_object_with_etag_or_none(bucket, source)
    if found is None:
        raise FileNotFoundError(f"No catalog backup at s3://{bucket}/{source}")
    body, etag = found
    if source != latest_key:
        # Restoring an older copy on purpose: its next backup may replace the
        # latest.db that exists now, but not one written after this point.
        etag = client.get_etag_or_none(bucket, latest_key)

    catalog_dir.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        stamp = (now or get_now_utc()).strftime(_TIMESTAMP)
        db_path.rename(db_path.with_name(f"{db_path.name}.replaced-{stamp}"))
    partial = db_path.with_name(f"{db_path.name}.restoring")
    partial.write_bytes(body)
    partial.replace(db_path)
    _write_etag(_etag_path(catalog_dir, catalog_name), etag)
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
