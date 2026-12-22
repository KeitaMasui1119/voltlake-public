"""Snapshot expiration and orphan data file cleanup for Iceberg tables.

Iceberg's overwrite() only drops old files from the manifest; it never
deletes them from storage, because past snapshots keep referencing them for
time-travel. Expiring old snapshots (metadata only) is what makes their
exclusively-referenced files eligible for physical deletion -- PyIceberg
0.11.1 has no built-in orphan-file removal, so that half is implemented here
by diffing what remaining snapshots reference against what's actually in
storage. See docs/tasks/tasks.md section 7.
"""

from __future__ import annotations

from collections.abc import Collection
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse

from pyiceberg.catalog import Catalog
from pyiceberg.manifest import ManifestFile
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Snapshot
from pyiceberg.utils.datetime import datetime_to_millis

from common.storage_client import ObjectStorageClient
from common.utils import get_logger

logger = get_logger(__name__)

# A file this young may be a writer's upload that has not been committed yet,
# which looks exactly like an orphan. Nothing younger is ever reported.
ORPHAN_GRACE_PERIOD = timedelta(days=1)


def _expirable_snapshot_ids(table: Table, older_than: datetime) -> list[int]:
    """Snapshot IDs older than the cutoff that are not pinned by a ref.

    Mirrors what ExpireSnapshots.older_than() would select, computed up front
    so a run with nothing to expire can skip committing entirely.
    """
    protected = {ref.snapshot_id for ref in table.metadata.refs.values()}
    cutoff_ms = datetime_to_millis(older_than)
    return sorted(
        snapshot.snapshot_id
        for snapshot in table.snapshots()
        if snapshot.timestamp_ms < cutoff_ms and snapshot.snapshot_id not in protected
    )


def expire_old_snapshots(
    catalog: Catalog,
    identifier: str,
    older_than: datetime,
    *,
    dry_run: bool = False,
) -> list[int]:
    """Expire snapshots older than a cutoff. The branch HEAD is always kept.

    Metadata-only: does not touch data files. Returns the expired snapshot
    IDs. With ``dry_run`` it returns the IDs that would expire and commits
    nothing, so a caller can report what a real run would do.

    Commits only when something will actually expire. PyIceberg writes a new
    table metadata version on every commit(), even one that removes no
    snapshots, so committing unconditionally would bump all four silver
    tables on every scheduled run that had no work to do.
    """
    table = catalog.load_table(identifier)
    expirable = _expirable_snapshot_ids(table, older_than)

    if not expirable:
        logger.info("No snapshots older than %s for '%s'", older_than, identifier)
        return []

    if dry_run:
        logger.info(
            "DRY RUN: %s snapshot(s) of '%s' would expire", len(expirable), identifier
        )
        return expirable

    table.maintenance.expire_snapshots().by_ids(expirable).commit()

    table = catalog.load_table(identifier)
    remaining_ids = {snapshot.snapshot_id for snapshot in table.snapshots()}
    expired = sorted(set(expirable) - remaining_ids)

    logger.info(
        "Expired %s snapshot(s) for '%s': %s", len(expired), identifier, expired
    )
    return expired


# The shallowest data folder a table can own: <namespace>/<table>/data/ in the
# SQLite catalog, __r2_data_catalog/<uuid>/<uuid>/data/ in Basin. Anything
# shallower would list files that belong to other tables too.
_MIN_PREFIX_DEPTH = 3


def _data_prefix(table: Table, bucket_name: str) -> str:
    """The object-key prefix of the table's own data files, from its metadata.

    Taken from the table (write.data.path, else <location>/data), never built
    from its name: a REST catalog (Basin) puts a table under
    __r2_data_catalog/<uuid>/<uuid>/, and the name-built prefix would list the
    SQLite catalog's old copy of the table -- none of it referenced by the new
    table, so all of it would be deleted as orphans
    (docs/design/basin-catalog-migration.md, P6). A location this cannot scope
    to one table in ``bucket_name`` is refused.
    """
    data_path = table.properties.get("write.data.path") or (
        f"{table.location().rstrip('/')}/data"
    )
    parsed = urlparse(data_path)
    folders = [part for part in parsed.path.split("/") if part]
    if (
        parsed.scheme not in ("s3", "s3a")
        or parsed.netloc != bucket_name
        or len(folders) < _MIN_PREFIX_DEPTH
    ):
        raise ValueError(
            f"Cannot scope the data files of a table at {data_path!r} "
            f"to one table in bucket '{bucket_name}'; refusing to list them"
        )
    return "/".join(folders) + "/"


# Metadata files are small, so the scan's time is mostly network round trips.
_METADATA_READ_WORKERS = 16


def _referenced_files(table: Table, ignored_snapshot_ids: Collection[int]) -> set[str]:
    """Paths of every file the table's snapshots reference, minus the ignored ones.

    Reads each manifest once, however many snapshots list it. An append adds
    one manifest and every later snapshot lists it again, so asking snapshot by
    snapshot (``inspect.data_files(snapshot_id=…)``) reads about N^2/2 manifests
    for N appends: 440,000 for the 938 days of Hokkaido power_usage that ran
    the 2026-12-20 maintenance into its time limit. A manifest never changes
    once written, so one read answers for every snapshot that lists it.

    Delete files count as referenced too: they live under data/ and are not
    orphans. Any read error is raised, because a manifest left out would turn
    its live files into orphans.
    """
    snapshots = [
        snapshot
        for snapshot in table.snapshots()
        if snapshot.snapshot_id not in ignored_snapshot_ids
    ]

    def list_manifests(snapshot: Snapshot) -> list[ManifestFile]:
        return snapshot.manifests(table.io)

    def list_files(manifest: ManifestFile) -> list[str]:
        return [
            entry.data_file.file_path
            for entry in manifest.fetch_manifest_entry(table.io)
        ]

    with ThreadPoolExecutor(max_workers=_METADATA_READ_WORKERS) as pool:
        manifests = {
            manifest.manifest_path: manifest
            for listed in pool.map(list_manifests, snapshots)
            for manifest in listed
        }
        return {
            path for paths in pool.map(list_files, manifests.values()) for path in paths
        }


def find_orphan_data_files(
    catalog: Catalog,
    identifier: str,
    client: ObjectStorageClient,
    bucket_name: str,
    excluding_snapshot_ids: Collection[int] = (),
    grace_period: timedelta = ORPHAN_GRACE_PERIOD,
) -> list[str]:
    """Return object keys under the table's data folder that no surviving
    snapshot references. The folder comes from the table's own location.

    ``excluding_snapshot_ids`` treats those snapshots as already expired, so a
    dry run can count the orphans an expiry would create before committing it.
    Files modified within ``grace_period`` are never reported: an upload that a
    running writer has not committed yet looks like an orphan, and deleting it
    would corrupt that write.

    Read-only: lists storage and reads every remaining snapshot's manifests, but
    deletes nothing. Call this only after expire_old_snapshots() so the
    "surviving snapshots" set reflects what should actually be kept.
    """
    table = catalog.load_table(identifier)

    referenced = _referenced_files(table, set(excluding_snapshot_ids))
    prefix = _data_prefix(table, bucket_name)
    paginator = client.s3.get_paginator("list_objects_v2")

    young_after = datetime.now(UTC) - grace_period
    all_keys: list[str] = []
    for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
        for obj in page.get("Contents", []):
            modified = obj.get("LastModified")
            if modified is not None and modified > young_after:
                continue
            all_keys.append(f"s3://{bucket_name}/{obj['Key']}")

    orphans = [key for key in all_keys if key not in referenced]
    logger.info(
        "Table '%s': %s files in storage, %s referenced, %s orphaned",
        identifier,
        len(all_keys),
        len(referenced),
        len(orphans),
    )
    return orphans


def delete_orphan_data_files(
    client: ObjectStorageClient, bucket_name: str, object_keys: list[str]
) -> int:
    """Physically delete orphaned data files. Irreversible.

    Batches in chunks of 1000 keys (the S3 DeleteObjects limit).
    """
    if not object_keys:
        return 0

    prefix = f"s3://{bucket_name}/"
    keys = [key.removeprefix(prefix) for key in object_keys]

    deleted = 0
    for start in range(0, len(keys), 1000):
        chunk = keys[start : start + 1000]
        response = client.s3.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": [{"Key": key} for key in chunk]},
        )
        deleted += len(response.get("Deleted", []))
        if "Errors" in response:
            raise RuntimeError(f"Errors deleting orphan files: {response['Errors']}")

    logger.info("Deleted %s orphan file(s) from bucket '%s'", deleted, bucket_name)
    return deleted
