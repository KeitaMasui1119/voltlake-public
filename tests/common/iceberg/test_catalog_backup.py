"""Unit tests for common/iceberg/catalog_backup.py.

The catalog DB left git on 2026-10-04, so its only copy is a local file. These
cover the two halves of the backup plan: copying the DB to object storage
(and back), and checking a catalog against the newest metadata on storage --
which is what catches a restore from a backup older than the last run.

SQLite is real; storage and the catalog are in-memory fakes, except for the
lost-update check at the end, which runs the real client against moto so the
If-Match / If-None-Match headers themselves are exercised.
"""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import boto3
import pytest
from moto import mock_aws
from pyiceberg.catalog import Catalog

from common.iceberg.catalog_backup import (
    CatalogBackupConflictError,
    TableDrift,
    backup_catalog,
    check_catalog,
    find_latest_metadata,
    repair_catalog,
    restore_catalog,
)
from common.storage_client import (
    ObjectStorageClient,
    ObjectStorageConfig,
    PreconditionFailedError,
)

BUCKET = "bucket"
TAKEN_AT = datetime(2026, 10, 4, 6, 30, 0, tzinfo=UTC)
LATER = datetime(2026, 10, 4, 7, 0, 0, tzinfo=UTC)
LATEST = "metadata/catalog_backup/dlh_dev/latest.db"


class _FakeStorage:
    def __init__(self, objects: dict[str, bytes] | None = None) -> None:
        self.objects = dict(objects or {})

    def upload_bytes(
        self,
        bucket_name: str,
        object_name: str,
        body: bytes,
        content_type: str | None = None,
    ) -> None:
        self.objects[object_name] = body

    def get_object(self, bucket_name: str, object_name: str) -> bytes:
        return self.objects[object_name]

    @staticmethod
    def _etag(body: bytes) -> str:
        return f'"{hashlib.md5(body, usedforsecurity=False).hexdigest()}"'

    def get_object_with_etag_or_none(
        self, bucket_name: str, object_name: str
    ) -> tuple[bytes, str] | None:
        body = self.objects.get(object_name)
        return None if body is None else (body, self._etag(body))

    def get_etag_or_none(self, bucket_name: str, object_name: str) -> str | None:
        body = self.objects.get(object_name)
        return None if body is None else self._etag(body)

    def put_object_if_unchanged(
        self,
        bucket_name: str,
        object_name: str,
        body: bytes,
        *,
        etag: str | None,
        content_type: str | None = None,
    ) -> str:
        if self.get_etag_or_none(bucket_name, object_name) != etag:
            raise PreconditionFailedError(object_name)
        self.objects[object_name] = body
        return self._etag(body)

    def list_keys(self, bucket_name: str, prefix: str = "") -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))


class _FakeTable:
    def __init__(self, metadata_location: str) -> None:
        self.metadata_location = metadata_location


class _FakeCatalog:
    """identifier -> metadata location, or an exception load_table raises."""

    def __init__(self, tables: dict[str, str | Exception]) -> None:
        self.tables = dict(tables)

    def list_namespaces(self) -> list[tuple[str, ...]]:
        return sorted({(ident.split(".")[0],) for ident in self.tables})

    def list_tables(self, namespace: str | tuple[str, ...]) -> list[tuple[str, ...]]:
        ns = namespace[0] if isinstance(namespace, tuple) else namespace
        return [
            tuple(ident.split("."))
            for ident in sorted(self.tables)
            if ident.startswith(f"{ns}.")
        ]

    def load_table(self, identifier: str) -> _FakeTable:
        location = self.tables[identifier]
        if isinstance(location, Exception):
            raise location
        return _FakeTable(location)

    def drop_table(self, identifier: str) -> None:
        del self.tables[identifier]

    def register_table(self, identifier: str, metadata_location: str) -> _FakeTable:
        self.tables[identifier] = metadata_location
        return _FakeTable(metadata_location)


def _client(storage: _FakeStorage) -> ObjectStorageClient:
    return cast(ObjectStorageClient, storage)


def _catalog(catalog: _FakeCatalog) -> Catalog:
    return cast(Catalog, catalog)


def _make_db(path: Path, rows: list[tuple[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("create table iceberg_tables (name text, metadata_location text)")
        conn.executemany("insert into iceberg_tables values (?, ?)", rows)


def _read_db(data: bytes, tmp_path: Path) -> list[tuple[Any, ...]]:
    path = tmp_path / "read_back.db"
    path.write_bytes(data)
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute("select * from iceberg_tables order by name").fetchall()


def _meta(table_dir: str, version: int, tag: str = "x") -> str:
    return f"{table_dir}/metadata/{version:05d}-{tag}.metadata.json"


# --- backup / restore -------------------------------------------------------


def test_backup_uploads_a_timestamped_copy_and_latest(tmp_path: Path) -> None:
    catalog_dir = tmp_path / "local_catalog"
    _make_db(catalog_dir / "dlh_dev.db", [("silver.a", "s3://bucket/silver/a/m1")])
    storage = _FakeStorage()

    key = backup_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=catalog_dir, taken_at=TAKEN_AT
    )

    assert key == "metadata/catalog_backup/dlh_dev/20261004T063000Z.db"
    latest = storage.objects["metadata/catalog_backup/dlh_dev/latest.db"]
    assert storage.objects[key] == latest
    assert _read_db(latest, tmp_path) == [("silver.a", "s3://bucket/silver/a/m1")]


def test_backup_of_a_missing_db_fails_instead_of_uploading_nothing(
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError):
        backup_catalog(_client(_FakeStorage()), BUCKET, "dlh_dev", catalog_dir=tmp_path)


def test_restore_writes_the_latest_backup_into_an_empty_catalog_dir(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    _make_db(source / "dlh_dev.db", [("silver.a", "m1")])
    storage = _FakeStorage()
    backup_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=source, taken_at=TAKEN_AT
    )
    target = tmp_path / "fresh_clone" / "local_catalog"

    restored = restore_catalog(_client(storage), BUCKET, "dlh_dev", catalog_dir=target)

    assert restored == target / "dlh_dev.db"
    assert _read_db(restored.read_bytes(), tmp_path) == [("silver.a", "m1")]


def test_restore_refuses_to_overwrite_a_live_db_without_force(tmp_path: Path) -> None:
    _make_db(tmp_path / "dlh_dev.db", [("silver.a", "live")])
    storage = _FakeStorage()
    backup_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=tmp_path, taken_at=TAKEN_AT
    )

    with pytest.raises(FileExistsError):
        restore_catalog(_client(storage), BUCKET, "dlh_dev", catalog_dir=tmp_path)


def test_forced_restore_keeps_the_replaced_db_beside_it(tmp_path: Path) -> None:
    backup_dir = tmp_path / "backup_source"
    _make_db(backup_dir / "dlh_dev.db", [("silver.a", "from_backup")])
    storage = _FakeStorage()
    backup_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=backup_dir, taken_at=TAKEN_AT
    )
    live_dir = tmp_path / "live"
    _make_db(live_dir / "dlh_dev.db", [("silver.a", "live")])

    restore_catalog(
        _client(storage),
        BUCKET,
        "dlh_dev",
        catalog_dir=live_dir,
        force=True,
        now=TAKEN_AT,
    )

    replaced = live_dir / "dlh_dev.db.replaced-20261004T063000Z"
    assert _read_db(replaced.read_bytes(), tmp_path) == [("silver.a", "live")]
    assert _read_db((live_dir / "dlh_dev.db").read_bytes(), tmp_path) == [
        ("silver.a", "from_backup")
    ]


def test_restore_can_pick_an_older_timestamped_backup(tmp_path: Path) -> None:
    storage = _FakeStorage()
    for rows, taken_at in (
        ([("silver.a", "old")], datetime(2026, 10, 1, tzinfo=UTC)),
        ([("silver.a", "new")], TAKEN_AT),
    ):
        _make_db(tmp_path / "src" / "dlh_dev.db", rows)
        backup_catalog(
            _client(storage),
            BUCKET,
            "dlh_dev",
            catalog_dir=tmp_path / "src",
            taken_at=taken_at,
        )
        (tmp_path / "src" / "dlh_dev.db").unlink()

    restored = restore_catalog(
        _client(storage),
        BUCKET,
        "dlh_dev",
        catalog_dir=tmp_path / "target",
        source_key="metadata/catalog_backup/dlh_dev/20261001T000000Z.db",
    )

    assert _read_db(restored.read_bytes(), tmp_path) == [("silver.a", "old")]


def test_restore_of_a_missing_backup_says_which_key(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match=r"latest\.db"):
        restore_catalog(
            _client(_FakeStorage()), BUCKET, "dlh_dev", catalog_dir=tmp_path
        )


# --- latest.db is never overwritten from a stale copy ----------------------


def _backup(storage: _FakeStorage, catalog_dir: Path, taken_at: datetime) -> str:
    return backup_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=catalog_dir, taken_at=taken_at
    )


def _restore(storage: _FakeStorage, catalog_dir: Path, **kw: Any) -> Path:
    return restore_catalog(
        _client(storage), BUCKET, "dlh_dev", catalog_dir=catalog_dir, **kw
    )


def test_first_backup_creates_latest_and_records_its_etag(tmp_path: Path) -> None:
    _make_db(tmp_path / "dlh_dev.db", [("silver.a", "m1")])
    storage = _FakeStorage()

    _backup(storage, tmp_path, TAKEN_AT)

    recorded = (tmp_path / "dlh_dev.db.latest-etag").read_text().strip()
    assert recorded == storage.get_etag_or_none(BUCKET, LATEST)


def test_backups_chain_on_the_etag_each_one_recorded(tmp_path: Path) -> None:
    """A local backfill backs up after every command; each must succeed."""
    storage = _FakeStorage()
    _make_db(tmp_path / "seed" / "dlh_dev.db", [("silver.a", "m1")])
    _backup(storage, tmp_path / "seed", TAKEN_AT)
    live = tmp_path / "live"
    db = _restore(storage, live)

    for tag in ("m2", "m3"):
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("update iceberg_tables set metadata_location = ?", (tag,))
        _backup(storage, live, LATER)

    assert _read_db(storage.objects[LATEST], tmp_path) == [("silver.a", "m3")]


def test_backup_from_a_stale_copy_refuses_to_overwrite_latest(tmp_path: Path) -> None:
    """The 2026-12-18 lost update: WSL and Actions both restored, both wrote."""
    storage = _FakeStorage()
    _make_db(tmp_path / "seed" / "dlh_dev.db", [("silver.a", "m1")])
    _backup(storage, tmp_path / "seed", TAKEN_AT)
    wsl = tmp_path / "wsl"
    actions = tmp_path / "actions"
    _restore(storage, wsl)
    _restore(storage, actions)
    with closing(sqlite3.connect(actions / "dlh_dev.db")) as conn, conn:
        conn.execute("insert into iceberg_tables values ('gold.jepx', 'j2')")
    _backup(storage, actions, TAKEN_AT)

    with pytest.raises(CatalogBackupConflictError) as exc:
        _backup(storage, wsl, LATER)

    # Actions' update survives, and the WSL DB is still kept, timestamped.
    assert ("gold.jepx", "j2") in _read_db(storage.objects[LATEST], tmp_path)
    saved = "metadata/catalog_backup/dlh_dev/20261004T070000Z.db"
    assert _read_db(storage.objects[saved], tmp_path) == [("silver.a", "m1")]
    assert saved in str(exc.value)
    assert "restore-catalog --force" in str(exc.value)
    assert "verify-catalog --repair" in str(exc.value)


def test_db_never_restored_cannot_replace_an_existing_latest(tmp_path: Path) -> None:
    """A DB from before this check (no ETag file) must restore first."""
    storage = _FakeStorage()
    _make_db(tmp_path / "seed" / "dlh_dev.db", [("silver.a", "m1")])
    _backup(storage, tmp_path / "seed", TAKEN_AT)
    _make_db(tmp_path / "old" / "dlh_dev.db", [("silver.a", "old_local")])

    with pytest.raises(CatalogBackupConflictError, match="never restored"):
        _backup(storage, tmp_path / "old", LATER)

    assert _read_db(storage.objects[LATEST], tmp_path) == [("silver.a", "m1")]


def test_forced_restore_after_a_conflict_lets_backups_resume(tmp_path: Path) -> None:
    storage = _FakeStorage()
    _make_db(tmp_path / "seed" / "dlh_dev.db", [("silver.a", "m1")])
    _backup(storage, tmp_path / "seed", TAKEN_AT)
    _make_db(tmp_path / "old" / "dlh_dev.db", [("silver.a", "old_local")])
    with pytest.raises(CatalogBackupConflictError):
        _backup(storage, tmp_path / "old", LATER)

    _restore(storage, tmp_path / "old", force=True, now=LATER)
    _backup(storage, tmp_path / "old", LATER)

    assert _read_db(storage.objects[LATEST], tmp_path) == [("silver.a", "m1")]


def test_restoring_an_older_copy_may_replace_the_current_latest(
    tmp_path: Path,
) -> None:
    """--from is a deliberate rollback, so its backup may replace latest.db."""
    storage = _FakeStorage()
    source = tmp_path / "src"
    _make_db(source / "dlh_dev.db", [("silver.a", "old")])
    _backup(storage, source, datetime(2026, 10, 1, tzinfo=UTC))
    with closing(sqlite3.connect(source / "dlh_dev.db")) as conn, conn:
        conn.execute("update iceberg_tables set metadata_location = 'new'")
    _backup(storage, source, TAKEN_AT)
    target = tmp_path / "target"

    _restore(
        storage,
        target,
        source_key="metadata/catalog_backup/dlh_dev/20261001T000000Z.db",
    )
    _backup(storage, target, LATER)

    assert _read_db(storage.objects[LATEST], tmp_path) == [("silver.a", "old")]


@pytest.fixture
def moto_client() -> Iterator[ObjectStorageClient]:
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        config = ObjectStorageConfig(
            endpoint_url="http://localhost:9000",
            access_key="key",
            secret_key="secret",  # noqa: S106 - stub credentials, never sent
        )
        yield ObjectStorageClient(config=config, s3_client=s3)


def test_lost_update_is_refused_by_the_real_conditional_put(
    tmp_path: Path, moto_client: ObjectStorageClient
) -> None:
    _make_db(tmp_path / "seed" / "dlh_dev.db", [("silver.a", "m1")])
    backup_catalog(
        moto_client, BUCKET, "dlh_dev", catalog_dir=tmp_path / "seed", taken_at=TAKEN_AT
    )
    for machine in ("wsl", "actions"):
        restore_catalog(moto_client, BUCKET, "dlh_dev", catalog_dir=tmp_path / machine)
    with closing(sqlite3.connect(tmp_path / "actions" / "dlh_dev.db")) as conn, conn:
        conn.execute("update iceberg_tables set metadata_location = 'j2'")
    backup_catalog(
        moto_client,
        BUCKET,
        "dlh_dev",
        catalog_dir=tmp_path / "actions",
        taken_at=TAKEN_AT,
    )

    with pytest.raises(CatalogBackupConflictError):
        backup_catalog(
            moto_client, BUCKET, "dlh_dev", catalog_dir=tmp_path / "wsl", taken_at=LATER
        )

    latest = moto_client.get_object(BUCKET, LATEST)
    assert _read_db(latest, tmp_path) == [("silver.a", "j2")]


# --- latest metadata on storage --------------------------------------------


def test_find_latest_metadata_takes_the_highest_version_per_table() -> None:
    storage = _FakeStorage(
        {
            _meta("silver/a", 9): b"",
            _meta("silver/a", 10): b"",
            "silver/a/metadata/snap-1.avro": b"",
            "silver/a/data/part-0.parquet": b"",
            _meta("bronze/b", 1): b"",
            "raw/jepx/spot.csv.gz": b"",
        }
    )

    assert find_latest_metadata(_client(storage), BUCKET) == {
        "silver/a": f"s3://{BUCKET}/{_meta('silver/a', 10)}",
        "bronze/b": f"s3://{BUCKET}/{_meta('bronze/b', 1)}",
    }


# --- check / repair ---------------------------------------------------------


def test_check_sorts_tables_into_in_sync_behind_unreadable_and_unregistered() -> None:
    storage = _FakeStorage(
        {
            _meta("silver/a", 3): b"",
            _meta("silver/b", 2): b"",
            _meta("silver/b", 5): b"",
            _meta("silver/c", 1): b"",
            _meta("silver/orphan", 4): b"",
        }
    )
    catalog = _FakeCatalog(
        {
            "silver.a": f"s3://{BUCKET}/{_meta('silver/a', 3)}",
            "silver.b": f"s3://{BUCKET}/{_meta('silver/b', 2)}",
            "silver.c": OSError("metadata file not found"),
        }
    )

    check = check_catalog(_catalog(catalog), _client(storage), BUCKET)

    assert check.in_sync == ("silver.a",)
    assert check.behind == (
        TableDrift(
            identifier="silver.b",
            catalog_metadata=f"s3://{BUCKET}/{_meta('silver/b', 2)}",
            latest_metadata=f"s3://{BUCKET}/{_meta('silver/b', 5)}",
        ),
    )
    assert [drift.identifier for drift in check.unreadable] == ["silver.c"]
    assert check.unregistered == ("silver/orphan",)
    assert not check.ok


def test_check_is_ok_when_every_table_points_at_the_newest_metadata() -> None:
    storage = _FakeStorage({_meta("silver/a", 3): b""})
    catalog = _FakeCatalog({"silver.a": f"s3://{BUCKET}/{_meta('silver/a', 3)}"})

    assert check_catalog(_catalog(catalog), _client(storage), BUCKET).ok


def test_repair_repoints_only_the_tables_that_are_behind() -> None:
    storage = _FakeStorage(
        {
            _meta("silver/a", 3): b"",
            _meta("silver/b", 2): b"",
            _meta("silver/b", 5): b"",
        }
    )
    catalog = _FakeCatalog(
        {
            "silver.a": f"s3://{BUCKET}/{_meta('silver/a', 3)}",
            "silver.b": f"s3://{BUCKET}/{_meta('silver/b', 2)}",
        }
    )
    check = check_catalog(_catalog(catalog), _client(storage), BUCKET)

    repaired = repair_catalog(_catalog(catalog), check)

    assert repaired == ["silver.b"]
    assert catalog.tables["silver.b"] == f"s3://{BUCKET}/{_meta('silver/b', 5)}"
    assert check_catalog(_catalog(catalog), _client(storage), BUCKET).ok
