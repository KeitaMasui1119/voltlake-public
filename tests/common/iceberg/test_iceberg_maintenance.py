"""Unit tests for expire_old_snapshots(), find_orphan_data_files(), and
delete_orphan_data_files() (src/common/iceberg_maintenance.py).

expire_old_snapshots() is tested against a local SQLite catalog (real
PyIceberg snapshot semantics matter here: branch-head protection).
find_orphan_data_files() and delete_orphan_data_files() are tested against
lightweight fakes, since a local warehouse produces file:// paths while the
function compares against s3://-style keys -- the set-difference logic is
what's under test, not real object storage.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.manifest import ManifestFile
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, NestedField

from common.iceberg.maintenance import (
    _referenced_files,
    delete_orphan_data_files,
    expire_old_snapshots,
    find_orphan_data_files,
)
from common.storage_client import ObjectStorageClient


def _local_table(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    catalog = SqlCatalog(
        "test",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": f"file://{warehouse}",
        },
    )
    catalog.create_namespace_if_not_exists("silver")
    schema = Schema(NestedField(1, "d", DateType(), required=True))
    table = catalog.create_table("silver.x", schema=schema)
    return catalog, table


def _append_row(table, day: int):
    arrow_table = pa.Table.from_pylist(
        [{"d": date(2026, 1, day)}], schema=table.schema().as_arrow()
    )
    table.append(arrow_table)


def test_expire_old_snapshots_keeps_branch_head_even_when_older_than_cutoff(
    tmp_path: Path,
) -> None:
    catalog, table = _local_table(tmp_path)
    for day in range(1, 6):
        _append_row(table, day)

    table = catalog.load_table("silver.x")
    current_id = table.metadata.current_snapshot_id
    assert len(list(table.snapshots())) == 5

    cutoff = datetime.now(UTC) + timedelta(seconds=1)
    expired = expire_old_snapshots(cast(Catalog, catalog), "silver.x", cutoff)

    table = catalog.load_table("silver.x")
    remaining = list(table.snapshots())
    assert len(remaining) == 1
    assert remaining[0].snapshot_id == current_id
    assert current_id not in expired
    assert len(expired) == 4


def test_expire_old_snapshots_keeps_everything_when_cutoff_predates_all_snapshots(
    tmp_path: Path,
) -> None:
    catalog, table = _local_table(tmp_path)
    cutoff = datetime.now(UTC) - timedelta(days=365)

    for day in range(1, 4):
        _append_row(table, day)

    expired = expire_old_snapshots(cast(Catalog, catalog), "silver.x", cutoff)

    table = catalog.load_table("silver.x")
    assert expired == []
    assert len(list(table.snapshots())) == 3


def test_expire_old_snapshots_writes_no_metadata_when_nothing_expires(
    tmp_path: Path,
) -> None:
    """A run with nothing to expire must not commit at all.

    PyIceberg writes a new table metadata version on every commit(), even one
    that removes no snapshots, so committing unconditionally would bump every
    silver table's metadata on each scheduled run that had no work to do.
    """
    catalog, table = _local_table(tmp_path)
    for day in range(1, 4):
        _append_row(table, day)
    location_before = catalog.load_table("silver.x").metadata_location

    expire_old_snapshots(
        cast(Catalog, catalog), "silver.x", datetime.now(UTC) - timedelta(days=365)
    )

    assert catalog.load_table("silver.x").metadata_location == location_before


def test_expire_old_snapshots_writes_metadata_once_when_something_expires(
    tmp_path: Path,
) -> None:
    """The counterpart guard: a run with real work still commits exactly once."""
    catalog, table = _local_table(tmp_path)
    for day in range(1, 4):
        _append_row(table, day)
    location_before = catalog.load_table("silver.x").metadata_location

    expired = expire_old_snapshots(
        cast(Catalog, catalog), "silver.x", datetime.now(UTC) + timedelta(seconds=1)
    )

    assert expired
    assert catalog.load_table("silver.x").metadata_location != location_before


def test_expire_old_snapshots_dry_run_reports_the_ids_but_commits_nothing(
    tmp_path: Path,
) -> None:
    """A dry run names what would expire and leaves the table's metadata alone."""
    catalog, table = _local_table(tmp_path)
    for day in range(1, 5):
        _append_row(table, day)
    before = catalog.load_table("silver.x")
    location_before = before.metadata_location
    cutoff = datetime.now(UTC) + timedelta(seconds=1)

    would_expire = expire_old_snapshots(
        cast(Catalog, catalog), "silver.x", cutoff, dry_run=True
    )

    after = catalog.load_table("silver.x")
    assert len(would_expire) == 3
    assert after.metadata_location == location_before
    assert len(list(after.snapshots())) == 4


class _FakeDataFile:
    def __init__(self, file_path: str) -> None:
        self.file_path = file_path


class _FakeManifestEntry:
    def __init__(self, file_path: str) -> None:
        self.data_file = _FakeDataFile(file_path)


class _FakeManifest:
    def __init__(self, manifest_path: str, file_paths: list[str]) -> None:
        self.manifest_path = manifest_path
        self._file_paths = file_paths

    def fetch_manifest_entry(self, io: object) -> list[_FakeManifestEntry]:
        return [_FakeManifestEntry(path) for path in self._file_paths]


class _FakeSnapshot:
    """A snapshot with one manifest of its own, listing its files."""

    def __init__(self, snapshot_id: int, file_paths: list[str]) -> None:
        self.snapshot_id = snapshot_id
        self._manifest = _FakeManifest(f"manifest-{snapshot_id}.avro", file_paths)

    def manifests(self, io: object) -> list[_FakeManifest]:
        return [self._manifest]


class _FakeTable:
    def __init__(
        self,
        snapshot_ids: list[int],
        files_by_snapshot: dict[int, list[str]],
        location: str = "s3://bucket/silver/x",
        properties: dict[str, str] | None = None,
    ) -> None:
        self._snapshot_ids = snapshot_ids
        self._location = location
        self.properties = properties or {}
        self._files_by_snapshot = files_by_snapshot
        self.io = object()

    def location(self) -> str:
        return self._location

    def snapshots(self) -> list[_FakeSnapshot]:
        return [
            _FakeSnapshot(sid, self._files_by_snapshot[sid])
            for sid in self._snapshot_ids
        ]


class _FakeCatalog:
    def __init__(self, table: _FakeTable) -> None:
        self._table = table

    def load_table(self, identifier: str) -> _FakeTable:
        return self._table


class _FakePaginator:
    def __init__(
        self, keys: list[str], modified: dict[str, datetime] | None = None
    ) -> None:
        self._keys = keys
        self._modified = modified or {}

    def paginate(self, Bucket: str, Prefix: str):
        matching = [key for key in self._keys if key.startswith(Prefix)]
        yield {
            "Contents": [
                {
                    "Key": key,
                    **(
                        {"LastModified": self._modified[key]}
                        if key in self._modified
                        else {}
                    ),
                }
                for key in matching
            ]
        }


class _FakeS3:
    def __init__(
        self, keys: list[str], modified: dict[str, datetime] | None = None
    ) -> None:
        self._keys = keys
        self._modified = modified
        self.delete_calls: list[dict[str, Any]] = []

    def get_paginator(self, operation_name: str) -> _FakePaginator:
        assert operation_name == "list_objects_v2"
        return _FakePaginator(self._keys, self._modified)

    def delete_objects(self, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
        self.delete_calls.append({"Bucket": Bucket, "Delete": Delete})
        return {"Deleted": [{"Key": obj["Key"]} for obj in Delete["Objects"]]}


class _FakeClient:
    def __init__(self, s3: _FakeS3) -> None:
        self.s3 = s3


def _files_by_inspecting_each_snapshot(table, ignored: set[int]) -> set[str]:
    """The straightforward answer _referenced_files() must agree with."""
    return {
        entry["file_path"]
        for snapshot in table.snapshots()
        if snapshot.snapshot_id not in ignored
        for entry in table.inspect.data_files(
            snapshot_id=snapshot.snapshot_id
        ).to_pylist()
    }


def test_referenced_files_reads_each_manifest_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every append adds a manifest that all later snapshots list again.
    Reading them per snapshot is quadratic: about 440,000 reads for the 938
    snapshots that ran the 2026-12-20 maintenance into its time limit."""
    # Arrange
    catalog, table = _local_table(tmp_path)
    for day in range(1, 7):
        _append_row(table, day)
    table = catalog.load_table("silver.x")
    expected = _files_by_inspecting_each_snapshot(table, set())
    reads: list[str] = []
    original = ManifestFile.fetch_manifest_entry

    def counting(self: ManifestFile, *args: Any, **kwargs: Any):
        reads.append(self.manifest_path)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", counting)

    # Act
    referenced = _referenced_files(table, set())

    # Assert
    assert referenced == expected
    assert len(referenced) == 6
    assert len(reads) == len(set(reads)) == 6


def test_referenced_files_follows_overwrites_and_ignored_snapshots(
    tmp_path: Path,
) -> None:
    """A file an overwrite dropped is still referenced by the snapshots before
    it, and stops being so once those are ignored (a dry run's expiry)."""
    # Arrange
    catalog, table = _local_table(tmp_path)
    _append_row(table, 1)
    _append_row(table, 2)
    table.overwrite(
        pa.Table.from_pylist(
            [{"d": date(2026, 1, 3)}], schema=table.schema().as_arrow()
        )
    )
    table = catalog.load_table("silver.x")
    head = table.metadata.current_snapshot_id
    older = {s.snapshot_id for s in table.snapshots() if s.snapshot_id != head}

    # Act
    every_file = _referenced_files(table, set())
    head_files = _referenced_files(table, older)

    # Assert
    assert every_file == _files_by_inspecting_each_snapshot(table, set())
    assert head_files == _files_by_inspecting_each_snapshot(table, older)
    assert len(every_file) == 3
    assert len(head_files) == 1


def test_find_orphan_data_files_fails_when_a_manifest_cannot_be_read() -> None:
    """A manifest skipped on error would turn its live files into orphans."""
    table = _FakeTable([1], {1: ["s3://bucket/silver/x/data/live.parquet"]})
    s3 = _FakeS3(keys=["silver/x/data/live.parquet"])

    with (
        pytest.MonkeyPatch.context() as patch,
        pytest.raises(OSError, match="unreadable"),
    ):

        def unreadable(self: _FakeManifest, io: object) -> list[_FakeManifestEntry]:
            raise OSError("unreadable")

        patch.setattr(_FakeManifest, "fetch_manifest_entry", unreadable)
        find_orphan_data_files(
            cast(Catalog, _FakeCatalog(table)),
            "silver.x",
            cast(ObjectStorageClient, _FakeClient(s3)),
            "bucket",
        )


def test_find_orphan_data_files_unions_references_across_all_surviving_snapshots() -> (
    None
):
    """A file referenced only by a non-current (but not-yet-expired) snapshot
    must not be flagged as orphan -- only the union across every remaining
    snapshot is safe to treat as "still referenced"."""
    files_by_snapshot = {
        1: ["s3://bucket/silver/x/data/file1.parquet"],
        2: ["s3://bucket/silver/x/data/file2.parquet"],
    }
    table = _FakeTable(snapshot_ids=[1, 2], files_by_snapshot=files_by_snapshot)
    catalog = _FakeCatalog(table)
    s3 = _FakeS3(
        keys=[
            "silver/x/data/file1.parquet",
            "silver/x/data/file2.parquet",
            "silver/x/data/file3.parquet",
        ]
    )
    client = _FakeClient(s3)

    orphans = find_orphan_data_files(
        cast(Catalog, catalog), "silver.x", cast(ObjectStorageClient, client), "bucket"
    )

    assert orphans == ["s3://bucket/silver/x/data/file3.parquet"]


def test_find_orphan_data_files_flags_files_left_by_an_expired_snapshot() -> None:
    """The realistic post-expire_old_snapshots() scenario: only the current
    snapshot remains, so a file it doesn't reference is correctly orphaned."""
    files_by_snapshot = {2: ["s3://bucket/silver/x/data/file2.parquet"]}
    table = _FakeTable(snapshot_ids=[2], files_by_snapshot=files_by_snapshot)
    catalog = _FakeCatalog(table)
    s3 = _FakeS3(
        keys=[
            "silver/x/data/file1.parquet",
            "silver/x/data/file2.parquet",
        ]
    )
    client = _FakeClient(s3)

    orphans = find_orphan_data_files(
        cast(Catalog, catalog), "silver.x", cast(ObjectStorageClient, client), "bucket"
    )

    assert orphans == ["s3://bucket/silver/x/data/file1.parquet"]


def test_find_orphan_data_files_can_assume_some_snapshots_are_expired() -> None:
    """A dry run counts the orphans an expiry would create, before committing it."""
    files_by_snapshot = {
        1: ["s3://bucket/silver/x/data/file1.parquet"],
        2: ["s3://bucket/silver/x/data/file2.parquet"],
    }
    table = _FakeTable(snapshot_ids=[1, 2], files_by_snapshot=files_by_snapshot)
    s3 = _FakeS3(keys=["silver/x/data/file1.parquet", "silver/x/data/file2.parquet"])

    orphans = find_orphan_data_files(
        cast(Catalog, _FakeCatalog(table)),
        "silver.x",
        cast(ObjectStorageClient, _FakeClient(s3)),
        "bucket",
        excluding_snapshot_ids={1},
    )

    assert orphans == ["s3://bucket/silver/x/data/file1.parquet"]


def test_find_orphan_data_files_skips_files_too_young_to_be_orphans() -> None:
    """A writer's upload that has no snapshot yet must never be reported."""
    # Arrange
    table = _FakeTable(snapshot_ids=[2], files_by_snapshot={2: []})
    now = datetime.now(UTC)
    s3 = _FakeS3(
        keys=["silver/x/data/old.parquet", "silver/x/data/fresh.parquet"],
        modified={
            "silver/x/data/old.parquet": now - timedelta(days=3),
            "silver/x/data/fresh.parquet": now - timedelta(minutes=5),
        },
    )

    # Act
    orphans = find_orphan_data_files(
        cast(Catalog, _FakeCatalog(table)),
        "silver.x",
        cast(ObjectStorageClient, _FakeClient(s3)),
        "bucket",
    )

    # Assert
    assert orphans == ["s3://bucket/silver/x/data/old.parquet"]


def test_find_orphan_data_files_returns_empty_when_nothing_orphaned() -> None:
    files_by_snapshot = {1: ["s3://bucket/silver/x/data/file1.parquet"]}
    table = _FakeTable(snapshot_ids=[1], files_by_snapshot=files_by_snapshot)
    s3 = _FakeS3(keys=["silver/x/data/file1.parquet"])
    client = _FakeClient(s3)

    orphans = find_orphan_data_files(
        cast(Catalog, _FakeCatalog(table)),
        "silver.x",
        cast(ObjectStorageClient, client),
        "bucket",
    )

    assert orphans == []


BASIN_LOCATION = "s3://bucket/__r2_data_catalog/0193-a/0193-b"


def test_find_orphan_data_files_lists_where_a_basin_table_lives() -> None:
    """A REST catalog places a table under __r2_data_catalog/<uuid>/<uuid>/,
    not <namespace>/<table>/. The old files of the same table under
    silver/x/data/ (the SQLite catalog's copy, kept for rollback) are not this
    table's files, so they must never be listed, let alone deleted."""
    referenced = f"{BASIN_LOCATION}/data/live.parquet"
    table = _FakeTable([1], {1: [referenced]}, location=BASIN_LOCATION)
    s3 = _FakeS3(
        keys=[
            "__r2_data_catalog/0193-a/0193-b/data/live.parquet",
            "__r2_data_catalog/0193-a/0193-b/data/stray.parquet",
            "silver/x/data/old-sqlite-copy.parquet",
        ]
    )

    orphans = find_orphan_data_files(
        cast(Catalog, _FakeCatalog(table)),
        "silver.x",
        cast(ObjectStorageClient, _FakeClient(s3)),
        "bucket",
    )

    assert orphans == [f"{BASIN_LOCATION}/data/stray.parquet"]


def test_find_orphan_data_files_follows_write_data_path() -> None:
    table = _FakeTable(
        [1],
        {1: []},
        properties={"write.data.path": "s3://bucket/elsewhere/x/files"},
    )
    s3 = _FakeS3(keys=["elsewhere/x/files/a.parquet", "silver/x/data/b.parquet"])

    orphans = find_orphan_data_files(
        cast(Catalog, _FakeCatalog(table)),
        "silver.x",
        cast(ObjectStorageClient, _FakeClient(s3)),
        "bucket",
    )

    assert orphans == ["s3://bucket/elsewhere/x/files/a.parquet"]


@pytest.mark.parametrize(
    "location",
    [
        "s3://other-bucket/silver/x",  # another bucket than the one cleaned
        "s3://bucket",  # would list the bucket's root data/
        "s3://bucket/x",  # too shallow to be one table's own folder
        "file:///tmp/warehouse/silver/x",  # not object storage
    ],
)
def test_find_orphan_data_files_refuses_a_location_it_cannot_scope(
    location: str,
) -> None:
    table = _FakeTable([1], {1: []}, location=location)
    s3 = _FakeS3(keys=["x/data/a.parquet", "data/a.parquet"])

    with pytest.raises(ValueError, match="data files"):
        find_orphan_data_files(
            cast(Catalog, _FakeCatalog(table)),
            "silver.x",
            cast(ObjectStorageClient, _FakeClient(s3)),
            "bucket",
        )


def test_delete_orphan_data_files_deletes_and_strips_the_s3_uri_prefix() -> None:
    s3 = _FakeS3(keys=[])
    client = _FakeClient(s3)

    deleted = delete_orphan_data_files(
        cast(ObjectStorageClient, client),
        "bucket",
        ["s3://bucket/silver/x/data/file1.parquet"],
    )

    assert deleted == 1
    assert len(s3.delete_calls) == 1
    assert s3.delete_calls[0]["Delete"]["Objects"] == [
        {"Key": "silver/x/data/file1.parquet"}
    ]


def test_delete_orphan_data_files_batches_over_the_thousand_key_s3_limit() -> None:
    s3 = _FakeS3(keys=[])
    client = _FakeClient(s3)
    keys = [f"s3://bucket/silver/x/data/file{i}.parquet" for i in range(1500)]

    deleted = delete_orphan_data_files(
        cast(ObjectStorageClient, client), "bucket", keys
    )

    assert deleted == 1500
    assert len(s3.delete_calls) == 2
    assert len(s3.delete_calls[0]["Delete"]["Objects"]) == 1000
    assert len(s3.delete_calls[1]["Delete"]["Objects"]) == 500


def test_delete_orphan_data_files_is_a_noop_for_an_empty_list() -> None:
    s3 = _FakeS3(keys=[])
    client = _FakeClient(s3)

    deleted = delete_orphan_data_files(cast(ObjectStorageClient, client), "bucket", [])

    assert deleted == 0
    assert s3.delete_calls == []
