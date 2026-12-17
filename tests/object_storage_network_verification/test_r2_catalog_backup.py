"""Catalog backup and restore against R2, end to end (issue #115).

The case the check/repair half exists for: a new machine restores the latest
backup, but one more run committed after that backup was taken. The restored
catalog then points at stale metadata -- without the check it would read (and
later write on top of) the old snapshot. Here the check must flag the table as
behind, and repair must bring every committed row back into view.

The catalog under test lives in tmp_path under a unique name, and its backup
objects are deleted afterwards, so the shared POC bucket keeps nothing.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog, load_catalog

from common.iceberg.catalog import build_catalog_properties
from common.iceberg.catalog_backup import (
    BACKUP_PREFIX,
    backup_catalog,
    check_catalog,
    repair_catalog,
    restore_catalog,
)
from common.storage_client import ObjectStorageClient

if TYPE_CHECKING:
    from tests.object_storage_network_verification.conftest import WrittenTable

pytestmark = pytest.mark.integration


@pytest.fixture
def catalog_name(bucket_name: str) -> Iterator[str]:
    name = f"bk_{uuid.uuid4().hex[:8]}"
    yield name
    client = ObjectStorageClient()
    for key in client.list_keys(bucket_name, f"{BACKUP_PREFIX}/{name}/"):
        client.delete_file(bucket_name, key)


def _catalog(name: str, bucket: str, config: Path, catalog_dir: Path) -> Catalog:
    properties = build_catalog_properties(
        name, os.environ, config_path=config, catalog_dir=catalog_dir
    )
    return load_catalog(name, **properties)


def test_restored_stale_backup_is_flagged_and_repaired_on_r2(
    r2_credentials_as_aws_env: None,
    r2_table_factory: Callable[[Catalog], WrittenTable],
    bucket_name: str,
    catalog_name: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("AWS_REGION", "auto")
    config = tmp_path / ".pyiceberg.yaml"
    config.write_text(
        f"catalog:\n  {catalog_name}:\n    type: sql\n"
        f"    warehouse: s3://{bucket_name}\n",
        encoding="utf-8",
    )
    client = ObjectStorageClient()
    machine_a = tmp_path / "machine_a"
    machine_a.mkdir()
    written = r2_table_factory(_catalog(catalog_name, bucket_name, config, machine_a))

    # Backup taken, then one more run commits after it.
    backup_catalog(client, bucket_name, catalog_name, catalog_dir=machine_a)
    written.table.append(
        pa.Table.from_pylist(
            [{"id": 4, "label": "delta"}], schema=written.table.schema().as_arrow()
        )
    )

    # A new machine restores that backup.
    machine_b = tmp_path / "machine_b"
    restore_catalog(client, bucket_name, catalog_name, catalog_dir=machine_b)
    restored = _catalog(catalog_name, bucket_name, config, machine_b)
    assert len(restored.load_table(written.identifier).scan().to_arrow()) == 3

    check = check_catalog(restored, client, bucket_name)
    assert [drift.identifier for drift in check.behind] == [written.identifier]
    assert not check.ok

    assert repair_catalog(restored, check) == [written.identifier]
    assert check_catalog(restored, client, bucket_name).ok
    rows = restored.load_table(written.identifier).scan().to_arrow().to_pylist()
    assert sorted(row["id"] for row in rows) == [1, 2, 3, 4]
