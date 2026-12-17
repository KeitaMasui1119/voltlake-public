"""The production catalog wiring, pointed at R2 by environment alone (issue #115).

The other R2 tests build their SqlCatalog by hand and pass the access keys as
catalog properties. get_catalog() does neither: build_catalog_properties()
takes the endpoint and region from AWS_* and passes no keys at all, so PyIceberg
has to pick the credentials up from the same AWS_* variables. That is the path
the pipeline takes, and switching it to R2 must need nothing but those
variables -- this test checks exactly that.

A scratch catalog entry and a tmp_path catalog_dir keep it away from the repo's
real dlh_dev definition and SQLite file.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from pyiceberg.catalog import Catalog, load_catalog

from common.iceberg.catalog import build_catalog_properties

if TYPE_CHECKING:
    from tests.object_storage_network_verification.conftest import WrittenTable

pytestmark = pytest.mark.integration

CREDENTIAL_PROPERTIES = ("s3.access-key-id", "s3.secret-access-key")


def test_catalog_built_from_aws_env_round_trips_on_r2(
    r2_credentials_as_aws_env: None,
    r2_table_factory: Callable[[Catalog], WrittenTable],
    bucket_name: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("AWS_REGION", "auto")
    config = tmp_path / ".pyiceberg.yaml"
    config.write_text(
        f"catalog:\n  r2_env:\n    type: sql\n    warehouse: s3://{bucket_name}\n",
        encoding="utf-8",
    )

    properties = build_catalog_properties(
        "r2_env", os.environ, config_path=config, catalog_dir=tmp_path
    )
    assert not set(CREDENTIAL_PROPERTIES) & properties.keys()

    written = r2_table_factory(load_catalog("r2_env", **properties))

    rows = written.table.scan().to_arrow().to_pylist()
    assert sorted(rows, key=lambda row: row["id"]) == written.rows
