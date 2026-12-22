"""Unit tests for the Basin Catalog proof-of-concept script (tools/basin_poc.py).

What is pinned here is what keeps the experiment off production and makes its
numbers mean something: it refuses any catalog that is SQLite or shares a
bucket with one, it runs on the PoC bucket's own credentials, it picks one raw
snapshot per day, and its retry loop counts every conflict it absorbs. Nothing
here talks to storage or to the catalog service.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import basin_poc
import pytest
from pyiceberg.exceptions import CommitFailedException

CONFIG = (
    "catalog:\n"
    "  dlh_dev:\n    type: sql\n    warehouse: s3://jp-power-grid-dev\n"
    "  poc:\n    type: rest\n    bucket: poc-bucket\n"
    "    uri_env: U\n    warehouse_env: W\n    token_env: T\n"
    "  poc_on_dev:\n    type: rest\n    bucket: jp-power-grid-dev\n"
    "    uri_env: U\n    warehouse_env: W\n    token_env: T\n"
)


@pytest.fixture
def config(tmp_path: Path) -> Path:
    path = tmp_path / ".pyiceberg.yaml"
    path.write_text(CONFIG, encoding="utf-8")
    return path


def test_the_poc_catalog_resolves_to_its_own_bucket(config: Path) -> None:
    assert basin_poc.require_poc_catalog("poc", config_path=config) == "poc-bucket"


def test_a_sql_catalog_is_refused(config: Path) -> None:
    with pytest.raises(ValueError, match="not a REST catalog"):
        basin_poc.require_poc_catalog("dlh_dev", config_path=config)


def test_a_rest_catalog_on_a_pipeline_bucket_is_refused(config: Path) -> None:
    with pytest.raises(ValueError, match="jp-power-grid-dev"):
        basin_poc.require_poc_catalog("poc_on_dev", config_path=config)


def test_the_repo_poc_catalog_passes_the_guard() -> None:
    assert basin_poc.require_poc_catalog(basin_poc.POC_CATALOG) == (
        "voltlake-basin-poc"
    )


def test_poc_credentials_replace_the_aws_keys_and_the_old_ones_are_kept() -> None:
    environ = {
        "AWS_ACCESS_KEY_ID": "dev-id",
        "AWS_SECRET_ACCESS_KEY": "dev-secret",
        "BASIN_POC_S3_ACCESS_KEY_ID": "poc-id",
        "BASIN_POC_S3_SECRET_ACCESS_KEY": "poc-secret",
    }

    original = basin_poc.use_poc_credentials(environ)

    assert environ["AWS_ACCESS_KEY_ID"] == "poc-id"
    assert environ["AWS_SECRET_ACCESS_KEY"] == environ["BASIN_POC_S3_SECRET_ACCESS_KEY"]
    assert original == {
        "AWS_ACCESS_KEY_ID": "dev-id",
        "AWS_SECRET_ACCESS_KEY": "dev-secret",
    }


def test_missing_poc_credentials_stop_before_anything_runs() -> None:
    """Falling back to the dev keys would point the PoC at the dev token."""
    environ = {"AWS_ACCESS_KEY_ID": "dev-id", "AWS_SECRET_ACCESS_KEY": "dev-secret"}

    with pytest.raises(ValueError, match="BASIN_POC_S3_ACCESS_KEY_ID"):
        basin_poc.use_poc_credentials(environ)

    assert environ["AWS_ACCESS_KEY_ID"] == "dev-id"


def test_one_snapshot_per_day_the_latest_and_only_days_in_range() -> None:
    prefix = "raw/power_usage/hokkaido"
    keys = [
        f"{prefix}/target_date=2026-11-01/ingested_at=20261102T010000/juyo.csv",
        f"{prefix}/target_date=2026-11-01/ingested_at=20261103T010000/juyo.csv",
        f"{prefix}/target_date=2026-11-02/ingested_at=20261103T010000/juyo.csv",
        f"{prefix}/target_date=2026-12-01/ingested_at=20261202T010000/juyo.csv",
        f"{prefix}/manifests/target_date=2026-11-01/latest.json",
    ]

    latest = basin_poc.latest_snapshot_per_day(
        keys, prefix, date(2026, 11, 1), date(2026, 11, 30)
    )

    assert latest == {
        date(2026, 11, 1): keys[1],
        date(2026, 11, 2): keys[2],
    }


def test_the_snapshot_is_its_csv_not_the_metadata_json_beside_it() -> None:
    """Each snapshot folder holds the CSV and a metadata.json, which sorts last."""
    prefix = "raw/power_usage/hokkaido"
    folder = f"{prefix}/target_date=2026-11-27/ingested_at=20261218T021100"
    keys = [f"{folder}/juyo_01_20261127.csv", f"{folder}/metadata.json"]

    latest = basin_poc.latest_snapshot_per_day(
        keys, prefix, date(2026, 11, 27), date(2026, 11, 27)
    )

    assert latest == {date(2026, 11, 27): keys[0]}


def test_snapshot_keys_of_a_day_exclude_manifests() -> None:
    prefix = "raw/power_usage/hokkaido"
    assert basin_poc.day_prefix(prefix, date(2026, 11, 1)) == (
        f"{prefix}/target_date=2026-11-01/"
    )


class _FlakyTable:
    """A table whose first `conflicts` appends fail like a lost commit race."""

    def __init__(self, conflicts: int, log: list[str]) -> None:
        self._conflicts = conflicts
        self._log = log

    def append(self, df: object, /) -> None:
        self._log.append("append")
        if len(self._log) <= self._conflicts:
            raise CommitFailedException("Requirement failed: branch main has changed")


def test_retry_reloads_and_appends_again_after_a_conflict() -> None:
    log: list[str] = []
    loads: list[int] = []

    def load() -> _FlakyTable:
        loads.append(1)
        return _FlakyTable(conflicts=2, log=log)

    outcome = basin_poc.append_with_retry(load, rows=object(), retries=5)

    assert outcome.committed
    assert outcome.conflicts == 2
    assert outcome.error_types == ("CommitFailedException", "CommitFailedException")
    assert len(loads) == 3


def test_without_retries_a_conflict_is_reported_not_raised() -> None:
    log: list[str] = []

    outcome = basin_poc.append_with_retry(
        lambda: _FlakyTable(conflicts=1, log=log), rows=object(), retries=0
    )

    assert not outcome.committed
    assert outcome.conflicts == 1


def test_an_error_other_than_a_conflict_is_raised() -> None:
    class Broken:
        def append(self, df: object, /) -> None:
            raise RuntimeError("storage down")

    with pytest.raises(RuntimeError, match="storage down"):
        basin_poc.append_with_retry(Broken, rows=object(), retries=5)


def test_table_names_must_be_plain_namespace_dot_table() -> None:
    assert basin_poc.split_table_name("bronze.t_1") == ("bronze", "t_1")
    for bad in ("bronze", "a.b.c", "bronze.t; drop", "bronze.'t'"):
        with pytest.raises(ValueError):
            basin_poc.split_table_name(bad)


def test_the_poc_tooling_refuses_the_real_basin_catalog() -> None:
    # dlh_basin is REST too, but on the production bucket: the PoC's copy and
    # concurrency commands must never write there.
    with pytest.raises(ValueError, match="pipeline bucket"):
        basin_poc.require_poc_catalog("dlh_basin")
