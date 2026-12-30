"""Unit tests for the Basin migration script (tools/migrate_to_basin.py).

Two real SqlCatalogs in tmp_path stand in for the source (dlh_dev) and the
target (dlh_basin). The target is wrapped so it is not a SqlCatalog, because
the script refuses to purge a SqlCatalog: that is the one line that could
delete production data. Nothing here talks to storage or to Basin.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import migrate_to_basin as mig
import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    IntegerType,
    NestedField,
    StringType,
    TimestamptzType,
)

from common.duckdb_utils import create_duckdb_connection

IDENT = "bronze.sample"
SCHEMA = Schema(
    NestedField(1, "area", StringType(), required=True),
    NestedField(2, "ts", TimestamptzType(), required=False),
    NestedField(3, "value", IntegerType(), required=False),
)
SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day")
)
ORDER = SortOrder(SortField(source_id=1, transform=IdentityTransform()))

CONFIG = (
    "catalog:\n"
    "  dlh_dev:\n    type: sql\n    warehouse: s3://jp-power-grid-dev\n"
    "  dlh_sandbox:\n    type: sql\n    warehouse: s3://jp-power-grid-sandbox\n"
    "  dlh_basin:\n    type: rest\n    bucket: jp-power-grid-dev\n"
    "    uri_env: U\n    warehouse_env: W\n    token_env: T\n"
    "  elsewhere:\n    type: rest\n    bucket: other-bucket\n"
    "    uri_env: U\n    warehouse_env: W\n    token_env: T\n"
)


class _Target:
    """A REST-like target: delegates to a SqlCatalog but is not one."""

    def __init__(self, inner: SqlCatalog) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _sql(tmp_path: Path, name: str) -> SqlCatalog:
    catalog = SqlCatalog(
        name,
        uri=f"sqlite:///{tmp_path / f'{name}.db'}",
        warehouse=(tmp_path / f"{name}_wh").as_uri(),
    )
    catalog.create_namespace_if_not_exists("bronze")
    return catalog


@pytest.fixture
def source(tmp_path: Path) -> SqlCatalog:
    return _sql(tmp_path, "source")


@pytest.fixture
def target(tmp_path: Path) -> Any:
    return _Target(_sql(tmp_path, "target"))


def _rows(n: int, start: int = 0) -> pa.Table:
    arrow = pa.schema(
        [
            pa.field("area", pa.string(), nullable=False),
            pa.field("ts", pa.timestamp("us", tz="UTC")),
            pa.field("value", pa.int32()),
        ]
    )
    return pa.Table.from_pylist(
        [
            {
                "area": f"a{i % 3}",
                "ts": datetime(2026, 12, 1 + i % 5, i % 24, tzinfo=UTC),
                "value": i,
            }
            for i in range(start, start + n)
        ],
        schema=arrow,
    )


def _make_source(catalog: SqlCatalog, n: int = 20) -> Table:
    table = catalog.create_table(
        IDENT,
        schema=SCHEMA,
        partition_spec=SPEC,
        sort_order=ORDER,
        properties={
            "commit.retry.num-retries": "0",
            # Local, so the source writes here; the copy must not inherit it.
            "write.data.path": catalog.properties["warehouse"] + "/pinned_data",
        },
    )
    table.append(_rows(n))
    return table


def _arrow_checksum(table: Table) -> tuple[int, int]:
    conn = create_duckdb_connection(configure_s3=False)
    try:
        conn.register("t_rows", table.scan().to_arrow())
        return mig.content_checksum(conn, "t_rows")
    finally:
        conn.close()


def _check(source: Catalog, target: Any) -> mig.TableCheck:
    return mig.verify_table(source, target, IDENT, checksum=_arrow_checksum)


# --- guards -------------------------------------------------------------------


@pytest.fixture
def config(tmp_path: Path) -> Path:
    path = tmp_path / ".pyiceberg.yaml"
    path.write_text(CONFIG, encoding="utf-8")
    return path


def test_the_pair_must_be_sql_to_rest_on_one_bucket(config: Path) -> None:
    assert (
        mig.require_migration_pair("dlh_dev", "dlh_basin", config_path=config)
        == "jp-power-grid-dev"
    )


@pytest.mark.parametrize(
    ("source_name", "target_name", "message"),
    [
        ("dlh_basin", "dlh_basin", "not a SQL catalog"),
        ("dlh_dev", "dlh_sandbox", "is a SQL catalog"),
        ("dlh_dev", "elsewhere", "other-bucket"),
        ("dlh_sandbox", "dlh_basin", "jp-power-grid-sandbox"),
    ],
)
def test_a_wrong_pair_is_refused(
    config: Path, source_name: str, target_name: str, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        mig.require_migration_pair(source_name, target_name, config_path=config)


def test_the_repo_pair_passes_the_guard() -> None:
    assert mig.require_migration_pair(mig.SOURCE_CATALOG, mig.TARGET_CATALOG) == (
        "jp-power-grid-dev"
    )


def test_copying_is_refused_once_the_target_is_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # After the cutover the target holds newer rows than the source. The copy
    # would find every table "not verified", purge it and write old rows back.
    opened: list[str] = []
    monkeypatch.setattr(mig, "get_catalog", opened.append)
    monkeypatch.setattr(mig, "STAGE1_DEFAULT_CATALOG", mig.TARGET_CATALOG)

    with pytest.raises(ValueError, match="already the production catalog"):
        mig.main(["copy", "--table", IDENT, "--apply"])

    assert opened == []


def test_copying_is_allowed_while_the_source_is_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Before the cutover, and again after a rollback (a revert of it).
    monkeypatch.setattr(mig, "STAGE1_DEFAULT_CATALOG", mig.SOURCE_CATALOG)

    mig.require_before_cutover(mig.TARGET_CATALOG)


def test_the_source_stays_the_sqlite_catalog_whatever_the_default_is() -> None:
    assert mig.SOURCE_CATALOG == "dlh_dev"


def test_a_sql_catalog_is_never_purged(source: SqlCatalog) -> None:
    _make_source(source)
    with pytest.raises(ValueError, match="SQL catalog"):
        mig.purge_target(source, IDENT)
    assert source.table_exists(IDENT)


def test_location_properties_are_not_copied() -> None:
    assert mig.target_properties(
        {
            "commit.retry.num-retries": "0",
            "write.data.path": "s3://x/data",
            "write.metadata.path": "s3://x/metadata",
            "write.object-storage.enabled": "true",
            "write.parquet.compression-codec": "zstd",
        }
    ) == {"commit.retry.num-retries": "0", "write.parquet.compression-codec": "zstd"}


# --- plan ---------------------------------------------------------------------


def test_plan_counts_the_current_snapshot(source: SqlCatalog, target: Any) -> None:
    table = _make_source(source, n=20)
    table.overwrite(_rows(7, start=100))  # the 20 older rows are no longer live

    plans = mig.plan_tables(source, target, [IDENT])

    assert len(plans) == 1
    assert plans[0].identifier == IDENT
    assert plans[0].rows == 7
    assert plans[0].data_files >= 1
    assert plans[0].data_bytes > 0
    assert "ts_day" in plans[0].partition
    assert plans[0].in_target is False


def test_list_tables_covers_the_migrated_namespaces(source: SqlCatalog) -> None:
    _make_source(source)
    source.create_namespace_if_not_exists("silver")
    source.create_table("silver.other", schema=SCHEMA)
    source.create_namespace_if_not_exists("scratch")
    source.create_table("scratch.ignored", schema=SCHEMA)

    assert mig.list_tables(source) == ["bronze.sample", "silver.other"]


# --- copy and verify ------------------------------------------------------------


def test_a_copy_keeps_rows_schema_partitioning_and_order(
    source: SqlCatalog, target: Any
) -> None:
    _make_source(source, n=20)

    result = mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    assert result.status == "copied"
    copied = target.load_table(IDENT)
    assert copied.scan().to_arrow().num_rows == 20
    assert "write.data.path" not in copied.properties
    assert copied.properties["commit.retry.num-retries"] == "0"
    check = _check(source, target)
    assert check.ok, check.problems


def test_the_copy_is_one_commit_even_in_small_batches(
    source: SqlCatalog, target: Any
) -> None:
    _make_source(source, n=20)

    mig.copy_table(source, target, IDENT, checksum=_arrow_checksum, batch_bytes=1)

    copied = target.load_table(IDENT)
    assert copied.scan().to_arrow().num_rows == 20
    # The table's first metadata (create) plus one commit, however many appends.
    assert len(copied.metadata.metadata_log) == 1


def test_the_source_is_read_a_few_files_at_a_time(
    source: SqlCatalog, target: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reading every file at once held a whole 7 GB table in memory."""
    # Arrange
    table = _make_source(source)
    files = len(list(table.scan().plan_files()))
    assert files > 2
    groups: list[int] = []
    read = mig.ArrowScan.to_record_batches

    def record(self: Any, tasks: Any) -> Any:
        tasks = list(tasks)
        groups.append(len(tasks))
        return read(self, tasks)

    monkeypatch.setattr(mig, "FILES_PER_READ", 2)
    monkeypatch.setattr(mig.ArrowScan, "to_record_batches", record)

    # Act
    result = mig.copy_table(source, target, IDENT, checksum=lambda _: (0, 0))

    # Assert
    assert result.status == "copied"
    assert max(groups) == 2
    assert sum(groups) == files
    monkeypatch.undo()
    assert _check(source, target).ok


def test_an_evolved_schema_copies_old_rows_as_null(
    source: SqlCatalog, target: Any
) -> None:
    table = _make_source(source, n=5)
    with table.update_schema() as update:
        update.add_column("note", StringType())
    table = source.load_table(IDENT)
    later = _rows(3, start=50).append_column("note", pa.array(["x", "y", "z"]))
    table.append(later)

    mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    notes = target.load_table(IDENT).scan().to_arrow().column("note").to_pylist()
    assert sorted(n for n in notes if n is not None) == ["x", "y", "z"]
    assert notes.count(None) == 5
    assert _check(source, target).ok


def test_a_failure_mid_copy_leaves_no_rows(
    source: SqlCatalog, target: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _make_source(source, n=20)
    real_chunks = mig._chunks

    def failing(reader: Any, batch_bytes: int) -> Any:
        for count, chunk in enumerate(real_chunks(reader, batch_bytes)):
            if count == 2:
                raise OSError("network dropped")
            yield chunk

    monkeypatch.setattr(mig, "_chunks", failing)

    result = mig.copy_table(
        source, target, IDENT, checksum=_arrow_checksum, batch_bytes=1
    )

    assert result.status == "failed"
    assert "network dropped" in result.detail
    assert target.load_table(IDENT).scan().to_arrow().num_rows == 0


def test_a_source_that_moves_during_the_copy_fails_the_table(
    source: SqlCatalog, target: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _make_source(source, n=20)
    real_chunks = mig._chunks

    def writer_sneaks_in(reader: Any, batch_bytes: int) -> Any:
        yield from real_chunks(reader, batch_bytes)
        source.load_table(IDENT).append(_rows(1, start=999))

    monkeypatch.setattr(mig, "_chunks", writer_sneaks_in)

    result = mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    assert result.status == "failed"
    assert "changed during the copy" in result.detail
    assert target.load_table(IDENT).scan().to_arrow().num_rows == 0


def test_a_source_that_moves_just_before_the_commit_fails_and_is_purged(
    source: SqlCatalog, target: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The check before the commit passes; a writer lands right after it.
    _make_source(source, n=20)
    real_moved = mig._source_moved
    calls: list[int] = []

    def moves_after_the_first_check(
        catalog: Catalog, identifier: str, pinned: str
    ) -> bool:
        if not calls:
            calls.append(1)
            unchanged = real_moved(catalog, identifier, pinned)
            source.load_table(IDENT).append(_rows(1, start=999))
            return unchanged
        return real_moved(catalog, identifier, pinned)

    monkeypatch.setattr(mig, "_source_moved", moves_after_the_first_check)

    result = mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    assert result.status == "failed"
    assert "changed during the copy" in result.detail
    assert not target.table_exists(IDENT)


def test_a_verified_table_is_skipped(source: SqlCatalog, target: Any) -> None:
    _make_source(source)
    mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)
    before = target.load_table(IDENT).metadata_location

    result = mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    assert result.status == "skipped"
    assert target.load_table(IDENT).metadata_location == before


def test_an_unverified_target_is_purged_and_copied_again(
    source: SqlCatalog, target: Any
) -> None:
    _make_source(source, n=20)
    mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)
    target.load_table(IDENT).append(_rows(1, start=500))  # now it differs
    assert not _check(source, target).ok

    result = mig.copy_table(source, target, IDENT, checksum=_arrow_checksum)

    assert result.status == "copied"
    assert _check(source, target).ok


def test_verify_names_each_difference(source: SqlCatalog, target: Any) -> None:
    _make_source(source, n=20)
    target.create_table(IDENT, schema=SCHEMA)  # no partitioning, no order, no rows

    check = _check(source, target)

    assert not check.ok
    assert check.rows_source == 20
    assert check.rows_target == 0
    joined = " ".join(check.problems)
    assert "row count" in joined
    assert "partition" in joined
    assert "sort order" in joined
    assert "checksum" in joined


def test_verify_reports_a_missing_target_table(source: SqlCatalog, target: Any) -> None:
    _make_source(source)

    check = _check(source, target)

    assert not check.ok
    assert check.problems == ["missing in the target"]


def test_the_checksum_sees_a_changed_value_with_the_same_row_count() -> None:
    conn = create_duckdb_connection(configure_s3=False)
    try:
        conn.register("a", pa.table({"x": [1, 2, 3], "y": ["p", "q", "r"]}))
        conn.register("b", pa.table({"x": [3, 1, 2], "y": ["r", "p", "q"]}))
        conn.register("c", pa.table({"x": [1, 2, 3], "y": ["p", "q", "s"]}))
        a, b, c = (mig.content_checksum(conn, name) for name in "abc")
    finally:
        conn.close()
    assert a == b  # row order does not matter
    assert a[0] == c[0]
    assert a != c


def test_the_report_is_written_as_json(tmp_path: Path) -> None:
    path = tmp_path / "out" / "report.json"
    check = mig.TableCheck(IDENT, 1, 1, [])

    mig.write_report(path, "verify", [check])

    text = path.read_text(encoding="utf-8")
    assert '"action": "verify"' in text
    assert '"ok": true' in text
