"""power_usage raw-to-bronze for a range of days, against real Iceberg tables.

One run must add one snapshot per table however many days it covers, and a run
that died between the tables must be completed by the next one
(docs/design/power-usage-bronze-range-commit.md). Storage is an in-memory fake;
the catalog is a local SQLite one, because snapshots, file pruning and manifest
merging are PyIceberg's behavior, not ours to imitate.
"""

from __future__ import annotations

import io
from collections.abc import Iterable
from datetime import date, timedelta
from pathlib import Path
from typing import Any, cast

import polars as pl
import pytest
from _storage_doubles import SingleWriterConditionalPut
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import Table

from common.iceberg.catalog import provision_table
from common.iceberg.maintenance import _referenced_files
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    INGESTION_LOG_SCHEMA,
    NoSnapshotFoundError,
)
from common.storage_client import ObjectStorageClient
from pipeline.power_usage import raw_to_bronze_power_usage as bronze
from pipeline.power_usage.power_usage_common import AREAS, TABLE_NAMES

AREA = AREAS["hokuriku"]
BUCKET = "bucket"
FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "power_usage_hokuriku"
    / "juyo_05_20200401.csv"
).read_bytes()
DAY1, DAY2, DAY3 = (date(2026, 12, day) for day in (1, 2, 3))


def _key(day: date, revision: int = 1) -> str:
    return (
        f"{AREA.object_prefix}/target_date={day}/ingested_at=r{revision}/"
        f"{AREA.file_name(day)}"
    )


class _Storage(SingleWriterConditionalPut):
    """Raw snapshots plus the ingestion log, in memory."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.log_writes = 0

    def get_object(self, bucket_name: str, object_name: str) -> bytes:
        return self.objects[object_name]

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def upload_bytes(
        self, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body
        self.log_writes += object_name == DEFAULT_INGESTION_LOG_KEY

    def log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))

    def add_raw(self, day: date, *, revision: int = 1, body: bytes = FIXTURE) -> str:
        """Save one snapshot and log it as the day's latest, still pending."""
        key = _key(day, revision)
        row = {
            **dict.fromkeys(INGESTION_LOG_SCHEMA),
            "dataset": AREA.dataset_name,
            "snapshot_date": day.isoformat(),
            "ingested_at": f"2026-12-20T00:00:0{revision}+00:00",
            "file_path": key,
            "is_latest": True,
            "bronze_status": "pending",
        }
        frame = pl.DataFrame([row], schema=INGESTION_LOG_SCHEMA)
        if DEFAULT_INGESTION_LOG_KEY in self.objects:
            older = self.log().with_columns(
                is_latest=pl.col("is_latest")
                & (pl.col("snapshot_date") != day.isoformat())
            )
            frame = pl.concat([older, frame])
        buffer = io.BytesIO()
        frame.write_parquet(buffer)
        self.objects.update({key: body, DEFAULT_INGESTION_LOG_KEY: buffer.getvalue()})
        return key

    def statuses(self) -> dict[str, str]:
        return dict(self.log().select("file_path", "bronze_status").iter_rows())


@pytest.fixture
def catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SqlCatalog:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    local = SqlCatalog(
        "test",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": f"file://{warehouse}",
        },
    )
    for name in TABLE_NAMES:
        provision_table(
            local,
            AREA.table_identifier("bronze", name),
            AREA.schema_path("bronze", name),
        )
    monkeypatch.setattr(bronze, "get_catalog", lambda _name: local)
    return local


@pytest.fixture
def storage() -> _Storage:
    return _Storage()


def _table(catalog: SqlCatalog, name: str) -> Table:
    return catalog.load_table(AREA.table_identifier("bronze", name))


def _dates(catalog: SqlCatalog, name: str) -> list[str]:
    rows = _table(catalog, name).scan(selected_fields=("target_date",)).to_arrow()
    return sorted(rows["target_date"].to_pylist())


def _snapshot_counts(catalog: SqlCatalog) -> dict[str, int]:
    return {name: len(_table(catalog, name).snapshots()) for name in TABLE_NAMES}


def _run(storage: _Storage, first: date, last: date, **overrides: Any) -> Any:
    kwargs: dict[str, Any] = {
        "client": cast(ObjectStorageClient, storage),
        "bucket_name": BUCKET,
        "catalog_name": "test",
        "from_date": first,
        "to_date": last,
        "area": AREA.area,
        "execution_id": "run-1",
        **overrides,
    }
    return bronze.run_raw_to_bronze_power_usage_range(**kwargs)


def _run_one_day(storage: _Storage, day: date, **overrides: Any) -> dict[str, int]:
    kwargs: dict[str, Any] = {
        "client": cast(ObjectStorageClient, storage),
        "bucket_name": BUCKET,
        "object_key": None,
        "source_file_name": None,
        "catalog_name": "test",
        "target_date": day,
        "use_ingestion_log": True,
        "require_unprocessed": False,
        "area": AREA.area,
        **overrides,
    }
    return bronze.run_raw_to_bronze_power_usage(**kwargs)


def _add_days(storage: _Storage, days: Iterable[date]) -> list[str]:
    return [storage.add_raw(day) for day in days]


def test_a_range_adds_one_snapshot_per_table(catalog, storage) -> None:
    keys = _add_days(storage, (DAY1, DAY2, DAY3))

    result = _run(storage, DAY1, DAY3)

    assert result.row_counts == dict.fromkeys(TABLE_NAMES, 3)
    assert result.target_dates == [DAY1, DAY2, DAY3]
    assert _snapshot_counts(catalog) == dict.fromkeys(TABLE_NAMES, 1)
    for name in TABLE_NAMES:
        assert _dates(catalog, name) == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert storage.statuses() == dict.fromkeys(keys, "processed")
    assert storage.log_writes == 1


def test_every_row_keeps_its_own_source_and_the_audit_fields(catalog, storage) -> None:
    keys = _add_days(storage, (DAY1, DAY2))

    _run(storage, DAY1, DAY2)

    for name in TABLE_NAMES:
        rows = _table(catalog, name).scan().to_arrow().sort_by("target_date")
        assert rows["source_data"].to_pylist() == keys
        assert set(rows["execution_id"].to_pylist()) == {"run-1"}
        assert set(rows["status"].to_pylist()) == {"new"}
        assert rows["ingestion_time"].null_count == 0
        assert rows["ingestion_date"].null_count == 0


def test_running_the_same_range_again_changes_nothing(catalog, storage) -> None:
    _add_days(storage, (DAY1, DAY2))
    _run(storage, DAY1, DAY2)

    with pytest.raises(NoSnapshotFoundError):
        _run(storage, DAY1, DAY2)
    again = _run(storage, DAY1, DAY2, require_unprocessed=False)

    assert again.row_counts == dict.fromkeys(TABLE_NAMES, 0)
    assert _snapshot_counts(catalog) == dict.fromkeys(TABLE_NAMES, 1)


def test_only_days_in_the_range_with_a_pending_snapshot_are_taken(
    catalog, storage
) -> None:
    _add_days(storage, (DAY1, DAY3, DAY3 + timedelta(days=1)))

    result = _run(storage, DAY1, DAY3)

    assert result.target_dates == [DAY1, DAY3]
    assert _dates(catalog, "hourly") == ["2026-12-01", "2026-12-03"]
    assert storage.statuses()[_key(DAY3 + timedelta(days=1))] == "pending"


def test_a_rerun_fills_the_tables_a_dead_run_did_not_reach(
    catalog, storage, monkeypatch
) -> None:
    """The run dies after daily_summary: the rerun adds the other two, once."""
    _add_days(storage, (DAY1, DAY2))
    original = bronze._append_missing

    def dies_at_hourly(catalog: Any, table_id: str, *args: Any, **kwargs: Any) -> int:
        if table_id.endswith("_hourly"):
            raise OSError("connection timed out")
        return original(catalog, table_id, *args, **kwargs)

    monkeypatch.setattr(bronze, "_append_missing", dies_at_hourly)
    with pytest.raises(OSError, match="timed out"):
        _run(storage, DAY1, DAY2)
    assert set(storage.statuses().values()) == {"pending"}
    monkeypatch.setattr(bronze, "_append_missing", original)

    result = _run(storage, DAY1, DAY2)

    assert result.row_counts == {"daily_summary": 0, "hourly": 2, "interval5": 2}
    for name in TABLE_NAMES:
        assert _dates(catalog, name) == ["2026-12-01", "2026-12-02"]


def test_one_day_repairs_a_table_even_when_the_log_says_processed(
    catalog, storage
) -> None:
    """How the Hokkaido days missing since 2026-12 are put back: the log and
    daily_summary both say the day is done, but interval5 does not hold it."""
    _add_days(storage, (DAY1, DAY2))
    _run(storage, DAY1, DAY2)
    _table(catalog, "interval5").delete("target_date == '2026-12-02'")
    assert set(storage.statuses().values()) == {"processed"}

    counts = _run_one_day(storage, DAY2)

    assert counts == {"daily_summary": 0, "hourly": 0, "interval5": 1}
    assert _dates(catalog, "interval5") == ["2026-12-01", "2026-12-02"]
    assert _dates(catalog, "daily_summary") == ["2026-12-01", "2026-12-02"]


def test_a_day_that_does_not_parse_stops_the_range_before_any_write(
    catalog, storage
) -> None:
    storage.add_raw(DAY1)
    broken = storage.add_raw(DAY2, body=b"2026/12/03 00:10 UPDATE\n\nnot a report\n")

    with pytest.raises(ValueError, match=broken):
        _run(storage, DAY1, DAY2)

    assert _snapshot_counts(catalog) == dict.fromkeys(TABLE_NAMES, 0)
    assert set(storage.statuses().values()) == {"pending"}


def test_a_new_revision_of_a_day_is_appended(catalog, storage) -> None:
    storage.add_raw(DAY1)
    _run(storage, DAY1, DAY1)
    storage.add_raw(DAY1, revision=2)

    result = _run(storage, DAY1, DAY1)

    assert result.row_counts == dict.fromkeys(TABLE_NAMES, 1)
    assert _dates(catalog, "hourly") == ["2026-12-01", "2026-12-01"]


def test_allowing_duplicates_appends_without_checking(catalog, storage) -> None:
    storage.add_raw(DAY1)
    _run(storage, DAY1, DAY1)

    result = _run(storage, DAY1, DAY1, skip_if_exists=False, require_unprocessed=False)

    assert result.row_counts == dict.fromkeys(TABLE_NAMES, 1)
    assert _dates(catalog, "hourly") == ["2026-12-01", "2026-12-01"]


def test_the_check_opens_only_the_files_of_the_days_asked_for(
    catalog, storage, monkeypatch
) -> None:
    """source_data alone prunes nothing: Iceberg keeps 16 characters of a string
    bound, and every key starts with the same 16 (raw/power_usage/)."""
    for day in (DAY1, DAY2, DAY3):
        storage.add_raw(day)
        _run(storage, day, day)
    opened: list[int] = []
    original = Table.scan

    def recording(self: Table, *args: Any, **kwargs: Any) -> Any:
        scan = original(self, *args, **kwargs)
        opened.append(len(list(scan.plan_files())))
        return scan

    monkeypatch.setattr(Table, "scan", recording)

    _run_one_day(storage, DAY2)

    assert opened == [1, 1, 1]


def test_manifests_are_merged_without_losing_a_row_or_a_reference(
    catalog, storage
) -> None:
    # PyIceberg merges from 100 manifests on; 3 keeps the test short.
    for name in TABLE_NAMES:
        with _table(catalog, name).transaction() as txn:
            txn.set_properties({"commit.manifest.min-count-to-merge": "3"})
    days = [DAY1 + timedelta(days=offset) for offset in range(5)]
    for day in days:
        storage.add_raw(day)
        _run(storage, day, day)

    for name in TABLE_NAMES:
        table = _table(catalog, name)
        snapshot = table.current_snapshot()
        assert snapshot is not None
        assert len(snapshot.manifests(table.io)) < len(days)
        assert _dates(catalog, name) == [day.isoformat() for day in days]
        assert len(_referenced_files(table, set())) == len(days)


def test_an_empty_ingestion_log_is_an_error_not_a_skip(catalog, storage) -> None:
    with pytest.raises(ValueError, match="not found or empty") as raised:
        _run(storage, DAY1, DAY2)

    assert not isinstance(raised.value, NoSnapshotFoundError)
