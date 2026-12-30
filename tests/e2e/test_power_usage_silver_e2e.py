"""power_usage bronze -> silver against a real catalog on an in-process S3.

The bronze tables are wide (up to 583 columns), so how they are read decides
the run time: these tests pin that only the files of the requested window are
read (docs/design/power-usage-silver-read.md).
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from datetime import date
from typing import Any

import polars as pl
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
)
from pyiceberg.table import Table

from common.iceberg.catalog import provision_table
from common.iceberg_window_write import column_bound
from common.polars_utils import add_metadata
from pipeline.power_usage import bronze_to_silver_power_usage
from pipeline.power_usage.bronze_to_silver_power_usage import (
    build_bronze_row_filter,
    run_bronze_to_silver_power_usage,
)
from pipeline.power_usage.power_usage_common import AREAS, TABLE_NAMES

AREA = AREAS["hokuriku"]
VALUE_COLUMNS = {
    "daily_summary": "today_peak_supply_capacity",
    "hourly": "hourly_00_00_actual_demand",
    "interval5": "interval5_00_00_actual_demand",
}
# (target_date, file_updated_at, value): one bronze file each.
REVISIONS = (
    ("2026-11-27", "2026/11/28 00:10 UPDATE", "100"),
    ("2026-11-28", "2026/11/29 00:10 UPDATE", "200"),
    ("2026-11-28", "2026/11/29 12:00 UPDATE", "201"),
    ("2026-11-29", "2026/11/30 00:10 UPDATE", "300"),
    ("2026-11-30", "2026/12/01 00:10 UPDATE", "400"),
)


def _append_bronze_row(
    table: Table,
    name: str,
    revision: tuple[str, str, str],
    *,
    source_data: str | None = None,
) -> None:
    target_date, file_updated_at, value = revision
    schema = table.schema().as_arrow()
    row: dict[str, Any] = {field: None for field in schema.names}
    row.update(
        target_date=target_date,
        file_updated_at=file_updated_at,
        source_data=source_data or f"{target_date}/{file_updated_at}",
        status="loaded",
    )
    row[VALUE_COLUMNS[name]] = value
    frame = pl.DataFrame({key: [item] for key, item in row.items()})
    stamped = add_metadata(
        frame.drop("ingestion_time", "ingestion_date", "execution_id"),
        execution_id="test",
    )
    table.append(stamped.select(schema.names).to_arrow().cast(schema))


@pytest.fixture
def bronze_catalog(provisioned_catalog: Catalog) -> Catalog:
    for name in TABLE_NAMES:
        identifier = AREA.table_identifier("bronze", name)
        provision_table(
            provisioned_catalog, identifier, AREA.schema_path("bronze", name)
        )
        table = provisioned_catalog.load_table(identifier)
        for revision in REVISIONS:
            _append_bronze_row(table, name, revision)
    return provisioned_catalog


@pytest.fixture
def bronze_scans(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[tuple[str, int]]]:
    """Record (table name, files planned) for every scan of a bronze table."""
    seen: list[tuple[str, int]] = []
    original = Table.scan

    def spy(self: Table, *args: Any, **kwargs: Any):
        scan = original(self, *args, **kwargs)
        identifier = ".".join(self.name())
        if "bronze." in identifier:
            seen.append((identifier.rsplit(".", 1)[-1], len(list(scan.plan_files()))))
        return scan

    monkeypatch.setattr(Table, "scan", spy)
    yield seen


def _silver(catalog: Catalog, name: str) -> pl.DataFrame:
    table = catalog.load_table(AREA.table_identifier("silver", name))
    frame = pl.from_arrow(table.scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def test_a_window_reads_only_its_bronze_files_and_writes_the_latest_revision(
    bronze_catalog: Catalog,
    bronze_scans: list[tuple[str, int]],
    catalog_name: str,
) -> None:
    run_bronze_to_silver_power_usage(
        area=AREA.area,
        catalog_name=catalog_name,
        from_date=date(2026, 11, 28),
        to_date=date(2026, 11, 29),
    )

    # Three of the five files hold the window; the other two are never planned.
    assert bronze_scans == [(f"{AREA.dataset_name}_{name}", 3) for name in TABLE_NAMES]
    daily = _silver(bronze_catalog, "daily_summary").sort("target_date")
    assert daily["target_date"].to_list() == [date(2026, 11, 28), date(2026, 11, 29)]
    assert daily["today_peak_supply_capacity"].to_list() == [201, 300]
    hourly = _silver(bronze_catalog, "hourly")
    assert hourly.height == 48
    assert hourly.filter(pl.col("hour_of_day") == 0)["actual_demand"].sum() == 501
    interval5 = _silver(bronze_catalog, "interval5")
    assert interval5.height == 576
    assert interval5.filter(pl.col("slot_index") == 0)["actual_demand"].sum() == 501


def test_no_window_rebuilds_every_day(
    bronze_catalog: Catalog,
    bronze_scans: list[tuple[str, int]],
    catalog_name: str,
) -> None:
    run_bronze_to_silver_power_usage(area=AREA.area, catalog_name=catalog_name)

    assert [files for _, files in bronze_scans] == [5, 5, 5]
    daily = _silver(bronze_catalog, "daily_summary").sort("target_date")
    assert daily["today_peak_supply_capacity"].to_list() == [100, 201, 300, 400]


def test_a_company_without_rejected_loads_keeps_every_day(
    provisioned_catalog: Catalog, catalog_name: str
) -> None:
    chubu = AREAS["chubu"]
    for name in TABLE_NAMES:
        identifier = chubu.table_identifier("bronze", name)
        provision_table(
            provisioned_catalog, identifier, chubu.schema_path("bronze", name)
        )
        _append_bronze_row(
            provisioned_catalog.load_table(identifier),
            name,
            REVISIONS[0],
            source_data="raw/power_usage/chubu/ingested_at=20260815T015951/a.csv",
        )

    result = run_bronze_to_silver_power_usage(
        area=chubu.area, catalog_name=catalog_name
    )

    assert {name: write.rows_written for name, write in result.writes.items()} == {
        "daily_summary": 1,
        "hourly": 24,
        "interval5": 288,
    }


def test_a_rejected_load_is_not_read_even_when_its_file_is_newer(
    bronze_catalog: Catalog, catalog_name: str
) -> None:
    # The bulk load of 2026-08-15 holds Okinawa's report under Hokuriku's name,
    # on some days with a later update time than Hokuriku's own file.
    for name in TABLE_NAMES:
        table = bronze_catalog.load_table(AREA.table_identifier("bronze", name))
        for day, updated in (
            ("2026-11-27", "2026/12/05 10:00 UPDATE"),
            ("2026-11-26", "2026/11/27 00:13 UPDATE"),
        ):
            _append_bronze_row(
                table,
                name,
                (day, updated, "999"),
                source_data=(
                    f"raw/power_usage/hokuriku/target_date={day}/"
                    "ingested_at=20260815T015951/juyo_05.csv"
                ),
            )

    run_bronze_to_silver_power_usage(area=AREA.area, catalog_name=catalog_name)

    daily = _silver(bronze_catalog, "daily_summary").sort("target_date")
    # 11-26 has no other file, so it has no row rather than Okinawa's.
    assert daily["target_date"].min() == date(2026, 11, 27)
    assert daily["today_peak_supply_capacity"].to_list() == [100, 201, 300, 400]
    for name in ("hourly", "interval5"):
        assert _silver(bronze_catalog, name)["actual_demand"].max() == 400


def test_an_earlier_silver_start_clears_what_a_rejected_load_left(
    bronze_catalog: Catalog, catalog_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange: silver still holds a day built before the load was rejected.
    for name in TABLE_NAMES:
        _append_bronze_row(
            bronze_catalog.load_table(AREA.table_identifier("bronze", name)),
            name,
            ("2026-11-26", "2026/11/27 00:13 UPDATE", "999"),
            source_data="raw/power_usage/hokuriku/ingested_at=20260815T015951/a.csv",
        )
    with monkeypatch.context() as before_the_rule:
        accepting = {**AREAS, AREA.area: replace(AREA, rejected_loads=())}
        before_the_rule.setattr(bronze_to_silver_power_usage, "AREAS", accepting)
        run_bronze_to_silver_power_usage(area=AREA.area, catalog_name=catalog_name)
    assert _silver(bronze_catalog, "hourly")["target_date"].min() == date(2026, 11, 26)

    # Act: the window starts before the first day with an accepted file.
    run_bronze_to_silver_power_usage(
        area=AREA.area,
        catalog_name=catalog_name,
        from_date=date(2026, 11, 20),
        to_date=date(2026, 11, 27),
    )

    # Assert: only the rejected day is gone.
    kept = [date(2026, 11, day) for day in (27, 28, 29, 30)]
    for name in TABLE_NAMES:
        days = _silver(bronze_catalog, name)["target_date"].unique().sort().to_list()
        assert days == kept


def _from(day: str) -> BooleanExpression:
    return column_bound("target_date", GreaterThanOrEqual, day)


def _to(day: str) -> BooleanExpression:
    return column_bound("target_date", LessThanOrEqual, day)


@pytest.mark.parametrize(
    ("from_date", "to_date", "expected"),
    [
        (None, None, AlwaysTrue()),
        (date(2026, 11, 28), None, _from("2026-11-28")),
        (None, date(2026, 11, 29), _to("2026-11-29")),
        (
            date(2026, 11, 28),
            date(2026, 11, 29),
            And(_from("2026-11-28"), _to("2026-11-29")),
        ),
    ],
)
def test_bronze_row_filter_mirrors_the_sql_window(
    from_date: date | None, to_date: date | None, expected: BooleanExpression
) -> None:
    assert build_bronze_row_filter(from_date, to_date) == expected
