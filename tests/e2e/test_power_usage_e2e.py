"""power_usage (でんき予報), source -> raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced; it serves daily reports with invented numbers
in the publisher's layout, from the same URLs and ZIPs as the site. Everything
after the download is the real code, against moto and a catalog in tmp_path
(tests/e2e/conftest.py). Nothing here reaches R2 or a power company.

Hokkaido stands for the companies: its daily URL keeps about one day, so a
seven-day run also reads the quarter's ZIP, and one across New Year reads two.
"""

from __future__ import annotations

import io
import zipfile
from datetime import UTC, date, datetime, timedelta
from typing import Any

import polars as pl
import pytest
import requests
from pyiceberg.catalog import Catalog

from common.iceberg.catalog import provision_table
from orchestration import pl_power_usage as pipeline
from orchestration.pipeline_result import PipelineStepResult
from pipeline.power_usage import source_to_raw_power_usage
from pipeline.power_usage.power_usage_common import AREAS, TABLE_NAMES
from pipeline.power_usage.source_to_raw_power_usage import PowerUsageScraper

AREA = AREAS["hokkaido"]
DEC_30, DEC_31, JAN_1, JAN_2 = (
    date(2026, 12, 30) + timedelta(days=offset) for offset in range(4)
)
# Written out rather than taken from the code under test, which picks the ZIP.
SITE = "https://denkiyoho.hepco.co.jp/area/data"
ZIP_OF_DAY = {
    DEC_30: f"{SITE}/zip/202610-12_hokkaido_denkiyohou.zip",
    DEC_31: f"{SITE}/zip/202610-12_hokkaido_denkiyohou.zip",
    JAN_1: f"{SITE}/zip/202701-03_hokkaido_denkiyohou.zip",
}
SUPPLY_HEADER = "供給力(万kW),時間帯,更新日,更新時刻,予備率(%),使用率(%)"
DEMAND_HEADER = "予想最大電力(万kW),時間帯,更新日,更新時刻"


def _demand(day: date, slot: int) -> int:
    """An invented demand (10,000 kW) that names its own day and slot."""
    return day.day * 1000 + slot


def _peak_blocks(peak: int) -> list[str]:
    """The four summary blocks the report has for a day, and again for the next."""
    supply = f"{peak + 50},17:00～18:00,1月1日,08:00,10,90"
    demand = f"{peak},17:00～18:00,1月1日,08:00"
    return [
        f"{SUPPLY_HEADER}\n{supply}",
        f"{DEMAND_HEADER}\n{demand}",
        f"{SUPPLY_HEADER}\n{supply}",
        f"{DEMAND_HEADER}\n{demand}",
    ]


def _report(day: date, *, revised_by: int = 0) -> bytes:
    """One day's report. ``revised_by`` shifts the demand and the update time."""
    hourly = [
        f"{day:%Y/%m/%d},{hour}:00,{_demand(day, hour) + revised_by},1,90.5,2"
        for hour in range(24)
    ]
    interval5 = [
        f"{day:%Y/%m/%d},{slot // 12}:{slot % 12 * 5:02d},{_demand(day, slot)},3"
        for slot in range(288)
    ]
    blocks = [
        *_peak_blocks(500),
        "\n".join(["DATE,TIME,実績,予測値,使用率,供給力", *hourly]),
        "最大使用率(%),時間帯\n95,17:00～18:00",
        *_peak_blocks(600),
        "\n".join(["DATE,TIME,実績(5分間隔値),太陽光発電実績(5分間値)", *interval5]),
    ]
    updated = f"{day + timedelta(days=1):%Y/%m/%d} 0:{10 + revised_by:02d} UPDATE\n"
    return (updated + "\n\n".join(blocks) + "\n").replace("\n", "\r\n").encode("cp932")


def _file_name(day: date) -> str:
    return f"juyo_01_{day:%Y%m%d}.csv"


class _Site:
    """The company's site: a daily CSV for some days, a quarterly ZIP for others."""

    def __init__(self, *, daily: dict[date, bytes], zipped: dict[date, bytes]) -> None:
        self._by_url = {
            f"{SITE}/{_file_name(day)}": body for day, body in daily.items()
        }
        members: dict[str, dict[str, bytes]] = {}
        for day, body in zipped.items():
            members.setdefault(ZIP_OF_DAY[day], {})[_file_name(day)] = body
        for zip_url, files in members.items():
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, "w") as archive:
                for name, body in files.items():
                    archive.writestr(name, body)
            self._by_url[zip_url] = buffer.getvalue()

    def request(self, *, method: str, url: str, **_: Any) -> requests.Response:
        response = requests.Response()
        response.url = url
        body = self._by_url.get(url)
        response.status_code = 404 if body is None else 200
        response._content = b"<html>not found</html>" if body is None else body
        return response

    def close(self) -> None:
        pass


@pytest.fixture
def pu_catalog(provisioned_catalog: Catalog) -> Catalog:
    for name in TABLE_NAMES:
        provision_table(
            provisioned_catalog,
            AREA.table_identifier("bronze", name),
            AREA.schema_path("bronze", name),
        )
    return provisioned_catalog


@pytest.fixture
def run(
    monkeypatch: pytest.MonkeyPatch,
    advance_clock_of,
    bucket_name: str,
    catalog_name: str,
):
    advance_clock_of(source_to_raw_power_usage)

    def _run(
        site: _Site, from_date: date, to_date: date
    ) -> dict[str, list[PipelineStepResult]]:
        monkeypatch.setattr(
            pipeline,
            "PowerUsageScraper",
            lambda area: PowerUsageScraper(area, session=site),  # type: ignore[arg-type]
        )
        steps = pipeline.run_power_usage_orchestrated_pipeline(
            area=AREA.area,
            bucket_name=bucket_name,
            from_date=from_date,
            to_date=to_date,
            catalog_name=catalog_name,
            allow_duplicate_source=False,
            silver_from_date=None,
            silver_to_date=None,
        )
        by_name: dict[str, list[PipelineStepResult]] = {}
        for step in steps:
            by_name.setdefault(step.name, []).append(step)
        return by_name

    return _run


def _rows(catalog: Catalog, layer: str, name: str) -> pl.DataFrame:
    table = catalog.load_table(AREA.table_identifier(layer, name))
    frame = pl.from_arrow(table.scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame.sort("target_date")


def _demand_by_day(catalog: Catalog, hour: int) -> dict[date, int]:
    hourly = _rows(catalog, "silver", "hourly").filter(pl.col("hour_of_day") == hour)
    return dict(hourly.select("target_date", "actual_demand").iter_rows())


def _statuses(steps: dict[str, list[PipelineStepResult]], name: str) -> list[str]:
    return [step.status for step in steps[name]]


def test_a_range_across_new_year_reads_the_zip_of_each_quarter(
    run, pu_catalog: Catalog
) -> None:
    """The run of 3 January: only yesterday is still at its daily URL."""
    site = _Site(
        daily={JAN_2: _report(JAN_2)},
        zipped={day: _report(day) for day in (DEC_30, DEC_31, JAN_1)},
    )

    steps = run(site, DEC_30, JAN_2)

    assert _statuses(steps, "source_to_raw") == ["success"] * 4
    assert _statuses(steps, "raw_to_bronze") == ["success"]
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    days = [DEC_30, DEC_31, JAN_1, JAN_2]
    assert _demand_by_day(pu_catalog, 9) == {day: _demand(day, 9) for day in days}
    hourly = _rows(pu_catalog, "silver", "hourly")
    interval5 = _rows(pu_catalog, "silver", "interval5")
    assert (hourly.height, interval5.height) == (4 * 24, 4 * 288)
    assert _rows(pu_catalog, "silver", "daily_summary")["target_date"].to_list() == days
    # 00:05 JST on New Year's Day is still 31 December in UTC
    slot = interval5.filter(
        (pl.col("target_date") == JAN_1) & (pl.col("slot_index") == 1)
    ).row(0, named=True)
    assert slot["delivery_datetime"] == datetime(2026, 12, 31, 15, 5, tzinfo=UTC)
    assert slot["actual_demand"] == _demand(JAN_1, 1)


def test_a_missing_zip_stops_the_run_and_the_next_one_loads_every_day(
    run, pu_catalog: Catalog
) -> None:
    """The new quarter's ZIP may come late: December must not be lost by that."""
    december = {day: _report(day) for day in (DEC_30, DEC_31)}

    with pytest.raises(requests.HTTPError, match="202701-03"):
        run(_Site(daily={JAN_2: _report(JAN_2)}, zipped=december), DEC_30, JAN_2)

    assert _rows(pu_catalog, "bronze", "hourly").is_empty()

    complete = _Site(
        daily={JAN_2: _report(JAN_2)}, zipped={**december, JAN_1: _report(JAN_1)}
    )
    steps = run(complete, DEC_30, JAN_2)

    # December's files were saved by the failed run and are only loaded now
    assert _statuses(steps, "source_to_raw") == [
        "skipped",
        "skipped",
        "success",
        "success",
    ]
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    assert list(_demand_by_day(pu_catalog, 0)) == [DEC_30, DEC_31, JAN_1, JAN_2]


def test_a_revised_report_replaces_the_day_and_an_unchanged_one_adds_nothing(
    run, pu_catalog: Catalog
) -> None:
    first = {day: _report(day) for day in (DEC_30, DEC_31)}
    run(_Site(daily=first, zipped={}), DEC_30, DEC_31)

    unchanged = run(_Site(daily=first, zipped={}), DEC_30, DEC_31)

    assert _statuses(unchanged, "source_to_raw") == ["skipped", "skipped"]
    assert _rows(pu_catalog, "bronze", "hourly").height == 2

    revised = {**first, DEC_31: _report(DEC_31, revised_by=7)}
    steps = run(_Site(daily=revised, zipped={}), DEC_30, DEC_31)

    assert _statuses(steps, "source_to_raw") == ["skipped", "success"]
    assert _rows(pu_catalog, "bronze", "hourly").height == 3
    assert _rows(pu_catalog, "silver", "hourly").height == 2 * 24
    assert _demand_by_day(pu_catalog, 9) == {
        DEC_30: _demand(DEC_30, 9),
        DEC_31: _demand(DEC_31, 9) + 7,
    }
