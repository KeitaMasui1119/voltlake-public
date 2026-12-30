"""area_supply_demand, source -> raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced; it serves month files with invented numbers
in the source's layout, and answers 404 for the rest. Everything after the
download is the real code, against moto and a catalog in tmp_path
(tests/e2e/conftest.py). Nothing here reaches R2 or a power company.

Chubu stands for the eight companies: it is the one whose older months have to
be taken out of a ZIP.
"""

from __future__ import annotations

import io
import zipfile
from datetime import UTC, date, datetime
from typing import Any

import polars as pl
import pytest
import requests
from pyiceberg.catalog import Catalog

from common.iceberg.catalog import provision_table
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from orchestration import pl_area_supply_demand as pipeline
from orchestration.pipeline_result import PipelineStepResult
from pipeline.area_supply_demand.area_supply_demand_common import (
    AREAS,
    VALUE_COLUMNS,
)
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import (
    AreaSupplyDemandScraper,
)

CONFIG = AREAS["chubu"]
BRONZE_TABLE = f"bronze.{CONFIG.dataset_name}"
SILVER_TABLE = f"silver.{CONFIG.dataset_name}"
LAST_MONTH, THIS_MONTH = "202611", "202612"
SLOTS = 48
# 08:00 JST on 2026-12-03
NOW = datetime(2026, 12, 2, 23, 0, tzinfo=UTC)


def _month_csv(*days: date, corrected: dict[tuple[date, int], int] | None = None):
    """Whole days as the company writes them; every value in MW is invented.

    Slot N has a demand of 10,000 + N unless ``corrected`` gives another one.
    """
    corrected = corrected or {}
    lines = ["単位[MW平均],,,", ",".join(["DATE", "TIME", *VALUE_COLUMNS])]
    for day in days:
        for slot in range(SLOTS):
            demand = corrected.get((day, slot), 10_000 + slot)
            values = [demand, *([1] * (len(VALUE_COLUMNS) - 2)), demand]
            time = f"{slot // 2}:{slot % 2 * 30:02d}"
            lines.append(
                f"{day.year}/{day.month}/{day.day},{time},"
                + ",".join(str(value) for value in values)
            )
    return ("\r\n".join(lines) + "\r\n").encode("cp932")


def _zip_of(ym: str, body: bytes) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        archive.writestr(CONFIG.file_name(ym), body)
    return out.getvalue()


class _Site:
    """This month at its own URL, last month only inside the year's ZIP."""

    def __init__(self, *, last_month: bytes, this_month: bytes) -> None:
        self._by_url = {
            CONFIG.zip_url(LAST_MONTH): _zip_of(LAST_MONTH, last_month),
            CONFIG.url(THIS_MONTH): this_month,
        }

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
def area_catalog(provisioned_catalog: Catalog) -> Catalog:
    provision_table(
        provisioned_catalog,
        BRONZE_TABLE,
        str(
            ICEBERG_SCHEMA_ROOT
            / "bronze"
            / "area_supply_demand"
            / f"{CONFIG.dataset_name}.csv"
        ),
    )
    return provisioned_catalog


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch, bucket_name: str, catalog_name: str):
    monkeypatch.setattr(pipeline, "get_now_utc", lambda: NOW)

    def _run(site: _Site) -> dict[str, list[PipelineStepResult]]:
        monkeypatch.setattr(
            pipeline,
            "AreaSupplyDemandScraper",
            lambda: AreaSupplyDemandScraper(session=site),
        )
        steps = pipeline.run_area_supply_demand_orchestrated_pipeline(
            area=CONFIG.area,
            months=[LAST_MONTH, THIS_MONTH],
            bucket_name=bucket_name,
            catalog_name=catalog_name,
        )
        by_name: dict[str, list[PipelineStepResult]] = {}
        for step in steps:
            by_name.setdefault(step.name, []).append(step)
        return by_name

    return _run


def _rows(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _silver(catalog: Catalog) -> pl.DataFrame:
    """Silver's own columns, without the ones every run stamps anew."""
    return (
        _rows(catalog, SILVER_TABLE)
        .select(
            "target_date", "slot_of_day", "delivery_datetime", *VALUE_COLUMNS.values()
        )
        .sort("target_date", "slot_of_day")
    )


def _statuses(steps: dict[str, list[PipelineStepResult]], name: str) -> list[str]:
    return [step.status for step in steps[name]]


def test_a_zipped_month_and_this_month_reach_silver(run, area_catalog: Catalog) -> None:
    last_day, first_day = date(2026, 11, 30), date(2026, 12, 1)
    site = _Site(last_month=_month_csv(last_day), this_month=_month_csv(first_day))

    steps = run(site)

    assert _statuses(steps, "source_to_raw") == ["success", "success"]
    assert _statuses(steps, "raw_to_bronze") == ["success"]
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    silver = _silver(area_catalog)
    assert silver.height == 2 * SLOTS
    # slot 1 of 12-01 starts at 00:30 JST, which is 15:30 UTC the day before
    row = silver.row(SLOTS + 1, named=True)
    assert row["target_date"] == first_day
    assert row["delivery_datetime"] == datetime(2026, 11, 30, 15, 30, tzinfo=UTC)
    assert (row["demand_mw"], row["solar_mw"], row["total_mw"]) == (10_001, 1, 10_001)

    again = run(site)

    assert _statuses(again, "source_to_raw") == ["skipped", "skipped"]
    assert _statuses(again, "raw_to_bronze") == ["skipped"]
    assert _rows(area_catalog, BRONZE_TABLE).height == 2 * SLOTS
    assert _silver(area_catalog).equals(silver)


def test_a_corrected_month_adds_only_its_changed_rows_and_silver_takes_them(
    run, area_catalog: Catalog
) -> None:
    last_day, first_day, second_day = (
        date(2026, 11, 30),
        date(2026, 12, 1),
        date(2026, 12, 2),
    )
    run(_Site(last_month=_month_csv(last_day), this_month=_month_csv(first_day)))

    steps = run(
        _Site(
            last_month=_month_csv(last_day, corrected={(last_day, 3): 9_000}),
            this_month=_month_csv(first_day, second_day),
        )
    )

    assert steps["raw_to_bronze"][0].actual_row_count == 1 + SLOTS
    # bronze keeps both versions of the corrected slot, silver the newer one
    assert _rows(area_catalog, BRONZE_TABLE).height == 3 * SLOTS + 1
    silver = _silver(area_catalog)
    assert silver.height == 3 * SLOTS
    assert silver.row(3, named=True)["demand_mw"] == 9_000
    assert silver.row(4, named=True)["demand_mw"] == 10_004
