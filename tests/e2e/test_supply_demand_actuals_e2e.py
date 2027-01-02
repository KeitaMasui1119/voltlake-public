"""supply_demand_actuals, source -> raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced; it serves year CSVs with invented numbers in
the source's layout, and answers 404 for a year that is not out. Everything
after the download is the real code, against moto and a catalog in tmp_path
(tests/e2e/conftest.py). Nothing here reaches R2 or a power company.

Shikoku stands for the three companies: it is the one with an extra column.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import polars as pl
import pytest
import requests
from pyiceberg.catalog import Catalog

from common.iceberg.catalog import provision_table
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from orchestration import pl_supply_demand_actuals as pipeline
from orchestration.pipeline_result import PipelineStepResult
from pipeline.supply_demand_actuals.source_to_raw_supply_demand_actuals import (
    SupplyDemandActualsScraper,
)
from pipeline.supply_demand_actuals.supply_demand_actuals_common import get_company

COMPANY = get_company("shikoku")
LAST_DAY_OF_2026 = date(2026, 12, 31)
NEW_YEARS_DAY = date(2027, 1, 1)


def _demand(day: date, hour: int) -> int:
    """An invented demand (10,000 kW) that names its own day and hour."""
    return day.day * 100 + hour


def _year_csv(first: date, last: date) -> bytes:
    """The rows of ``first..last`` as the company writes them."""
    lines = [
        f"{last:%Y/%m/%d} 23:55 UPDATE",
        "",
        "DATE,TIME,実績(万kW),供給力想定値(万kW)",
    ]
    for offset in range((last - first).days + 1):
        day = first + timedelta(days=offset)
        lines += [
            f"{day:%Y/%m/%d},{hour}:00,{_demand(day, hour)},{_demand(day, hour) + 50}"
            for hour in range(24)
        ]
    return ("\r\n".join(lines) + "\r\n").encode("cp932")


class _Site:
    """Serves the year files it is given and 404 for every other URL."""

    def __init__(self, files: dict[int, bytes]) -> None:
        self._by_url = {COMPANY.url(year): body for year, body in files.items()}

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
def sda_catalog(provisioned_catalog: Catalog) -> Catalog:
    provision_table(
        provisioned_catalog,
        COMPANY.bronze_table,
        str(
            ICEBERG_SCHEMA_ROOT
            / "bronze"
            / "supply_demand_actuals"
            / f"{COMPANY.dataset_name}.csv"
        ),
    )
    return provisioned_catalog


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch, bucket_name: str, catalog_name: str):
    """Run the orchestrator over a date range at 05:40 JST the day after it."""

    def _run(
        files: dict[int, bytes], from_date: date, to_date: date
    ) -> dict[str, list[PipelineStepResult]]:
        next_day = to_date + timedelta(days=1)
        # 05:40 JST is 20:40 UTC the day before
        now = datetime(
            next_day.year, next_day.month, next_day.day, 20, 40, tzinfo=UTC
        ) - timedelta(days=1)
        monkeypatch.setattr(pipeline, "get_now_utc", lambda: now)
        monkeypatch.setattr(
            pipeline,
            "SupplyDemandActualsScraper",
            lambda company: SupplyDemandActualsScraper(company, session=_Site(files)),
        )
        steps = pipeline.run_supply_demand_actuals_orchestrated_pipeline(
            company=COMPANY.key,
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


def _rows(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _silver(catalog: Catalog) -> pl.DataFrame:
    """Silver's own columns, without the ones every run stamps anew."""
    return (
        _rows(catalog, COMPANY.silver_table)
        .select(
            "target_date",
            "hour_of_day",
            "delivery_datetime",
            "actual_demand_10k_kw",
            "supply_capacity_forecast_10k_kw",
        )
        .sort("target_date", "hour_of_day")
    )


def _statuses(steps: dict[str, list[PipelineStepResult]], name: str) -> list[str]:
    return [step.status for step in steps[name]]


def test_a_grown_year_file_adds_only_the_new_day(run, sda_catalog: Catalog) -> None:
    first, second, third = (date(2026, 12, day) for day in (1, 2, 3))

    run({2026: _year_csv(first, second)}, first, second)

    silver = _silver(sda_catalog)
    assert silver.height == 2 * 24
    # 00:00 JST is 15:00 UTC the day before
    assert silver.row(24, named=True) == {
        "target_date": second,
        "hour_of_day": 0,
        "delivery_datetime": datetime(2026, 12, 1, 15, tzinfo=UTC),
        "actual_demand_10k_kw": 200,
        "supply_capacity_forecast_10k_kw": 250,
    }

    grown = {2026: _year_csv(first, third)}
    steps = run(grown, first, third)

    assert _statuses(steps, "source_to_raw") == ["success"]
    assert _statuses(steps, "raw_to_bronze") == ["skipped", "skipped", "success"]
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    assert _rows(sda_catalog, COMPANY.bronze_table).height == 3 * 24
    after = _silver(sda_catalog)
    assert after.height == 3 * 24
    assert after.head(2 * 24).equals(silver)

    again = run(grown, first, third)

    assert _statuses(again, "source_to_raw") == ["skipped"]
    assert set(_statuses(again, "raw_to_bronze")) == {"skipped"}
    assert _silver(sda_catalog).equals(after)


def test_a_range_across_new_year_reads_each_day_from_its_own_year_file(
    run, sda_catalog: Catalog
) -> None:
    files = {
        2026: _year_csv(date(2026, 12, 30), LAST_DAY_OF_2026),
        2027: _year_csv(NEW_YEARS_DAY, NEW_YEARS_DAY),
    }

    steps = run(files, LAST_DAY_OF_2026, NEW_YEARS_DAY)

    assert _statuses(steps, "source_to_raw") == ["success", "success"]
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    silver = _silver(sda_catalog)
    assert silver["target_date"].unique(maintain_order=True).to_list() == [
        LAST_DAY_OF_2026,
        NEW_YEARS_DAY,
    ]
    assert silver.row(24, named=True)["actual_demand_10k_kw"] == 100


def test_december_is_loaded_when_the_new_year_file_is_not_out_yet(
    run, sda_catalog: Catalog
) -> None:
    december = {2026: _year_csv(date(2026, 12, 30), LAST_DAY_OF_2026)}

    steps = run(december, date(2026, 12, 30), NEW_YEARS_DAY)

    assert _statuses(steps, "source_to_raw") == ["success", "skipped"]
    assert "2027" in steps["source_to_raw"][1].detail
    assert _statuses(steps, "raw_to_bronze") == ["success", "success", "skipped"]
    # 2027-01-01 was yesterday, which may always still be missing
    assert _statuses(steps, "bronze_to_silver") == ["success"]
    assert _silver(sda_catalog)["target_date"].max() == LAST_DAY_OF_2026

    late = run(december, date(2026, 12, 30), date(2027, 1, 2))

    # a day later 2027-01-01 is overdue, and the run says so
    assert _statuses(late, "bronze_to_silver") == ["failed"]
    assert "2027-01-01" in late["bronze_to_silver"][0].detail
    assert _silver(sda_catalog)["target_date"].max() == LAST_DAY_OF_2026


def test_a_missing_file_for_the_only_year_asked_for_fails_the_run(
    run, sda_catalog: Catalog
) -> None:
    """With no other year to vouch for the URL, a 404 may mean that it moved."""
    with pytest.raises(LookupError, match="2027"):
        run({}, NEW_YEARS_DAY, NEW_YEARS_DAY)
