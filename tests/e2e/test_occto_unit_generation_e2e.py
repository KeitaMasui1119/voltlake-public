"""OCCTO unit generation, source -> raw -> bronze -> silver on an in-process S3.

Only the HTTP session is replaced; it serves small CSVs built from the bronze
schema's own column names. Storage, the ingestion log, the catalog, the bronze
append, the silver window write and the run log are the real ones, against
moto and a catalog in tmp_path (tests/e2e/conftest.py). Nothing here reaches
R2 or OCCTO.
"""

from __future__ import annotations

import csv
import io
from datetime import UTC, date, datetime
from typing import Any

import polars as pl
import pytest
import requests
from pyiceberg.catalog import Catalog

from common.iceberg.catalog import provision_table
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from orchestration import pl_occto_unit_generation_actuals as occto_pipeline
from orchestration.pipeline_result import PipelineStepResult
from pipeline.occto.source_to_raw_occto_unit_generation_actuals import (
    OCCTOUnitGenerationScraper,
)

DATASET = "occto_unit_generation_actuals"
BRONZE_TABLE = f"bronze.{DATASET}"
SILVER_TABLE = f"silver.{DATASET}"
BRONZE_SCHEMA = ICEBERG_SCHEMA_ROOT / "bronze" / DATASET / f"{DATASET}.csv"
FIRST, SECOND = date(2026, 12, 1), date(2026, 12, 2)
UNITS = ("1号機", "2号機")


def _csv_for(day: date, *, units: tuple[str, ...] = UNITS) -> bytes:
    """One day's file: slot N of every unit generated N * 10 kWh."""
    columns = pl.read_csv(BRONZE_SCHEMA).select("name", "source_name").rows()
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow([source for _, source in columns])
    for unit in units:
        values = {
            "power_plant_code": "P001",
            "area": "東京",
            "power_plant_name": "試験発電所",
            "unit_name": unit,
            "power_generation_method_and_fuel_type": "火力(ガス)",
            "target_date": day.strftime("%Y/%m/%d"),
            "daily_amount": str(sum(slot * 10 for slot in range(1, 49))),
            "updated_datetime": f"{day.strftime('%Y/%m/%d')} 15:30:00",
        }
        slot = 0
        row = []
        for name, _ in columns:
            if name.startswith("timeslot_"):
                slot += 1
                row.append(str(slot * 10))
            else:
                row.append(values[name])
        writer.writerow(row)
    return b"\xef\xbb\xbf" + out.getvalue().encode()


class _Session:
    """Answers the four-request flow; the download is picked by target date."""

    def __init__(self, files: dict[date, bytes]) -> None:
        self._files = files

    def _response(self, url: str, body: bytes) -> requests.Response:
        response = requests.Response()
        response.status_code = 200
        response._content = body
        response.url = url
        return response

    def get(self, url: str, **_: Any) -> requests.Response:
        return self._response(url, b"<html>home</html>")

    def post(self, url: str, **_: Any) -> requests.Response:
        return self._response(url, b"<html>agreed</html>")

    def request(self, *, method: str, url: str, **kwargs: Any) -> requests.Response:
        if not url.endswith("downloadCsv"):
            return self._response(url, b"<html>result</html>")
        day = datetime.strptime(
            kwargs["params"]["tgtDateDateFrom"], "%Y/%m/%d"
        ).replace(tzinfo=UTC)
        return self._response(url, self._files[day.date()])

    def close(self) -> None:
        pass


@pytest.fixture
def occto_catalog(provisioned_catalog: Catalog) -> Catalog:
    provision_table(provisioned_catalog, BRONZE_TABLE, str(BRONZE_SCHEMA))
    return provisioned_catalog


def _run(
    monkeypatch: pytest.MonkeyPatch,
    files: dict[date, bytes],
    *,
    bucket_name: str,
    catalog_name: str,
) -> dict[str, list[PipelineStepResult]]:
    monkeypatch.setattr(
        occto_pipeline,
        "OCCTOUnitGenerationScraper",
        lambda: OCCTOUnitGenerationScraper(session=_Session(files)),
    )
    steps = occto_pipeline.run_occto_orchestrated_pipeline(
        bucket_name=bucket_name,
        from_date=min(files),
        to_date=max(files),
        catalog_name=catalog_name,
        bronze_table_identifier=BRONZE_TABLE,
        bronze_schema_path=str(BRONZE_SCHEMA),
        allow_duplicate_source=False,
        bronze_location=None,
        silver_schema_dir=str(ICEBERG_SCHEMA_ROOT / "silver" / DATASET),
        silver_from_date=None,
        silver_to_date=None,
    )
    by_name: dict[str, list[PipelineStepResult]] = {}
    for step in steps:
        by_name.setdefault(step.name, []).append(step)
    return by_name


def _rows(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _business_rows(silver: pl.DataFrame) -> pl.DataFrame:
    """Silver without the columns every run stamps anew."""
    return silver.select(
        "power_plant_code",
        "unit_name",
        "target_date",
        "time_code",
        "delivery_datetime",
        "generation_kwh",
    ).sort("unit_name", "target_date", "time_code")


def test_two_days_reach_silver_and_a_second_run_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
    occto_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
) -> None:
    files = {FIRST: _csv_for(FIRST), SECOND: _csv_for(SECOND)}
    names = {"bucket_name": bucket_name, "catalog_name": catalog_name}

    first = _run(monkeypatch, files, **names)

    assert [step.status for step in first["bronze_to_silver"]] == ["success"]
    assert _rows(occto_catalog, BRONZE_TABLE).height == 2 * len(UNITS)
    silver = _business_rows(_rows(occto_catalog, SILVER_TABLE))
    assert silver.height == 2 * len(UNITS) * 48
    # time code 1 is 00:00 JST, which is 15:00 UTC the day before
    opening = silver.filter(
        (pl.col("unit_name") == UNITS[0])
        & (pl.col("target_date") == SECOND)
        & (pl.col("time_code") == 1)
    )
    assert opening["generation_kwh"].item() == 10
    assert opening["delivery_datetime"].item() == datetime(2026, 12, 1, 15, tzinfo=UTC)

    second = _run(monkeypatch, files, **names)

    assert {step.status for step in second["source_to_raw"]} == {"skipped"}
    assert {step.status for step in second["raw_to_bronze"]} == {"skipped"}
    assert [step.status for step in second["bronze_to_silver"]] == ["success"]
    assert _rows(occto_catalog, BRONZE_TABLE).height == 2 * len(UNITS)
    assert _business_rows(_rows(occto_catalog, SILVER_TABLE)).equals(silver)


def test_a_day_with_no_rows_fails_the_run_but_keeps_the_other_day(
    monkeypatch: pytest.MonkeyPatch,
    occto_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
) -> None:
    """A header-only file is not HTML, so only the per-day check sees it."""
    files = {FIRST: _csv_for(FIRST), SECOND: _csv_for(SECOND, units=())}

    steps = _run(monkeypatch, files, bucket_name=bucket_name, catalog_name=catalog_name)

    silver_step = steps["bronze_to_silver"][0]
    assert silver_step.status == "failed"
    assert SECOND.isoformat() in silver_step.detail
    silver = _rows(occto_catalog, SILVER_TABLE)
    assert silver["target_date"].unique().to_list() == [FIRST]
