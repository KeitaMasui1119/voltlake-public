"""JMA forecast orchestrator on a moto S3 server (issue #147).

The scraper is the one thing replaced: it serves the real Tokyo snapshots the
other JMA e2e tests use. Everything after the HTTP fetch -- raw upload and
ingestion log, bronze append, silver pivot, run log -- is the real code.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from pyiceberg.catalog import Catalog

from orchestration import pl_jma_weather_forecast as jma_pipeline
from orchestration.pipeline_result import STATUS_SKIPPED, STATUS_SUCCESS
from pipeline.raw import source_to_raw_jma_forecast as raw_module
from pipeline.raw.source_to_raw_jma_forecast import (
    JMA_OFFICES,
    JMAForecastConfig,
    JMAScrapedRawObject,
)
from pipeline.silver.bronze_to_silver_jma_forecast import (
    AREA_MAPPING_TABLE,
    DAILY_TABLE,
    DEFAULT_SCHEMA_DIR,
    POP_TABLE,
    TEMP_TABLE,
)

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "jma_forecast"
SILVER_TABLES = (DAILY_TABLE, POP_TABLE, TEMP_TABLE, AREA_MAPPING_TABLE)
TOKYO = next(office for office in JMA_OFFICES if office.office_code == "130000")


class _FakeScraper:
    """Serves ``state["body"]`` for any office, in place of the JMA API."""

    # The raw step records the source URL from the scraper's config.
    config = JMAForecastConfig()

    def __init__(self, state: dict[str, bytes]) -> None:
        self._state = state

    def scrape(self, office_code: str) -> JMAScrapedRawObject:
        return JMAScrapedRawObject(body=self._state["body"])

    def close(self) -> None:
        pass


@pytest.fixture
def forecast_api(monkeypatch: pytest.MonkeyPatch, jma_catalog: Catalog):
    """Point the orchestrator at a fake API; returns a setter for the next body.

    Only Tokyo is fetched (the fixtures are Tokyo's), and each save gets a
    clock a minute later than the last, since two snapshots saved within one
    second would share an object key.
    """
    state = {"body": (FIXTURE_DIR / "130000_0500.json").read_bytes()}
    clock = {"now": datetime(2026, 11, 1, 6, 0, tzinfo=UTC)}

    def tick() -> datetime:
        clock["now"] += timedelta(minutes=1)
        return clock["now"]

    real_run = raw_module.run_source_to_raw_jma_forecast

    def run_tokyo_only(**kwargs):
        return real_run(**kwargs, offices=(TOKYO,), sleep=lambda _: None, clock=tick)

    monkeypatch.setattr(jma_pipeline, "JMAForecastScraper", lambda: _FakeScraper(state))
    monkeypatch.setattr(jma_pipeline, "run_source_to_raw_jma_forecast", run_tokyo_only)

    def serve(snapshot: str) -> None:
        state["body"] = (FIXTURE_DIR / snapshot).read_bytes()

    return serve


@pytest.fixture
def run(bucket_name: str, catalog_name: str):
    def _run(**overrides):
        kwargs = {
            "bucket_name": bucket_name,
            "catalog_name": catalog_name,
            "allow_duplicate_source": False,
            "bronze_location": f"s3://{bucket_name}/bronze/jma_forecast",
            "silver_schema_dir": DEFAULT_SCHEMA_DIR,
            "silver_from_date": None,
            "silver_to_date": None,
        }
        kwargs.update(overrides)
        steps = jma_pipeline.run_jma_orchestrated_pipeline(**kwargs)
        return {step.name: step for step in steps}

    return _run


def _table(catalog: Catalog, identifier: str) -> pl.DataFrame:
    arrow = catalog.load_table(identifier).scan().to_arrow()
    return pl.from_arrow(arrow)  # type: ignore[return-value]


def _heights(catalog: Catalog) -> dict[str, int]:
    return {t: _table(catalog, t).height for t in SILVER_TABLES}


def test_the_first_run_takes_a_snapshot_through_every_layer(
    forecast_api, run, jma_catalog: Catalog
) -> None:
    steps = run()

    assert steps["source_to_raw"].status == STATUS_SUCCESS
    assert steps["raw_to_bronze"].status == STATUS_SUCCESS
    assert steps["bronze_to_silver"].status == STATUS_SUCCESS
    assert all(height > 0 for height in _heights(jma_catalog).values())

    run_log = _table(jma_catalog, "metadata.pipeline_run_log").filter(
        pl.col("pipeline_name") == "jma_forecast"
    )
    assert sorted(run_log["step_name"]) == [
        "bronze_to_silver",
        "raw_to_bronze",
        "source_to_raw",
    ]
    assert run_log["run_id"].n_unique() == 1


def test_an_unchanged_forecast_skips_every_layer_and_changes_nothing(
    forecast_api, run, jma_catalog: Catalog
) -> None:
    run()
    before = _heights(jma_catalog)

    steps = run()

    assert {step.status for step in steps.values()} == {STATUS_SKIPPED}
    assert _heights(jma_catalog) == before


def test_a_new_issuance_adds_history_to_silver(
    forecast_api, run, jma_catalog: Catalog
) -> None:
    run()
    forecast_api("130000_1700.json")

    steps = run()

    assert steps["source_to_raw"].status == STATUS_SUCCESS
    assert steps["raw_to_bronze"].status == STATUS_SUCCESS
    assert steps["bronze_to_silver"].status == STATUS_SUCCESS
    same_day = _table(jma_catalog, DAILY_TABLE).filter(
        (pl.col("source_kind") == "short")
        & (pl.col("forecast_date") == date(2026, 11, 1))
    )
    assert same_day["report_datetime"].n_unique() == 2


def test_a_named_silver_range_rebuilds_without_new_data(
    forecast_api, run, jma_catalog: Catalog
) -> None:
    run()

    steps = run(silver_from_date=date(2026, 11, 1), silver_to_date=date(2026, 11, 1))

    assert steps["raw_to_bronze"].status == STATUS_SKIPPED
    assert steps["bronze_to_silver"].status == STATUS_SUCCESS
