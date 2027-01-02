"""The daily price forecast, prices and weather to gold, on an in-process S3.

Only the HTTP session, the clock and the size of the model are replaced. The
prices are made up. Nothing here reaches R2 or Open-Meteo.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from functools import partial

import polars as pl
import pytest
from _jepx_synthetic import prices
from _open_meteo_service import HistoryService
from pyiceberg.catalog import Catalog

from analysis.jepx import forecast_daily
from analysis.jepx.forecast_daily import MissingWeatherError
from analysis.jepx.weather import POINTS
from common import http_scraper
from common.iceberg.catalog import provision_table
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from orchestration import pl_jepx_price_forecast as pipeline
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
)
from pipeline.jepx import jepx_price_forecast as gold
from pipeline.open_meteo import source_to_raw_open_meteo_forecast as ahead
from pipeline.open_meteo import source_to_raw_open_meteo_forecast_leads as history
from pipeline.open_meteo.open_meteo_common import OpenMeteoScraper

FIRST_PRICE = date(2026, 9, 1)
ORIGIN = date(2027, 1, 4)
HISTORY_FROM = date(2026, 11, 1)
# 05:00 JST of the origin day, and its deadline.
MORNING = datetime(2027, 1, 3, 20, tzinfo=UTC)
DEADLINE = datetime(2027, 1, 4, 1, tzinfo=UTC)
FAST = {"max_iter": 5, "min_samples_leaf": 20}


class _World:
    """The clock everything sees, and the service behind every download."""

    def __init__(self) -> None:
        self.now = MORNING
        self.service = HistoryService(lambda: self.now)
        # How far the clock moves on while the weather ahead is fetched.
        self.download_takes = timedelta()

    def sleep(self, _seconds: float) -> None:
        self.now += self.download_takes


def _scraper(world: _World) -> OpenMeteoScraper:
    return OpenMeteoScraper(session=world.service)  # type: ignore[arg-type]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    world = _World()

    class _Datetime(datetime):
        @classmethod
        def now(cls, tz=None) -> datetime:
            return world.now.astimezone(tz)

    monkeypatch.setattr(history, "datetime", _Datetime)
    monkeypatch.setattr(ahead, "get_now_utc", lambda: world.now)
    monkeypatch.setattr(gold, "get_now_utc", lambda: world.now)
    monkeypatch.setattr(ahead.time, "sleep", world.sleep)
    monkeypatch.setattr(http_scraper.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(pipeline, "OpenMeteoScraper", lambda: _scraper(world))
    monkeypatch.setattr(forecast_daily, "FIRST_DAY", HISTORY_FROM)
    monkeypatch.setattr(
        forecast_daily,
        "forecast_from",
        partial(
            forecast_daily.forecast_from, train_start=date(2026, 11, 1), params=FAST
        ),
    )
    return world


@pytest.fixture
def prices_in_gold(provisioned_catalog: Catalog) -> Catalog:
    path = ICEBERG_SCHEMA_ROOT / "gold" / "jepx_spot_price"
    provision_table(
        provisioned_catalog,
        gold.PRICE_TABLE,
        str(path / "jepx_spot_price_area_spread.csv"),
    )
    table = provisioned_catalog.load_table(gold.PRICE_TABLE)
    target = table.schema().as_arrow()
    now = pl.lit(MORNING)
    frame = (
        prices(FIRST_PRICE, ORIGIN)
        .filter(pl.col("area_name").is_in(["kansai", "tokyo"]))
        .with_columns(
            now.alias("delivery_datetime"),
            now.alias("ingestion_time"),
            pl.lit(ORIGIN).alias("ingestion_date"),
            pl.lit(0.0).alias("spread"),
            pl.lit(False).alias("is_split"),
            pl.lit("test").alias("source_data"),
            pl.lit("loaded").alias("status"),
            pl.lit("test").alias("execution_id"),
            pl.col("area_price", "system_price").cast(pl.Decimal(32, 3)),
        )
    )
    table.append(frame.select(target.names).to_arrow().cast(target))
    return provisioned_catalog


def _save_history(bucket_name: str, world: _World, first_day: date) -> None:
    history.run_source_to_raw_open_meteo_forecast_leads(
        ObjectStorageClient(),
        _scraper(world),
        bucket_name,
        first_day=first_day,
        pause_seconds=0,
    )


@pytest.fixture
def ready(prices_in_gold: Catalog, bucket_name: str, world: _World) -> Catalog:
    """Prices through the origin day and the history of forecasts in raw."""
    _save_history(bucket_name, world, HISTORY_FROM)
    world.service.asked.clear()
    return prices_in_gold


def _run(bucket_name: str, catalog_name: str) -> list[PipelineStepResult]:
    return pipeline.run_jepx_price_forecast_orchestrated_pipeline(
        bucket_name=bucket_name, catalog_name=catalog_name
    )


def _read(catalog: Catalog, table: str) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(table).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame


def _nothing_kept(catalog: Catalog) -> bool:
    return _read(catalog, gold.TABLE_IDENTIFIER).is_empty()


def test_one_forecast_is_kept_and_a_second_run_changes_nothing(
    ready: Catalog, bucket_name: str, catalog_name: str, world: _World
) -> None:
    first = _run(bucket_name, catalog_name)

    assert [step.status for step in first] == [STATUS_SUCCESS] * 3
    rows = _read(ready, gold.TABLE_IDENTIFIER)
    assert rows.height == 7 * 48 == rows.select(gold.KEY_COLUMNS).n_unique()
    assert rows["origin_date"].unique().to_list() == [ORIGIN]
    assert rows["target_date"].min() == ORIGIN + timedelta(days=1)
    assert rows["issued_at"].unique().to_list() == [MORNING]
    assert rows["weather_fetched_at"].unique().to_list() == [MORNING]
    assert len(world.service.asked) == len(POINTS)
    source = rows["source_data"][0]
    assert source.count(f"raw/open_meteo/forecast/origin_date={ORIGIN}/") == 4
    snapshot = ready.load_table(gold.TABLE_IDENTIFIER).current_snapshot()

    world.now += timedelta(hours=1)
    second = _run(bucket_name, catalog_name)

    assert [step.status for step in second] == [STATUS_SKIPPED] * 2
    assert len(world.service.asked) == len(POINTS)
    table = ready.load_table(gold.TABLE_IDENTIFIER)
    assert table.current_snapshot() == snapshot
    log = _read(ready, "metadata.pipeline_run_log")
    assert log.height == 5
    assert rows["execution_id"][0] in log["run_id"].to_list()


def test_a_forecast_kept_by_another_run_meanwhile_is_left_alone(
    ready: Catalog,
    bucket_name: str,
    catalog_name: str,
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _run(bucket_name, catalog_name)
    kept = _read(ready, gold.TABLE_IDENTIFIER)
    # As if the other run had written after this one looked.
    monkeypatch.setattr(pipeline, "is_kept", lambda *_: False)
    world.now += timedelta(hours=1)

    second = _run(bucket_name, catalog_name)

    assert second[-1].status == STATUS_SKIPPED
    assert second[-1].actual_row_count == 0
    assert _read(ready, gold.TABLE_IDENTIFIER).equals(kept)


def test_a_run_after_ten_in_the_morning_writes_nothing(
    ready: Catalog, bucket_name: str, catalog_name: str, world: _World
) -> None:
    world.now = DEADLINE

    with pytest.raises(gold.TooLateError, match="10:00 JST"):
        _run(bucket_name, catalog_name)

    assert world.service.asked == []
    assert _nothing_kept(ready)
    log = _read(ready, "metadata.pipeline_run_log").sort("step_seq")
    assert log["step_status"].to_list()[-1] == STATUS_FAILED


def test_a_run_that_passes_ten_on_the_way_writes_nothing(
    ready: Catalog, bucket_name: str, catalog_name: str, world: _World
) -> None:
    world.now = DEADLINE - timedelta(minutes=2)
    world.download_takes = timedelta(minutes=1)

    with pytest.raises(gold.TooLateError):
        _run(bucket_name, catalog_name)

    assert len(world.service.asked) == len(POINTS)
    assert _nothing_kept(ready)


def test_a_history_that_is_not_all_there_writes_nothing(
    prices_in_gold: Catalog, bucket_name: str, catalog_name: str, world: _World
) -> None:
    _save_history(bucket_name, world, date(2026, 12, 1))

    with pytest.raises(MissingWeatherError, match="download"):
        _run(bucket_name, catalog_name)

    assert _nothing_kept(prices_in_gold)
