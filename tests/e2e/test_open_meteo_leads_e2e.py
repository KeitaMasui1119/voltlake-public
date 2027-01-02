"""The forecast history, source to raw to bronze, on an in-process S3.

Only the HTTP session is replaced. The stand-in answers 999 for every hour whose
forecast is not settled yet, as the service gives something else there than it
will later. Nothing here reaches R2 or Open-Meteo.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
import requests
from _open_meteo_service import UNSETTLED, HistoryService, value_of
from pyiceberg.catalog import Catalog

from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS
from common import http_scraper
from common.raw_ingestion_log import list_unprocessed_raw_objects
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from pipeline.open_meteo import source_to_raw_open_meteo_forecast_leads as to_raw
from pipeline.open_meteo.open_meteo_common import OBJECT_PREFIX, OpenMeteoScraper
from pipeline.open_meteo.raw_to_bronze_open_meteo_forecast_leads import (
    TABLE_IDENTIFIER,
    run_raw_to_bronze_open_meteo_forecast_leads,
)

FIRST_DAY = date(2026, 12, 20)
# 3 January 2027, 22:00 JST.
EVENING = datetime(2027, 1, 3, 13, tzinfo=UTC)
KEY = ["area_name", "lead_days", "target_datetime"]


class _Clock:
    """The time the service and the download both see; moved by the test."""

    def __init__(self) -> None:
        self.now = EVENING


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    clock = _Clock()

    class _Datetime(datetime):
        @classmethod
        def now(cls, tz=None) -> datetime:
            return clock.now.astimezone(tz)

    monkeypatch.setattr(to_raw, "datetime", _Datetime)
    monkeypatch.setattr(http_scraper.time, "sleep", lambda _seconds: None)
    return clock


def _fetch(bucket_name: str, clock: _Clock, refuse_after: int | None = None) -> int:
    service = HistoryService(lambda: clock.now, refuse_after)
    result = to_raw.run_source_to_raw_open_meteo_forecast_leads(
        ObjectStorageClient(),
        OpenMeteoScraper(session=service),  # type: ignore[arg-type]
        bucket_name,
        first_day=FIRST_DAY,
        pause_seconds=0,
    )
    return len(result.saved_keys)


def _load(bucket_name: str, catalog_name: str) -> int:
    return run_raw_to_bronze_open_meteo_forecast_leads(
        ObjectStorageClient(), bucket_name, catalog_name
    )


def _rows(catalog: Catalog) -> pl.DataFrame:
    frame = pl.from_arrow(catalog.load_table(TABLE_IDENTIFIER).scan().to_arrow())
    assert isinstance(frame, pl.DataFrame)
    return frame.with_columns(
        pl.col("lead_days").cast(pl.Int64), pl.col(LEAD_VARIABLES).cast(pl.Float64)
    )


def _expected_hours(lead: int, now: datetime) -> int:
    """Hours from FIRST_DAY through tomorrow whose forecast is settled."""
    first = datetime.combine(FIRST_DAY, datetime.min.time(), tzinfo=JST)
    last = now.astimezone(JST).date() + timedelta(days=1)
    hours = ((last - FIRST_DAY).days + 1) * 24
    settled_by = now - timedelta(hours=24) + timedelta(days=lead)
    return sum(first + timedelta(hours=i) <= settled_by for i in range(hours))


def test_only_settled_values_reach_bronze_once_each(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str, clock: _Clock
) -> None:
    assert _fetch(bucket_name, clock) == 2 * len(POINTS)
    loaded = _load(bucket_name, catalog_name)

    rows = _rows(provisioned_catalog)
    assert rows.height == loaded == rows.select(KEY).n_unique()
    assert UNSETTLED not in rows["temperature_2m"].to_list()
    per_lead = rows.group_by("lead_days").len().sort("lead_days")["len"].to_list()
    assert per_lead == [len(POINTS) * _expected_hours(lead, EVENING) for lead in LEADS]
    # Two days before tomorrow's 23:00 is less than a day ago; three days is not.
    assert per_lead[0] < per_lead[1]
    hour = datetime(2027, 1, 1, tzinfo=JST)
    one = rows.filter(
        (pl.col("area_name") == "tokyo")
        & (pl.col("lead_days") == 5)
        & (pl.col("target_datetime") == "2027-01-01T00:00")
    ).row(0, named=True)
    assert one["shortwave_radiation"] == value_of(5, "shortwave_radiation", hour)
    assert datetime.fromisoformat(one["fetched_at"]) == EVENING
    assert "point=tokyo/month=2027-01/" in one["source_data"]


def test_the_next_day_adds_only_what_has_settled_since(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str, clock: _Clock
) -> None:
    _fetch(bucket_name, clock)
    first = _load(bucket_name, catalog_name)
    before = _rows(provisioned_catalog).sort(KEY)

    clock.now = EVENING + timedelta(days=1)
    # December was settled when it was fetched, so only January is asked for.
    assert _fetch(bucket_name, clock) == len(POINTS)
    added = _load(bucket_name, catalog_name)

    after = _rows(provisioned_catalog)
    assert added > 0
    assert after.height == first + added == after.select(KEY).n_unique()
    assert UNSETTLED not in after["temperature_2m"].to_list()
    kept = after.filter(pl.col("fetched_at") == EVENING.isoformat()).sort(KEY)
    assert kept.equals(before)


def test_a_download_that_was_refused_goes_on_where_it_stopped(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str, clock: _Clock
) -> None:
    with pytest.raises(requests.HTTPError):
        _fetch(bucket_name, clock, refuse_after=3)
    # What was saved can be loaded before the rest is there.
    assert _load(bucket_name, catalog_name) > 0

    # December's three are finished; its fourth and January's four are left.
    assert _fetch(bucket_name, clock) == 5
    _load(bucket_name, catalog_name)

    rows = _rows(provisioned_catalog)
    assert rows.height == len(POINTS) * sum(
        _expected_hours(lead, EVENING) for lead in LEADS
    )


def test_an_answer_that_was_saved_but_not_logged_is_fetched_again(
    provisioned_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
    clock: _Clock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*_: object, **__: object) -> None:
        raise OSError("the log could not be written")

    with monkeypatch.context() as patched, pytest.raises(OSError, match="log"):
        patched.setattr(to_raw, "append_ingestion_log_entry", fail)
        _fetch(bucket_name, clock)
    saved = ObjectStorageClient().list_keys(bucket_name, OBJECT_PREFIX)
    assert len(saved) == 1
    # Bronze cannot see it, so the month does not count as fetched.
    assert _load(bucket_name, catalog_name) == 0

    clock.now += timedelta(minutes=1)
    assert _fetch(bucket_name, clock) == 2 * len(POINTS)
    _load(bucket_name, catalog_name)

    rows = _rows(provisioned_catalog)
    assert rows.height == len(POINTS) * sum(
        _expected_hours(lead, clock.now) for lead in LEADS
    )


def test_loading_again_changes_nothing(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str, clock: _Clock
) -> None:
    _fetch(bucket_name, clock)
    _load(bucket_name, catalog_name)
    snapshot = provisioned_catalog.load_table(TABLE_IDENTIFIER).current_snapshot()

    assert _load(bucket_name, catalog_name) == 0

    table = provisioned_catalog.load_table(TABLE_IDENTIFIER)
    assert table.current_snapshot() == snapshot
    assert (
        list_unprocessed_raw_objects(
            ObjectStorageClient(), bucket_name, to_raw.DATASET_NAME
        )
        == []
    )
