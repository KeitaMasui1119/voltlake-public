"""Which values of the forecast history bronze keeps, and what it says aloud."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

from analysis.jepx.weather_leads import LEAD_VARIABLES
from common.timezones import JST
from pipeline.open_meteo import raw_to_bronze_open_meteo_forecast_leads as to_bronze

FETCHED = datetime(2027, 1, 3, 13, tzinfo=UTC)
OLD_HOUR = datetime(2027, 1, 1, tzinfo=JST)


def _value(
    hour: datetime = OLD_HOUR,
    temperature: float | None = 5.0,
    fetched_at: datetime = FETCHED,
    lead: int = 2,
) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "area_name": ["tokyo"],
            "lead_days": [lead],
            "target_datetime": [hour],
            "temperature_2m": [temperature],
            "shortwave_radiation": [0.0],
            "wind_speed_10m": [3.0],
            "fetched_at": [fetched_at],
        },
        schema_overrides={"temperature_2m": pl.Float64},
    )


def test_a_value_is_kept_from_24_hours_after_its_forecast_was_made() -> None:
    # The forecast 2 days before this hour was made 24 hours before the fetch.
    settled = (FETCHED + timedelta(hours=24)).astimezone(JST)

    kept = to_bronze.rows_to_keep(
        pl.concat([_value(settled), _value(settled + timedelta(hours=1))])
    )

    assert kept["target_datetime"].to_list() == ["2027-01-04T22:00"]


def test_every_column_is_text_and_reads_back_as_the_same_number() -> None:
    kept = to_bronze.rows_to_keep(_value(temperature=-0.1))

    assert set(kept.dtypes) == {pl.String}
    row = kept.row(0, named=True)
    assert row["lead_days"] == "2"
    assert float(row["temperature_2m"]) == -0.1
    assert datetime.fromisoformat(row["fetched_at"]) == FETCHED


def test_an_hour_without_a_value_is_left_for_a_later_fetch(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        kept = to_bronze.rows_to_keep(_value(temperature=None))

    assert kept.is_empty()
    assert "1 settled hour(s) without a value" in caplog.text


def test_the_earliest_fetch_wins_when_two_hold_the_same_hour() -> None:
    later = _value(temperature=6.0, fetched_at=FETCHED + timedelta(hours=1))

    kept = to_bronze.rows_to_keep(pl.concat([later, _value()]))

    assert kept["temperature_2m"].to_list() == ["5.0"]


@pytest.mark.parametrize(("answer", "warns"), [(5.0, False), (6.0, True)])
def test_a_settled_value_that_changed_is_reported(
    answer: float, warns: bool, caplog: pytest.LogCaptureFixture
) -> None:
    held = to_bronze.rows_to_keep(_value()).select(
        *to_bronze.KEY_COLUMNS, *LEAD_VARIABLES
    )

    with caplog.at_level(logging.WARNING):
        to_bronze._warn_about_changes(
            to_bronze.rows_to_keep(_value(temperature=answer)), held
        )

    assert ("1 of 1 settled value(s) differ" in caplog.text) is warns
