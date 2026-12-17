"""Stage 3b of the JEPX analysis (docs/design/jepx-weather-drivers.md)."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from test_jepx_drivers import _prices, _supply

from analysis.jepx.drivers import explain_price, join_drivers, with_levels
from analysis.jepx.weather import (
    VARIABLES,
    export_weather,
    parse_hourly,
    slot_weather,
    with_weather,
)


def _payload(first: datetime, hours: int, suffix: str = "") -> dict[str, Any]:
    times = [first + timedelta(hours=i) for i in range(hours)]
    hourly: dict[str, Any] = {"time": [t.strftime("%Y-%m-%dT%H:%M") for t in times]}
    for index, name in enumerate(VARIABLES):
        hourly[f"{name}{suffix}"] = [float(index * 100 + t.hour) for t in times]
    return {"hourly": hourly}


def test_parse_hourly_reads_plain_and_previous_day_names() -> None:
    observed = parse_hourly(_payload(datetime(2025, 1, 1), 3), "", "obs", "tokyo")
    forecast = parse_hourly(
        _payload(datetime(2025, 1, 1), 3, "_previous_day1"),
        "_previous_day1",
        "fc",
        "tokyo",
    )

    assert observed.columns == ["area_name", "kind", "time", *VARIABLES]
    assert forecast["temperature_2m"].to_list() == [0.0, 1.0, 2.0]
    assert forecast["kind"].unique().to_list() == ["fc"]


def test_slot_weather_uses_the_hour_of_the_slot_but_the_next_hour_for_radiation() -> (
    None
):
    hourly = pl.concat(
        [
            parse_hourly(_payload(datetime(2025, 1, 1), 26), "", "obs", "tokyo"),
            parse_hourly(
                _payload(datetime(2025, 1, 1), 26, "_previous_day1"),
                "_previous_day1",
                "fc",
                "tokyo",
            ),
        ]
    )

    wide = slot_weather(hourly)

    noon = wide.filter((pl.col("day") == date(2025, 1, 1)) & (pl.col("slot") == 24))
    half_past = wide.filter(
        (pl.col("day") == date(2025, 1, 1)) & (pl.col("slot") == 25)
    )
    # temperature_2m is variable 0, shortwave_radiation variable 1 (+100).
    assert noon["obs_temperature_2m"].item() == 12.0
    assert noon["obs_shortwave_radiation"].item() == 100.0 + 13
    assert half_past["obs_temperature_2m"].item() == 12.0
    assert half_past["fc_shortwave_radiation"].item() == 100.0 + 13
    # The last slot of the day reaches the 00:00 value of the next day.
    last = wide.filter((pl.col("day") == date(2025, 1, 1)) & (pl.col("slot") == 47))
    assert last["obs_shortwave_radiation"].item() == 100.0 + 0


def test_with_weather_joins_on_area_day_and_slot() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 60)
    joined, _ = join_drivers(_prices(supply, pl.col("demand_mw") / 100), supply)
    leveled = with_levels(joined)
    hourly = pl.concat(
        [
            parse_hourly(_payload(datetime(2025, 1, 1), 24 * 61), "", "obs", "tokyo"),
            parse_hourly(
                _payload(datetime(2025, 1, 1), 24 * 61, "_previous_day1"),
                "_previous_day1",
                "fc",
                "tokyo",
            ),
        ]
    )

    result = with_weather(leveled, slot_weather(hourly))

    assert result.height == leveled.height
    assert "fc_cloud_cover" in result.columns


def test_explain_price_adds_the_weather_models_when_weather_is_present() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 100)
    joined, _ = join_drivers(_prices(supply, pl.col("demand_mw") / 100), supply)
    hourly = pl.concat(
        [
            parse_hourly(_payload(datetime(2025, 1, 1), 24 * 101), "", "obs", "tokyo"),
            parse_hourly(
                _payload(datetime(2025, 1, 1), 24 * 101, "_previous_day1"),
                "_previous_day1",
                "fc",
                "tokyo",
            ),
        ]
    )
    leveled = with_weather(with_levels(joined), slot_weather(hourly))

    table = explain_price(leveled, date(2025, 2, 15))

    assert table["model"].to_list() == [
        "level_only",
        "slot_weekday",
        "plus_demand",
        "plus_solar_wind",
        "plus_obs_weather",
        "plus_forecast_weather",
    ]
    assert table["n_test"].unique().to_list() == [55 * 48]


def test_export_weather_writes_nothing_when_a_request_fails(tmp_path: Path) -> None:
    calls = []

    def get(url: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append(url)
        if len(calls) == 3:
            raise RuntimeError("boom")
        suffix = "_previous_day1" if "previous-runs" in url else ""
        return _payload(datetime(2024, 1, 1), 24, suffix)

    path = tmp_path / "weather.parquet"
    with pytest.raises(RuntimeError):
        export_weather(
            path, date(2024, 1, 1), date(2024, 1, 1), get=get, pause_seconds=0
        )

    assert not path.exists()


def test_export_weather_makes_one_request_per_area_kind_and_year(
    tmp_path: Path,
) -> None:
    requests_made: list[dict[str, Any]] = []

    def get(url: str, params: dict[str, Any]) -> dict[str, Any]:
        requests_made.append({"url": url, **params})
        suffix = "_previous_day1" if "previous-runs" in url else ""
        return _payload(datetime.fromisoformat(params["start_date"]), 24, suffix)

    path = tmp_path / "weather.parquet"
    rows = export_weather(
        path, date(2024, 1, 1), date(2025, 1, 1), get=get, pause_seconds=0
    )

    # 4 areas x 2 kinds x 2 calendar years touched.
    assert len(requests_made) == 16
    assert rows == pl.read_parquet(path).height
    assert all("latitude" in request for request in requests_made)
