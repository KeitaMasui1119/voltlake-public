"""Stage 3b: hourly weather at one point per area, observed and forecast a day ahead.

Source: Open-Meteo.com (CC BY 4.0), the archive API for what was observed and the
previous-runs API for what was forecast one day earlier. Non-commercial, personal
learning use. See docs/design/jepx-weather-drivers.md.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import requests

logger = logging.getLogger(__name__)

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
PREVIOUS_RUNS_URL = "https://previous-runs-api.open-meteo.com/v1/forecast"
PREVIOUS_DAY_SUFFIX = "_previous_day1"
VARIABLES = ("temperature_2m", "shortwave_radiation", "cloud_cover", "wind_speed_10m")
# The other variables are instants; shortwave_radiation is the mean of the hour
# before its timestamp, so it is read from the end of the slot instead.
RADIATION = "shortwave_radiation"
# One point per area (the main city), not the whole area.
POINTS: Mapping[str, tuple[float, float]] = {
    "hokkaido": (43.06, 141.35),
    "tokyo": (35.69, 139.69),
    "chubu": (35.18, 136.91),
    "kansai": (34.69, 135.50),
}
KINDS = (("obs", ARCHIVE_URL, ""), ("fc", PREVIOUS_RUNS_URL, PREVIOUS_DAY_SUFFIX))
TIMEOUT_SECONDS = 60
RETRY_WAIT_SECONDS = 5
PAUSE_SECONDS = 1.0
Get = Callable[[str, dict[str, Any]], dict[str, Any]]


def http_get(url: str, params: dict[str, Any]) -> dict[str, Any]:
    """GET a JSON document, trying twice. Sends only the query parameters."""
    try:
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
        response.raise_for_status()
    except requests.RequestException:
        logger.warning("Open-Meteo request failed once, retrying: %s", url)
        time.sleep(RETRY_WAIT_SECONDS)
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
        response.raise_for_status()
    return response.json()


def parse_hourly(
    payload: Mapping[str, Any], suffix: str, kind: str, area: str
) -> pl.DataFrame:
    """One area's hourly rows from an Open-Meteo response."""
    hourly = payload["hourly"]
    frame = pl.DataFrame(
        {
            "time": hourly["time"],
            **{name: hourly[f"{name}{suffix}"] for name in VARIABLES},
        },
        schema_overrides=dict.fromkeys(VARIABLES, pl.Float64),
    )
    return frame.select(
        pl.lit(area).alias("area_name"),
        pl.lit(kind).alias("kind"),
        pl.col("time").str.to_datetime("%Y-%m-%dT%H:%M"),
        *VARIABLES,
    )


def _year_spans(start: date, end: date) -> list[tuple[date, date]]:
    return [
        (max(start, date(year, 1, 1)), min(end, date(year, 12, 31)))
        for year in range(start.year, end.year + 1)
    ]


def export_weather(
    path: Path,
    start: date,
    end: date,
    get: Get = http_get,
    pause_seconds: float = PAUSE_SECONDS,
) -> int:
    """Fetch every area's observed and day-ahead weather and write ``path``.

    Nothing is written unless every request succeeds.
    """
    frames = []
    for area, (latitude, longitude) in POINTS.items():
        for kind, url, suffix in KINDS:
            for first, last in _year_spans(start, end):
                params = {
                    "latitude": latitude,
                    "longitude": longitude,
                    "start_date": first.isoformat(),
                    "end_date": last.isoformat(),
                    "hourly": ",".join(f"{name}{suffix}" for name in VARIABLES),
                    "timezone": "Asia/Tokyo",
                }
                frames.append(parse_hourly(get(url, params), suffix, kind, area))
                time.sleep(pause_seconds)
    combined = pl.concat(frames)
    path.parent.mkdir(parents=True, exist_ok=True)
    combined.write_parquet(path)
    return combined.height


def read_weather(path: Path) -> pl.DataFrame:
    return pl.read_parquet(path)


def slot_weather(hourly: pl.DataFrame) -> pl.DataFrame:
    """Spread hourly weather onto 30-minute slots, one row per area, day and slot.

    Columns ``obs_*`` and ``fc_*`` hold the variables. Instants are read at the
    hour the slot starts in; radiation, a mean of the hour before its stamp, at
    the hour the slot ends in. A slot with no value at either hour has nulls.
    """
    days = hourly.select("area_name", pl.col("time").dt.date().alias("day")).unique()
    minutes = pl.col("slot") * 30
    grid = (
        days.join(pl.DataFrame({"slot": list(range(48))}), how="cross")
        .with_columns(
            (pl.col("day").cast(pl.Datetime) + pl.duration(minutes=minutes)).alias(
                "start"
            )
        )
        .with_columns(pl.col("start").dt.truncate("1h").alias("instant"))
        .with_columns((pl.col("instant") + pl.duration(hours=1)).alias("ending"))
    )
    result = grid.select("area_name", "day", "slot", "instant", "ending")
    instants = [name for name in VARIABLES if name != RADIATION]
    for kind in ("obs", "fc"):
        rows = hourly.filter(pl.col("kind") == kind)
        result = result.join(
            rows.select(
                "area_name",
                pl.col("time").alias("instant"),
                *(pl.col(name).alias(f"{kind}_{name}") for name in instants),
            ),
            on=["area_name", "instant"],
            how="left",
        ).join(
            rows.select(
                "area_name",
                pl.col("time").alias("ending"),
                pl.col(RADIATION).alias(f"{kind}_{RADIATION}"),
            ),
            on=["area_name", "ending"],
            how="left",
        )
    return result.drop("instant", "ending").sort("area_name", "day", "slot")


def with_weather(leveled: pl.DataFrame, slots: pl.DataFrame) -> pl.DataFrame:
    """Join slot weather to the rows; rows without all of it are dropped."""
    weather_columns = [c for c in slots.columns if c.startswith(("obs_", "fc_"))]
    joined = leveled.join(slots, on=["area_name", "day", "slot"], how="inner")
    return joined.drop_nulls(weather_columns)
