"""Stage 4b: the weather forecasts issued 2 to 7 days before each hour.

Source: Open-Meteo.com (CC BY 4.0), previous-runs API. Non-commercial, personal
learning use. See docs/design/jepx-forecast-weather.md.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import requests

from analysis.jepx.weather import (
    PAUSE_SECONDS,
    POINTS,
    PREVIOUS_RUNS_URL,
    RADIATION,
    Get,
)

logger = logging.getLogger(__name__)

# The archive holds every lead from some day between 2024-01-10 and 2024-02-15.
FIRST_DAY = date(2024, 2, 1)
# "_previous_dayN" is what was forecast N x 24 hours before the hour it is for.
LEADS = range(2, 8)
LEAD_VARIABLES = ("temperature_2m", RADIATION, "wind_speed_10m")
TOO_MANY_REQUESTS = 429
TIMEOUT_SECONDS = 60
RETRY_WAIT_SECONDS = 60
SLOTS = 48
HOURS = 24


class RateLimitedError(RuntimeError):
    """Open-Meteo refused the request; what was fetched so far is kept."""


def polite_get(url: str, params: dict[str, Any]) -> dict[str, Any]:
    """GET a JSON document: one retry after a long wait, none after a 429.

    A request that timed out here can still be running at the server, which
    refuses concurrent ones, so a quick retry only makes the refusal last.
    """
    try:
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
    except requests.Timeout:
        logger.warning("Open-Meteo timed out, retrying in %ss", RETRY_WAIT_SECONDS)
        time.sleep(RETRY_WAIT_SECONDS)
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
    if response.status_code == TOO_MANY_REQUESTS:
        raise RateLimitedError(
            "Open-Meteo answered 429; wait a few minutes and run the command again"
        )
    response.raise_for_status()
    return response.json()


def month_spans(start: date, end: date) -> list[tuple[date, date]]:
    """The first and last day of each calendar month in ``start..end``."""
    spans = []
    first = start
    while first <= end:
        following = (first.replace(day=1) + timedelta(days=32)).replace(day=1)
        spans.append((first, min(end, following - timedelta(days=1))))
        first = following
    return spans


def _series(name: str, lead: int) -> str:
    return f"{name}_previous_day{lead}"


def lead_params(area: str, span: tuple[date, date]) -> dict[str, Any]:
    """The query for one area's hours in ``span``, every lead and variable."""
    latitude, longitude = POINTS[area]
    return {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": span[0].isoformat(),
        "end_date": span[1].isoformat(),
        "hourly": ",".join(
            _series(name, lead) for lead in LEADS for name in LEAD_VARIABLES
        ),
        "timezone": "Asia/Tokyo",
    }


def _fetch_part(part: Path, area: str, span: tuple[date, date], get: Get) -> None:
    """Fetch one area and month, every lead, into ``part``: whole or not at all."""
    hourly = get(PREVIOUS_RUNS_URL, lead_params(area, span))["hourly"]
    partial = part.with_suffix(".tmp")
    partial.write_text(json.dumps(hourly))
    partial.replace(part)


def lead_rows(hourly: Mapping[str, Any], area: str) -> pl.DataFrame:
    """One row per lead and hour (JST) of an answer's ``hourly`` block."""
    return pl.concat(
        pl.DataFrame(
            {
                "time": hourly["time"],
                **{name: hourly[_series(name, lead)] for name in LEAD_VARIABLES},
            },
            schema_overrides=dict.fromkeys(LEAD_VARIABLES, pl.Float64),
        ).select(
            pl.lit(area).alias("area_name"),
            pl.lit(lead).alias("lead"),
            pl.col("time").str.to_datetime("%Y-%m-%dT%H:%M"),
            *LEAD_VARIABLES,
        )
        for lead in LEADS
    )


def export_weather_leads(
    path: Path,
    parts_dir: Path,
    start: date,
    until: date,
    get: Get = polite_get,
    pause_seconds: float = PAUSE_SECONDS,
) -> int:
    """Fetch every area and lead for ``start..until`` and write ``path``.

    One request at a time, one area and month each: the server takes longer the
    longer the period, and a year does not arrive before the timeout. Each answer
    is kept in ``parts_dir``, so a run that stopped goes on from there; ``path``
    is written only once all are in.
    """
    parts_dir.mkdir(parents=True, exist_ok=True)
    # The last slots of a day read the radiation stamped 00:00 the next day.
    spans = month_spans(start, until + timedelta(days=1))
    frames = []
    for area in POINTS:
        for span in spans:
            part = parts_dir / f"{area}_{span[0]}_{span[1]}.json"
            if not part.exists():
                _fetch_part(part, area, span, get)
                logger.info("fetched %s", part.name)
                time.sleep(pause_seconds)
            frames.append(lead_rows(json.loads(part.read_text()), area))
    combined = pl.concat(frames)
    path.parent.mkdir(parents=True, exist_ok=True)
    combined.write_parquet(path)
    return combined.height


def _area_mean(frame: pl.DataFrame) -> pl.DataFrame:
    """The plain mean of the areas; missing when any area is missing."""
    complete = [
        pl.when(pl.col(name).count() == len(POINTS))
        .then(pl.col(name).mean())
        .alias(name)
        for name in LEAD_VARIABLES
    ]
    return frame.group_by("lead", "time").agg(complete).sort("lead", "time")


def lead_grids(frame: pl.DataFrame, days: tuple[date, ...]) -> Mapping[int, np.ndarray]:
    """Per lead, the areas' mean shaped (days, 48, variables); NaN when missing.

    ``days`` are consecutive. Instants are read at the hour the slot starts in;
    radiation, a mean of the hour before its stamp, at the hour the slot ends in.
    """
    mean = _area_mean(frame)
    midnight = datetime.combine(days[0], datetime.min.time())
    # One hour more than the days hold, for the radiation of the last slots.
    axis = pl.DataFrame(
        {"time": [midnight + timedelta(hours=i) for i in range(len(days) * HOURS + 1)]}
    )
    hour = np.arange(len(days) * SLOTS) // 2
    radiation = LEAD_VARIABLES.index(RADIATION)
    grids = {}
    for lead in LEADS:
        rows = axis.join(
            mean.filter(pl.col("lead") == lead),
            on="time",
            how="left",
            maintain_order="left",
        )
        hourly = rows.select(LEAD_VARIABLES).cast(pl.Float64).to_numpy()
        by_slot = hourly[hour].copy()
        by_slot[:, radiation] = hourly[hour + 1, radiation]
        grids[lead] = by_slot.reshape(len(days), SLOTS, len(LEAD_VARIABLES))
    return grids
