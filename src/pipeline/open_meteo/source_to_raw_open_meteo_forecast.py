"""Open-Meteo's ordinary forecast for the days a price forecast is made for.

One request a point, just before the price forecast that uses it. The answers go
to raw so that what a kept forecast was made from can be read again. There is no
bronze table: nothing else reads them.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import polars as pl

from analysis.jepx.weather import PAUSE_SECONDS, POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS
from common.http_scraper import RequestSpec
from common.raw_ingestion_log import append_ingestion_log_entry
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import gen_uuid, get_now_utc
from pipeline.open_meteo.open_meteo_common import OpenMeteoScraper, Span, stamp_of

logger = logging.getLogger(__name__)

DATASET_NAME = "open_meteo_forecast"
OBJECT_PREFIX = "raw/open_meteo/forecast"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"


@dataclass(frozen=True)
class IssuedForecast:
    """The weather forecast a price forecast is made with.

    ``rows`` has area_name, time (JST) and the variables; ``fetched_at`` is from
    before the first request, so nothing in it was known earlier than that.
    """

    rows: pl.DataFrame
    fetched_at: datetime
    raw_keys: tuple[str, ...]


def forecast_span(origin: date) -> Span:
    """The days after ``origin`` that read a weather forecast, and one more.

    Six days ahead is the last; its final slots read the midnight that ends it.
    """
    return origin + timedelta(days=1), origin + timedelta(days=max(LEADS))


def _request(area: str, span: Span) -> RequestSpec:
    latitude, longitude = POINTS[area]
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": span[0].isoformat(),
        "end_date": span[1].isoformat(),
        "hourly": ",".join(LEAD_VARIABLES),
        "timezone": "Asia/Tokyo",
    }
    return RequestSpec(method="GET", url=FORECAST_URL, params=params)


def _rows(body: bytes, area: str) -> pl.DataFrame:
    hourly = json.loads(body)["hourly"]
    return pl.DataFrame(
        {name: hourly[name] for name in ("time", *LEAD_VARIABLES)},
        schema_overrides=dict.fromkeys(LEAD_VARIABLES, pl.Float64),
    ).select(
        pl.lit(area).alias("area_name"),
        pl.col("time").str.to_datetime("%Y-%m-%dT%H:%M"),
        *LEAD_VARIABLES,
    )


def run_source_to_raw_open_meteo_forecast(
    storage_client: ObjectStorageClient,
    scraper: OpenMeteoScraper,
    bucket_name: str,
    origin: date,
    execution_id: str | None = None,
    pause_seconds: float = PAUSE_SECONDS,
) -> IssuedForecast:
    """Fetch and save the forecast of every point for the days after ``origin``."""
    execution_id = execution_id or gen_uuid()
    span = forecast_span(origin)
    fetched_at = get_now_utc().replace(microsecond=0)
    frames, keys = [], []
    for area in POINTS:
        body = scraper.scrape(_request(area, span), span)
        scope = f"{OBJECT_PREFIX}/origin_date={origin}/point={area}/"
        key = f"{scope}ingested_at={stamp_of(fetched_at)}/forecast.json"
        storage_client.upload_bytes(
            bucket_name=bucket_name,
            object_name=key,
            body=body,
            content_type="application/json",
        )
        append_ingestion_log_entry(
            storage_client,
            bucket_name,
            dataset=DATASET_NAME,
            ingested_at=fetched_at,
            file_hash=hashlib.sha256(body).hexdigest(),
            file_path=key,
            content_length=len(body),
            execution_id=execution_id,
            snapshot_date=fetched_at.astimezone(JST).date().isoformat(),
            scope_prefix=scope,
        )
        logger.info("Saved %s (%d bytes)", key, len(body))
        frames.append(_rows(body, area))
        keys.append(key)
        time.sleep(pause_seconds)
    return IssuedForecast(pl.concat(frames), fetched_at, tuple(keys))
