"""Open-Meteo's history of forecasts: source to raw, one point and month a request.

Every run fetches the months that were not settled yet when they were last
fetched: in daily use the current one, so four requests. The first run fetches
everything since 2024-02, about 140 requests in 40 minutes, and a run that
stopped goes on where it was, because each answer is saved and logged at once.

One request at a time: the service refuses concurrent ones, and a period longer
than a month does not arrive before the timeout.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import polars as pl

from analysis.jepx.weather import PAUSE_SECONDS, POINTS, PREVIOUS_RUNS_URL
from analysis.jepx.weather_leads import FIRST_DAY, lead_params, month_spans
from common.http_scraper import RequestSpec
from common.raw_ingestion_log import append_ingestion_log_entry, load_ingestion_log
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import gen_uuid
from pipeline.open_meteo.open_meteo_common import (
    LeadsObject,
    OpenMeteoScraper,
    Span,
)

logger = logging.getLogger(__name__)

DATASET_NAME = "open_meteo_forecast_leads"


def request_for(area: str, span: Span) -> RequestSpec:
    """One point's forecasts, 2 to 7 days ahead, for a span of days."""
    return RequestSpec(
        method="GET", url=PREVIOUS_RUNS_URL, params=lead_params(area, span)
    )


def months_to_fetch(
    first_day: date, last_day: date, finished: Collection[tuple[str, date]]
) -> list[tuple[str, Span]]:
    """Each point and month in the period, oldest first, but the finished ones."""
    return [
        (area, span)
        for span in month_spans(first_day, last_day)
        for area in POINTS
        if (area, span[0].replace(day=1)) not in finished
    ]


def _finished_months(
    client: ObjectStorageClient, bucket_name: str
) -> set[tuple[str, date]]:
    """The point-months whose every value was settled when they were fetched.

    Read from the ingestion log rather than the stored keys: an answer that was
    saved but not logged never reaches bronze, so it must be fetched again.
    """
    log = load_ingestion_log(client, bucket_name)
    if log.is_empty():
        return set()
    keys = log.filter(pl.col("dataset") == DATASET_NAME)["file_path"].to_list()
    saved = [LeadsObject.from_key(key) for key in keys]
    return {(item.area, item.month) for item in saved if item.is_finished}


@dataclass(frozen=True)
class LeadsFetchResult:
    """The raw keys saved by one run."""

    saved_keys: tuple[str, ...]


def run_source_to_raw_open_meteo_forecast_leads(
    storage_client: ObjectStorageClient,
    scraper: OpenMeteoScraper,
    bucket_name: str,
    execution_id: str | None = None,
    first_day: date = FIRST_DAY,
    pause_seconds: float = PAUSE_SECONDS,
) -> LeadsFetchResult:
    """Save every point-month that is not finished, through tomorrow (JST)."""
    execution_id = execution_id or gen_uuid()
    tomorrow = datetime.now(UTC).astimezone(JST).date() + timedelta(days=1)
    finished = _finished_months(storage_client, bucket_name)
    saved_keys: list[str] = []
    for area, span in months_to_fetch(first_day, tomorrow, finished):
        # Taken before the request: what was settled by then is settled in the
        # answer, however long it takes.
        fetched_at = datetime.now(UTC).replace(microsecond=0)
        body = scraper.scrape(request_for(area, span), span)
        saved = LeadsObject(area, span[0].replace(day=1), fetched_at)
        storage_client.upload_bytes(
            bucket_name=bucket_name,
            object_name=saved.key,
            body=body,
            content_type="application/json",
        )
        append_ingestion_log_entry(
            storage_client,
            bucket_name,
            dataset=DATASET_NAME,
            ingested_at=fetched_at,
            file_hash=hashlib.sha256(body).hexdigest(),
            file_path=saved.key,
            content_length=len(body),
            execution_id=execution_id,
            snapshot_date=fetched_at.astimezone(JST).date().isoformat(),
            scope_prefix=saved.scope_prefix,
        )
        logger.info("Saved %s (%d bytes)", saved.key, len(body))
        saved_keys.append(saved.key)
        time.sleep(pause_seconds)
    return LeadsFetchResult(tuple(saved_keys))
