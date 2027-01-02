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
import json
import logging
import time
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import polars as pl
import requests

from analysis.jepx.weather import PAUSE_SECONDS, POINTS, PREVIOUS_RUNS_URL
from analysis.jepx.weather_leads import FIRST_DAY, lead_params, month_spans
from common.http_scraper import (
    BaseHttpScraper,
    RequestSpec,
    RetryPolicy,
    reject_html_body,
)
from common.raw_ingestion_log import append_ingestion_log_entry, load_ingestion_log
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import gen_uuid
from pipeline.open_meteo.open_meteo_common import LeadsObject

logger = logging.getLogger(__name__)

DATASET_NAME = "open_meteo_forecast_leads"
TIMEOUT_SECONDS = 60
# The limit is per minute and per address, and a request that timed out here can
# still be running at the server, which refuses concurrent ones.
RETRY_POLICY = RetryPolicy(base_delay_seconds=60.0)
HOURS = 24
Span = tuple[date, date]


def _check_answer(body: bytes, area: str, span: Span) -> None:
    """Refuse an answer that lacks a series or is not for the hours asked for.

    Saved, it would mark the month as fetched and leave a gap in bronze.
    """
    hourly = json.loads(body)["hourly"]
    days = (span[1] - span[0]).days + 1
    first = datetime.combine(span[0], datetime.min.time())
    expected = [
        (first + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M")
        for i in range(days * HOURS)
    ]
    what = f"{area} {span[0]}..{span[1]}"
    if hourly["time"] != expected:
        raise ValueError(f"Open-Meteo answered with other hours than {what}")
    for name in lead_params(area, span)["hourly"].split(","):
        if len(hourly.get(name, ())) != len(expected):
            raise ValueError(f"Open-Meteo answered without a whole {name} for {what}")


class OpenMeteoLeadsScraper(BaseHttpScraper):
    """Downloads one point's forecasts, 2 to 7 days ahead, for a span of days."""

    def __init__(self, session: requests.Session | None = None) -> None:
        super().__init__(
            timeout_seconds=TIMEOUT_SECONDS, session=session, retry_policy=RETRY_POLICY
        )

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError("The request is for a point and a span; use scrape()")

    def scrape(self, area: str, span: Span) -> bytes:
        spec = RequestSpec(
            method="GET", url=PREVIOUS_RUNS_URL, params=lead_params(area, span)
        )
        body = self._execute(spec).content
        reject_html_body(body, source=spec.url)
        _check_answer(body, area, span)
        return body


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
    scraper: OpenMeteoLeadsScraper,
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
        body = scraper.scrape(area, span)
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
