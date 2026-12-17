"""JMA (気象庁) forecast source-to-raw scraping and upload workflow.

Each office's latest forecast is a plain static JSON file, with no session or
consent flow:
  GET https://www.jma.go.jp/bosai/forecast/data/forecast/{office_code}.json

The API returns only the newest snapshot and has no archive, so a run that
misses an issuance (05:00 / 11:00 / 17:00 JST) loses that forecast for good.
That is why one office failing never stops the others, and why the run reports
every failure instead of raising on the first.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import append_ingestion_log_entry
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc

logger = logging.getLogger(__name__)

FORECAST_URL_TEMPLATE = (
    "https://www.jma.go.jp/bosai/forecast/data/forecast/{office_code}.json"
)
OBJECT_PREFIX = "raw/jma/forecast"
DATASET_NAME = "jma_forecast"

# Ten requests, so a short pause is enough (JEPX waits longer for one file).
OFFICE_INTERVAL_SECONDS = 1.0

JST = ZoneInfo("Asia/Tokyo")


@dataclass(frozen=True)
class JMAOffice:
    """The one office that stands for a power area, and the forecast area and
    AMeDAS station that stand for the office in silver."""

    area_name: str
    office_code: str
    office_name: str
    class10_code: str
    amedas_code: str
    city_name: str
    has_jepx_area_price: bool = True


# One office per power area, chosen as the one covering the area's largest
# demand centre. area_name is JEPX's spelling -- lowercase, cut from its
# area_price_<area> column names -- because silver joins to JEPX on it. JEPX
# has no Okinawa price. See docs/plan_jma_weather_forecast.md.
JMA_OFFICES: tuple[JMAOffice, ...] = (
    JMAOffice("hokkaido", "016000", "札幌管区気象台", "016010", "14163", "札幌"),
    JMAOffice("tohoku", "040000", "仙台管区気象台", "040010", "34392", "仙台"),
    JMAOffice("tokyo", "130000", "気象庁", "130010", "44132", "東京"),
    JMAOffice("hokuriku", "170000", "金沢地方気象台", "170010", "56227", "金沢"),
    JMAOffice("chubu", "230000", "名古屋地方気象台", "230010", "51106", "名古屋"),
    JMAOffice("kansai", "270000", "大阪管区気象台", "270000", "62078", "大阪"),
    JMAOffice("chugoku", "340000", "広島地方気象台", "340010", "67437", "広島"),
    JMAOffice("shikoku", "370000", "高松地方気象台", "370000", "72086", "高松"),
    JMAOffice("kyushu", "400000", "福岡管区気象台", "400010", "82182", "福岡"),
    JMAOffice(
        "okinawa",
        "471000",
        "沖縄気象台",
        "471010",
        "91197",
        "那覇",
        has_jepx_area_price=False,
    ),
)


def _office_prefix(office_code: str) -> str:
    return f"{OBJECT_PREFIX}/office={office_code}/"


def _resolve_snapshot_prefix(office_code: str, ingested_at: datetime) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return f"{_office_prefix(office_code)}ingested_at={ts}"


def _resolve_manifest_key(office_code: str) -> str:
    return f"{OBJECT_PREFIX}/manifests/office={office_code}/latest.json"


@dataclass(frozen=True)
class JMAForecastConfig:
    """Configuration for downloading JMA forecast JSON files."""

    url_template: str = FORECAST_URL_TEMPLATE
    timeout_seconds: int = 30


@dataclass(frozen=True)
class JMAScrapedRawObject:
    """One office's forecast JSON, ready for raw storage."""

    body: bytes
    etag: str | None = None
    last_modified: str | None = None
    content_type: str = "application/json"


class JMAForecastScraper(BaseHttpScraper):
    """HTTP scraper for the per-office forecast JSON.

    A simple static-file GET, so prepare() is left as the base no-op. The URL
    is keyed by office rather than by time, so scrape() takes the office code
    and build_request() is not used.
    """

    def __init__(
        self,
        config: JMAForecastConfig | None = None,
        session=None,
    ) -> None:
        self.config = config or JMAForecastConfig()
        super().__init__(
            timeout_seconds=self.config.timeout_seconds,
            session=session,
        )

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError(
            "The forecast URL is keyed by office, not by time; use scrape()"
        )

    def scrape(self, office_code: str) -> JMAScrapedRawObject:
        """Download one office's forecast, refusing anything that is not JSON.

        A maintenance or error page would otherwise be saved as a snapshot and
        only fail later, in bronze, after the manifest already points at it.
        """
        spec = RequestSpec(
            method="GET",
            url=self.config.url_template.format(office_code=office_code),
        )
        response = self._execute(spec)
        reject_html_body(response.content, source=spec.url)
        try:
            json.loads(response.content)
        except ValueError as exc:
            raise ValueError(f"{spec.url} did not return valid JSON") from exc
        return JMAScrapedRawObject(
            body=response.content,
            etag=response.headers.get("ETag"),
            last_modified=response.headers.get("Last-Modified"),
        )


@dataclass(frozen=True)
class JMAOfficeResult:
    """What happened to one office in a run."""

    office_code: str
    status: Literal["saved", "skipped", "failed"]
    sha256: str | None = None
    snapshot_prefix: str | None = None
    error: str | None = None


def _previous_sha256(manifest_bytes: bytes | None, office_code: str) -> str | None:
    """The hash the last save recorded, or None when there is no usable manifest.

    An unreadable manifest (a partial write, a hand edit) counts as absent.
    Skipping on it would drop a forecast that cannot be fetched again, whereas
    saving anew costs one duplicate snapshot.
    """
    if manifest_bytes is None:
        return None
    try:
        manifest = json.loads(manifest_bytes)
    except ValueError:
        manifest = None
    sha256 = manifest.get("sha256") if isinstance(manifest, dict) else None
    if not isinstance(sha256, str):
        logger.warning(
            "JMA forecast manifest for office %s is unreadable, saving anew",
            office_code,
        )
        return None
    return sha256


def _snapshot_office(
    *,
    office: JMAOffice,
    storage_client: ObjectStorageClient,
    scraper: JMAForecastScraper,
    bucket_name: str,
    execution_id: str,
    clock: Callable[[], datetime],
) -> JMAOfficeResult:
    """Save one office's forecast unless it is unchanged since the last save."""
    office_code = office.office_code
    scraped = scraper.scrape(office_code)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_key = _resolve_manifest_key(office_code)
    manifest_bytes = storage_client.get_object_or_none(bucket_name, manifest_key)
    if _previous_sha256(manifest_bytes, office_code) == sha256:
        logger.info(
            "JMA forecast unchanged (office=%s, sha256=%.8s), skipping save",
            office_code,
            sha256,
        )
        return JMAOfficeResult(office_code, "skipped", sha256=sha256)

    ingested_at = clock()
    snapshot_prefix = _resolve_snapshot_prefix(office_code, ingested_at)
    object_key = f"{snapshot_prefix}/forecast.json"

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )

    metadata: dict[str, str | int | None] = {
        "source_url": scraper.config.url_template.format(office_code=office_code),
        "ingested_at": ingested_at.isoformat(),
        "office_code": office_code,
        "sha256": sha256,
        "content_length": len(scraped.body),
        "etag": scraped.etag,
        "last_modified": scraped.last_modified,
    }
    metadata_bytes = json.dumps(metadata, ensure_ascii=False, indent=2).encode()
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=f"{snapshot_prefix}/metadata.json",
        body=metadata_bytes,
        content_type="application/json",
    )

    # scope_prefix keeps one latest row per office: the ten offices share one
    # dataset name and one fetch date, so the default scope would let each
    # office clear the one before it.
    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=DATASET_NAME,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        snapshot_date=ingested_at.astimezone(JST).date().isoformat(),
        etag=scraped.etag,
        last_modified=scraped.last_modified,
        scope_prefix=_office_prefix(office_code),
    )

    # Last, so the manifest means "snapshot and log row both written". If the
    # log append failed, the manifest still names the previous hash and the
    # next run saves the forecast again instead of skipping it forever.
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=manifest_key,
        body=metadata_bytes,
        content_type="application/json",
    )

    logger.info(
        "JMA forecast saved: office=%s, sha256=%.8s, prefix=%s",
        office_code,
        sha256,
        snapshot_prefix,
    )
    return JMAOfficeResult(
        office_code, "saved", sha256=sha256, snapshot_prefix=snapshot_prefix
    )


def run_source_to_raw_jma_forecast(
    storage_client: ObjectStorageClient,
    scraper: JMAForecastScraper,
    bucket_name: str,
    offices: tuple[JMAOffice, ...] = JMA_OFFICES,
    execution_id: str | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = get_now_utc,
) -> list[JMAOfficeResult]:
    """Fetch every office's forecast, saving each one that has changed.

    An office that fails (HTTP error, an HTML or non-JSON body, a storage
    error) is recorded as failed and the run moves on: the other offices'
    forecasts are as perishable as that one's. The caller decides what a
    failure means for the exit code.
    """
    # The orchestrator passes its run id so the log rows name the run that
    # fetched them; a standalone scrape is its own one-step run.
    execution_id = execution_id or gen_uuid()

    results: list[JMAOfficeResult] = []
    for index, office in enumerate(offices):
        if index:
            sleep(OFFICE_INTERVAL_SECONDS)
        try:
            result = _snapshot_office(
                office=office,
                storage_client=storage_client,
                scraper=scraper,
                bucket_name=bucket_name,
                execution_id=execution_id,
                clock=clock,
            )
        except Exception as exc:
            # exc_info: the run swallows the exception to keep going, so the
            # traceback here is the only place a coding error shows up.
            logger.warning(
                "JMA forecast failed: office=%s: %s",
                office.office_code,
                exc,
                exc_info=True,
            )
            result = JMAOfficeResult(office.office_code, "failed", error=str(exc))
        results.append(result)
    return results
