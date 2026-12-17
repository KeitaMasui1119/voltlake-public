"""Shikoku supply_demand_actuals source-to-raw scraping and upload workflow.

Shikoku publishes a single DATE,TIME,実績(万kW),供給力想定値(万kW) CSV
covering one calendar year, growing by one day's rows daily:
  GET https://www.yonden.co.jp/nw/denkiyoho/csv/juyo_shikoku_{year}.csv

Unlike Hokuriku's per-day URL, there is no way to fetch a single day
directly: the whole current year's file must be downloaded each run (same
shape as JEPX's fiscal-year CSV), so raw snapshots are keyed by year, not
by date. The file's latest row is consistently yesterday's (today has not
fully elapsed / been finalized and published yet), confirmed live.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    append_ingestion_log_entry,
)
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid

logger = logging.getLogger(__name__)

DOWNLOAD_URL_TEMPLATE = (
    "https://www.yonden.co.jp/nw/denkiyoho/csv/juyo_shikoku_{year}.csv"
)
FILE_NAME_TEMPLATE = "juyo_shikoku_{year}.csv"
OBJECT_PREFIX = "raw/supply_demand_actuals/shikoku"
DATASET_NAME = "supply_demand_actuals_shikoku"


# resolve_default_target_date() moved to common/utils.py (shared by every
# denki-yohou dataset).


def _resolve_snapshot_prefix(year: int, ingested_at: datetime) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return f"{OBJECT_PREFIX}/year={year}/ingested_at={ts}"


def _resolve_manifest_key(year: int) -> str:
    return f"{OBJECT_PREFIX}/manifests/year={year}/latest.json"


@dataclass(frozen=True)
class ShikokuScrapedRawObject:
    """Represents a scraped Shikoku supply_demand_actuals CSV, ready for raw storage."""

    file_name: str
    body: bytes
    content_type: str = "text/csv"


class ShikokuSupplyDemandActualsScraper(BaseHttpScraper):
    """HTTP scraper for Shikoku's supply_demand_actuals year CSV.

    A simple static-file GET keyed by calendar year; no session/disclaimer
    flow is required, so prepare() is left as the base no-op.
    """

    def __init__(self, session=None, timeout_seconds: int = 30) -> None:
        super().__init__(timeout_seconds=timeout_seconds, session=session)

    def build_request(self, target_at: datetime) -> RequestSpec:
        year = target_at.year
        url = DOWNLOAD_URL_TEMPLATE.format(year=year)
        return RequestSpec(method="GET", url=url)

    def scrape(self, year: int) -> ShikokuScrapedRawObject:
        target_at = datetime(year, 1, 1, tzinfo=UTC)
        response = self.fetch_response(target_at)
        reject_html_body(
            response.content,
            source=f"{self.build_request(target_at).url} (year={year})",
            hint="The site may be serving an error page in place of the CSV.",
        )
        file_name = FILE_NAME_TEMPLATE.format(year=year)
        return ShikokuScrapedRawObject(file_name=file_name, body=response.content)


@dataclass(frozen=True)
class ShikokuSnapshotResult:
    """Result of a Shikoku supply_demand_actuals raw snapshot attempt."""

    skipped: bool
    bucket_name: str
    year: int
    sha256: str
    content_length: int
    manifest_key: str
    ingestion_log_key: str
    snapshot_prefix: str | None = None


def run_source_to_raw_supply_demand_actuals_shikoku(
    storage_client: ObjectStorageClient,
    scraper: ShikokuSupplyDemandActualsScraper,
    bucket_name: str,
    year: int,
    execution_id: str | None = None,
) -> ShikokuSnapshotResult:
    """Download Shikoku's supply_demand_actuals year CSV and save a raw
    snapshot only when the content has changed since the last snapshot for
    this year (SHA256 comparison via a per-year manifest) -- the file grows
    by one day's rows daily, so this naturally saves a new snapshot on
    every run until the year is complete.
    """
    # The orchestrator passes its run id so the log row names the run that
    # fetched the file; a standalone scrape is its own one-step run.
    execution_id = execution_id or gen_uuid()
    manifest_key = _resolve_manifest_key(year)

    scraped = scraper.scrape(year)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_bytes = storage_client.get_object_or_none(bucket_name, manifest_key)
    if manifest_bytes is not None:
        previous_hash = json.loads(manifest_bytes).get("sha256")
        if previous_hash == sha256:
            logger.info(
                "Shikoku supply_demand_actuals snapshot unchanged "
                "(year=%s, sha256=%.8s), skipping save",
                year,
                sha256,
            )
            return ShikokuSnapshotResult(
                skipped=True,
                bucket_name=bucket_name,
                year=year,
                sha256=sha256,
                content_length=len(scraped.body),
                manifest_key=manifest_key,
                ingestion_log_key=DEFAULT_INGESTION_LOG_KEY,
                snapshot_prefix=None,
            )

    ingested_at = datetime.now(UTC)
    snapshot_prefix = _resolve_snapshot_prefix(year, ingested_at)
    object_key = f"{snapshot_prefix}/{scraped.file_name}"

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )

    metadata: dict[str, str | int | None] = {
        "source_url": DOWNLOAD_URL_TEMPLATE.format(year=year),
        "ingested_at": ingested_at.isoformat(),
        "year": year,
        "sha256": sha256,
        "content_length": len(scraped.body),
    }
    metadata_bytes = json.dumps(metadata, ensure_ascii=False, indent=2).encode()

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=f"{snapshot_prefix}/metadata.json",
        body=metadata_bytes,
        content_type="application/json",
    )
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=manifest_key,
        body=metadata_bytes,
        content_type="application/json",
    )

    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=DATASET_NAME,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        fiscal_year=year,
    )

    logger.info(
        "Shikoku supply_demand_actuals snapshot saved: year=%s, sha256=%.8s, prefix=%s",
        year,
        sha256,
        snapshot_prefix,
    )

    return ShikokuSnapshotResult(
        skipped=False,
        bucket_name=bucket_name,
        year=year,
        sha256=sha256,
        content_length=len(scraped.body),
        manifest_key=manifest_key,
        ingestion_log_key=DEFAULT_INGESTION_LOG_KEY,
        snapshot_prefix=snapshot_prefix,
    )
