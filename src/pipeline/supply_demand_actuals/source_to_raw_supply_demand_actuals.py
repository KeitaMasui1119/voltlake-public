"""supply_demand_actuals source-to-raw scraping and upload workflow.

Tohoku, Chugoku and Shikoku each publish a single DATE,TIME,実績(万kW) CSV
(Shikoku with a 供給力想定値 column too) covering one calendar year, growing
by one day's rows daily; the URLs are in ``supply_demand_actuals_common.py``:
  GET <company url_template with {year}>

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

import requests

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    append_ingestion_log_entry,
)
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SdaCompany,
    get_company,
)

logger = logging.getLogger(__name__)

HTTP_NOT_FOUND = 404


class YearNotPublishedError(LookupError):
    """The site has no file for this year (yet): it answered 404."""


# resolve_default_target_date() moved to common/utils.py (shared by every
# denki-yohou dataset).


def _resolve_snapshot_prefix(
    company: SdaCompany, year: int, ingested_at: datetime
) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return f"{company.object_prefix}/year={year}/ingested_at={ts}"


def _resolve_manifest_key(company: SdaCompany, year: int) -> str:
    return f"{company.object_prefix}/manifests/year={year}/latest.json"


@dataclass(frozen=True)
class ScrapedRawObject:
    """A scraped supply_demand_actuals year CSV, ready for raw storage."""

    file_name: str
    body: bytes
    content_type: str = "text/csv"


class SupplyDemandActualsScraper(BaseHttpScraper):
    """HTTP scraper for one company's supply_demand_actuals year CSV.

    A simple static-file GET keyed by calendar year; no session/disclaimer
    flow is required, so prepare() is left as the base no-op.
    """

    def __init__(self, company: str, session=None, timeout_seconds: int = 30) -> None:
        super().__init__(timeout_seconds=timeout_seconds, session=session)
        self.company = get_company(company)

    def build_request(self, target_at: datetime) -> RequestSpec:
        year = target_at.year
        url = self.company.url(year)
        return RequestSpec(method="GET", url=url)

    def scrape(self, year: int) -> ScrapedRawObject:
        """Download one year's CSV; a 404 raises ``YearNotPublishedError``."""
        target_at = datetime(year, 1, 1, tzinfo=UTC)
        try:
            response = self.fetch_response(target_at)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != HTTP_NOT_FOUND:
                raise
            raise YearNotPublishedError(
                f"{self.build_request(target_at).url} answered 404 (year={year})"
            ) from exc
        reject_html_body(
            response.content,
            source=f"{self.build_request(target_at).url} (year={year})",
            hint="The site may be serving an error page in place of the CSV.",
        )
        file_name = self.company.file_name(year)
        return ScrapedRawObject(file_name=file_name, body=response.content)


@dataclass(frozen=True)
class SnapshotResult:
    """Result of a supply_demand_actuals raw snapshot attempt."""

    skipped: bool
    bucket_name: str
    year: int
    sha256: str
    content_length: int
    manifest_key: str
    ingestion_log_key: str
    snapshot_prefix: str | None = None


def run_source_to_raw_supply_demand_actuals(
    storage_client: ObjectStorageClient,
    scraper: SupplyDemandActualsScraper,
    bucket_name: str,
    year: int,
    company: str,
    execution_id: str | None = None,
) -> SnapshotResult:
    """Download one company's supply_demand_actuals year CSV and save a raw
    snapshot only when the content has changed since the last snapshot for
    this year (SHA256 comparison via a per-year manifest) -- the file grows
    by one day's rows daily, so this naturally saves a new snapshot on
    every run until the year is complete.
    """
    # The orchestrator passes its run id so the log row names the run that
    # fetched the file; a standalone scrape is its own one-step run.
    execution_id = execution_id or gen_uuid()
    spec = get_company(company)
    manifest_key = _resolve_manifest_key(spec, year)

    scraped = scraper.scrape(year)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_bytes = storage_client.get_object_or_none(bucket_name, manifest_key)
    if manifest_bytes is not None:
        previous_hash = json.loads(manifest_bytes).get("sha256")
        if previous_hash == sha256:
            logger.info(
                "%s supply_demand_actuals snapshot unchanged "
                "(year=%s, sha256=%.8s), skipping save",
                spec.label,
                year,
                sha256,
            )
            return SnapshotResult(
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
    snapshot_prefix = _resolve_snapshot_prefix(spec, year, ingested_at)
    object_key = f"{snapshot_prefix}/{scraped.file_name}"

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )

    metadata: dict[str, str | int | None] = {
        "source_url": spec.url(year),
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
        dataset=spec.dataset_name,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        fiscal_year=year,
    )

    logger.info(
        "%s supply_demand_actuals snapshot saved: year=%s, sha256=%.8s, prefix=%s",
        spec.label,
        year,
        sha256,
        snapshot_prefix,
    )

    return SnapshotResult(
        skipped=False,
        bucket_name=bucket_name,
        year=year,
        sha256=sha256,
        content_length=len(scraped.body),
        manifest_key=manifest_key,
        ingestion_log_key=DEFAULT_INGESTION_LOG_KEY,
        snapshot_prefix=snapshot_prefix,
    )
