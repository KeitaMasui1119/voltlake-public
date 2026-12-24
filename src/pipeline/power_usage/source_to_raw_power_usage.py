"""power_usage (でんき予報 daily snapshot) source-to-raw scraping and upload.

Each company's snapshot is a plain static file keyed by date, with no session
or disclaimer flow (unlike OCCTO), e.g. Hokuriku's
  GET https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{YYYYMMDD}.csv
Where each company's file lives is ``pipeline/power_usage/power_usage_common.AREAS``.

Chubu keeps only recent days at its daily URL (from 2024-09-23) and bundles
older days one ZIP per month; Hokkaido keeps about one day and bundles the rest
one ZIP per quarter. When the daily URL answers 404 for a company
that has such a ZIP, the day's CSV is taken out of the ZIP and saved under the
same key as a daily download, so bronze never sees the difference. A ZIP is
fetched once per scraper and period, not once per day.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime

import requests

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    append_ingestion_log_entry,
)
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid
from pipeline.power_usage.power_usage_common import PowerUsageArea

logger = logging.getLogger(__name__)

HTTP_NOT_FOUND = 404


# resolve_default_target_date() lives in common/utils.py (shared by every
# denki-yohou dataset). The rationale for "yesterday": today's snapshot is a
# live, still-updating view (observed: a mid-day fetch has empty values for the
# remaining hours of today and for tomorrow's forecast blocks -- see
# docs/architecture/data_model.md 3.1). A date's file only becomes fully
# finalized shortly after midnight JST the following day (observed UPDATE
# timestamps like "2020/04/02 00:10 UPDATE" for Hokuriku's 2020-04-01 snapshot).


def _resolve_snapshot_prefix(
    config: PowerUsageArea, target_date: date, ingested_at: datetime
) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return (
        f"{config.object_prefix}/target_date={target_date.isoformat()}/ingested_at={ts}"
    )


def _resolve_manifest_key(config: PowerUsageArea, target_date: date) -> str:
    return (
        f"{config.object_prefix}/manifests/target_date={target_date.isoformat()}"
        "/latest.json"
    )


@dataclass(frozen=True)
class PowerUsageScrapedRawObject:
    """One day's snapshot CSV, ready for raw storage."""

    file_name: str
    body: bytes
    source_url: str  # for a ZIP: the ZIP's URL and, after "!", the member
    content_type: str = "text/csv"


class PowerUsageScraper(BaseHttpScraper):
    """HTTP scraper for one company's daily power_usage snapshot CSV.

    A simple static-file GET keyed by date; no session or disclaimer flow, so
    prepare() is left as the base no-op.
    """

    def __init__(
        self,
        area: PowerUsageArea,
        session=None,
        timeout_seconds: int = 30,
    ) -> None:
        self.area = area
        self._zip_cache: dict[str, bytes] = {}
        super().__init__(timeout_seconds=timeout_seconds, session=session)

    def build_request(self, target_at: datetime) -> RequestSpec:
        target_date = target_at.date() if isinstance(target_at, datetime) else target_at
        return RequestSpec(method="GET", url=self.area.url(target_date))

    def scrape(self, target_date: date) -> PowerUsageScrapedRawObject:
        target_at = datetime.combine(target_date, datetime.min.time(), tzinfo=UTC)
        url = self.build_request(target_at).url
        try:
            response = self.fetch_response(target_at)
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            monthly = self.area.monthly_zip(target_date)
            if monthly is None or status != HTTP_NOT_FOUND:
                raise
            return self._scrape_from_monthly_zip(target_date, *monthly)

        reject_html_body(
            response.content,
            source=f"{url} (target_date={target_date.isoformat()})",
            hint="The date may not be published yet.",
        )
        return PowerUsageScrapedRawObject(
            file_name=self.area.file_name(target_date),
            body=response.content,
            source_url=url,
        )

    def _scrape_from_monthly_zip(
        self, target_date: date, zip_url: str, member: str
    ) -> PowerUsageScrapedRawObject:
        if zip_url not in self._zip_cache:
            response = self._execute(RequestSpec(method="GET", url=zip_url))
            self._zip_cache[zip_url] = response.content
        try:
            with zipfile.ZipFile(io.BytesIO(self._zip_cache[zip_url])) as archive:
                body = archive.read(member)
        except zipfile.BadZipFile as exc:
            raise ValueError(f"{zip_url} is not a ZIP file") from exc
        except KeyError as exc:
            raise ValueError(f"{zip_url} has no {member}") from exc
        source = f"{zip_url}!{member}"
        reject_html_body(body, source=source)
        return PowerUsageScrapedRawObject(
            file_name=self.area.file_name(target_date),
            body=body,
            source_url=source,
        )


@dataclass(frozen=True)
class PowerUsageSnapshotResult:
    """Result of one raw snapshot attempt."""

    skipped: bool
    bucket_name: str
    target_date: date
    sha256: str
    content_length: int
    manifest_key: str
    ingestion_log_key: str
    snapshot_prefix: str | None = None


def run_source_to_raw_power_usage(
    storage_client: ObjectStorageClient,
    scraper: PowerUsageScraper,
    bucket_name: str,
    target_date: date,
    execution_id: str | None = None,
) -> PowerUsageSnapshotResult:
    """Download one day's snapshot of the scraper's company and save it to raw
    only when the content has changed since the last snapshot for this date
    (SHA256 comparison via a per-date manifest).
    """
    config = scraper.area
    # The orchestrator passes its run id so the log row names the run that
    # fetched the file; a standalone scrape is its own one-step run.
    execution_id = execution_id or gen_uuid()
    manifest_key = _resolve_manifest_key(config, target_date)

    scraped = scraper.scrape(target_date)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_bytes = storage_client.get_object_or_none(bucket_name, manifest_key)
    if manifest_bytes is not None:
        previous_hash = json.loads(manifest_bytes).get("sha256")
        if previous_hash == sha256:
            logger.info(
                "%s snapshot unchanged (target_date=%s, sha256=%.8s), skipping save",
                config.label,
                target_date,
                sha256,
            )
            return PowerUsageSnapshotResult(
                skipped=True,
                bucket_name=bucket_name,
                target_date=target_date,
                sha256=sha256,
                content_length=len(scraped.body),
                manifest_key=manifest_key,
                ingestion_log_key=DEFAULT_INGESTION_LOG_KEY,
                snapshot_prefix=None,
            )

    ingested_at = datetime.now(UTC)
    snapshot_prefix = _resolve_snapshot_prefix(config, target_date, ingested_at)
    object_key = f"{snapshot_prefix}/{scraped.file_name}"

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )

    metadata: dict[str, str | int | None] = {
        "source_url": scraped.source_url,
        "ingested_at": ingested_at.isoformat(),
        "target_date": target_date.isoformat(),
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
        dataset=config.dataset_name,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        snapshot_date=target_date.isoformat(),
    )

    logger.info(
        "%s snapshot saved: target_date=%s, sha256=%.8s, prefix=%s",
        config.label,
        target_date,
        sha256,
        snapshot_prefix,
    )

    return PowerUsageSnapshotResult(
        skipped=False,
        bucket_name=bucket_name,
        target_date=target_date,
        sha256=sha256,
        content_length=len(scraped.body),
        manifest_key=manifest_key,
        ingestion_log_key=DEFAULT_INGESTION_LOG_KEY,
        snapshot_prefix=snapshot_prefix,
    )
