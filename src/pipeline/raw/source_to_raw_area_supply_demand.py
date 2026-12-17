"""Area supply-demand (eria_jukyu) source-to-raw scraping and upload workflow.

Each company publishes one CSV per area and month (see
``pipeline/area_supply_demand_common.py`` for where). The current month's file
grows daily, and a month's figures are corrected during the following month, so
every run fetches the current month and the one before it, and saves a
snapshot only when a file's content changed (SHA256 against a per-month
manifest). Unlike the JMA forecast nothing is lost by a missed run: every
month stays published.

A month the site does not have yet (a 404, or a ZIP without it) is "not
published" rather than failed, as long as no later month of the run was found:
on the first of a month the new file may not be out, and Tohoku publishes a
month only weeks after it ends. A missing month before a found one is a gap,
and a run that finds no month at all most likely means the URL moved; both
stay failures.

Chubu keeps only the current month at its monthly URL and moves older months
into one ZIP per fiscal year. The CSV is taken out of the ZIP and saved under
the same key as any other company's, so bronze never sees the difference.

Design: docs/design/area-supply-demand.md.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import zipfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

import requests

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import append_ingestion_log_entry
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc
from pipeline.area_supply_demand_common import (
    AREAS,
    OBJECT_PREFIX,
    AreaConfig,
    iter_months,
    month_of,
    previous_month,
)
from pipeline.raw.source_to_raw_jma_forecast import JST

logger = logging.getLogger(__name__)

HTTP_NOT_FOUND = 404


class MonthNotPublishedError(LookupError):
    """The site has no file for this month (yet): a 404, or a ZIP without it."""


@dataclass(frozen=True)
class ScrapedMonth:
    """One month's CSV, ready for raw storage."""

    file_name: str
    body: bytes
    source_url: str  # for a ZIP: the ZIP's URL; file_name says which member
    content_type: str = "text/csv"


def _month_prefix(area: str, ym: str) -> str:
    return f"{OBJECT_PREFIX}/{area}/month={ym}/"


def _resolve_snapshot_prefix(area: str, ym: str, ingested_at: datetime) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return f"{_month_prefix(area, ym)}ingested_at={ts}"


def _resolve_manifest_key(area: str, ym: str) -> str:
    return f"{OBJECT_PREFIX}/manifests/{area}/month={ym}/latest.json"


class AreaSupplyDemandScraper(BaseHttpScraper):
    """HTTP scraper for one company's monthly eria_jukyu CSV.

    A plain GET of a static file, so prepare() stays the base no-op. The URL is
    keyed by area and month rather than by time, so scrape() takes both and
    build_request() is not used.
    """

    def __init__(self, session=None, timeout_seconds: int = 60) -> None:
        super().__init__(timeout_seconds=timeout_seconds, session=session)

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError(
            "The file is keyed by area and month, not by time; use scrape()"
        )

    def scrape(self, config: AreaConfig, ym: str) -> ScrapedMonth:
        """Download one month's CSV, falling back to the fiscal-year ZIP.

        The fallback is only for a company that has a ZIP and answered 404 for
        the monthly URL: any other failure (a 500, a timeout) is not "the month
        moved", and is raised as it is. A 404 with nowhere else to look raises
        MonthNotPublishedError.
        """
        url = config.url(ym)
        try:
            response = self._execute(RequestSpec(method="GET", url=url))
        except requests.HTTPError as exc:
            if not _is_not_found(exc):
                raise
            zip_url = config.zip_url(ym)
            if zip_url is None:
                raise MonthNotPublishedError(f"{url} answered 404 ({ym})") from exc
            return self._scrape_from_zip(config, ym, zip_url)

        reject_html_body(
            response.content, source=url, hint="The site may be serving an error page."
        )
        return ScrapedMonth(
            file_name=config.file_name(ym), body=response.content, source_url=url
        )

    def _scrape_from_zip(
        self, config: AreaConfig, ym: str, zip_url: str
    ) -> ScrapedMonth:
        try:
            response = self._execute(RequestSpec(method="GET", url=zip_url))
        except requests.HTTPError as exc:
            if not _is_not_found(exc):
                raise
            raise MonthNotPublishedError(f"{zip_url} answered 404 ({ym})") from exc
        file_name = config.file_name(ym)
        try:
            with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                body = archive.read(file_name)
        except zipfile.BadZipFile as exc:
            raise ValueError(f"{zip_url} is not a ZIP file") from exc
        except KeyError as exc:
            raise MonthNotPublishedError(f"{zip_url} has no {file_name}") from exc
        reject_html_body(body, source=f"{zip_url}!{file_name}")
        return ScrapedMonth(file_name=file_name, body=body, source_url=zip_url)


def _is_not_found(exc: requests.HTTPError) -> bool:
    return exc.response is not None and exc.response.status_code == HTTP_NOT_FOUND


@dataclass(frozen=True)
class MonthResult:
    """What happened to one month in a run.

    ``not_published``: the site has no file for the month yet, and no later
    month of the run was found either (see the module docstring).
    """

    area: str
    ym: str
    status: Literal["saved", "skipped", "failed", "not_published"]
    sha256: str | None = None
    snapshot_prefix: str | None = None
    error: str | None = None


def _previous_sha256(manifest_bytes: bytes | None) -> str | None:
    """The hash the last save recorded, or None without a usable manifest.

    An unreadable manifest counts as absent: skipping on it would drop a month
    that changed, whereas saving anew costs one duplicate snapshot.
    """
    if manifest_bytes is None:
        return None
    try:
        manifest = json.loads(manifest_bytes)
    except ValueError:
        return None
    sha256 = manifest.get("sha256") if isinstance(manifest, dict) else None
    return sha256 if isinstance(sha256, str) else None


def _snapshot_month(
    *,
    config: AreaConfig,
    ym: str,
    storage_client: ObjectStorageClient,
    scraper: AreaSupplyDemandScraper,
    bucket_name: str,
    execution_id: str,
    clock: Callable[[], datetime],
) -> MonthResult:
    """Save one month's file unless it is unchanged since the last save."""
    area = config.area
    scraped = scraper.scrape(config, ym)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_key = _resolve_manifest_key(area, ym)
    manifest_bytes = storage_client.get_object_or_none(bucket_name, manifest_key)
    if _previous_sha256(manifest_bytes) == sha256:
        logger.info(
            "Area supply-demand unchanged (area=%s, month=%s, sha256=%.8s), skipping",
            area,
            ym,
            sha256,
        )
        return MonthResult(area, ym, "skipped", sha256=sha256)

    ingested_at = clock()
    snapshot_prefix = _resolve_snapshot_prefix(area, ym, ingested_at)
    object_key = f"{snapshot_prefix}/{scraped.file_name}"
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )

    metadata_bytes = json.dumps(
        {
            "source_url": scraped.source_url,
            "file_name": scraped.file_name,
            "ingested_at": ingested_at.isoformat(),
            "area": area,
            "month": ym,
            "sha256": sha256,
            "content_length": len(scraped.body),
        },
        ensure_ascii=False,
        indent=2,
    ).encode()
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=f"{snapshot_prefix}/metadata.json",
        body=metadata_bytes,
        content_type="application/json",
    )

    # scope_prefix keeps one latest row per area and month: the months of an
    # area share one dataset name, and the default scope would let each month's
    # snapshot clear the one before it.
    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=config.dataset_name,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        snapshot_date=ingested_at.astimezone(JST).date().isoformat(),
        scope_prefix=_month_prefix(area, ym),
    )

    # Last, so the manifest means "snapshot and log row both written". If the
    # log append failed, the manifest still names the previous hash and the
    # next run saves the month again instead of skipping it forever.
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=manifest_key,
        body=metadata_bytes,
        content_type="application/json",
    )
    logger.info(
        "Area supply-demand saved: area=%s, month=%s, sha256=%.8s, prefix=%s",
        area,
        ym,
        sha256,
        snapshot_prefix,
    )
    return MonthResult(
        area, ym, "saved", sha256=sha256, snapshot_prefix=snapshot_prefix
    )


def resolve_months(
    config: AreaConfig,
    *,
    from_month: str | None,
    to_month: str | None,
    today: datetime,
) -> list[str]:
    """The months a run fetches, oldest first.

    Without a range: this month and the company's ``lookback_months`` before
    it (by default just last month, which is corrected during this one). A
    range is clipped to the months the company publishes.
    """
    current = month_of(today.astimezone(JST).date())
    start = from_month or _months_before(current, config.lookback_months)
    end = to_month or current
    return [ym for ym in iter_months(start, end) if ym >= config.start_month]


def _months_before(ym: str, count: int) -> str:
    for _ in range(count):
        ym = previous_month(ym)
    return ym


def _settle_unpublished(results: list[MonthResult]) -> list[MonthResult]:
    """Keep "not published" only for the newest months of a run.

    A month missing before a month that was found is a gap, and a run that
    found nothing most likely hit a moved URL: both become failures.
    """
    found = [r.ym for r in results if r.status in ("saved", "skipped")]
    newest_found = max(found, default=None)
    settled: list[MonthResult] = []
    for result in results:
        if result.status != "not_published":
            settled.append(result)
        elif newest_found is None:
            settled.append(
                replace(
                    result,
                    status="failed",
                    error=f"{result.error}; no month of the run is published,"
                    " so the URL may have moved",
                )
            )
        elif result.ym < newest_found:
            settled.append(
                replace(
                    result,
                    status="failed",
                    error=f"{result.error}; {newest_found} is published, so this"
                    " month is a gap, not a late one",
                )
            )
        else:
            settled.append(result)
    return settled


def run_source_to_raw_area_supply_demand(
    storage_client: ObjectStorageClient,
    scraper: AreaSupplyDemandScraper,
    bucket_name: str,
    area: str,
    months: Sequence[str],
    execution_id: str | None = None,
    clock: Callable[[], datetime] = get_now_utc,
) -> list[MonthResult]:
    """Fetch each month of one area, saving the ones that changed.

    A month that fails (HTTP error, an HTML page, a storage error) is recorded
    as failed and the run moves on; the caller decides what a failure means for
    the exit code. A month the site does not have is ``not_published`` if it
    is newer than every month found, and failed otherwise.
    """
    config = AREAS[area]
    # The orchestrator passes its run id so the log rows name the run that
    # fetched them; a standalone scrape is its own one-step run.
    execution_id = execution_id or gen_uuid()

    results: list[MonthResult] = []
    for ym in months:
        try:
            results.append(
                _snapshot_month(
                    config=config,
                    ym=ym,
                    storage_client=storage_client,
                    scraper=scraper,
                    bucket_name=bucket_name,
                    execution_id=execution_id,
                    clock=clock,
                )
            )
        except MonthNotPublishedError as exc:
            logger.info(
                "Area supply-demand not published: area=%s, month=%s: %s",
                area,
                ym,
                exc,
            )
            results.append(MonthResult(area, ym, "not_published", error=str(exc)))
        except Exception as exc:
            # exc_info: the run swallows the exception to keep going, so the
            # traceback here is the only place a coding error shows up.
            logger.warning(
                "Area supply-demand failed: area=%s, month=%s: %s",
                area,
                ym,
                exc,
                exc_info=True,
            )
            results.append(MonthResult(area, ym, "failed", error=str(exc)))
    return _settle_unpublished(results)
