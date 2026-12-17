"""JMA (気象庁) forecast reports from the disaster-prevention XML PULL feed -> raw.

The long feed lists about seven days of reports (measured 2026-12: 6 days 23 h):
  GET https://www.data.jma.go.jp/developer/xml/feed/regular_l.xml   (hourly)
  GET https://www.data.jma.go.jp/developer/xml/feed/regular.xml     (every minute,
      about the last ten hours)
Each entry links to one report file for one 府県予報区 (office). Unlike the JSON
forecast API, which keeps only the newest forecast, a run that misses an
issuance can fetch it on the next run, so this saves every report not stored
yet rather than "the latest" -- and never writes a key twice, because each
report file name is unique to its issuance.

Only VPFD51 (府県天気予報, short term) and VPFW50 (府県週間天気予報) of the power
areas' offices are kept (``JMA_OFFICES``). Reports are saved byte for byte:
JMA's terms allow storing them, forbid altering forecast values for others, and
require crediting the 気象庁 as the source.
Terms: https://xml.kishou.go.jp/considerationforxml.pdf. Access limit: an IP is
blocked above 10 GB of downloads a day, so a stored file is never fetched again.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import append_ingestion_log_entry, load_ingestion_log
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc
from pipeline.raw.source_to_raw_jma_forecast import JMA_OFFICES, JMAOffice

logger = logging.getLogger(__name__)

FEED_URLS = {
    "long": "https://www.data.jma.go.jp/developer/xml/feed/regular_l.xml",
    "high-frequency": "https://www.data.jma.go.jp/developer/xml/feed/regular.xml",
}
FeedName = Literal["long", "high-frequency"]
DATA_URL_PREFIX = "https://www.data.jma.go.jp/developer/xml/data/"
OBJECT_PREFIX = "raw/jma/forecast_xml"
DATASET_NAME = "jma_forecast_xml"
WANTED_DATA_CODES = frozenset({"VPFD51", "VPFW50"})

# Up to ~370 files on a first catch-up; a short pause is enough.
FETCH_INTERVAL_SECONDS = 1.0

JST = ZoneInfo("Asia/Tokyo")

# {YYYYMMDDHHMMSS}_{n}_{DATACODE}_{office code}.xml, e.g.
# 20261204073120_0_VPFD51_070000.xml
_FILE_NAME = re.compile(r"^\d{14}_\d+_(?P<code>[A-Z0-9]+)_(?P<office>\d{6})\.xml$")


@dataclass(frozen=True)
class FeedEntry:
    """One report listed in the feed."""

    file_name: str
    data_code: str
    office_code: str

    @property
    def url(self) -> str:
        # Built from the file name, not taken from the feed's href: a feed
        # that named another host must not make this fetch it.
        return f"{DATA_URL_PREFIX}{self.file_name}"


@dataclass(frozen=True)
class JMAXmlResult:
    """What happened to one report in a run."""

    file_name: str
    office_code: str
    status: Literal["saved", "skipped", "failed"]
    error: str | None = None


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _parse_root(body: bytes, expected: str, what: str) -> ET.Element:
    try:
        # JMA's own file over HTTPS; ElementTree resolves no external entities.
        root = ET.fromstring(body)  # noqa: S314
    except ET.ParseError as error:
        raise ValueError(f"{what} is not well-formed XML: {error}") from error
    if _local(root.tag) != expected:
        raise ValueError(f"{what} is not a JMA <{expected}> document")
    return root


def parse_feed_entries(feed_xml: bytes) -> list[FeedEntry]:
    """The reports an Atom feed lists, newest first as published.

    An entry whose id is not a report file name is skipped with a warning:
    the feed also carries reports this pipeline does not use, and a new kind
    must not stop the run.
    """
    root = _parse_root(feed_xml, "feed", "The JMA feed")
    entries: list[FeedEntry] = []
    for entry in root:
        if _local(entry.tag) != "entry":
            continue
        entry_id = next((c.text for c in entry if _local(c.tag) == "id"), None) or ""
        file_name = entry_id.rsplit("/", 1)[-1]
        match = _FILE_NAME.match(file_name)
        if match is None:
            logger.warning("Skipped a feed entry with an unexpected id: %r", entry_id)
            continue
        entries.append(
            FeedEntry(
                file_name=file_name,
                data_code=match.group("code"),
                office_code=match.group("office"),
            )
        )
    return entries


class JMAXmlScraper(BaseHttpScraper):
    """HTTP scraper for the feeds and the report files they link to."""

    def __init__(self, timeout_seconds: int = 60, session=None) -> None:
        super().__init__(timeout_seconds=timeout_seconds, session=session)

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError("Use fetch_feed() or fetch_report()")

    def _get(self, url: str) -> bytes:
        response = self._execute(RequestSpec(method="GET", url=url))
        # A maintenance page served with 200 would otherwise be stored as a report.
        reject_html_body(response.content, source=url)
        return response.content

    def fetch_feed(self, feed: str) -> bytes:
        """The Atom feed, refusing anything that is not one."""
        body = self._get(FEED_URLS[feed])
        _parse_root(body, "feed", "The response")
        return body

    def fetch_report(self, url: str) -> bytes:
        """One report file, refusing anything that is not a JMA <Report>."""
        body = self._get(url)
        _parse_root(body, "Report", "The response")
        return body


def _office_prefix(office_code: str) -> str:
    return f"{OBJECT_PREFIX}/office={office_code}/"


def _object_key(entry: FeedEntry) -> str:
    return f"{_office_prefix(entry.office_code)}{entry.file_name}"


def _logged_paths(storage_client: ObjectStorageClient, bucket_name: str) -> set[str]:
    """The keys the ingestion log already records for this dataset."""
    log = load_ingestion_log(storage_client, bucket_name)
    if log.is_empty():
        return set()
    return set(log.filter(log["dataset"] == DATASET_NAME)["file_path"].to_list())


def _select(
    entries: list[FeedEntry], offices: tuple[JMAOffice, ...]
) -> list[FeedEntry]:
    """Wanted reports of the wanted offices, each file once."""
    wanted_offices = {office.office_code for office in offices}
    seen: set[str] = set()
    selected: list[FeedEntry] = []
    for entry in entries:
        if (
            entry.data_code in WANTED_DATA_CODES
            and entry.office_code in wanted_offices
            and entry.file_name not in seen
        ):
            seen.add(entry.file_name)
            selected.append(entry)
    return selected


def _save(
    *,
    entry: FeedEntry,
    storage_client: ObjectStorageClient,
    scraper: JMAXmlScraper,
    bucket_name: str,
    execution_id: str,
    clock: Callable[[], datetime],
) -> tuple[JMAXmlResult, bool]:
    """Store one report and log it. Returns the result and whether it was fetched.

    An object already in storage but missing from the log (a run died between
    the two writes) is logged as it is: the key is never rewritten.
    """
    key = _object_key(entry)
    body = storage_client.get_object_or_none(bucket_name, key)
    was_fetched = body is None
    if body is None:
        body = scraper.fetch_report(entry.url)
        storage_client.upload_bytes(
            bucket_name=bucket_name,
            object_name=key,
            body=body,
            content_type="application/xml",
        )
    ingested_at = clock()
    # scope_prefix keeps one latest row per office: the offices share one dataset
    # name, so the default scope would let each clear the one before it.
    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=DATASET_NAME,
        ingested_at=ingested_at,
        file_hash=hashlib.sha256(body).hexdigest(),
        file_path=key,
        content_length=len(body),
        execution_id=execution_id,
        snapshot_date=ingested_at.astimezone(JST).date().isoformat(),
        scope_prefix=_office_prefix(entry.office_code),
    )
    logger.info("JMA XML saved: %s", key)
    return JMAXmlResult(entry.file_name, entry.office_code, "saved"), was_fetched


def run_source_to_raw_jma_xml(
    storage_client: ObjectStorageClient,
    scraper: JMAXmlScraper,
    bucket_name: str,
    feed: FeedName = "long",
    offices: tuple[JMAOffice, ...] = JMA_OFFICES,
    execution_id: str | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = get_now_utc,
) -> list[JMAXmlResult]:
    """Save every wanted report in ``feed`` that is not stored yet.

    A feed that cannot be fetched raises: an empty result would read as "nothing
    new". A report that fails (HTTP error, an HTML or non-report body, a storage
    error) is recorded as failed and the run moves on; the next run retries it
    while it is still in the feed's window.
    """
    execution_id = execution_id or gen_uuid()
    entries = _select(parse_feed_entries(scraper.fetch_feed(feed)), offices)
    logged = _logged_paths(storage_client, bucket_name)

    results: list[JMAXmlResult] = []
    has_fetched = False
    for entry in entries:
        if _object_key(entry) in logged:
            results.append(JMAXmlResult(entry.file_name, entry.office_code, "skipped"))
            continue
        if has_fetched:
            sleep(FETCH_INTERVAL_SECONDS)
        try:
            result, was_fetched = _save(
                entry=entry,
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
                "JMA XML failed: %s: %s", entry.file_name, exc, exc_info=True
            )
            result = JMAXmlResult(
                entry.file_name, entry.office_code, "failed", error=str(exc)
            )
            was_fetched = True
        has_fetched = has_fetched or was_fetched
        results.append(result)
    return results
