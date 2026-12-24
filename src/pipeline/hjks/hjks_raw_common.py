"""What the HJKS raw layer shares: the session flow, the TLS quirk, the snapshot.

HJKS (発電情報公開システム) is a session web app with CSRF protection. Each CSV
is what a page posts back when its hidden ``csv`` field is ``csv``:

  GET <page>  →  read ``_csrf`` and the form action (it carries a
  ``;jsessionid=``)  →  POST ``csv=csv&_csrf=…`` to that action

The answer is the whole list whatever the search fields say (a date or area
filter is ignored in CSV mode, and so is the unit page's "hide ended units"
box), so each run downloads it all and saves a snapshot only when its sha256
differs from the last one. A saved snapshot is gzipped, which is a tenth of the
size. Design: docs/design/hjks-outages.md (issue #205).

The server speaks only ``ECDHE-RSA-AES128-SHA`` over TLS 1.2, which OpenSSL 3's
default security level refuses; the scraper lowers it for this one host.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import re
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin

import polars as pl
import requests
from requests.adapters import HTTPAdapter

from common.http_scraper import (
    BaseHttpScraper,
    RequestSpec,
    RetryPolicy,
    reject_html_body,
)
from common.raw_ingestion_log import append_ingestion_log_entry
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import gen_uuid
from pipeline.hjks.hjks_common import CsvLayout, decode_csv, parse_csv

logger = logging.getLogger(__name__)

HOST_URL = "https://hjks.jepx.or.jp/"

# The site refused (403) a second download 25 seconds after the first, and one
# 2 seconds after a 500; 60 seconds apart has worked. So: 60, then 120.
RETRY_POLICY = RetryPolicy(base_delay_seconds=60.0)

_CSRF_PATTERN = re.compile(r'name="_csrf"\s+value="([^"]+)"')
_ACTION_PATTERN = re.compile(r'<form[^>]*\baction="([^"]+)"')


class LegacyTlsAdapter(HTTPAdapter):
    """Lets one host's TLS 1.2 / AES128-SHA handshake through.

    Mounted on the HJKS origin only, never on a session's default prefixes, so
    the lowered security level cannot reach any other site.
    """

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        context = ssl.create_default_context()
        context.set_ciphers("DEFAULT:@SECLEVEL=1")
        kwargs["ssl_context"] = context
        super().init_poolmanager(*args, **kwargs)


def _new_session() -> requests.Session:
    session = requests.Session()
    session.mount(HOST_URL, LegacyTlsAdapter())
    return session


def parse_download_form(html: str, *, page_url: str) -> tuple[str, str]:
    """Return ``(action url, csrf token)`` of the page's download form."""
    csrf = _CSRF_PATTERN.search(html)
    action = _ACTION_PATTERN.search(html)
    if csrf is None or action is None:
        raise ValueError(
            f"{page_url} has no download form with a CSRF token; "
            "the page layout may have changed"
        )
    return urljoin(page_url, action.group(1)), csrf.group(1)


@dataclass(frozen=True)
class HjksRawTarget:
    """One HJKS CSV: where it comes from, how it reads, and where it is kept."""

    dataset: str
    page_url: str
    object_prefix: str
    manifest_key: str
    file_stem: str
    layout: CsvLayout
    # Fields posted besides ``csv`` and ``_csrf``.
    form_extra: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class HjksScrapedObject:
    """The downloaded CSV, still in the site's own encoding."""

    file_name: str
    body: bytes
    content_type: str = "text/csv"


class HjksCsvScraper(BaseHttpScraper):
    """Downloads one HJKS CSV through its page's own form."""

    def __init__(
        self,
        target: HjksRawTarget,
        *,
        timeout_seconds: int = 180,
        session: requests.Session | None = None,
    ) -> None:
        self.target = target
        self._form: tuple[str, str] | None = None
        super().__init__(
            timeout_seconds=timeout_seconds,
            session=session or _new_session(),
            retry_policy=RETRY_POLICY,
        )

    def fetch_response(self, target_at: datetime) -> requests.Response:
        """Download the CSV; a retry starts over from the page.

        The token and session of a failed download may no longer be accepted, so
        the base class's retry, which repeats the POST alone, is not enough.
        """
        response = self.send_with_retry(lambda: self._download_once(target_at))
        response.raise_for_status()
        return response

    def _download_once(self, target_at: datetime) -> requests.Response:
        """Page, then CSV, in a new site session. The page's own error if it fails."""
        self.session.cookies.clear()
        try:
            self.prepare(target_at)
        except requests.HTTPError as error:
            if error.response is None:
                raise
            return error.response
        spec = self.build_request(target_at)
        return self.session.request(
            method=spec.method,
            url=spec.url,
            data=spec.data,
            timeout=self.timeout_seconds,
        )

    def prepare(self, target_at: datetime) -> None:
        response = self.session.get(self.target.page_url, timeout=self.timeout_seconds)
        response.raise_for_status()
        self._form = parse_download_form(response.text, page_url=response.url)

    def build_request(self, target_at: datetime) -> RequestSpec:
        if self._form is None:
            raise RuntimeError("prepare() must run before build_request()")
        action_url, csrf = self._form
        return RequestSpec(
            method="POST",
            url=action_url,
            data={"csv": "csv", "_csrf": csrf, **self.target.form_extra},
        )

    def scrape(self, target_at: datetime | None = None) -> HjksScrapedObject:
        """Download the CSV and check it reads, before anything is stored."""
        moment = target_at or datetime.now(UTC)
        response = self.fetch_response(moment)
        reject_html_body(
            response.content,
            source=self.target.page_url,
            hint="The CSRF token or session may have been rejected.",
        )
        # A file that does not parse (a renamed column, a cut-off body) must not
        # become the latest snapshot: bronze would fail on it with the manifest
        # already pointing at it.
        parse_csv(decode_csv(response.content), self.target.layout)
        stamp = moment.astimezone(JST).strftime("%Y%m%d")
        return HjksScrapedObject(
            file_name=f"{self.target.file_stem}_{stamp}.csv", body=response.content
        )


@dataclass(frozen=True)
class HjksSnapshotResult:
    """Outcome of one raw snapshot attempt."""

    skipped: bool
    bucket_name: str
    sha256: str
    content_length: int
    stored_length: int
    manifest_key: str
    snapshot_prefix: str | None = None


def _gzip_deterministic(body: bytes) -> bytes:
    """Gzip with no timestamp, so equal content gives equal bytes."""
    return gzip.compress(body, compresslevel=9, mtime=0)


def read_raw_snapshot(
    client: ObjectStorageClient, bucket_name: str, key: str, layout: CsvLayout
) -> pl.DataFrame:
    """Read one saved snapshot into the layout's columns plus ``row_hash``."""
    payload = client.get_object(bucket_name=bucket_name, object_name=key)
    try:
        return parse_csv(decode_csv(gzip.decompress(payload)), layout)
    except (ValueError, OSError) as error:
        raise ValueError(f"Cannot read s3://{bucket_name}/{key}: {error}") from error


def run_snapshot(
    storage_client: ObjectStorageClient,
    scraper: HjksCsvScraper,
    bucket_name: str,
    execution_id: str | None = None,
) -> HjksSnapshotResult:
    """Download the CSV and save a gzipped snapshot when it changed.

    "Changed" is the sha256 of the CSV bytes against the manifest's, so a run
    that finds the file as before writes nothing. The snapshot key is new for
    every save (``ingested_at=``); only the manifest, kept outside the snapshot
    prefix, is rewritten in place.
    """
    target = scraper.target
    execution_id = execution_id or gen_uuid()
    scraped = scraper.scrape()
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    manifest_bytes = storage_client.get_object_or_none(bucket_name, target.manifest_key)
    if (
        manifest_bytes is not None
        and json.loads(manifest_bytes).get("sha256") == sha256
    ):
        logger.info("%s unchanged (sha256=%.8s), skipping save", target.dataset, sha256)
        return HjksSnapshotResult(
            skipped=True,
            bucket_name=bucket_name,
            sha256=sha256,
            content_length=len(scraped.body),
            stored_length=0,
            manifest_key=target.manifest_key,
        )

    ingested_at = datetime.now(UTC)
    stamp = ingested_at.strftime("%Y%m%dT%H%M%S")
    snapshot_prefix = f"{target.object_prefix}/ingested_at={stamp}"
    object_key = f"{snapshot_prefix}/{scraped.file_name}.gz"
    compressed = _gzip_deterministic(scraped.body)

    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=compressed,
        content_type="application/gzip",
    )

    metadata: dict[str, str | int | None] = {
        "source_url": target.page_url,
        "ingested_at": ingested_at.isoformat(),
        "sha256": sha256,
        "content_length": len(scraped.body),
        "stored_length": len(compressed),
        "content_encoding": "gzip",
        "charset": "cp932",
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
        object_name=target.manifest_key,
        body=metadata_bytes,
        content_type="application/json",
    )

    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=target.dataset,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        snapshot_date=ingested_at.astimezone(JST).date().isoformat(),
    )
    logger.info(
        "%s saved: sha256=%.8s, %d bytes (%d gzipped), prefix=%s",
        target.dataset,
        sha256,
        len(scraped.body),
        len(compressed),
        snapshot_prefix,
    )
    return HjksSnapshotResult(
        skipped=False,
        bucket_name=bucket_name,
        sha256=sha256,
        content_length=len(scraped.body),
        stored_length=len(compressed),
        manifest_key=target.manifest_key,
        snapshot_prefix=snapshot_prefix,
    )
