"""HJKS outage list: source-to-raw scraping and upload.

The outage list is every outage ever reported, about 12 MB, and the same whole
file on each download. The session flow, the TLS quirk and the snapshot logic
are shared with the unit list in ``hjks_raw_common``. Design:
docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import requests

from common.storage_client import ObjectStorageClient
from pipeline.hjks.hjks_common import OUTAGES_LAYOUT
from pipeline.hjks.hjks_raw_common import (
    HOST_URL,
    HjksCsvScraper,
    HjksRawTarget,
    HjksScrapedObject,
    HjksSnapshotResult,
    LegacyTlsAdapter,
    _gzip_deterministic,
    _new_session,
    parse_download_form,
    run_snapshot,
)

OUTAGES_URL = "https://hjks.jepx.or.jp/hjks/outages"

OBJECT_PREFIX = "raw/hjks/outages"
MANIFEST_KEY = "raw/hjks/manifests/outages/latest.json"
DATASET_NAME = "hjks_outages"

OUTAGES_TARGET = HjksRawTarget(
    dataset=DATASET_NAME,
    page_url=OUTAGES_URL,
    object_prefix=OBJECT_PREFIX,
    manifest_key=MANIFEST_KEY,
    file_stem="hjks_outages",
    layout=OUTAGES_LAYOUT,
)


class HjksOutagesScraper(HjksCsvScraper):
    """Downloads the HJKS outage CSV through the page's own form."""

    def __init__(
        self,
        *,
        outages_url: str = OUTAGES_URL,
        timeout_seconds: int = 180,
        session: requests.Session | None = None,
    ) -> None:
        target = HjksRawTarget(
            dataset=DATASET_NAME,
            page_url=outages_url,
            object_prefix=OBJECT_PREFIX,
            manifest_key=MANIFEST_KEY,
            file_stem="hjks_outages",
            layout=OUTAGES_LAYOUT,
        )
        super().__init__(target, timeout_seconds=timeout_seconds, session=session)


def run_source_to_raw_hjks_outages(
    storage_client: ObjectStorageClient,
    scraper: HjksCsvScraper,
    bucket_name: str,
    execution_id: str | None = None,
) -> HjksSnapshotResult:
    """Download the outage CSV and save a gzipped snapshot when it changed."""
    return run_snapshot(storage_client, scraper, bucket_name, execution_id)


__all__ = [
    "DATASET_NAME",
    "HOST_URL",
    "MANIFEST_KEY",
    "OBJECT_PREFIX",
    "OUTAGES_TARGET",
    "OUTAGES_URL",
    "HjksOutagesScraper",
    "HjksScrapedObject",
    "HjksSnapshotResult",
    "LegacyTlsAdapter",
    "_gzip_deterministic",
    "_new_session",
    "parse_download_form",
    "run_source_to_raw_hjks_outages",
]
