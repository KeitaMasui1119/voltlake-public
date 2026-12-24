"""HJKS unit list: source-to-raw scraping and upload.

The unit list (about 520 rows, 73 KB) is the plants' units with their authorized
output. Its page has a "hide ended units" box, but the CSV ignores it (both
settings returned the same bytes on 2026-12-12), and every row's end date is
still ahead, so a unit that has ended is simply not listed. The form is posted
without ``enddtFlg``: an empty value makes the server answer 500, and only the
hidden ``_enddtFlg=on`` companion is sent.

The session flow and the snapshot logic are shared with the outage list in
``hjks_raw_common``. Design: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import requests

from common.storage_client import ObjectStorageClient
from pipeline.hjks.hjks_common import UNITS_LAYOUT
from pipeline.hjks.hjks_raw_common import (
    HjksCsvScraper,
    HjksRawTarget,
    HjksSnapshotResult,
    run_snapshot,
)

UNITS_URL = "https://hjks.jepx.or.jp/hjks/unit"

OBJECT_PREFIX = "raw/hjks/units"
MANIFEST_KEY = "raw/hjks/manifests/units/latest.json"
DATASET_NAME = "hjks_units"


class HjksUnitsScraper(HjksCsvScraper):
    """Downloads the HJKS unit CSV through the page's own form."""

    def __init__(
        self,
        *,
        units_url: str = UNITS_URL,
        timeout_seconds: int = 180,
        session: requests.Session | None = None,
    ) -> None:
        target = HjksRawTarget(
            dataset=DATASET_NAME,
            page_url=units_url,
            object_prefix=OBJECT_PREFIX,
            manifest_key=MANIFEST_KEY,
            file_stem="hjks_units",
            layout=UNITS_LAYOUT,
            form_extra={"_enddtFlg": "on"},
        )
        super().__init__(target, timeout_seconds=timeout_seconds, session=session)


def run_source_to_raw_hjks_units(
    storage_client: ObjectStorageClient,
    scraper: HjksCsvScraper,
    bucket_name: str,
    execution_id: str | None = None,
) -> HjksSnapshotResult:
    """Download the unit CSV and save a gzipped snapshot when it changed."""
    return run_snapshot(storage_client, scraper, bucket_name, execution_id)
