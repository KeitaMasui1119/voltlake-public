"""Unit tests for the HJKS unit-list source-to-raw workflow.

The flow is shared with the outage list (``hjks_raw_common``, tested in
``test_source_to_raw_hjks_outages``); these cover what differs: the page, the
form fields posted, the header, and where the snapshot is kept.
"""

from __future__ import annotations

import json
from typing import cast
from unittest.mock import MagicMock

import pytest
from _storage_doubles import SingleWriterConditionalPut

from common.storage_client import ObjectStorageClient
from pipeline.hjks.hjks_common import ENCODING, UNIT_SOURCE_COLUMNS
from pipeline.hjks.source_to_raw_hjks_units import (
    DATASET_NAME,
    MANIFEST_KEY,
    OBJECT_PREFIX,
    UNITS_URL,
    HjksUnitsScraper,
    run_source_to_raw_hjks_units,
)

PAGE_HTML = """
<form method="post" action="unit;jsessionid=XYZ">
<input type="checkbox" name="enddtFlg" value="true" checked="checked" />
<input type="hidden" name="_enddtFlg" value="on" />
<input type="hidden" name="_csrf" value="token-2" />
</form>
"""

HEADER = ",".join(UNIT_SOURCE_COLUMNS)
ROW = (
    '"沖縄","沖縄電力株式会社","00101","吉の浦1号","火力（ガス）","1号機","251000",'
    '"","","1900/01/01","9999/12/31","2016/04/12 17:44",'
)
CSV_BYTES = f"{HEADER}\n{ROW}\n".encode(ENCODING)


class FakeStorage(SingleWriterConditionalPut):
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def upload_bytes(
        self, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)


def _session(csv_body: bytes = CSV_BYTES) -> MagicMock:
    session = MagicMock()
    page = MagicMock(status_code=200, text=PAGE_HTML, url=UNITS_URL)
    page.raise_for_status.return_value = None
    session.get.return_value = page
    download = MagicMock(status_code=200, content=csv_body)
    download.raise_for_status.return_value = None
    session.request.return_value = download
    return session


def test_the_unit_page_is_posted_with_the_hidden_checkbox_companion_only() -> None:
    session = _session()

    scraped = HjksUnitsScraper(session=session).scrape()

    assert session.get.call_args.args[0] == UNITS_URL
    request = session.request.call_args.kwargs
    assert request["url"] == "https://hjks.jepx.or.jp/hjks/unit;jsessionid=XYZ"
    # enddtFlg itself is left out: posting it empty made the server answer 500.
    assert request["data"] == {"csv": "csv", "_csrf": "token-2", "_enddtFlg": "on"}
    assert scraped.file_name.startswith("hjks_units_")


def test_a_file_with_the_outage_header_is_rejected() -> None:
    from pipeline.hjks.hjks_common import SOURCE_COLUMNS

    body = (",".join(SOURCE_COLUMNS) + "\n").encode(ENCODING)

    with pytest.raises(ValueError, match="Unexpected HJKS unit CSV header"):
        HjksUnitsScraper(session=_session(body)).scrape()


def test_the_snapshot_is_kept_under_the_units_prefix_and_manifest() -> None:
    storage = FakeStorage()
    client = cast(ObjectStorageClient, storage)

    result = run_source_to_raw_hjks_units(
        client, HjksUnitsScraper(session=_session()), "bucket"
    )

    assert not result.skipped
    assert result.snapshot_prefix is not None
    assert result.snapshot_prefix.startswith(f"{OBJECT_PREFIX}/ingested_at=")
    assert json.loads(storage.objects[MANIFEST_KEY])["sha256"] == result.sha256
    assert DATASET_NAME == "hjks_units"
    assert OBJECT_PREFIX == "raw/hjks/units"
    assert MANIFEST_KEY == "raw/hjks/manifests/units/latest.json"


def test_a_second_run_with_the_same_file_saves_nothing() -> None:
    storage = FakeStorage()
    client = cast(ObjectStorageClient, storage)
    run_source_to_raw_hjks_units(client, HjksUnitsScraper(session=_session()), "b")
    before = dict(storage.objects)

    second = run_source_to_raw_hjks_units(
        client, HjksUnitsScraper(session=_session()), "b"
    )

    assert second.skipped
    assert storage.objects == before
