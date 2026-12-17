"""Unit tests for the Shikoku supply_demand_actuals source-to-raw scraping workflow.

Simple GET, no session prep (like power_usage_hokuriku's), but keyed by
calendar year instead of by date, so the snapshot/manifest pattern mirrors
JEPX's year-keyed one instead.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest
from _storage_doubles import route_conditional_io

from common.http_scraper import UnexpectedHtmlResponseError
from pipeline.raw.source_to_raw_supply_demand_actuals_shikoku import (
    DOWNLOAD_URL_TEMPLATE,
    ShikokuScrapedRawObject,
    ShikokuSupplyDemandActualsScraper,
    _resolve_manifest_key,
    run_source_to_raw_supply_demand_actuals_shikoku,
)

_CSV_TEXT = (
    "2026/08/15 00:00 UPDATE\r\n\r\nDATE,TIME,実績(万kW),供給力想定値(万kW)\r\n..."
)
CSV_BODY = _CSV_TEXT.encode("cp932")


def _mock_session_returning(body: bytes = CSV_BODY) -> MagicMock:
    session = MagicMock()
    response = MagicMock()
    response.content = body
    response.raise_for_status.return_value = None
    session.request.return_value = response
    return session


def test_build_request_is_a_plain_get_to_the_year_keyed_url():
    scraper = ShikokuSupplyDemandActualsScraper()

    spec = scraper.build_request(datetime(2026, 1, 1))

    assert spec.method == "GET"
    assert spec.url == DOWNLOAD_URL_TEMPLATE.format(year=2026)


def test_scrape_returns_body_and_year_keyed_file_name():
    session = _mock_session_returning()
    scraper = ShikokuSupplyDemandActualsScraper(session=session)

    scraped = scraper.scrape(2026)

    assert isinstance(scraped, ShikokuScrapedRawObject)
    assert scraped.file_name == "juyo_shikoku_2026.csv"
    assert scraped.body == CSV_BODY


def test_scrape_does_not_call_get_or_post_before_the_download_request():
    session = _mock_session_returning()
    scraper = ShikokuSupplyDemandActualsScraper(session=session)

    scraper.scrape(2026)

    session.get.assert_not_called()
    session.post.assert_not_called()
    session.request.assert_called_once()


def _make_scraper(body: bytes = CSV_BODY) -> MagicMock:
    scraper = MagicMock()
    scraper.scrape.return_value = ShikokuScrapedRawObject(
        file_name="juyo_shikoku_2026.csv",
        body=body,
    )
    return scraper


def _make_storage(manifest_body: bytes | None = None) -> MagicMock:
    client = route_conditional_io(MagicMock())

    def _get_object_or_none(bucket_name: str, object_name: str) -> bytes | None:
        if object_name == _resolve_manifest_key(2026):
            return manifest_body
        return None

    client.get_object_or_none.side_effect = _get_object_or_none
    return client


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_first_run_saves_snapshot():
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=None)

    result = run_source_to_raw_supply_demand_actuals_shikoku(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
    )

    assert result.skipped is False
    assert result.sha256 == _sha256(CSV_BODY)
    assert result.snapshot_prefix is not None
    assert "year=2026" in result.snapshot_prefix
    assert "ingested_at=" in result.snapshot_prefix


def test_unchanged_content_skips_upload():
    sha = _sha256(CSV_BODY)
    manifest = json.dumps({"sha256": sha}).encode()
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=manifest)

    result = run_source_to_raw_supply_demand_actuals_shikoku(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
    )

    assert result.skipped is True
    assert result.snapshot_prefix is None
    storage.upload_bytes.assert_not_called()


def test_changed_content_saves_new_snapshot():
    old_manifest = json.dumps({"sha256": "old_hash_value"}).encode()
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=old_manifest)

    result = run_source_to_raw_supply_demand_actuals_shikoku(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
    )

    assert result.skipped is False
    assert storage.upload_bytes.call_count == 4  # csv + metadata.json + manifest + log


# An error or "no data" page served with 200 instead of the CSV (issue #167).
HTML_PAGE = (
    b'<!DOCTYPE html>\n<html lang="ja"><head><title>Error</title></head>'
    b"<body>ready</body></html>"
)


def test_scrape_rejects_html_page_returned_instead_of_csv():
    scraper = ShikokuSupplyDemandActualsScraper(
        session=_mock_session_returning(HTML_PAGE)
    )

    with pytest.raises(UnexpectedHtmlResponseError, match="year=2026"):
        scraper.scrape(2026)


def test_run_saves_nothing_when_the_source_returns_html():
    scraper = ShikokuSupplyDemandActualsScraper(
        session=_mock_session_returning(HTML_PAGE)
    )
    storage = _make_storage(manifest_body=None)

    with pytest.raises(UnexpectedHtmlResponseError):
        run_source_to_raw_supply_demand_actuals_shikoku(
            storage_client=storage,
            scraper=scraper,
            bucket_name="test-bucket",
            year=2026,
        )

    storage.upload_bytes.assert_not_called()
