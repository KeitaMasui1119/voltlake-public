"""Unit tests for supply_demand_actuals source-to-raw (Tohoku, Chugoku, Shikoku).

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
import requests
from _storage_doubles import route_conditional_io

from common.http_scraper import UnexpectedHtmlResponseError
from pipeline.supply_demand_actuals.source_to_raw_supply_demand_actuals import (
    ScrapedRawObject,
    SupplyDemandActualsScraper,
    YearNotPublishedError,
    _resolve_manifest_key,
    run_source_to_raw_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SDA_COMPANIES,
    get_company,
)

CSV_BODY = "2026/8/15 6:02 UPDATE\r\nDATE,TIME,実績(万kW)\r\n...".encode("cp932")

# The source file name and URL each company's raw snapshot must use.
EXPECTED = {
    "tohoku": (
        "juyo_2026_tohoku.csv",
        "https://setsuden.nw.tohoku-epco.co.jp/common/demand/juyo_2026_tohoku.csv",
    ),
    "chugoku": (
        "juyo-2026.csv",
        "https://www.energia.co.jp/nw/jukyuu/sys/juyo-2026.csv",
    ),
    "shikoku": (
        "juyo_shikoku_2026.csv",
        "https://www.yonden.co.jp/nw/denkiyoho/csv/juyo_shikoku_2026.csv",
    ),
}
COMPANY_KEYS = [c.key for c in SDA_COMPANIES]
every_company = pytest.mark.parametrize("company", COMPANY_KEYS)


def _mock_session_returning(body: bytes = CSV_BODY) -> MagicMock:
    session = MagicMock()
    response = MagicMock()
    response.content = body
    response.raise_for_status.return_value = None
    session.request.return_value = response
    return session


def test_the_company_table_covers_exactly_the_expected_companies():
    assert set(COMPANY_KEYS) == set(EXPECTED)


def test_unknown_company_is_rejected_naming_the_known_ones():
    with pytest.raises(ValueError, match="tohoku"):
        SupplyDemandActualsScraper("kyushu")


@every_company
def test_build_request_is_a_plain_get_to_the_year_keyed_url(company):
    scraper = SupplyDemandActualsScraper(company)

    spec = scraper.build_request(datetime(2026, 1, 1))

    assert spec.method == "GET"
    assert spec.url == EXPECTED[company][1]


@every_company
def test_scrape_returns_body_and_year_keyed_file_name(company):
    session = _mock_session_returning()
    scraper = SupplyDemandActualsScraper(company, session=session)

    scraped = scraper.scrape(2026)

    assert isinstance(scraped, ScrapedRawObject)
    assert scraped.file_name == EXPECTED[company][0]
    assert scraped.body == CSV_BODY


@every_company
def test_scrape_does_not_call_get_or_post_before_the_download_request(company):
    session = _mock_session_returning()
    scraper = SupplyDemandActualsScraper(company, session=session)

    scraper.scrape(2026)

    session.get.assert_not_called()
    session.post.assert_not_called()
    session.request.assert_called_once()


def _make_scraper(company: str, body: bytes = CSV_BODY) -> MagicMock:
    scraper = MagicMock()
    scraper.scrape.return_value = ScrapedRawObject(
        file_name=EXPECTED[company][0],
        body=body,
    )
    return scraper


def _make_storage(company: str, manifest_body: bytes | None = None) -> MagicMock:
    client = route_conditional_io(MagicMock())

    def _get_object_or_none(bucket_name: str, object_name: str) -> bytes | None:
        if object_name == _resolve_manifest_key(get_company(company), 2026):
            return manifest_body
        return None

    client.get_object_or_none.side_effect = _get_object_or_none
    return client


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@every_company
def test_first_run_saves_snapshot(company):
    scraper = _make_scraper(company)
    storage = _make_storage(company, manifest_body=None)

    result = run_source_to_raw_supply_demand_actuals(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
        company=company,
    )

    assert result.skipped is False
    assert result.sha256 == _sha256(CSV_BODY)
    assert result.snapshot_prefix is not None
    assert "year=2026" in result.snapshot_prefix
    assert "ingested_at=" in result.snapshot_prefix


@every_company
def test_unchanged_content_skips_upload(company):
    sha = _sha256(CSV_BODY)
    manifest = json.dumps({"sha256": sha}).encode()
    scraper = _make_scraper(company)
    storage = _make_storage(company, manifest_body=manifest)

    result = run_source_to_raw_supply_demand_actuals(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
        company=company,
    )

    assert result.skipped is True
    assert result.snapshot_prefix is None
    storage.upload_bytes.assert_not_called()


@every_company
def test_changed_content_saves_new_snapshot(company):
    old_manifest = json.dumps({"sha256": "old_hash_value"}).encode()
    scraper = _make_scraper(company)
    storage = _make_storage(company, manifest_body=old_manifest)

    result = run_source_to_raw_supply_demand_actuals(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        year=2026,
        company=company,
    )

    assert result.skipped is False
    assert storage.upload_bytes.call_count == 4  # csv + metadata.json + manifest + log


# An error or "no data" page served with 200 instead of the CSV (issue #167).
HTML_PAGE = (
    b'<!DOCTYPE html>\n<html lang="ja"><head><title>Error</title></head>'
    b"<body>ready</body></html>"
)


@every_company
def test_scrape_rejects_html_page_returned_instead_of_csv(company):
    scraper = SupplyDemandActualsScraper(
        company, session=_mock_session_returning(HTML_PAGE)
    )

    with pytest.raises(UnexpectedHtmlResponseError, match="year=2026"):
        scraper.scrape(2026)


def _session_answering(status_code: int) -> MagicMock:
    response = requests.Response()
    response.status_code = status_code
    session = MagicMock()
    session.request.return_value = response
    return session


def test_a_404_means_the_year_is_not_published():
    scraper = SupplyDemandActualsScraper("shikoku", session=_session_answering(404))

    with pytest.raises(YearNotPublishedError, match=r"juyo_shikoku_2027.*404"):
        scraper.scrape(2027)


def test_any_other_refusal_is_raised_as_it_is():
    scraper = SupplyDemandActualsScraper("shikoku", session=_session_answering(403))

    with pytest.raises(requests.HTTPError, match="403"):
        scraper.scrape(2027)


@every_company
def test_run_saves_nothing_when_the_source_returns_html(company):
    scraper = SupplyDemandActualsScraper(
        company, session=_mock_session_returning(HTML_PAGE)
    )
    storage = _make_storage(company, manifest_body=None)

    with pytest.raises(UnexpectedHtmlResponseError):
        run_source_to_raw_supply_demand_actuals(
            storage_client=storage,
            scraper=scraper,
            bucket_name="test-bucket",
            year=2026,
            company=company,
        )

    storage.upload_bytes.assert_not_called()
