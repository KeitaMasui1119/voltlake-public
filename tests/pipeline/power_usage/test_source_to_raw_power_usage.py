"""Unit tests for the power_usage source-to-raw scraping workflow.

Hokuriku's でんき予報 snapshot CSV is a simple static-file GET keyed by date
(no session/disclaimer flow, unlike OCCTO), so build_request() coverage is
much thinner than test_source_to_raw_occto.py's. The snapshot/ingestion-log
write path mirrors OCCTO's and is tested the same way.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from datetime import date, datetime
from unittest.mock import MagicMock, patch

import pytest
import requests
from _storage_doubles import route_conditional_io

from common.http_scraper import UnexpectedHtmlResponseError
from pipeline.power_usage.power_usage_common import AREAS
from pipeline.power_usage.source_to_raw_power_usage import (
    PowerUsageScrapedRawObject,
    PowerUsageScraper,
    _resolve_manifest_key,
    run_source_to_raw_power_usage,
)

HOKURIKU = AREAS["hokuriku"]
DOWNLOAD_URL_TEMPLATE = (
    "https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{date_label}.csv"
)


def _hokuriku_scraper(**kwargs) -> PowerUsageScraper:
    """The Hokuriku scraper, as these tests built it before the area table."""
    return PowerUsageScraper(HOKURIKU, **kwargs)


TARGET_DATE = date(2026, 8, 7)
CSV_BODY = b"2026/08/08 00:10 UPDATE\r\n..."  # arbitrary bytes stand-in for a real CSV


def _mock_session_returning(body: bytes = CSV_BODY) -> MagicMock:
    session = MagicMock()
    response = MagicMock()
    response.content = body
    response.raise_for_status.return_value = None
    session.request.return_value = response
    return session


# ---------------------------------------------------------------------------
# build_request() / scrape() — simple GET, no session prep required
# ---------------------------------------------------------------------------


def test_build_request_is_a_plain_get_to_the_date_keyed_url():
    scraper = _hokuriku_scraper()

    spec = scraper.build_request(datetime.combine(TARGET_DATE, datetime.min.time()))

    assert spec.method == "GET"
    assert spec.url == DOWNLOAD_URL_TEMPLATE.format(date_label="20260807")


def test_scrape_returns_body_and_date_keyed_file_name():
    session = _mock_session_returning()
    scraper = _hokuriku_scraper(session=session)

    scraped = scraper.scrape(TARGET_DATE)

    assert isinstance(scraped, PowerUsageScrapedRawObject)
    assert scraped.file_name == "juyo_05_20260807.csv"
    assert scraped.body == CSV_BODY


def test_scrape_does_not_call_get_or_post_before_the_download_request():
    """prepare() is left as BaseHttpScraper's no-op default — unlike OCCTO,
    no disclaimer/session flow is needed."""
    session = _mock_session_returning()
    scraper = _hokuriku_scraper(session=session)

    scraper.scrape(TARGET_DATE)

    session.get.assert_not_called()
    session.post.assert_not_called()
    session.request.assert_called_once()


# ---------------------------------------------------------------------------
# run_source_to_raw_power_usage() — snapshot + ingestion log
# ---------------------------------------------------------------------------


def _make_scraper(body: bytes = CSV_BODY) -> MagicMock:
    scraper = MagicMock()
    scraper.area = HOKURIKU
    scraper.scrape.return_value = PowerUsageScrapedRawObject(
        file_name="juyo_05_20260807.csv",
        body=body,
        source_url=DOWNLOAD_URL_TEMPLATE.format(date_label="20260807"),
    )
    return scraper


def _make_storage(
    manifest_body: bytes | None = None,
    ingestion_log_body: bytes | None = None,
) -> MagicMock:
    client = route_conditional_io(MagicMock())

    def _get_object_or_none(bucket_name: str, object_name: str) -> bytes | None:
        if object_name == _resolve_manifest_key(HOKURIKU, TARGET_DATE):
            return manifest_body
        if object_name == "metadata/raw_ingestion_log.parquet":
            return ingestion_log_body
        return None

    client.get_object_or_none.side_effect = _get_object_or_none
    return client


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_first_run_saves_snapshot():
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=None)

    result = run_source_to_raw_power_usage(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        target_date=TARGET_DATE,
    )

    assert result.skipped is False
    assert result.sha256 == _sha256(CSV_BODY)
    assert result.snapshot_prefix is not None
    assert f"target_date={TARGET_DATE.isoformat()}" in result.snapshot_prefix
    assert "ingested_at=" in result.snapshot_prefix


def test_object_key_includes_target_date_and_ingested_at():
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=None)

    run_source_to_raw_power_usage(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        target_date=TARGET_DATE,
    )

    uploaded_keys = [
        c.kwargs["object_name"] for c in storage.upload_bytes.call_args_list
    ]
    csv_keys = [k for k in uploaded_keys if k.endswith(".csv")]
    assert len(csv_keys) == 1
    assert f"target_date={TARGET_DATE.isoformat()}" in csv_keys[0]
    assert "ingested_at=" in csv_keys[0]


def test_unchanged_content_skips_upload():
    sha = _sha256(CSV_BODY)
    manifest = json.dumps({"sha256": sha}).encode()
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=manifest)

    result = run_source_to_raw_power_usage(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        target_date=TARGET_DATE,
    )

    assert result.skipped is True
    assert result.snapshot_prefix is None
    storage.upload_bytes.assert_not_called()


def test_changed_content_saves_new_snapshot():
    old_manifest = json.dumps({"sha256": "old_hash_value"}).encode()
    scraper = _make_scraper()
    storage = _make_storage(manifest_body=old_manifest)

    result = run_source_to_raw_power_usage(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        target_date=TARGET_DATE,
    )

    assert result.skipped is False
    assert result.sha256 == _sha256(CSV_BODY)
    assert storage.upload_bytes.call_count == 4  # csv + metadata.json + manifest + log


def test_ingestion_log_records_power_usage_hokuriku_dataset_row():
    import io

    import polars as pl

    scraper = _make_scraper()
    storage = _make_storage(manifest_body=None)

    run_source_to_raw_power_usage(
        storage_client=storage,
        scraper=scraper,
        bucket_name="test-bucket",
        target_date=TARGET_DATE,
    )

    log_call = next(
        c
        for c in storage.upload_bytes.call_args_list
        if c.kwargs["object_name"] == "metadata/raw_ingestion_log.parquet"
    )
    log_df = pl.read_parquet(io.BytesIO(log_call.kwargs["body"]))
    assert log_df.height == 1
    row = log_df.row(0, named=True)
    assert row["dataset"] == "power_usage_hokuriku"
    assert row["snapshot_date"] == TARGET_DATE.isoformat()
    assert row["is_latest"] is True


# An error or "no data" page served with 200 instead of the CSV (issue #167).
HTML_PAGE = (
    b'<!DOCTYPE html>\n<html lang="ja"><head><title>Error</title></head>'
    b"<body>ready</body></html>"
)


def test_scrape_rejects_html_page_returned_instead_of_csv():
    scraper = _hokuriku_scraper(session=_mock_session_returning(HTML_PAGE))

    with pytest.raises(UnexpectedHtmlResponseError, match="target_date=2026-08-07"):
        scraper.scrape(TARGET_DATE)


def test_run_saves_nothing_when_the_source_returns_html():
    scraper = _hokuriku_scraper(session=_mock_session_returning(HTML_PAGE))
    storage = _make_storage(manifest_body=None)

    with pytest.raises(UnexpectedHtmlResponseError):
        run_source_to_raw_power_usage(
            storage_client=storage,
            scraper=scraper,
            bucket_name="test-bucket",
            target_date=TARGET_DATE,
        )

    storage.upload_bytes.assert_not_called()


# ---------------------------------------------------------------------------
# Other companies: Chubu's older days come out of a monthly ZIP
# ---------------------------------------------------------------------------


class _UrlSession:
    """Answers GETs from a URL -> (status, body) map; anything else is a 404."""

    def __init__(self, answers: dict[str, tuple[int, bytes]]) -> None:
        self.answers = answers
        self.requested: list[str] = []

    def request(self, *, method: str, url: str, **_: object) -> requests.Response:
        self.requested.append(url)
        status, body = self.answers.get(url, (404, b"not found"))
        response = requests.Response()
        response.status_code = status
        response._content = body
        response.url = url
        return response

    def close(self) -> None:
        pass


def _zip(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, body in files.items():
            archive.writestr(name, body)
    return buffer.getvalue()


CHUBU = AREAS["chubu"]
OLD_DAY = date(2019, 4, 1)
ZIP_URL, MEMBER = CHUBU.monthly_zip(OLD_DAY)  # type: ignore[misc]


def _chubu_scraper(answers: dict[str, tuple[int, bytes]]):
    session = _UrlSession(answers)
    return PowerUsageScraper(CHUBU, session=session), session  # type: ignore[arg-type]


def test_chubu_takes_an_older_day_out_of_the_monthly_zip() -> None:
    scraper, session = _chubu_scraper({ZIP_URL: (200, _zip({MEMBER: CSV_BODY}))})

    scraped = scraper.scrape(OLD_DAY)

    assert scraped.body == CSV_BODY
    assert scraped.file_name == "juyo_04_20190401.csv"  # same key as a daily file
    assert scraped.source_url == f"{ZIP_URL}!{MEMBER}"
    assert session.requested == [CHUBU.url(OLD_DAY), ZIP_URL]


def test_chubu_fetches_a_months_zip_once_for_all_its_days() -> None:
    second_member = CHUBU.monthly_zip(date(2019, 4, 2))[1]  # type: ignore[index]
    zip_body = _zip({MEMBER: CSV_BODY, second_member: CSV_BODY + b"2"})
    scraper, session = _chubu_scraper({ZIP_URL: (200, zip_body)})

    scraper.scrape(OLD_DAY)
    scraper.scrape(date(2019, 4, 2))

    assert session.requested.count(ZIP_URL) == 1


def test_chubu_prefers_the_daily_file_when_it_exists() -> None:
    day = date(2024, 10, 1)
    scraper, session = _chubu_scraper({CHUBU.url(day): (200, CSV_BODY)})

    scraper.scrape(day)

    assert session.requested == [CHUBU.url(day)]


def test_a_recent_chubu_day_missing_from_the_daily_url_does_not_use_the_zip() -> None:
    """The monthly ZIP may hold an older revision of a recent day; taking it
    would store stale data under the day's key instead of failing."""
    day = date(2026, 11, 27)
    zip_url, member = (
        "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
        "download_csv/202611_power_usage.zip",
        "202611_power_usage/20261127_power_usage.csv",
    )
    scraper, session = _chubu_scraper({zip_url: (200, _zip({member: CSV_BODY}))})

    with pytest.raises(requests.HTTPError):
        scraper.scrape(day)

    assert session.requested == [CHUBU.url(day)]


def test_chubu_does_not_fall_back_on_a_server_error() -> None:
    scraper, _ = _chubu_scraper({CHUBU.url(OLD_DAY): (500, b"oops")})

    with pytest.raises(requests.HTTPError):
        scraper.scrape(OLD_DAY)


def test_a_zip_without_the_day_is_an_error() -> None:
    scraper, _ = _chubu_scraper({ZIP_URL: (200, _zip({"other.csv": CSV_BODY}))})

    with pytest.raises(ValueError, match=r"has no 201904_power_usage/20190401"):
        scraper.scrape(OLD_DAY)


HOKKAIDO = AREAS["hokkaido"]
RECENT = date(2026, 12, 11)  # a day whose daily file is already gone


def _hokkaido_scraper(answers: dict[str, tuple[int, bytes]]):
    session = _UrlSession(answers)
    return PowerUsageScraper(HOKKAIDO, session=session), session  # type: ignore[arg-type]


def test_hokkaido_takes_a_recent_day_out_of_the_quarterly_zip_on_404() -> None:
    zip_url, member = HOKKAIDO.monthly_zip(RECENT)  # type: ignore[misc]
    scraper, _ = _hokkaido_scraper({zip_url: (200, _zip({member: CSV_BODY}))})

    scraped = scraper.scrape(RECENT)

    assert scraped.body == CSV_BODY
    assert scraped.file_name == "juyo_01_20261211.csv"
    assert scraped.source_url == f"{zip_url}!{member}"


def test_hokkaido_prefers_the_daily_file_and_does_not_touch_the_zip() -> None:
    scraper, session = _hokkaido_scraper({HOKKAIDO.url(RECENT): (200, CSV_BODY)})

    scraper.scrape(RECENT)

    assert session.requested == [HOKKAIDO.url(RECENT)]


def test_hokkaido_fetches_a_quarters_zip_once_for_all_its_days() -> None:
    zip_url, member = HOKKAIDO.monthly_zip(RECENT)  # type: ignore[misc]
    other = HOKKAIDO.monthly_zip(date(2026, 12, 12))[1]  # type: ignore[index]
    scraper, session = _hokkaido_scraper(
        {zip_url: (200, _zip({member: CSV_BODY, other: CSV_BODY + b"2"}))}
    )

    scraper.scrape(RECENT)
    scraper.scrape(date(2026, 12, 12))

    assert session.requested.count(zip_url) == 1


def test_hokkaido_does_not_fall_back_on_a_server_error() -> None:
    scraper, _ = _hokkaido_scraper({HOKKAIDO.url(RECENT): (500, b"oops")})

    with pytest.raises(requests.HTTPError):
        scraper.scrape(RECENT)


def test_hokkaido_zip_without_the_day_is_an_error() -> None:
    zip_url, _ = HOKKAIDO.monthly_zip(RECENT)  # type: ignore[misc]
    scraper, _ = _hokkaido_scraper({zip_url: (200, _zip({"other.csv": CSV_BODY}))})

    with pytest.raises(ValueError, match=r"has no juyo_01_20261211"):
        scraper.scrape(RECENT)


def test_tokyo_takes_a_day_out_of_the_monthly_zip_on_404() -> None:
    tokyo = AREAS["tokyo"]
    day = date(2023, 5, 3)
    zip_url, member = tokyo.monthly_zip(day)  # type: ignore[misc]
    session = _UrlSession({zip_url: (200, _zip({member: CSV_BODY}))})

    scraped = PowerUsageScraper(tokyo, session=session).scrape(day)  # type: ignore[arg-type]

    assert scraped.body == CSV_BODY
    assert scraped.file_name == "juyo_03_20230503.csv"
    assert member == "20230503_power_usage.csv"


def test_a_company_without_a_zip_raises_the_404() -> None:
    scraper = PowerUsageScraper(AREAS["okinawa"], session=_UrlSession({}))  # type: ignore[arg-type]

    with pytest.raises(requests.HTTPError):
        scraper.scrape(OLD_DAY)


def test_each_company_saves_under_its_own_prefix_and_dataset() -> None:
    scraper = MagicMock()
    scraper.area = AREAS["okinawa"]
    scraper.scrape.return_value = PowerUsageScrapedRawObject(
        file_name="juyo_10_20260807.csv",
        body=CSV_BODY,
        source_url=AREAS["okinawa"].url(TARGET_DATE),
    )
    storage = route_conditional_io(MagicMock())
    storage.get_object_or_none.return_value = None

    with patch(
        "pipeline.power_usage.source_to_raw_power_usage.append_ingestion_log_entry"
    ) as append:
        result = run_source_to_raw_power_usage(
            storage_client=storage,
            scraper=scraper,
            bucket_name="test-bucket",
            target_date=TARGET_DATE,
        )

    assert result.snapshot_prefix is not None
    assert result.snapshot_prefix.startswith(
        "raw/power_usage/okinawa/target_date=2026-08-07/"
    )
    assert append.call_args.kwargs["dataset"] == "power_usage_okinawa"
