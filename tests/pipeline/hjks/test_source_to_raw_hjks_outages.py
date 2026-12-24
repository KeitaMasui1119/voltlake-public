"""Unit tests for the HJKS outage source-to-raw workflow.

The session flow (GET the page, read the CSRF token and the form action, POST
``csv=csv``) is checked against a mocked ``requests`` session, and the snapshot
path against an in-memory storage fake. Nothing here reaches the network.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from typing import cast
from unittest.mock import MagicMock

import pytest
import requests
from _storage_doubles import SingleWriterConditionalPut

from common import http_scraper
from common.http_scraper import UnexpectedHtmlResponseError
from common.storage_client import ObjectStorageClient
from pipeline.hjks.hjks_common import ENCODING, SOURCE_COLUMNS
from pipeline.hjks.source_to_raw_hjks_outages import (
    DATASET_NAME,
    HOST_URL,
    MANIFEST_KEY,
    OUTAGES_URL,
    HjksOutagesScraper,
    LegacyTlsAdapter,
    _gzip_deterministic,
    _new_session,
    parse_download_form,
    run_source_to_raw_hjks_outages,
)

PAGE_HTML = """
<form method="post" action="outages;jsessionid=ABC123">
<input type="hidden" name="csv" id="csv" value="" />
<input type="hidden" name="_csrf" value="token-1" />
</form>
"""

HEADER = ",".join(SOURCE_COLUMNS)
ROW = (
    '"東京","テスト発電","99999","テスト発電所","水力","1号機","300000",'
    '"計画停止","","","2026/12/12 14:50","あり","2026/12/20","点検",'
    '"2026/12/12 15:31",'
)
CSV_BYTES = f"{HEADER}\n{ROW}\n".encode(ENCODING)


def _session(csv_body: bytes = CSV_BYTES) -> MagicMock:
    session = MagicMock()
    page = MagicMock(status_code=200, text=PAGE_HTML, url=OUTAGES_URL)
    page.raise_for_status.return_value = None
    session.get.return_value = page
    download = MagicMock(status_code=200, content=csv_body)
    download.raise_for_status.return_value = None
    session.request.return_value = download
    return session


def _run(storage: FakeStorage, csv_body: bytes = CSV_BYTES):
    client = cast(ObjectStorageClient, storage)
    scraper = HjksOutagesScraper(session=_session(csv_body))
    return run_source_to_raw_hjks_outages(client, scraper, "bucket")


class FakeStorage(SingleWriterConditionalPut):
    """Just enough of ObjectStorageClient for a snapshot and its log."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def upload_bytes(
        self, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)


def test_parse_download_form_resolves_the_action_against_the_page() -> None:
    action, csrf = parse_download_form(PAGE_HTML, page_url=OUTAGES_URL)

    assert action == "https://hjks.jepx.or.jp/hjks/outages;jsessionid=ABC123"
    assert csrf == "token-1"


def test_parse_download_form_fails_loudly_when_the_layout_changes() -> None:
    with pytest.raises(ValueError, match="no download form"):
        parse_download_form("<html>moved</html>", page_url=OUTAGES_URL)


def test_scrape_posts_csv_and_the_csrf_token_to_the_form_action() -> None:
    session = _session()
    scraper = HjksOutagesScraper(session=session)

    scraped = scraper.scrape()

    session.get.assert_called_once()
    assert session.get.call_args.args[0] == OUTAGES_URL
    request = session.request.call_args.kwargs
    assert request["method"] == "POST"
    assert request["url"] == "https://hjks.jepx.or.jp/hjks/outages;jsessionid=ABC123"
    assert request["data"] == {"csv": "csv", "_csrf": "token-1"}
    assert scraped.body == CSV_BYTES
    assert scraped.file_name.startswith("hjks_outages_")


class SessionSite:
    """HJKS as a retry meets it: each page load opens a session with its own form.

    ``answers`` are the statuses of the CSV requests in turn, or an exception.
    """

    def __init__(self, *answers: int | Exception) -> None:
        self._answers = iter(answers)
        self.posted: list[tuple[str, str]] = []
        self.page_loads = 0
        self.session = MagicMock()
        self.session.get.side_effect = self._page
        self.session.request.side_effect = self._csv

    def _page(self, url: str, **_: object) -> requests.Response:
        self.page_loads += 1
        html = PAGE_HTML.replace("token-1", f"token-{self.page_loads}").replace(
            "ABC123", f"S{self.page_loads}"
        )
        return _response(200, html.encode(), OUTAGES_URL)

    def _csv(self, **request: object) -> requests.Response:
        data = cast(dict[str, str], request["data"])
        self.posted.append((str(request["url"]).split("=")[-1], data["_csrf"]))
        answer = next(self._answers)
        if isinstance(answer, Exception):
            raise answer
        return _response(answer, CSV_BYTES if answer == 200 else b"", OUTAGES_URL)


def _response(status: int, body: bytes, url: str) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = body
    response.encoding = "utf-8"
    response.url = url
    return response


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    recorded: list[float] = []
    monkeypatch.setattr(http_scraper.time, "sleep", recorded.append)
    return recorded


@pytest.mark.parametrize(
    "failure", [500, 503, requests.Timeout("slow"), requests.ConnectionError("cut")]
)
def test_a_failed_download_starts_over_from_the_page_after_a_minute(
    sleeps: list[float], failure: int | Exception
) -> None:
    """2026-12-21: a 500, then the same form again 2.2 seconds later got a 403."""
    site = SessionSite(failure, 200)

    scraped = HjksOutagesScraper(session=site.session).scrape()

    assert scraped.body == CSV_BYTES
    assert site.posted == [("S1", "token-1"), ("S2", "token-2")]
    assert site.session.cookies.clear.call_count == 2
    assert len(sleeps) == 1
    assert sleeps[0] >= 60


@pytest.mark.parametrize(
    "failure",
    [
        _response(502, b"", OUTAGES_URL),
        requests.Timeout("slow"),
        requests.ConnectionError("cut"),
    ],
    ids=["502", "timeout", "connection"],
)
def test_a_page_that_fails_to_load_is_tried_again(
    sleeps: list[float], failure: requests.Response | Exception
) -> None:
    site = SessionSite(200)
    site.session.get.side_effect = [
        failure,
        _response(200, PAGE_HTML.encode(), OUTAGES_URL),
    ]

    assert HjksOutagesScraper(session=site.session).scrape().body == CSV_BYTES
    assert len(sleeps) == 1


def test_a_refused_download_is_not_repeated(sleeps: list[float]) -> None:
    site = SessionSite(403)

    with pytest.raises(requests.HTTPError, match="403"):
        HjksOutagesScraper(session=site.session).scrape()

    assert len(site.posted) == 1
    assert sleeps == []


def test_the_last_error_is_raised_when_the_attempts_run_out(
    sleeps: list[float],
) -> None:
    site = SessionSite(500, 500, 500)

    with pytest.raises(requests.HTTPError, match="500"):
        HjksOutagesScraper(session=site.session).scrape()

    assert site.page_loads == 3
    assert len(sleeps) == 2


def test_scrape_rejects_an_html_page_in_place_of_the_csv() -> None:
    scraper = HjksOutagesScraper(session=_session(b"<html><body>error</body></html>"))

    with pytest.raises(UnexpectedHtmlResponseError):
        scraper.scrape()


def test_scrape_rejects_a_file_whose_header_changed() -> None:
    changed = f"{HEADER},新しい列\n{ROW}\n".encode(ENCODING)
    scraper = HjksOutagesScraper(session=_session(changed))

    with pytest.raises(ValueError, match="Unexpected HJKS outage CSV header"):
        scraper.scrape()


def test_build_request_needs_prepare_first() -> None:
    scraper = HjksOutagesScraper(session=_session())

    with pytest.raises(RuntimeError, match="prepare"):
        scraper.build_request(MagicMock())


def test_the_legacy_tls_adapter_is_mounted_for_the_hjks_host_only() -> None:
    session = _new_session()

    assert isinstance(session.get_adapter(f"{HOST_URL}hjks/outages"), LegacyTlsAdapter)
    assert not isinstance(session.get_adapter("https://example.com/"), LegacyTlsAdapter)
    assert not isinstance(session.get_adapter("https://www.jepx.jp/"), LegacyTlsAdapter)


def test_gzip_is_deterministic_and_lossless() -> None:
    assert _gzip_deterministic(CSV_BYTES) == _gzip_deterministic(CSV_BYTES)
    assert gzip.decompress(_gzip_deterministic(CSV_BYTES)) == CSV_BYTES


def test_the_first_run_saves_a_gzipped_snapshot_and_a_manifest() -> None:
    storage = FakeStorage()

    result = _run(storage)

    assert not result.skipped
    assert result.snapshot_prefix is not None
    snapshot_keys = [k for k in storage.objects if k.endswith(".csv.gz")]
    assert len(snapshot_keys) == 1
    assert snapshot_keys[0].startswith("raw/hjks/outages/ingested_at=")
    assert gzip.decompress(storage.objects[snapshot_keys[0]]) == CSV_BYTES
    manifest = json.loads(storage.objects[MANIFEST_KEY])
    assert manifest["sha256"] == hashlib.sha256(CSV_BYTES).hexdigest()
    assert manifest["content_length"] == len(CSV_BYTES)
    assert manifest["stored_length"] < manifest["content_length"] + 100
    assert any(DATASET_NAME in key or "ingestion" in key for key in storage.objects)


def test_a_second_run_with_the_same_file_saves_nothing() -> None:
    storage = FakeStorage()
    _run(storage)
    saved = dict(storage.objects)

    result = _run(storage)

    assert result.skipped
    assert storage.objects == saved


def test_a_changed_file_is_saved_as_a_new_snapshot() -> None:
    storage = FakeStorage()
    _run(storage)
    revised = f"{HEADER}\n{ROW}\n{ROW.replace('99999', '99998')}\n".encode(ENCODING)

    result = _run(storage, revised)

    assert not result.skipped
    assert json.loads(storage.objects[MANIFEST_KEY])["sha256"] == (
        hashlib.sha256(revised).hexdigest()
    )
