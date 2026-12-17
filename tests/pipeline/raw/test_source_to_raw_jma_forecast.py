"""Unit tests for the JMA forecast source-to-raw workflow.

The forecast API only ever returns the latest snapshot, so every run that
fails or is skipped loses data for good. These tests pin the behaviours that
keep collection running: one office failing never stops the others, an
unchanged office is skipped without a write, and a body that is not JSON
(an HTML error page) is never saved as a snapshot.
"""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import polars as pl
import pytest
import requests
from _storage_doubles import SingleWriterConditionalPut

from common.http_scraper import UnexpectedHtmlResponseError
from common.raw_ingestion_log import DEFAULT_INGESTION_LOG_KEY
from pipeline.raw.source_to_raw_jma_forecast import (
    DATASET_NAME,
    JMA_OFFICES,
    OBJECT_PREFIX,
    JMAForecastConfig,
    JMAForecastScraper,
    JMAScrapedRawObject,
    run_source_to_raw_jma_forecast,
)

BUCKET = "test-bucket"
# 20:10 UTC is 05:10 JST the next day: the log's snapshot_date is the JST date.
FIRST_RUN_AT = datetime(2026, 10, 30, 20, 10, 0, tzinfo=UTC)
SECOND_RUN_AT = datetime(2026, 10, 31, 2, 10, 0, tzinfo=UTC)
TOKYO = "130000"
OSAKA = "270000"


class FakeStorage(SingleWriterConditionalPut):
    """In-memory stand-in for the two ObjectStorageClient calls the run uses."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.upload_count = 0

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def upload_bytes(
        self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body
        self.upload_count += 1

    def keys(self, suffix: str) -> list[str]:
        return sorted(k for k in self.objects if k.endswith(suffix))

    def read_log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


def _body(office_code: str, version: int = 1) -> bytes:
    payload = [{"reportDatetime": "2026-10-31T05:00:00+09:00", "office": office_code}]
    return json.dumps({"v": version, "data": payload}).encode()


def _fake_scraper(failing: dict[str, Exception] | None = None, version: int = 1):
    failing = failing or {}
    scraper = MagicMock()
    scraper.config = JMAForecastConfig()

    def _scrape(office_code: str) -> JMAScrapedRawObject:
        if office_code in failing:
            raise failing[office_code]
        return JMAScrapedRawObject(
            body=_body(office_code, version),
            etag=f'"etag-{office_code}"',
            last_modified="Fri, 30 Oct 2026 20:00:00 GMT",
        )

    scraper.scrape.side_effect = _scrape
    return scraper


def _run(storage, scraper, *, clock_at=FIRST_RUN_AT, sleep=None):
    return run_source_to_raw_jma_forecast(
        storage_client=storage,
        scraper=scraper,
        bucket_name=BUCKET,
        sleep=sleep or (lambda seconds: None),
        clock=lambda: clock_at,
    )


def _mock_session(body: bytes, headers: dict[str, str] | None = None) -> MagicMock:
    session = MagicMock()
    response = MagicMock()
    response.content = body
    response.headers = headers or {}
    response.raise_for_status.return_value = None
    session.request.return_value = response
    return session


# ---------------------------------------------------------------------------
# The office table
# ---------------------------------------------------------------------------


def test_there_are_ten_offices_one_per_power_area() -> None:
    assert len(JMA_OFFICES) == 10
    assert len({office.office_code for office in JMA_OFFICES}) == 10
    assert len({office.area_name for office in JMA_OFFICES}) == 10


def test_area_names_follow_the_jepx_spelling() -> None:
    """Silver joins to JEPX's area_name, which is lowercase (cut from the
    area_price_<area> column names), so 'Tokyo' would join nothing."""
    assert {office.area_name for office in JMA_OFFICES} == {
        "hokkaido",
        "tohoku",
        "tokyo",
        "hokuriku",
        "chubu",
        "kansai",
        "chugoku",
        "shikoku",
        "kyushu",
        "okinawa",
    }


def test_every_office_names_its_representative_codes() -> None:
    for office in JMA_OFFICES:
        assert len(office.class10_code) == 6 and office.class10_code.isdigit()
        assert office.class10_code[:2] == office.office_code[:2]
        assert len(office.amedas_code) == 5 and office.amedas_code.isdigit()
        assert office.city_name


def test_only_okinawa_has_no_jepx_area_price() -> None:
    assert [o.area_name for o in JMA_OFFICES if not o.has_jepx_area_price] == [
        "okinawa"
    ]


# ---------------------------------------------------------------------------
# JMAForecastScraper — one office per request
# ---------------------------------------------------------------------------


def test_scrape_requests_the_office_forecast_url() -> None:
    session = _mock_session(_body(TOKYO))
    scraper = JMAForecastScraper(session=session)

    scraper.scrape(TOKYO)

    kwargs = session.request.call_args.kwargs
    assert kwargs["method"] == "GET"
    assert kwargs["url"] == (
        "https://www.jma.go.jp/bosai/forecast/data/forecast/130000.json"
    )


def test_scrape_returns_the_body_and_the_validators_the_server_sent() -> None:
    headers = {"ETag": '"abc"', "Last-Modified": "Fri, 30 Oct 2026 20:00:00 GMT"}
    scraper = JMAForecastScraper(session=_mock_session(_body(TOKYO), headers))

    scraped = scraper.scrape(TOKYO)

    assert scraped.body == _body(TOKYO)
    assert scraped.etag == '"abc"'
    assert scraped.last_modified == "Fri, 30 Oct 2026 20:00:00 GMT"


def test_scrape_leaves_the_validators_empty_when_the_server_sends_none() -> None:
    scraper = JMAForecastScraper(session=_mock_session(_body(TOKYO)))

    scraped = scraper.scrape(TOKYO)

    assert scraped.etag is None
    assert scraped.last_modified is None


def test_scrape_rejects_an_html_page() -> None:
    page = b"<!doctype html><html><body>maintenance</body></html>"
    scraper = JMAForecastScraper(session=_mock_session(page))

    with pytest.raises(UnexpectedHtmlResponseError, match="130000"):
        scraper.scrape(TOKYO)


def test_scrape_rejects_a_body_that_is_not_json() -> None:
    scraper = JMAForecastScraper(session=_mock_session(b"not json at all"))

    with pytest.raises(ValueError, match="valid JSON"):
        scraper.scrape(TOKYO)


# ---------------------------------------------------------------------------
# run_source_to_raw_jma_forecast() — a full pass over the ten offices
# ---------------------------------------------------------------------------


def test_a_first_run_saves_a_snapshot_for_every_office() -> None:
    storage = FakeStorage()

    results = _run(storage, _fake_scraper())

    assert [r.status for r in results] == ["saved"] * 10
    assert len(storage.keys("/forecast.json")) == 10
    assert len(storage.keys("/metadata.json")) == 10


def test_a_snapshot_is_keyed_by_office_and_ingestion_time() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper())

    assert (
        f"{OBJECT_PREFIX}/office={TOKYO}/ingested_at=20261030T201000/forecast.json"
        in storage.objects
    )


def test_each_office_has_its_own_manifest() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper())

    manifest_key = f"{OBJECT_PREFIX}/manifests/office={TOKYO}/latest.json"
    manifest = json.loads(storage.objects[manifest_key])
    assert manifest["office_code"] == TOKYO
    assert len(manifest["sha256"]) == 64


def test_a_second_identical_run_skips_every_office_without_writing() -> None:
    storage = FakeStorage()
    _run(storage, _fake_scraper())
    uploads_after_first_run = storage.upload_count

    results = _run(storage, _fake_scraper(), clock_at=SECOND_RUN_AT)

    assert [r.status for r in results] == ["skipped"] * 10
    assert storage.upload_count == uploads_after_first_run


def test_only_the_changed_office_is_saved_again() -> None:
    storage = FakeStorage()
    _run(storage, _fake_scraper())
    scraper = _fake_scraper()
    original = scraper.scrape.side_effect

    def _tokyo_changed(office_code: str) -> JMAScrapedRawObject:
        if office_code == TOKYO:
            return JMAScrapedRawObject(body=_body(TOKYO, version=2))
        return original(office_code)

    scraper.scrape.side_effect = _tokyo_changed

    results = _run(storage, scraper, clock_at=SECOND_RUN_AT)

    by_office = {r.office_code: r.status for r in results}
    assert by_office[TOKYO] == "saved"
    assert [s for code, s in by_office.items() if code != TOKYO] == ["skipped"] * 9


def test_one_failing_office_does_not_stop_the_others() -> None:
    storage = FakeStorage()
    not_found = requests.HTTPError("404 Client Error: Not Found")

    results = _run(storage, _fake_scraper(failing={OSAKA: not_found}))

    by_office = {r.office_code: r for r in results}
    assert by_office[OSAKA].status == "failed"
    assert "404" in (by_office[OSAKA].error or "")
    assert [r.status for r in results].count("saved") == 9


def test_a_failed_office_leaves_no_snapshot_manifest_or_log_row() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper(failing={OSAKA: requests.HTTPError("404")}))

    assert not any(f"office={OSAKA}" in key for key in storage.objects)
    assert OSAKA not in "".join(storage.read_log()["file_path"].to_list())


def test_an_html_page_is_recorded_as_a_failure_not_saved() -> None:
    storage = FakeStorage()
    page = UnexpectedHtmlResponseError("returned an HTML page")

    results = _run(storage, _fake_scraper(failing={TOKYO: page}))

    assert {r.office_code: r.status for r in results}[TOKYO] == "failed"
    assert not any(f"office={TOKYO}" in key for key in storage.objects)


@pytest.mark.parametrize(
    "manifest",
    [b"{truncated", b"", b"[1, 2]", b'"just a string"'],
    ids=["truncated", "empty", "list", "string"],
)
def test_an_unreadable_manifest_is_treated_as_absent_and_the_office_is_saved(
    manifest: bytes,
) -> None:
    """A skipped forecast is gone for good: a bad manifest must not block a save."""
    storage = FakeStorage()
    storage.objects[f"{OBJECT_PREFIX}/manifests/office={TOKYO}/latest.json"] = manifest

    results = _run(storage, _fake_scraper())

    assert {r.office_code: r.status for r in results}[TOKYO] == "saved"
    assert [r.status for r in results].count("saved") == 10


def test_the_manifest_is_not_written_when_the_log_append_fails() -> None:
    """The manifest means "snapshot and log row both written"; without the log
    row it must stay behind, or the next run skips the forecast for ever."""

    class LogFailingStorage(FakeStorage):
        def upload_bytes(
            self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
        ) -> None:
            if object_name == DEFAULT_INGESTION_LOG_KEY:
                raise OSError("log write failed")
            super().upload_bytes(
                bucket_name=bucket_name,
                object_name=object_name,
                body=body,
                content_type=content_type,
            )

    storage = LogFailingStorage()

    results = _run(storage, _fake_scraper())

    assert [r.status for r in results] == ["failed"] * 10
    assert storage.keys("/latest.json") == []
    # The next run, with a working log, saves every office instead of skipping.
    retry = _run(FakeStorage(), _fake_scraper())
    assert [r.status for r in retry] == ["saved"] * 10


def test_offices_are_fetched_with_a_pause_between_requests() -> None:
    sleeps: list[float] = []

    _run(FakeStorage(), _fake_scraper(), sleep=sleeps.append)

    assert len(sleeps) == 9
    assert all(seconds > 0 for seconds in sleeps)


# ---------------------------------------------------------------------------
# Ingestion log — one latest row per office
# ---------------------------------------------------------------------------


def test_the_log_gets_one_latest_pending_row_per_office() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper())

    log = storage.read_log()
    assert log.height == 10
    assert set(log["dataset"].to_list()) == {DATASET_NAME}
    assert log["is_latest"].to_list() == [True] * 10
    assert log["bronze_status"].to_list() == ["pending"] * 10


def test_the_log_records_the_jst_fetch_date_and_no_fiscal_year() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper())

    log = storage.read_log()
    assert set(log["snapshot_date"].to_list()) == {"2026-10-31"}
    assert log["fiscal_year"].to_list() == [None] * 10


def test_the_log_records_the_validators_and_the_run() -> None:
    storage = FakeStorage()

    _run(storage, _fake_scraper())

    row = storage.read_log().filter(pl.col("file_path").str.contains(f"office={TOKYO}"))
    assert row["etag"].to_list() == [f'"etag-{TOKYO}"']
    assert row["last_modified"].to_list() == ["Fri, 30 Oct 2026 20:00:00 GMT"]
    assert row["execution_id"].item() not in (None, "")


def test_a_changed_snapshot_demotes_only_the_previous_one_of_that_office() -> None:
    storage = FakeStorage()
    _run(storage, _fake_scraper())
    changed = _fake_scraper(version=2)

    _run(storage, changed, clock_at=SECOND_RUN_AT)

    log = storage.read_log()
    tokyo = log.filter(pl.col("file_path").str.contains(f"office={TOKYO}"))
    assert sorted(tokyo["is_latest"].to_list()) == [False, True]
    assert log.filter(pl.col("is_latest")).height == 10
