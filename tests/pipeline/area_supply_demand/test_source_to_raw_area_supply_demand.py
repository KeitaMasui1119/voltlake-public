"""Area supply-demand (eria_jukyu) source-to-raw: fetch, ZIP fallback, snapshots.

The HTTP session and the object storage are fakes; what is under test is which
URL is asked for, what is saved under which key and in which order, and what a
repeat or a failure does.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from datetime import UTC, datetime

import polars as pl
import pytest
import requests
from _storage_doubles import SingleWriterConditionalPut

from common.http_scraper import UnexpectedHtmlResponseError
from common.raw_ingestion_log import DEFAULT_INGESTION_LOG_KEY
from common.storage_client import ObjectStorageClient
from pipeline.area_supply_demand.area_supply_demand_common import AREAS
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import (
    AreaSupplyDemandScraper,
    MonthNotPublishedError,
    resolve_months,
    run_source_to_raw_area_supply_demand,
)

BUCKET = "test-bucket"
CSV = "単位[MW平均],,\nDATE,TIME,エリア需要\n2024/10/1,0:00,30100\n".encode("cp932")
NOW = datetime(2026, 11, 28, 8, 5, 9, tzinfo=UTC)


class FakeStorage(SingleWriterConditionalPut):
    """In-memory object storage that remembers the order of its writes."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.writes: list[str] = []

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def upload_bytes(
        self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body
        self.writes.append(object_name)

    def log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


class FakeSession:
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


def _storage() -> tuple[FakeStorage, ObjectStorageClient]:
    fake = FakeStorage()
    return fake, fake  # type: ignore[return-value]


def _scraper(answers: dict[str, tuple[int, bytes]]) -> AreaSupplyDemandScraper:
    return AreaSupplyDemandScraper(session=FakeSession(answers))  # type: ignore[arg-type]


def _zip(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, body in files.items():
            archive.writestr(name, body)
    return buffer.getvalue()


def _run(storage, scraper, area="tokyo", months=("202410",), clock=lambda: NOW):
    return run_source_to_raw_area_supply_demand(
        storage, scraper, BUCKET, area, months, clock=clock, execution_id="run-1"
    )


def _zip_url(area: str, ym: str) -> str:
    url = AREAS[area].zip_url(ym)
    assert url is not None
    return url


# --- scrape ---------------------------------------------------------------


def test_scrape_returns_the_body_under_the_companys_file_name() -> None:
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202410"): (200, CSV)})

    scraped = scraper.scrape(tokyo, "202410")

    assert scraped.file_name == "eria_jukyu_202410_03.csv"
    assert scraped.body == CSV
    assert scraped.source_url == tokyo.url("202410")


def test_scrape_refuses_an_html_page_served_as_the_file() -> None:
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202410"): (200, b"<html>maintenance</html>")})

    with pytest.raises(UnexpectedHtmlResponseError):
        scraper.scrape(tokyo, "202410")


def test_a_404_means_the_month_is_not_published_for_a_company_without_a_zip() -> None:
    scraper = _scraper({})

    with pytest.raises(MonthNotPublishedError, match="202410"):
        scraper.scrape(AREAS["tokyo"], "202410")


def test_a_server_error_is_not_taken_for_an_unpublished_month() -> None:
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202410"): (500, b"oops")})

    with pytest.raises(requests.HTTPError):
        scraper.scrape(tokyo, "202410")


def test_chubu_falls_back_to_the_fiscal_year_zip_on_404() -> None:
    chubu = AREAS["chubu"]
    zip_body = _zip({"eria_jukyu_202410_04.csv": CSV, "eria_jukyu_202411_04.csv": b"x"})
    scraper = _scraper({_zip_url("chubu", "202410"): (200, zip_body)})

    scraped = scraper.scrape(chubu, "202410")

    assert scraped.body == CSV
    assert scraped.file_name == "eria_jukyu_202410_04.csv"
    assert scraped.source_url == _zip_url("chubu", "202410")


def test_chubu_prefers_the_monthly_url_when_it_exists() -> None:
    chubu = AREAS["chubu"]
    session = FakeSession({chubu.url("202611"): (200, CSV)})
    scraper = AreaSupplyDemandScraper(session=session)  # type: ignore[arg-type]

    scraper.scrape(chubu, "202611")

    assert session.requested == [chubu.url("202611")]


def test_chubu_does_not_fall_back_on_a_server_error() -> None:
    chubu = AREAS["chubu"]
    scraper = _scraper({chubu.url("202410"): (500, b"oops")})

    with pytest.raises(requests.HTTPError):
        scraper.scrape(chubu, "202410")


def test_a_zip_without_the_month_means_the_month_is_not_published() -> None:
    scraper = _scraper({_zip_url("chubu", "202410"): (200, _zip({"other.csv": CSV}))})

    with pytest.raises(
        MonthNotPublishedError, match=r"has no eria_jukyu_202410_04\.csv"
    ):
        scraper.scrape(AREAS["chubu"], "202410")


def test_a_missing_zip_means_the_month_is_not_published() -> None:
    scraper = _scraper({})  # the monthly URL and the ZIP both answer 404

    with pytest.raises(MonthNotPublishedError):
        scraper.scrape(AREAS["chubu"], "202410")


# --- snapshots ------------------------------------------------------------


def test_saves_snapshot_metadata_and_manifest_in_that_order() -> None:
    fake, storage = _storage()
    tokyo = AREAS["tokyo"]

    results = _run(storage, _scraper({tokyo.url("202410"): (200, CSV)}))

    assert [r.status for r in results] == ["saved"]
    prefix = "raw/area_supply_demand/tokyo/month=202410/ingested_at=20261128T080509"
    manifest = "raw/area_supply_demand/manifests/tokyo/month=202410/latest.json"
    assert fake.writes[:2] == [
        f"{prefix}/eria_jukyu_202410_03.csv",
        f"{prefix}/metadata.json",
    ]
    assert fake.writes[-1] == manifest
    assert fake.objects[f"{prefix}/eria_jukyu_202410_03.csv"] == CSV
    saved = json.loads(fake.objects[manifest])
    assert saved["sha256"] == hashlib.sha256(CSV).hexdigest()
    assert saved["month"] == "202410"


def test_logs_the_snapshot_for_bronze() -> None:
    fake, storage = _storage()
    tokyo = AREAS["tokyo"]

    _run(storage, _scraper({tokyo.url("202410"): (200, CSV)}))

    row = fake.log().row(0, named=True)
    assert row["dataset"] == "area_supply_demand_tokyo"
    assert row["file_path"].endswith("/eria_jukyu_202410_03.csv")
    assert row["bronze_status"] == "pending"
    assert row["is_latest"] is True
    assert row["execution_id"] == "run-1"
    assert row["snapshot_date"] == "2026-11-28"


def test_an_unchanged_month_is_skipped() -> None:
    fake, storage = _storage()
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202410"): (200, CSV)})
    _run(storage, scraper)
    writes_after_first = len(fake.writes)

    results = _run(storage, scraper)

    assert [r.status for r in results] == ["skipped"]
    assert len(fake.writes) == writes_after_first


def test_a_changed_month_is_saved_again_and_only_its_log_row_stays_latest() -> None:
    fake, storage = _storage()
    tokyo = AREAS["tokyo"]
    answers = {
        tokyo.url("202410"): (200, CSV),
        tokyo.url("202411"): (200, CSV + b"2024/11/1,0:30,1\n"),
    }
    _run(storage, _scraper(answers), months=("202410", "202411"))
    answers[tokyo.url("202411")] = (200, CSV + b"2024/11/1,0:30,2\n")

    later = datetime(2026, 11, 29, 8, 5, 9, tzinfo=UTC)
    results = _run(
        storage, _scraper(answers), months=("202410", "202411"), clock=lambda: later
    )

    assert [r.status for r in results] == ["skipped", "saved"]
    log = fake.log()
    assert log.height == 3
    latest = log.filter(pl.col("is_latest"))
    assert latest.height == 2  # one per month
    months = latest["file_path"].str.extract(r"month=(\d{6})").sort().to_list()
    assert months == ["202410", "202411"]


def test_one_failing_month_does_not_stop_the_others() -> None:
    fake, storage = _storage()
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202411"): (200, CSV)})  # 202410 is a 404

    results = _run(storage, scraper, months=("202410", "202411"))

    assert [r.status for r in results] == ["failed", "saved"]
    assert results[0].error
    assert "month=202411" in fake.log()["file_path"][0]


# --- months not published yet ----------------------------------------------


def test_the_newest_months_may_be_not_published_yet() -> None:
    # Tohoku on 2026-12-18: 202609 and 202610 published, 202611 and 202612 not.
    fake, storage = _storage()
    tohoku = AREAS["tohoku"]
    scraper = _scraper(
        {tohoku.url("202609"): (200, CSV), tohoku.url("202610"): (200, CSV + b"x")}
    )

    results = _run(
        storage, scraper, area="tohoku", months=("202609", "202610", "202611", "202612")
    )

    assert [r.status for r in results] == [
        "saved",
        "saved",
        "not_published",
        "not_published",
    ]
    assert fake.log().height == 2


def test_a_missing_month_before_a_published_one_is_a_failure() -> None:
    # A gap is not "not published yet": the company skipped a month or moved it.
    _, storage = _storage()
    tohoku = AREAS["tohoku"]
    scraper = _scraper(
        {tohoku.url("202609"): (200, CSV), tohoku.url("202611"): (200, CSV + b"x")}
    )

    results = _run(
        storage, scraper, area="tohoku", months=("202609", "202610", "202611")
    )

    assert [r.status for r in results] == ["saved", "failed", "saved"]
    assert "202611" in (results[1].error or "")


def test_no_month_published_at_all_is_a_failure() -> None:
    # Every month answering 404 looks like a moved URL, not a late publication.
    _, storage = _storage()
    scraper = _scraper({})

    results = _run(storage, scraper, area="tohoku", months=("202611", "202612"))

    assert [r.status for r in results] == ["failed", "failed"]
    assert all(r.error for r in results)


def test_an_unchanged_month_counts_as_published() -> None:
    _, storage = _storage()
    tokyo = AREAS["tokyo"]
    scraper = _scraper({tokyo.url("202610"): (200, CSV)})
    _run(storage, scraper, months=("202610",))

    results = _run(storage, scraper, months=("202610", "202611"))

    assert [r.status for r in results] == ["skipped", "not_published"]


def test_the_order_of_the_months_does_not_matter() -> None:
    # Months compare as YYYYMM: newest first gives the same answer per month.
    _, storage = _storage()
    tohoku = AREAS["tohoku"]
    scraper = _scraper(
        {tohoku.url("202609"): (200, CSV), tohoku.url("202610"): (200, CSV + b"x")}
    )

    results = _run(
        storage, scraper, area="tohoku", months=("202612", "202611", "202610", "202609")
    )

    assert {r.ym: r.status for r in results} == {
        "202612": "not_published",
        "202611": "not_published",
        "202610": "saved",
        "202609": "saved",
    }


def test_a_month_that_failed_otherwise_stays_failed_and_is_not_a_found_one() -> None:
    # An HTML page for 202610 is a failure of its own; it neither becomes
    # "not published" nor makes the later 404 a gap.
    _, storage = _storage()
    tohoku = AREAS["tohoku"]
    scraper = _scraper(
        {
            tohoku.url("202609"): (200, CSV),
            tohoku.url("202610"): (200, b"<html>maintenance</html>"),
        }
    )

    results = _run(
        storage, scraper, area="tohoku", months=("202609", "202610", "202611")
    )

    assert [r.status for r in results] == ["saved", "failed", "not_published"]


# --- which months ---------------------------------------------------------


def test_by_default_this_month_and_last_month() -> None:
    months = resolve_months(AREAS["tokyo"], from_month=None, to_month=None, today=NOW)

    assert months == ["202610", "202611"]


def test_by_default_tohoku_goes_back_three_months() -> None:
    months = resolve_months(AREAS["tohoku"], from_month=None, to_month=None, today=NOW)

    assert months == ["202608", "202609", "202610", "202611"]


def test_a_range_is_clipped_to_when_the_company_starts_publishing() -> None:
    months = resolve_months(
        AREAS["hokkaido"], from_month="202312", to_month="202405", today=NOW
    )

    assert months == ["202404", "202405"]


def test_the_month_is_the_japanese_one() -> None:
    # 2026-11-30 16:00 UTC is already 12-01 in Japan
    late = datetime(2026, 11, 30, 16, 0, tzinfo=UTC)

    months = resolve_months(AREAS["tokyo"], from_month=None, to_month=None, today=late)

    assert months[-1] == "202612"
