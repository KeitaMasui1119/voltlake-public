"""Unit tests for the JMA XML feed source-to-raw workflow.

The long feed keeps about seven days of reports, so a missed run is recoverable
as long as the next run saves what is not yet stored. These tests pin that:
only VPFD51 / VPFW50 for the power areas' offices are saved, a stored file is
never fetched or written again, one failing file never stops the rest, and a
body that is not a JMA report is never saved.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest
from _storage_doubles import SingleWriterConditionalPut

from common.http_scraper import UnexpectedHtmlResponseError
from common.raw_ingestion_log import DEFAULT_INGESTION_LOG_KEY
from pipeline.raw.source_to_raw_jma_xml import (
    DATASET_NAME,
    OBJECT_PREFIX,
    JMAXmlScraper,
    parse_feed_entries,
    run_source_to_raw_jma_xml,
)

BUCKET = "test-bucket"
RUN_AT = datetime(2026, 12, 4, 20, 20, 0, tzinfo=UTC)
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "jma_forecast_xml"

TOKYO_SHORT = "20261204111640_0_VPFD51_130000.xml"
TOKYO_WEEKLY = "20261204073828_0_VPFW50_130000.xml"
OSAKA_SHORT = "20261204111650_0_VPFD51_270000.xml"
OVERVIEW = "20261204073135_0_VPFG50_130000.xml"
OTHER_OFFICE = "20261204111700_0_VPFD51_120000.xml"
OLD_FORMAT = "20261204111710_0_VPFD50_130000.xml"
DATA_URL = "https://www.data.jma.go.jp/developer/xml/data/"


def _feed(*names: str) -> bytes:
    entries = "".join(
        f"<entry><title>t</title><id>{DATA_URL}{name}</id>"
        "<updated>2026-12-04T11:16:40Z</updated>"
        "<author><name>気象庁</name></author>"
        f'<link type="application/xml" href="{DATA_URL}{name}"/>'
        '<content type="text">c</content></entry>'
        for name in names
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom"><title>長期（定時）</title>'
        f"{entries}</feed>"
    ).encode()


def _key(office: str, name: str) -> str:
    return f"{OBJECT_PREFIX}/office={office}/{name}"


class FakeStorage(SingleWriterConditionalPut):
    """In-memory stand-in for the ObjectStorageClient calls the run uses."""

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

    def read_log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


class FakeScraper:
    """Serves a feed and per-file bodies; records every fetch."""

    def __init__(
        self,
        feed: bytes,
        bodies: dict[str, bytes] | None = None,
        failing: dict[str, Exception] | None = None,
    ) -> None:
        self.feed = feed
        self.bodies = bodies or {}
        self.failing = failing or {}
        self.fetched: list[str] = []
        self.feed_requests: list[str] = []

    def fetch_feed(self, feed: str) -> bytes:
        self.feed_requests.append(feed)
        return self.feed

    def fetch_report(self, url: str) -> bytes:
        name = url.rsplit("/", 1)[-1]
        self.fetched.append(name)
        if name in self.failing:
            raise self.failing[name]
        return self.bodies.get(name, f"<Report>{name}</Report>".encode())


def _run(
    storage: FakeStorage, scraper: FakeScraper, sleeps: list[float] | None = None
) -> list[Any]:
    return run_source_to_raw_jma_xml(
        storage_client=storage,  # type: ignore[arg-type]
        scraper=scraper,  # type: ignore[arg-type]
        bucket_name=BUCKET,
        execution_id="exec-1",
        sleep=(sleeps if sleeps is not None else []).append,
        clock=lambda: RUN_AT,
    )


def test_parse_feed_entries_reads_data_code_and_office_from_the_file_name() -> None:
    entries = parse_feed_entries(_feed(TOKYO_SHORT, OVERVIEW))

    assert [(e.file_name, e.data_code, e.office_code) for e in entries] == [
        (TOKYO_SHORT, "VPFD51", "130000"),
        (OVERVIEW, "VPFG50", "130000"),
    ]
    assert entries[0].url == f"{DATA_URL}{TOKYO_SHORT}"


def test_parse_feed_entries_skips_an_entry_with_an_unexpected_id() -> None:
    feed = _feed(TOKYO_SHORT).replace(b"VPFD51_130000.xml", b"weird.xml", 1)

    assert parse_feed_entries(feed) == []


def test_only_forecast_reports_of_the_power_area_offices_are_saved() -> None:
    storage = FakeStorage()
    scraper = FakeScraper(
        _feed(
            TOKYO_SHORT, TOKYO_WEEKLY, OSAKA_SHORT, OVERVIEW, OTHER_OFFICE, OLD_FORMAT
        )
    )

    results = _run(storage, scraper)

    assert sorted(scraper.fetched) == sorted([TOKYO_SHORT, TOKYO_WEEKLY, OSAKA_SHORT])
    assert [r.status for r in results] == ["saved"] * 3
    assert _key("130000", TOKYO_SHORT) in storage.objects
    assert _key("270000", OSAKA_SHORT) in storage.objects
    assert not any(OVERVIEW in key or "120000" in key for key in storage.objects)


def test_the_body_is_stored_unchanged() -> None:
    body = (FIXTURES / TOKYO_SHORT).read_bytes()
    storage = FakeStorage()

    _run(storage, FakeScraper(_feed(TOKYO_SHORT), {TOKYO_SHORT: body}))

    assert storage.objects[_key("130000", TOKYO_SHORT)] == body


def test_each_saved_file_gets_an_ingestion_log_row() -> None:
    storage = FakeStorage()

    _run(storage, FakeScraper(_feed(TOKYO_SHORT, OSAKA_SHORT)))

    log = storage.read_log()
    assert set(log["dataset"]) == {DATASET_NAME}
    assert set(log["file_path"]) == {
        _key("130000", TOKYO_SHORT),
        _key("270000", OSAKA_SHORT),
    }
    assert set(log["execution_id"]) == {"exec-1"}


def test_a_stored_file_is_not_fetched_or_written_again() -> None:
    storage = FakeStorage()
    _run(storage, FakeScraper(_feed(TOKYO_SHORT)))
    uploads_after_first_run = storage.upload_count
    second = FakeScraper(_feed(TOKYO_SHORT, OSAKA_SHORT))

    results = _run(storage, second)

    assert second.fetched == [OSAKA_SHORT]
    assert {r.file_name: r.status for r in results} == {
        TOKYO_SHORT: "skipped",
        OSAKA_SHORT: "saved",
    }
    assert storage.upload_count > uploads_after_first_run


def test_a_file_in_storage_but_not_in_the_log_is_logged_without_rewriting_it() -> None:
    """A run that died between the upload and the log append is repaired."""
    storage = FakeStorage()
    storage.objects[_key("130000", TOKYO_SHORT)] = b"already-here"
    scraper = FakeScraper(_feed(TOKYO_SHORT))

    results = _run(storage, scraper)

    assert storage.objects[_key("130000", TOKYO_SHORT)] == b"already-here"
    assert scraper.fetched == []
    assert results[0].status == "saved"
    assert set(storage.read_log()["file_path"]) == {_key("130000", TOKYO_SHORT)}


def test_one_failing_file_does_not_stop_the_others() -> None:
    storage = FakeStorage()
    scraper = FakeScraper(
        _feed(TOKYO_SHORT, OSAKA_SHORT),
        failing={TOKYO_SHORT: ConnectionError("reset")},
    )

    results = _run(storage, scraper)

    by_name = {r.file_name: r for r in results}
    assert by_name[TOKYO_SHORT].status == "failed"
    assert "reset" in (by_name[TOKYO_SHORT].error or "")
    assert by_name[OSAKA_SHORT].status == "saved"
    assert _key("130000", TOKYO_SHORT) not in storage.objects
    assert set(storage.read_log()["file_path"]) == {_key("270000", OSAKA_SHORT)}


def test_a_failed_file_is_retried_by_the_next_run() -> None:
    storage = FakeStorage()
    _run(storage, FakeScraper(_feed(TOKYO_SHORT), failing={TOKYO_SHORT: OSError("x")}))

    results = _run(storage, FakeScraper(_feed(TOKYO_SHORT)))

    assert results[0].status == "saved"


def test_an_unreachable_feed_raises_instead_of_reporting_an_empty_run() -> None:
    class Down(FakeScraper):
        def fetch_feed(self, feed: str) -> bytes:
            raise ConnectionError("feed down")

    with pytest.raises(ConnectionError, match="feed down"):
        _run(FakeStorage(), Down(b""))


def test_it_pauses_between_fetches_but_not_before_the_first() -> None:
    sleeps: list[float] = []

    _run(
        FakeStorage(),
        FakeScraper(_feed(TOKYO_SHORT, OSAKA_SHORT, TOKYO_WEEKLY)),
        sleeps,
    )

    assert len(sleeps) == 2


def test_duplicate_feed_entries_are_saved_once() -> None:
    storage = FakeStorage()
    scraper = FakeScraper(_feed(TOKYO_SHORT, TOKYO_SHORT))

    _run(storage, scraper)

    assert scraper.fetched == [TOKYO_SHORT]


def test_the_requested_feed_is_the_one_fetched() -> None:
    scraper = FakeScraper(_feed())

    run_source_to_raw_jma_xml(
        storage_client=FakeStorage(),  # type: ignore[arg-type]
        scraper=scraper,  # type: ignore[arg-type]
        bucket_name=BUCKET,
        feed="high-frequency",
        sleep=lambda _s: None,
        clock=lambda: RUN_AT,
    )

    assert scraper.feed_requests == ["high-frequency"]


# --- the scraper itself: what it refuses to hand back ---------------------


def _scraper_returning(body: bytes) -> JMAXmlScraper:
    scraper = JMAXmlScraper()
    scraper._execute = lambda spec: SimpleNamespace(content=body, headers={})  # type: ignore[method-assign]
    return scraper


def test_the_scraper_returns_a_valid_report_unchanged() -> None:
    body = (FIXTURES / TOKYO_SHORT).read_bytes()

    assert _scraper_returning(body).fetch_report(f"{DATA_URL}{TOKYO_SHORT}") == body


def test_the_scraper_refuses_an_html_page_served_with_200() -> None:
    with pytest.raises(UnexpectedHtmlResponseError):
        _scraper_returning(b"<!DOCTYPE html><html>maintenance</html>").fetch_report(
            f"{DATA_URL}{TOKYO_SHORT}"
        )


def test_the_scraper_refuses_a_body_that_is_not_a_jma_report() -> None:
    with pytest.raises(ValueError, match="Report"):
        _scraper_returning(b"<root><a/></root>").fetch_report(
            f"{DATA_URL}{TOKYO_SHORT}"
        )


def test_the_scraper_refuses_a_feed_that_is_not_atom() -> None:
    with pytest.raises(ValueError, match="feed"):
        _scraper_returning(b"<root><a/></root>").fetch_feed("long")
