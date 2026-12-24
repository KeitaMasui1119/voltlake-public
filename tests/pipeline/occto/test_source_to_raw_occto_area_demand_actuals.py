"""OCCTO area demand actuals source-to-raw: the five-request flow and the snapshot.

The HTTP session and the object storage are fakes. What is pinned is the flow
observed on the live site on 2026-12-15: open a session, open the download
screen, then print -> ok -> download, each answer carrying the token the next
request needs, with a pause between requests; and that an error answer (which
the site sends as HTTP 200) stops the run before anything is saved.
"""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest
import requests
from _storage_doubles import SingleWriterConditionalPut

from common.http_scraper import UnexpectedHtmlResponseError
from common.raw_ingestion_log import DEFAULT_INGESTION_LOG_KEY
from pipeline.occto.source_to_raw_occto_area_demand_actuals import (
    DATASET_NAME,
    MAX_DAYS_PER_REQUEST,
    OcctoAreaDemandConfig,
    OcctoAreaDemandScraper,
    OcctoGridInfoError,
    resolve_default_date_range,
    run_source_to_raw_occto_area_demand_actuals,
)

FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "occto_area_demand_actuals"
    / "demand_actuals_daily_2026-12-13.csv"
)
BUCKET = "test-bucket"
NOW = datetime(2026, 12, 15, 20, 45, 1, tzinfo=UTC)  # 2026-12-16 05:45 JST


def _ajax_answer(header: dict[str, str] | None = None, **root: Any) -> bytes:
    body: dict[str, Any] = {
        "actionResult": {"commitData": "", "errorState": "0"},
        "bizRoot": None
        if header is None
        else {"header": {k: {"value": v} for k, v in header.items()}},
        "confirmationMessage": None,
        "errFields": None,
        "errMessage": None,
        "interceptorErr": None,
        "returnCode": "0",
    }
    body.update(root)
    return json.dumps({"root": body}, ensure_ascii=False).encode()


PRINT_OK = _ajax_answer({"requestToken": "token-1"})
OK_OK = _ajax_answer({"requestToken": "token-2", "downloadKey": "20261216054500_X"})


class FakeSession:
    """Answers each request in turn from a scripted list and records it."""

    def __init__(self, answers: list[bytes]) -> None:
        self.answers = list(answers)
        self.requests: list[dict[str, Any]] = []

    def request(self, *, method: str, url: str, **kwargs: Any) -> requests.Response:
        self.requests.append({"method": method, "url": url, **kwargs})
        response = requests.Response()
        response.status_code = 200
        response._content = self.answers.pop(0)
        response.url = url
        return response

    def close(self) -> None:
        pass


def _scraper(
    answers: list[bytes], sleeps: list[float] | None = None
) -> tuple[OcctoAreaDemandScraper, FakeSession]:
    session = FakeSession(answers)
    recorded = sleeps if sleeps is not None else []
    scraper = OcctoAreaDemandScraper(
        config=OcctoAreaDemandConfig(request_interval_seconds=2.0),
        session=session,  # type: ignore[arg-type]
        sleep=recorded.append,
    )
    return scraper, session


def _full_flow(csv: bytes) -> list[bytes]:
    return [b"<html>menu</html>", b"<html>screen</html>", PRINT_OK, OK_OK, csv]


# --- the flow -------------------------------------------------------------


def test_the_five_requests_go_in_order_and_carry_the_tokens() -> None:
    csv = FIXTURE.read_bytes()
    sleeps: list[float] = []
    scraper, session = _scraper(_full_flow(csv), sleeps)

    scraped = scraper.scrape(date(2026, 12, 7), date(2026, 12, 13))

    assert scraped.body == csv
    assert scraped.file_name == "demand_actuals_daily_2026-12-07_2026-12-13.csv"
    login, screen, print_, ok, download = session.requests
    assert (login["method"], login["url"].rsplit("/", 1)[1]) == ("GET", "LOGIN_login")
    assert screen["method"] == "POST"
    assert screen["params"]["fwExtention.pathInfo"] == "CF01S010C"

    for request, sub_type in ((print_, "print"), (ok, "ok"), (download, "download")):
        data = request["data"]
        assert data["fwExtention.actionType"] == "reference"
        assert data["fwExtention.actionSubType"] == sub_type
        assert data["areaDataKnd"] == "12"  # demand actuals, daily
        assert data["tabSntk"] == "1"
        assert data["areaNngpFrom"] == "2026/12/07"
        assert data["areaNngpTo"] == "2026/12/13"
        # all ten areas and the ten-area total
        assert [data[k] for k in ("hkd", "kys", "oki", "areaSum")] == [
            "01",
            "09",
            "10",
            "11",
        ]
    assert print_["data"]["requestToken"] == ""
    assert ok["data"]["requestToken"] == "token-1"
    assert download["data"]["requestToken"] == "token-2"
    assert download["data"]["downloadKey"] == "20261216054500_X"
    assert print_["headers"]["sdReqType"] == "AJAX"
    assert ok["headers"]["sdReqType"] == "AJAX"
    assert "sdReqType" not in (download["headers"] or {})
    # a pause before every request but the first, never back to back
    assert sleeps == [2.0, 2.0, 2.0, 2.0]


def test_a_timed_out_session_stops_before_the_download() -> None:
    timeout = _ajax_answer(
        returnCode="2",
        interceptorErr={"errMessage": "一定時間操作が行われなかったため、タイムアウト"},
    )
    scraper, session = _scraper([b"menu", b"screen", timeout])

    with pytest.raises(OcctoGridInfoError, match="タイムアウト"):
        scraper.scrape(date(2026, 12, 13), date(2026, 12, 13))

    assert len(session.requests) == 3


def test_an_error_message_from_the_check_step_stops_the_run() -> None:
    refused = _ajax_answer(errMessage=[{"message": "対象年月日が不正です"}])
    scraper, session = _scraper([b"menu", b"screen", PRINT_OK, refused])

    with pytest.raises(OcctoGridInfoError, match="対象年月日が不正です"):
        scraper.scrape(date(2026, 12, 13), date(2026, 12, 13))

    assert len(session.requests) == 4


def test_a_missing_token_is_an_error_not_an_empty_value() -> None:
    no_key = _ajax_answer({"requestToken": "token-2"})
    scraper, _ = _scraper([b"menu", b"screen", PRINT_OK, no_key])

    with pytest.raises(OcctoGridInfoError, match="downloadKey"):
        scraper.scrape(date(2026, 12, 13), date(2026, 12, 13))


def test_an_answer_that_is_not_json_is_an_error() -> None:
    scraper, _ = _scraper([b"menu", b"screen", b"<html>maintenance</html>"])

    with pytest.raises(OcctoGridInfoError, match="print"):
        scraper.scrape(date(2026, 12, 13), date(2026, 12, 13))


def test_an_html_page_in_place_of_the_csv_is_rejected() -> None:
    scraper, _ = _scraper(_full_flow(b"<!DOCTYPE html><html>error</html>"))

    with pytest.raises(UnexpectedHtmlResponseError):
        scraper.scrape(date(2026, 12, 13), date(2026, 12, 13))


@pytest.mark.parametrize(
    ("from_date", "to_date"),
    [
        (date(2026, 12, 14), date(2026, 12, 13)),  # reversed
        (date(2026, 11, 1), date(2026, 12, 13)),  # longer than the cap
    ],
)
def test_a_bad_range_is_refused_before_any_request(
    from_date: date, to_date: date
) -> None:
    scraper, session = _scraper([])

    with pytest.raises(ValueError):
        scraper.scrape(from_date, to_date)

    assert session.requests == []


def test_the_cap_itself_is_allowed() -> None:
    scraper, _ = _scraper(_full_flow(FIXTURE.read_bytes()))
    start = date(2026, 11, 1)

    scraper.scrape(
        start, date.fromordinal(start.toordinal() + MAX_DAYS_PER_REQUEST - 1)
    )


def test_the_default_range_is_the_last_seven_days_in_jst() -> None:
    assert resolve_default_date_range(NOW) == (date(2026, 12, 9), date(2026, 12, 15))


# --- the snapshot ---------------------------------------------------------


class FakeStorage(SingleWriterConditionalPut):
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


def test_a_run_saves_the_csv_and_its_metadata_and_logs_it_as_pending() -> None:
    csv = FIXTURE.read_bytes()
    scraper, _ = _scraper(_full_flow(csv))
    storage = FakeStorage()

    result = run_source_to_raw_occto_area_demand_actuals(
        storage,  # type: ignore[arg-type]
        scraper,
        BUCKET,
        from_date=date(2026, 12, 13),
        to_date=date(2026, 12, 13),
        execution_id="run-1",
        clock=lambda: NOW,
    )

    prefix = (
        "raw/occto/area_demand_actuals/target_range=2026-12-13_2026-12-13/"
        "ingested_at=20261215T204501"
    )
    assert (
        result.object_key == f"{prefix}/demand_actuals_daily_2026-12-13_2026-12-13.csv"
    )
    assert storage.objects[result.object_key] == csv  # the bytes as served
    assert storage.writes[:2] == [result.object_key, f"{prefix}/metadata.json"]
    metadata = json.loads(storage.objects[f"{prefix}/metadata.json"])
    assert metadata["from_date"] == "2026-12-13"
    assert metadata["to_date"] == "2026-12-13"
    assert metadata["charset"] == "cp932"
    assert metadata["content_length"] == len(csv)

    log = storage.log().row(0, named=True)
    assert log["dataset"] == DATASET_NAME == "occto_area_demand_actuals"
    assert log["file_path"] == result.object_key
    assert log["snapshot_date"] == "2026-12-16"  # JST
    assert log["bronze_status"] == "pending"
    assert log["execution_id"] == "run-1"


def test_a_failed_scrape_saves_nothing() -> None:
    timeout = _ajax_answer(returnCode="2", interceptorErr={"errMessage": "timeout"})
    scraper, _ = _scraper([b"menu", b"screen", timeout])
    storage = FakeStorage()

    with pytest.raises(OcctoGridInfoError):
        run_source_to_raw_occto_area_demand_actuals(
            storage,  # type: ignore[arg-type]
            scraper,
            BUCKET,
            from_date=date(2026, 12, 13),
            to_date=date(2026, 12, 13),
            clock=lambda: NOW,
        )

    assert storage.writes == []
