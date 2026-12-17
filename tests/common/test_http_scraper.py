"""Unit tests for BaseHttpScraper, including the prepare() hook."""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
import requests

from common import http_scraper
from common.http_scraper import (
    BaseHttpScraper,
    RequestSpec,
    RetryPolicy,
    UnexpectedHtmlResponseError,
    reject_html_body,
)

TARGET_AT = datetime(2026, 8, 7, 0, 0, 0, tzinfo=UTC)


class _NoopPrepareScraper(BaseHttpScraper):
    """Scraper that only implements build_request, like JEPX's."""

    def build_request(self, target_at: datetime) -> RequestSpec:
        return RequestSpec(method="GET", url="https://example.test/download")


class _RecordingPrepareScraper(BaseHttpScraper):
    """Scraper that overrides prepare() and records call order."""

    def __init__(self, calls: list[str], session=None) -> None:
        super().__init__(session=session)
        self._calls = calls

    def prepare(self, target_at: datetime) -> None:
        self._calls.append("prepare")

    def build_request(self, target_at: datetime) -> RequestSpec:
        self._calls.append("build_request")
        return RequestSpec(method="GET", url="https://example.test/download")


def _mock_session_returning(body: bytes) -> MagicMock:
    session = MagicMock()
    response = MagicMock()
    response.content = body
    response.raise_for_status.return_value = None
    session.request.return_value = response
    return session


def test_default_prepare_is_noop_and_existing_scrapers_still_work():
    """Scrapers that never override prepare() (e.g. JEPX) keep working unchanged."""
    session = _mock_session_returning(b"csv-body")
    scraper = _NoopPrepareScraper(session=session)

    body = scraper.fetch(TARGET_AT)

    assert body == b"csv-body"
    session.request.assert_called_once()


def test_fetch_response_calls_prepare_before_build_request():
    calls: list[str] = []
    session = _mock_session_returning(b"csv-body")
    scraper = _RecordingPrepareScraper(calls, session=session)

    scraper.fetch_response(TARGET_AT)

    assert calls == ["prepare", "build_request"]


@pytest.mark.parametrize(
    "body",
    [
        b"<!doctype html>\n<html lang='ja'><head></head></html>",
        b"<!DOCTYPE HTML PUBLIC '-//W3C//DTD HTML 4.01//EN'>",
        b"<html><body>error</body></html>",
        b"\n  \r\n\t<HTML>",
        b"\xef\xbb\xbf<!doctype html><html></html>",
    ],
)
def test_reject_html_body_raises_for_html_pages(body):
    source = "https://example.test/x"

    with pytest.raises(UnexpectedHtmlResponseError, match=re.escape(source)):
        reject_html_body(body, source=source)


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"unit,date,0:00\nA,2026-08-07,1\n",
        b"\xef\xbb\xbf\x94\xad\x93\x64,date\n",  # BOM + cp932 header bytes
        "ユニット名,対象日\n".encode("cp932"),
        b"<not,html>\n1,2\n",  # a CSV cell may start with "<"
    ],
)
def test_reject_html_body_accepts_csv_bodies(body):
    reject_html_body(body, source="https://example.test/x")


# --- Retry (docs/design/http-retry.md) ----------------------------------------


def _response(status: int, body: bytes = b"ok") -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.content = body
    if status >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(f"{status}")
    return response


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the pauses instead of really waiting."""
    recorded: list[float] = []
    monkeypatch.setattr(http_scraper.time, "sleep", recorded.append)
    monkeypatch.setattr(http_scraper.random, "uniform", lambda a, b: 0.0)
    return recorded


def _scraper(*outcomes: object) -> tuple[_NoopPrepareScraper, MagicMock]:
    session = MagicMock()
    session.request.side_effect = list(outcomes)
    return _NoopPrepareScraper(session=session), session


def test_a_timeout_is_retried_until_the_request_succeeds(sleeps) -> None:
    # Arrange
    scraper, session = _scraper(
        requests.Timeout(), requests.ConnectionError(), _response(200)
    )

    # Act
    body = scraper.fetch(TARGET_AT)

    # Assert
    assert body == b"ok"
    assert session.request.call_count == 3
    assert sleeps == [2.0, 4.0]


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_a_transient_status_is_retried(sleeps, status: int) -> None:
    # Arrange
    scraper, session = _scraper(_response(status), _response(200))

    # Act / Assert
    assert scraper.fetch(TARGET_AT) == b"ok"
    assert session.request.call_count == 2
    assert sleeps == [2.0]


@pytest.mark.parametrize("status", [400, 403, 404])
def test_a_permanent_client_error_is_not_retried(sleeps, status: int) -> None:
    # Arrange
    scraper, session = _scraper(_response(status))

    # Act / Assert
    with pytest.raises(requests.HTTPError):
        scraper.fetch(TARGET_AT)
    assert session.request.call_count == 1
    assert sleeps == []


def test_the_last_failure_is_raised_when_attempts_run_out(sleeps) -> None:
    # Arrange
    scraper, session = _scraper(_response(503), _response(503), _response(503))

    # Act / Assert
    with pytest.raises(requests.HTTPError, match="503"):
        scraper.fetch(TARGET_AT)
    assert session.request.call_count == 3


def test_the_last_exception_is_raised_when_attempts_run_out(sleeps) -> None:
    # Arrange
    scraper, session = _scraper(*[requests.Timeout("slow")] * 3)

    # Act / Assert
    with pytest.raises(requests.Timeout, match="slow"):
        scraper.fetch(TARGET_AT)
    assert session.request.call_count == 3


def test_the_retry_policy_can_be_replaced(sleeps) -> None:
    # Arrange
    session = MagicMock()
    session.request.side_effect = [requests.Timeout(), _response(200)]
    scraper = _NoopPrepareScraper(
        session=session, retry_policy=RetryPolicy(max_attempts=1)
    )

    # Act / Assert
    with pytest.raises(requests.Timeout):
        scraper.fetch(TARGET_AT)
    assert session.request.call_count == 1


def test_send_with_retry_retries_calls_outside_execute(sleeps) -> None:
    """OCCTO's session setup goes through the same policy."""
    # Arrange
    scraper, _ = _scraper()
    calls: Iterator[Exception | MagicMock] = iter(
        [requests.ConnectionError(), _response(200)]
    )

    def send() -> requests.Response:
        outcome = next(calls)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    # Act
    response = scraper.send_with_retry(send)

    # Assert
    assert response.status_code == 200
    assert sleeps == [2.0]
