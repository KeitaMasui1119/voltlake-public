"""The download of the forecast history: what is asked for and what is refused."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from typing import Any

import pytest
import requests
from _open_meteo_service import HistoryService

from analysis.jepx.weather_leads import lead_params
from common import http_scraper
from common.http_scraper import UnexpectedHtmlResponseError
from pipeline.open_meteo.source_to_raw_open_meteo_forecast_leads import (
    OpenMeteoLeadsScraper,
    months_to_fetch,
)

SPAN = (date(2026, 12, 1), date(2026, 12, 2))


def _now() -> datetime:
    return datetime(2027, 1, 3, tzinfo=UTC)


class _Answers:
    """Always answers 200 with the same body."""

    def __init__(self, body: bytes) -> None:
        self._body = body

    def request(self, **_: Any) -> requests.Response:
        response = requests.Response()
        response.status_code = 200
        response._content = self._body
        return response


def _scraper(session: Any) -> OpenMeteoLeadsScraper:
    return OpenMeteoLeadsScraper(session=session)


def test_the_request_is_the_one_the_model_was_evaluated_on() -> None:
    service = HistoryService(_now)

    body = _scraper(service).scrape("tokyo", SPAN)

    assert service.asked == [lead_params("tokyo", SPAN)]
    assert len(json.loads(body)["hourly"]["time"]) == 48


def test_an_html_page_is_refused() -> None:
    with pytest.raises(UnexpectedHtmlResponseError):
        _scraper(_Answers(b"<!DOCTYPE html><html></html>")).scrape("tokyo", SPAN)


def _spoiled(change: Any) -> bytes:
    answer = json.loads(_scraper(HistoryService(_now)).scrape("tokyo", SPAN))
    change(answer["hourly"])
    return json.dumps(answer).encode()


@pytest.mark.parametrize(
    "change",
    [
        lambda hourly: hourly.pop("temperature_2m_previous_day4"),
        lambda hourly: hourly["wind_speed_10m_previous_day2"].pop(),
        lambda hourly: [series.pop() for series in hourly.values()],
        lambda hourly: hourly.update(time=["2026-12-03T00:00"] * 48),
    ],
    ids=["a series missing", "a series short", "an hour short", "other hours"],
)
def test_an_answer_that_is_not_what_was_asked_is_refused(change: Any) -> None:
    with pytest.raises(ValueError, match="tokyo"):
        _scraper(_Answers(_spoiled(change))).scrape("tokyo", SPAN)


def test_a_refusal_is_waited_out_twice_and_then_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits: list[float] = []
    monkeypatch.setattr(http_scraper.time, "sleep", waits.append)

    with pytest.raises(requests.HTTPError):
        _scraper(HistoryService(_now, refuse_after=0)).scrape("tokyo", SPAN)

    # The limit is per minute, so the first wait already outlasts it.
    assert len(waits) == 2
    assert min(waits) >= 60


def test_every_point_is_asked_for_each_month_that_is_not_finished() -> None:
    finished = {("tokyo", date(2026, 12, 1))}

    asked = months_to_fetch(
        first_day=date(2026, 12, 20), last_day=date(2027, 1, 4), finished=finished
    )

    december = (date(2026, 12, 20), date(2026, 12, 31))
    january = (date(2027, 1, 1), date(2027, 1, 4))
    assert asked == [
        ("hokkaido", december),
        ("chubu", december),
        ("kansai", december),
        ("hokkaido", january),
        ("tokyo", january),
        ("chubu", january),
        ("kansai", january),
    ]
