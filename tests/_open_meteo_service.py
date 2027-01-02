"""A stand-in for Open-Meteo, used in place of a session.

An hour's value names its lead, variable and hour. Until the forecast for an hour
is settled the real service answers with the newest forecast instead; this one
answers ``UNSETTLED``, so a test sees at once when such a value was kept. The
ordinary forecast counts as made zero days before.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

import requests

from analysis.jepx.weather_leads import LEAD_VARIABLES
from common.timezones import JST

UNSETTLED = 999.0
TOO_MANY_REQUESTS = 429


def value_of(lead: int, variable: str, hour: datetime) -> float:
    return 1000.0 * lead + 100.0 * LEAD_VARIABLES.index(variable) + hour.hour


class HistoryService:
    """Answers from ``now()``; ``refuse_after`` answers, then 429 each time."""

    def __init__(
        self, now: Callable[[], datetime], refuse_after: int | None = None
    ) -> None:
        self._now = now
        self._refuse_after = refuse_after
        self.asked: list[dict[str, Any]] = []

    def request(
        self, *, method: str, url: str, params: dict[str, Any], **_: Any
    ) -> requests.Response:
        assert (method, params["timezone"]) == ("GET", "Asia/Tokyo"), url
        response = requests.Response()
        response.url = url
        if self._refuse_after is not None and len(self.asked) >= self._refuse_after:
            response.status_code = TOO_MANY_REQUESTS
            return response
        self.asked.append(params)
        response.status_code = 200
        response._content = json.dumps({"hourly": self._hourly(params)}).encode()
        return response

    def _hourly(self, params: dict[str, Any]) -> dict[str, list[Any]]:
        first = datetime.fromisoformat(params["start_date"])
        days = (datetime.fromisoformat(params["end_date"]) - first).days + 1
        hours = [first + timedelta(hours=i) for i in range(days * 24)]
        answer: dict[str, list[Any]] = {
            "time": [hour.strftime("%Y-%m-%dT%H:%M") for hour in hours]
        }
        for asked in params["hourly"].split(","):
            variable, _, lead = asked.partition("_previous_day")
            answer[asked] = [
                self._answer(int(lead), variable, hour.replace(tzinfo=JST))
                if lead
                else value_of(0, variable, hour)
                for hour in hours
            ]
        return answer

    def _answer(self, lead: int, variable: str, hour: datetime) -> float:
        settled = hour - timedelta(days=lead) + timedelta(hours=24) <= self._now()
        return value_of(lead, variable, hour) if settled else UNSETTLED

    def close(self) -> None:
        pass
