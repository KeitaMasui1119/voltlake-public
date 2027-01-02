"""What the Open-Meteo layers share: the download, settled values, the raw keys.

Source: Open-Meteo.com (CC BY 4.0). Non-commercial, personal learning use.

The previous-runs API answers "what was forecast N days before this hour" for any
hour, also when that moment has not come yet: it then gives its newest forecast.
Compared with the ordinary forecast on 2027-01-03, the answers were the newest
forecast for hours still ahead of that moment and the same as older ones from 24
hours after it. So a value counts as settled 24 hours after the moment it names.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import requests

from analysis.jepx.weather_leads import LEADS
from common.http_scraper import (
    BaseHttpScraper,
    RequestSpec,
    RetryPolicy,
    reject_html_body,
)
from common.timezones import JST

OBJECT_PREFIX = "raw/open_meteo/previous_runs"
FILE_NAME = "previous_runs.json"
SETTLE_AFTER = timedelta(hours=24)
TIMEOUT_SECONDS = 60
# The limit is per minute and per address, and a request that timed out here can
# still be running at the server, which refuses concurrent ones.
RETRY_POLICY = RetryPolicy(base_delay_seconds=60.0)
HOURS = 24
Span = tuple[date, date]
_STAMP_FORMAT = "%Y%m%dT%H%M%S"
_KEY = re.compile(
    rf"{OBJECT_PREFIX}/point=(?P<area>[a-z]+)/month=(?P<month>\d{{4}}-\d{{2}})/"
    rf"ingested_at=(?P<stamp>\d{{8}}T\d{{6}})/{re.escape(FILE_NAME)}"
)


def _check_answer(body: bytes, spec: RequestSpec, span: Span) -> None:
    """Refuse an answer that lacks a series or is not for the hours asked for.

    Saved, it would mark a month as fetched and leave a gap in bronze.
    """
    hourly = json.loads(body)["hourly"]
    days = (span[1] - span[0]).days + 1
    first = datetime.combine(span[0], datetime.min.time())
    expected = [
        (first + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M")
        for i in range(days * HOURS)
    ]
    what = f"{span[0]}..{span[1]} from {spec.url}"
    if hourly["time"] != expected:
        raise ValueError(f"Open-Meteo answered with other hours than {what}")
    for name in str((spec.params or {})["hourly"]).split(","):
        if len(hourly.get(name, ())) != len(expected):
            raise ValueError(f"Open-Meteo answered without a whole {name} for {what}")


class OpenMeteoScraper(BaseHttpScraper):
    """Downloads one point's hourly values for a span of days."""

    def __init__(self, session: requests.Session | None = None) -> None:
        super().__init__(
            timeout_seconds=TIMEOUT_SECONDS, session=session, retry_policy=RETRY_POLICY
        )

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError("The request is for a point and a span; use scrape()")

    def scrape(self, spec: RequestSpec, span: Span) -> bytes:
        body = self._execute(spec).content
        reject_html_body(body, source=spec.url)
        _check_answer(body, spec, span)
        return body


def stamp_of(fetched_at: datetime) -> str:
    """A fetch time as the raw keys write it."""
    return fetched_at.astimezone(UTC).strftime(_STAMP_FORMAT)


def settled_at(hour: datetime, lead: int) -> datetime:
    """When the forecast made ``lead`` days before ``hour`` stops changing."""
    return hour - timedelta(days=lead) + SETTLE_AFTER


@dataclass(frozen=True)
class LeadsObject:
    """One raw answer: a point's calendar month as it was at ``fetched_at``.

    ``month`` is the month's first day; ``fetched_at`` is in UTC, to the second.
    """

    area: str
    month: date
    fetched_at: datetime

    @property
    def scope_prefix(self) -> str:
        """What every answer for this point and month has in common."""
        return f"{OBJECT_PREFIX}/point={self.area}/month={self.month:%Y-%m}/"

    @property
    def key(self) -> str:
        return f"{self.scope_prefix}ingested_at={stamp_of(self.fetched_at)}/{FILE_NAME}"

    @classmethod
    def from_key(cls, key: str) -> LeadsObject:
        match = _KEY.fullmatch(key)
        if match is None:
            raise ValueError(f"Not a raw key of the forecast history: {key}")
        return cls(
            area=match["area"],
            month=date.fromisoformat(f"{match['month']}-01"),
            fetched_at=datetime.strptime(match["stamp"], _STAMP_FORMAT).replace(
                tzinfo=UTC
            ),
        )

    @property
    def is_finished(self) -> bool:
        """Whether the whole month was settled, so it need not be fetched again."""
        following = (self.month + timedelta(days=32)).replace(day=1)
        midnight = datetime.combine(following, datetime.min.time(), tzinfo=JST)
        last_hour = midnight - timedelta(hours=1)
        return self.fetched_at >= settled_at(last_hour, min(LEADS))
