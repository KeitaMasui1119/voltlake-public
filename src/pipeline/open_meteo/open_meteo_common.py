"""What the Open-Meteo layers share: when a value is settled, and the raw keys.

Source: Open-Meteo.com (CC BY 4.0). Non-commercial, personal learning use.

The previous-runs API answers "what was forecast N days before this hour" for any
hour, also when that moment has not come yet: it then gives its newest forecast.
Compared with the ordinary forecast on 2027-01-03, the answers were the newest
forecast for hours still ahead of that moment and the same as older ones from 24
hours after it. So a value counts as settled 24 hours after the moment it names.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from analysis.jepx.weather_leads import LEADS
from common.timezones import JST

OBJECT_PREFIX = "raw/open_meteo/previous_runs"
FILE_NAME = "previous_runs.json"
SETTLE_AFTER = timedelta(hours=24)
_STAMP_FORMAT = "%Y%m%dT%H%M%S"
_KEY = re.compile(
    rf"{OBJECT_PREFIX}/point=(?P<area>[a-z]+)/month=(?P<month>\d{{4}}-\d{{2}})/"
    rf"ingested_at=(?P<stamp>\d{{8}}T\d{{6}})/{re.escape(FILE_NAME)}"
)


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
        stamp = self.fetched_at.astimezone(UTC).strftime(_STAMP_FORMAT)
        return f"{self.scope_prefix}ingested_at={stamp}/{FILE_NAME}"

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
