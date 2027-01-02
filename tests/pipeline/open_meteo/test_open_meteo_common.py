"""Which values of the forecast history are settled, and the raw keys."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from common.timezones import JST
from pipeline.open_meteo.open_meteo_common import LeadsObject, settled_at


def test_a_value_settles_a_day_after_the_forecast_it_names() -> None:
    hour = datetime(2027, 1, 10, 6, tzinfo=JST)

    # The forecast 3 days before is the one of 7 January 06:00.
    assert settled_at(hour, lead=3) == datetime(2027, 1, 8, 6, tzinfo=JST)


def test_a_key_says_point_month_and_time_and_reads_back() -> None:
    fetched_at = datetime(2027, 1, 3, 13, 5, 9, tzinfo=UTC)
    saved = LeadsObject("tokyo", date(2026, 12, 1), fetched_at)

    assert saved.key == (
        "raw/open_meteo/previous_runs/point=tokyo/month=2026-12/"
        "ingested_at=20270103T130509/previous_runs.json"
    )
    assert LeadsObject.from_key(saved.key) == saved


def test_a_key_of_something_else_is_refused() -> None:
    with pytest.raises(ValueError, match="raw/jma"):
        LeadsObject.from_key("raw/jma/forecast/office=130000/forecast.json")


@pytest.mark.parametrize(
    ("fetched_at", "finished"),
    [
        # 31 December 23:00, 2 days before, settles on 30 December 23:00 JST.
        (datetime(2026, 12, 30, 22, 59, tzinfo=JST), False),
        (datetime(2026, 12, 30, 23, 0, tzinfo=JST), True),
    ],
)
def test_a_month_is_finished_once_its_last_hour_is_settled(
    fetched_at: datetime, finished: bool
) -> None:
    saved = LeadsObject("tokyo", date(2026, 12, 1), fetched_at)

    assert saved.is_finished is finished
