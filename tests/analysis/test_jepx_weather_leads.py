"""Stage 4b: weather forecasts 2 to 7 days ahead, fetched and put on the slots."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest
import requests

from analysis.jepx import weather_leads
from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import (
    LEAD_VARIABLES,
    LEADS,
    RateLimitedError,
    export_weather_leads,
    lead_grids,
    month_spans,
    polite_get,
)

FIRST = date(2025, 1, 1)


def _answer(params: dict[str, Any]) -> dict[str, Any]:
    """Every hour of the asked days; the value names its lead, variable and hour."""
    first = datetime.fromisoformat(params["start_date"])
    days = (datetime.fromisoformat(params["end_date"]) - first).days + 1
    times = [first + timedelta(hours=i) for i in range(days * 24)]
    series = {}
    for asked in params["hourly"].split(","):
        name, lead = asked.split("_previous_day")
        base = 1000.0 * int(lead) + 100.0 * LEAD_VARIABLES.index(name)
        series[asked] = [base + t.hour for t in times]
    return {"hourly": {"time": [t.strftime("%Y-%m-%dT%H:%M") for t in times], **series}}


def _export(tmp_path: Path, get: Any, last: date = FIRST) -> int:
    return export_weather_leads(
        tmp_path / "leads.parquet",
        tmp_path / "parts",
        FIRST,
        last,
        get=get,
        pause_seconds=0,
    )


def test_export_asks_for_one_area_and_month_with_every_lead(tmp_path: Path) -> None:
    asked: list[dict[str, Any]] = []

    def get(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        asked.append(params)
        return _answer(params)

    rows = _export(tmp_path, get, last=date(2025, 2, 10))

    spans = {(params["start_date"], params["end_date"]) for params in asked}
    # One day more than asked for: see the next test.
    assert spans == {("2025-01-01", "2025-01-31"), ("2025-02-01", "2025-02-11")}
    assert len(asked) == len(POINTS) * 2
    assert all(
        len(params["hourly"].split(",")) == len(LEADS) * len(LEAD_VARIABLES)
        for params in asked
    )
    frame = pl.read_parquet(tmp_path / "leads.parquet")
    assert frame.height == rows == len(POINTS) * len(LEADS) * (31 + 11) * 24
    assert frame["lead"].unique().sort().to_list() == [2, 3, 4, 5, 6, 7]
    assert frame.columns == ["area_name", "lead", "time", *LEAD_VARIABLES]


def test_months_cover_the_period_without_gap_or_overlap() -> None:
    spans = month_spans(date(2024, 11, 15), date(2025, 2, 3))

    assert spans == [
        (date(2024, 11, 15), date(2024, 11, 30)),
        (date(2024, 12, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 1, 31)),
        (date(2025, 2, 1), date(2025, 2, 3)),
    ]


def test_export_reaches_midnight_after_the_last_day(tmp_path: Path) -> None:
    _export(tmp_path, lambda _url, params: _answer(params))

    times = pl.read_parquet(tmp_path / "leads.parquet")["time"]
    # The last slots of a day read the radiation stamped 00:00 the next day.
    assert datetime(2025, 1, 2) in times.to_list()


def test_export_resumes_after_a_failure(tmp_path: Path) -> None:
    calls = 0

    def failing(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 3:
            raise RateLimitedError("429")
        return _answer(params)

    with pytest.raises(RateLimitedError):
        _export(tmp_path, failing)
    assert not (tmp_path / "leads.parquet").exists()

    resumed: list[dict[str, Any]] = []

    def get(_url: str, params: dict[str, Any]) -> dict[str, Any]:
        resumed.append(params)
        return _answer(params)

    _export(tmp_path, get)

    assert len(resumed) == len(POINTS) - 2


class _Response:
    def __init__(self, status: int) -> None:
        self.status_code = status

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def json(self) -> dict[str, Any]:
        return {"ok": True}


def _serve(monkeypatch: pytest.MonkeyPatch, *answers: Any) -> list[float]:
    """Answer the requests in turn and record the waits instead of waiting."""
    waits: list[float] = []
    queue = list(answers)

    def fake_get(*_args: Any, **_kwargs: Any) -> _Response:
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return _Response(answer)

    monkeypatch.setattr(weather_leads.requests, "get", fake_get)
    monkeypatch.setattr(weather_leads.time, "sleep", waits.append)
    return waits


def test_a_429_stops_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    waits = _serve(monkeypatch, 429)

    with pytest.raises(RateLimitedError, match="again"):
        polite_get("https://example.test", {})

    assert waits == []


def test_a_timeout_is_retried_once_after_a_long_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waits = _serve(monkeypatch, requests.ReadTimeout("slow"), 200)

    assert polite_get("https://example.test", {}) == {"ok": True}
    assert waits == [weather_leads.RETRY_WAIT_SECONDS]


def test_a_second_timeout_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, requests.ReadTimeout("slow"), requests.ReadTimeout("slow"))

    with pytest.raises(requests.ReadTimeout):
        polite_get("https://example.test", {})


def test_grids_hold_the_mean_of_the_areas_by_day_and_slot(tmp_path: Path) -> None:
    _export(tmp_path, lambda _url, params: _answer(params))
    frame = pl.read_parquet(tmp_path / "leads.parquet")

    grids = lead_grids(frame, (FIRST, FIRST + timedelta(days=1)))

    assert set(grids) == set(LEADS)
    assert grids[3].shape == (2, 48, len(LEAD_VARIABLES))
    temperature = LEAD_VARIABLES.index("temperature_2m")
    radiation = LEAD_VARIABLES.index("shortwave_radiation")
    # 12:30 reads the temperature of 12:00 and the radiation of the hour to 13:00.
    assert grids[3][0, 25, temperature] == 3000 + 12
    assert grids[3][0, 25, radiation] == 3100 + 13
    # 23:30 reads the radiation stamped 00:00 the next day.
    assert grids[3][0, 47, radiation] == 3100 + 0


def test_a_slot_missing_in_one_area_is_missing_in_the_mean(tmp_path: Path) -> None:
    _export(tmp_path, lambda _url, params: _answer(params))
    gap = (
        (pl.col("area_name") == "tokyo")
        & (pl.col("lead") == 2)
        & (pl.col("time") == datetime(2025, 1, 1, 6))
    )
    frame = pl.read_parquet(tmp_path / "leads.parquet").with_columns(
        pl.when(gap)
        .then(None)
        .otherwise(pl.col("temperature_2m"))
        .alias("temperature_2m")
    )

    grids = lead_grids(frame, (FIRST,))

    temperature = LEAD_VARIABLES.index("temperature_2m")
    assert np.isnan(grids[2][0, 12:14, temperature]).all()
    assert np.isfinite(grids[2][0, 14, temperature])
    assert np.isfinite(grids[3][0, 12, temperature])


def test_days_without_weather_are_missing(tmp_path: Path) -> None:
    _export(tmp_path, lambda _url, params: _answer(params))
    frame = pl.read_parquet(tmp_path / "leads.parquet")

    grids = lead_grids(frame, (FIRST - timedelta(days=1), FIRST))

    assert np.isnan(grids[2][0, :46]).all()
    assert np.isfinite(grids[2][1]).all()
