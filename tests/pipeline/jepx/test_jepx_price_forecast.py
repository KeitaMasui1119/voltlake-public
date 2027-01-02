"""What may be kept as a forecast: whole, and before the prices can be out."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock

import polars as pl
import pytest

from pipeline.jepx import jepx_price_forecast as gold

ORIGIN = date(2027, 1, 4)
# 10:00 JST of the origin day.
DEADLINE = datetime(2027, 1, 4, 1, tzinfo=UTC)


def _at(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    monkeypatch.setattr(gold, "get_now_utc", lambda: now)


def _forecast() -> pl.DataFrame:
    rows = [(h, slot) for h in range(1, 8) for slot in range(1, 49)]
    return pl.DataFrame(
        {
            "origin_date": [ORIGIN] * len(rows),
            "target_date": [ORIGIN + timedelta(days=h) for h, _ in rows],
            "time_code": [slot for _, slot in rows],
            "horizon_days": [h for h, _ in rows],
            **{
                f"{name}_price": [10.0] * len(rows)
                for name in ("forecast", "naive", "avg4w", "persistence")
            },
        }
    )


def test_a_forecast_is_in_time_until_ten_and_not_from_then_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = DEADLINE - timedelta(seconds=1)
    _at(monkeypatch, before)
    assert gold.check_in_time(ORIGIN) == before

    _at(monkeypatch, DEADLINE)
    with pytest.raises(gold.TooLateError, match="2027-01-04 10:00 JST"):
        gold.check_in_time(ORIGIN)


@pytest.mark.parametrize("spoiled", [None, float("nan")])
@pytest.mark.parametrize("column", ["forecast_price", "persistence_price"])
def test_a_forecast_with_a_missing_price_is_refused(
    column: str, spoiled: float | None
) -> None:
    rows = _forecast().with_columns(
        pl.when(pl.col("horizon_days") == 3, pl.col("time_code") == 1)
        .then(pl.lit(spoiled, pl.Float64))
        .otherwise(pl.col(column))
        .alias(column)
    )
    catalog = MagicMock()

    with pytest.raises(ValueError, match="1 of them with a missing price"):
        _keep(catalog, rows)

    catalog.load_table.assert_not_called()


def test_a_forecast_that_is_a_slot_short_is_refused() -> None:
    catalog = MagicMock()

    with pytest.raises(ValueError, match="got 335"):
        _keep(catalog, _forecast().head(-1))

    catalog.load_table.assert_not_called()


def _keep(catalog: MagicMock, rows: pl.DataFrame) -> int:
    return gold.keep_forecast(
        catalog,
        rows,
        weather_fetched_at=DEADLINE,
        source_data="test",
        execution_id="test",
    )
