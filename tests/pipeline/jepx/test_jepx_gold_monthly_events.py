"""Unit tests for the JEPX gold monthly summary and price events.

Like the other gold tests, the SQL runs against locally registered relations
instead of ``iceberg_scan``, so no object storage or catalog is needed.
Design: docs/design/jepx-gold-monthly-events.md.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal

import duckdb
import polars as pl
import pytest
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

from common.duckdb_utils import create_duckdb_connection
from common.iceberg_window_write import column_bound
from pipeline.jepx.jepx_gold_monthly_events import (
    EVENT_TYPE_FLOOR,
    EVENT_TYPE_SPIKE,
    build_events_relation,
    build_monthly_relation,
    extract_events_frame,
    extract_monthly_frame,
)
from pipeline.jepx.silver_to_gold_jepx_spot_price import (
    EXPECTED_TIME_CODES_PER_DAY,
    build_daily_relation,
    build_profile_month_window,
    extract_daily_frame,
)

AREA_RELATION = "silver_area"
BASE_RELATION = "silver_base"
JST = timezone(timedelta(hours=9))
SLOT = EXPECTED_TIME_CODES_PER_DAY


def _slot_start(delivery_date: date, time_code: int) -> datetime:
    """Build the UTC instant a time code starts at, as silver stores it."""
    start = datetime.combine(delivery_date, time.min, tzinfo=JST)
    return (start + timedelta(minutes=30 * (time_code - 1))).astimezone(UTC)


def _day_prices(base: float, overrides: dict[int, float] | None = None) -> list[float]:
    """Build one day of 48 prices: ``base`` everywhere but the overridden slots."""
    prices = [base] * SLOT
    for time_code, price in (overrides or {}).items():
        prices[time_code - 1] = price
    return prices


def _frames(
    days: dict[date, dict[str, list[float]]],
    *,
    system_price: float = 10.0,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Build matching area/base rows from {date: {area: [price per time code]}}."""
    area_rows: list[dict[str, object]] = []
    base_rows: list[dict[str, object]] = []
    for delivery_date, by_area in days.items():
        time_codes = max(len(prices) for prices in by_area.values())
        for time_code in range(1, time_codes + 1):
            base_rows.append(
                {
                    "delivery_date": delivery_date,
                    "time_code": time_code,
                    "system_price": Decimal(str(system_price)),
                }
            )
        for area_name, prices in by_area.items():
            for time_code, price in enumerate(prices, start=1):
                area_rows.append(
                    {
                        "delivery_date": delivery_date,
                        "time_code": time_code,
                        "area_name": area_name,
                        "area_price": Decimal(str(price)),
                        "delivery_datetime": _slot_start(delivery_date, time_code),
                    }
                )
    return area_rows, base_rows


def _register(
    conn: duckdb.DuckDBPyConnection,
    area_rows: list[dict[str, object]],
    base_rows: list[dict[str, object]],
) -> None:
    conn.register(AREA_RELATION, pl.DataFrame(area_rows))
    conn.register(BASE_RELATION, pl.DataFrame(base_rows))


def _monthly(conn: duckdb.DuckDBPyConnection, **kwargs: object) -> pl.DataFrame:
    build_monthly_relation(
        conn,
        area_relation=AREA_RELATION,
        base_relation=BASE_RELATION,
        **kwargs,  # pyright: ignore[reportArgumentType]
    )
    return extract_monthly_frame(conn)


def _events(conn: duckdb.DuckDBPyConnection, **kwargs: object) -> pl.DataFrame:
    build_events_relation(
        conn,
        area_relation=AREA_RELATION,
        base_relation=BASE_RELATION,
        **kwargs,  # pyright: ignore[reportArgumentType]
    )
    return extract_events_frame(conn).sort(
        "delivery_date", "area_name", "event_type", "start_time_code"
    )


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


# --- monthly ---------------------------------------------------------------


def test_monthly_has_one_row_per_month_and_area(conn) -> None:
    """Days of one month collapse to one row per area, keyed by the 1st."""
    # Arrange
    _register(
        conn,
        *_frames(
            {
                date(2026, 4, 1): {"tokyo": _day_prices(10), "kyushu": _day_prices(10)},
                date(2026, 4, 2): {"tokyo": _day_prices(10), "kyushu": _day_prices(10)},
                date(2026, 5, 1): {"tokyo": _day_prices(10), "kyushu": _day_prices(10)},
            }
        ),
    )

    # Act
    frame = _monthly(conn).sort("delivery_month", "area_name")

    # Assert
    assert frame.select("delivery_month", "area_name", "day_count").rows() == [
        (date(2026, 4, 1), "kyushu", 2),
        (date(2026, 4, 1), "tokyo", 2),
        (date(2026, 5, 1), "kyushu", 1),
        (date(2026, 5, 1), "tokyo", 1),
    ]


def test_monthly_median_is_taken_over_every_slot_of_the_month(conn) -> None:
    """The median must come from the month's slots, not from the daily medians."""
    # Arrange: the daily medians are 10 and 40; their mean (25) is not the median.
    quiet_day = _day_prices(10)
    busy_day = _day_prices(40, {tc: 10 for tc in range(1, 13)})
    _register(
        conn,
        *_frames(
            {
                date(2026, 4, 1): {"tokyo": quiet_day},
                date(2026, 4, 2): {"tokyo": busy_day},
            }
        ),
    )

    # Act
    frame = _monthly(conn)

    # Assert
    assert frame["median_price"].to_list() == [Decimal("10.000")]
    assert frame["min_price"].to_list() == [Decimal("10.000")]
    assert frame["max_price"].to_list() == [Decimal("40.000")]


def test_monthly_counts_split_spike_and_floor_time_codes(conn) -> None:
    """The three event counters add up over the days of the month."""
    # Arrange: system price is 10, so 12, 60 and 0.01 each split; 60 spikes.
    day_one = _day_prices(10, {1: 12, 2: 60})
    day_two = _day_prices(10, {1: 0.01})
    _register(
        conn,
        *_frames(
            {date(2026, 4, 1): {"tokyo": day_one}, date(2026, 4, 2): {"tokyo": day_two}}
        ),
    )

    # Act
    row = _monthly(conn).row(0, named=True)

    # Assert
    assert row["split_time_code_count"] == 3
    assert row["spike_time_code_count"] == 1
    assert row["floor_time_code_count"] == 1


def test_monthly_time_code_count_adds_up_to_the_daily_table(conn) -> None:
    """Every slot is counted once in monthly and once in daily, so the totals agree."""
    # Arrange
    _register(
        conn,
        *_frames(
            {
                date(2026, 3, 31): {"tokyo": _day_prices(10)},
                date(2026, 4, 1): {"tokyo": _day_prices(10)},
                date(2026, 4, 2): {"tokyo": _day_prices(10)[:30]},  # a gappy day
            }
        ),
    )

    # Act
    monthly = _monthly(conn)
    build_daily_relation(conn, area_relation=AREA_RELATION, base_relation=BASE_RELATION)
    daily = extract_daily_frame(conn)

    # Assert
    assert monthly["time_code_count"].sum() == daily["time_code_count"].sum()
    april = monthly.filter(pl.col("delivery_month") == date(2026, 4, 1)).row(
        0, named=True
    )
    assert april["day_count"] == 2
    assert april["time_code_count"] == SLOT + 30


def test_monthly_fiscal_year_keeps_only_that_years_months(conn) -> None:
    """A fiscal-year run stages the twelve months from April and nothing else."""
    # Arrange
    _register(
        conn,
        *_frames(
            {
                date(2026, 3, 15): {"tokyo": _day_prices(10)},
                date(2026, 4, 10): {"tokyo": _day_prices(10)},
            }
        ),
    )

    # Act
    frame = _monthly(conn, fiscal_year=2026)

    # Assert
    assert frame["delivery_month"].to_list() == [date(2026, 4, 1)]


def test_profile_month_window_accepts_another_column_name() -> None:
    """Monthly reuses the profile window logic under its own column name."""
    # Act
    window = build_profile_month_window(
        fiscal_year=None,
        staged_range=(date(2026, 4, 1), date(2026, 6, 1)),
        column="delivery_month",
    )

    # Assert
    assert window == And(
        left=column_bound("delivery_month", GreaterThanOrEqual, date(2026, 4, 1)),
        right=column_bound("delivery_month", LessThanOrEqual, date(2026, 6, 1)),
    )


# --- events ----------------------------------------------------------------


def test_consecutive_spike_slots_become_one_event(conn) -> None:
    """Slots 10-12 above the threshold are a single event with its own statistics."""
    # Arrange
    prices = _day_prices(10, {10: 55, 11: 80, 12: 60})
    day = date(2026, 4, 1)
    _register(conn, *_frames({day: {"tokyo": prices}}))

    # Act
    frame = _events(conn)

    # Assert
    assert frame.height == 1
    event = frame.row(0, named=True)
    assert event["event_type"] == EVENT_TYPE_SPIKE
    assert (event["start_time_code"], event["end_time_code"]) == (10, 12)
    assert event["duration_time_codes"] == 3
    assert event["peak_price"] == Decimal("80.000")
    assert event["avg_price"] == Decimal("65.000")
    assert event["threshold_price"] == Decimal("50.000")
    assert event["start_datetime"] == _slot_start(day, 10)
    # The event ends where its last slot ends: 30 minutes after that slot starts.
    assert event["end_datetime"] == _slot_start(day, 12) + timedelta(minutes=30)


def test_a_gap_of_one_slot_splits_the_event(conn) -> None:
    """Slots 10-11 and 13 are two events: slot 12 is back below the threshold."""
    # Arrange
    _register(
        conn,
        *_frames(
            {date(2026, 4, 1): {"tokyo": _day_prices(10, {10: 60, 11: 60, 13: 70})}}
        ),
    )

    # Act
    frame = _events(conn)

    # Assert
    assert frame.select(
        "start_time_code", "end_time_code", "duration_time_codes"
    ).rows() == [
        (10, 11, 2),
        (13, 13, 1),
    ]


def test_a_price_exactly_at_the_threshold_is_a_spike(conn) -> None:
    """The comparison is 'at or above', the same as the daily counter."""
    # Arrange
    _register(conn, *_frames({date(2026, 4, 1): {"tokyo": _day_prices(10, {5: 50})}}))

    # Act
    frame = _events(conn)

    # Assert
    assert frame["event_type"].to_list() == [EVENT_TYPE_SPIKE]


def test_floor_events_peak_at_the_lowest_price(conn) -> None:
    """For a floor event the 'peak' is the minimum, and the threshold is the floor."""
    # Arrange
    prices = _day_prices(10, {20: 0.01, 21: 0.01, 22: 0.01})
    _register(conn, *_frames({date(2026, 4, 1): {"tokyo": prices}}))

    # Act
    event = _events(conn).row(0, named=True)

    # Assert
    assert event["event_type"] == EVENT_TYPE_FLOOR
    assert event["duration_time_codes"] == 3
    assert event["peak_price"] == Decimal("0.010")
    assert event["threshold_price"] == Decimal("0.010")


def test_events_are_kept_per_area(conn) -> None:
    """The same slots spiking in two areas are two events."""
    # Arrange
    spiking = _day_prices(10, {10: 60})
    _register(
        conn,
        *_frames({date(2026, 4, 1): {"tokyo": spiking, "kyushu": spiking}}),
    )

    # Act
    frame = _events(conn)

    # Assert
    assert sorted(frame["area_name"].to_list()) == ["kyushu", "tokyo"]


def test_an_event_does_not_run_across_midnight(conn) -> None:
    """Slot 48 of one day and slot 1 of the next are two separate events."""
    # Arrange
    _register(
        conn,
        *_frames(
            {
                date(2026, 4, 1): {"tokyo": _day_prices(10, {47: 60, 48: 60})},
                date(2026, 4, 2): {"tokyo": _day_prices(10, {1: 60, 2: 60})},
            }
        ),
    )

    # Act
    frame = _events(conn)

    # Assert
    assert frame.select("delivery_date", "start_time_code", "end_time_code").rows() == [
        (date(2026, 4, 1), 47, 48),
        (date(2026, 4, 2), 1, 2),
    ]


def test_event_durations_add_up_to_the_daily_counters(conn) -> None:
    """Summed per day, area and type, durations equal the daily spike/floor counts."""
    # Arrange
    prices = _day_prices(10, {3: 60, 4: 61, 9: 70, 30: 0.01, 31: 0.01, 40: 0.01})
    _register(
        conn,
        *_frames(
            {
                date(2026, 4, 1): {"tokyo": prices, "kyushu": _day_prices(10, {1: 90})},
                date(2026, 4, 2): {"tokyo": _day_prices(10), "kyushu": prices},
            }
        ),
    )

    # Act
    events = _events(conn)
    build_daily_relation(conn, area_relation=AREA_RELATION, base_relation=BASE_RELATION)
    daily = extract_daily_frame(conn)

    # Assert
    for row in daily.iter_rows(named=True):
        durations = events.filter(
            (pl.col("delivery_date") == row["delivery_date"])
            & (pl.col("area_name") == row["area_name"])
        )
        spike = durations.filter(pl.col("event_type") == EVENT_TYPE_SPIKE)
        floor = durations.filter(pl.col("event_type") == EVENT_TYPE_FLOOR)
        assert spike["duration_time_codes"].sum() == row["spike_time_code_count"]
        assert floor["duration_time_codes"].sum() == row["floor_time_code_count"]


def test_a_quiet_market_has_no_events_and_still_returns_the_columns(conn) -> None:
    """With nothing to report, the frame is empty but keeps its shape."""
    # Arrange
    _register(conn, *_frames({date(2026, 4, 1): {"tokyo": _day_prices(10)}}))

    # Act
    frame = _events(conn)

    # Assert
    assert frame.is_empty()
    assert {"delivery_date", "event_type", "duration_time_codes", "source_data"} <= set(
        frame.columns
    )


def test_a_fiscal_year_run_gives_the_same_events_as_a_full_run(conn) -> None:
    """Splitting at midnight makes the result independent of the run's scope."""
    # Arrange: a spike runs across the March/April boundary.
    _register(
        conn,
        *_frames(
            {
                date(2026, 3, 31): {"tokyo": _day_prices(10, {47: 60, 48: 60})},
                date(2026, 4, 1): {"tokyo": _day_prices(10, {1: 60, 2: 60})},
            }
        ),
    )

    # Act
    full = _events(conn)
    fiscal_2025 = _events(conn, fiscal_year=2025)
    fiscal_2026 = _events(conn, fiscal_year=2026)

    # Assert
    assert full.height == 2
    assert fiscal_2025.equals(full.filter(pl.col("delivery_date") < date(2026, 4, 1)))
    assert fiscal_2026.equals(full.filter(pl.col("delivery_date") >= date(2026, 4, 1)))
