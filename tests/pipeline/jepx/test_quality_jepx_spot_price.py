"""Unit tests for the JEPX gold data quality checks.

The checks read three relations by name, so these tests register small local
frames instead of scanning Iceberg tables.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, timedelta
from decimal import Decimal

import duckdb
import polars as pl
import pytest

from common.data_checks import (
    STATUS_FAIL,
    STATUS_PASS,
    STATUS_WARN,
    QualityCheckResult,
    has_failures,
)
from common.duckdb_utils import create_duckdb_connection
from pipeline.jepx.quality_jepx_spot_price import (
    GoldRelations,
    check_area_day_gaps,
    check_cross_table_consistency,
    check_freshness,
    check_monthly_and_events_consistency,
    check_not_empty,
    check_price_jumps,
    check_time_code_completeness,
    run_gold_quality_checks,
)

DAILY = "q_daily"
PROFILE = "q_profile"
SPREAD = "q_spread"
RELATIONS = GoldRelations(daily=DAILY, profile=PROFILE, area_spread=SPREAD)

DAILY_SCHEMA = {
    "delivery_date": pl.Date,
    "area_name": pl.String,
    "time_code_count": pl.Int64,
    "split_time_code_count": pl.Int64,
    "avg_price": pl.Decimal(32, 3),
}
PROFILE_SCHEMA = {"observation_count": pl.Int64, "split_observation_count": pl.Int64}
SPREAD_SCHEMA = {"is_split": pl.Boolean}


def _daily_row(
    delivery_date: date,
    area_name: str = "tokyo",
    *,
    time_code_count: int = 48,
    split_time_code_count: int = 0,
    avg_price: str = "10.0",
) -> dict[str, object]:
    return {
        "delivery_date": delivery_date,
        "area_name": area_name,
        "time_code_count": time_code_count,
        "split_time_code_count": split_time_code_count,
        "avg_price": Decimal(avg_price),
    }


def _profile_row(
    *, observation_count: int = 48, split_observation_count: int = 0
) -> dict[str, object]:
    return {
        "observation_count": observation_count,
        "split_observation_count": split_observation_count,
    }


def _spread_rows(count: int, *, split_count: int = 0) -> list[dict[str, object]]:
    return [{"is_split": index < split_count} for index in range(count)]


def _register(
    conn: duckdb.DuckDBPyConnection,
    daily: list[dict[str, object]],
    profile: list[dict[str, object]] | None = None,
    spread: list[dict[str, object]] | None = None,
) -> None:
    conn.register(DAILY, pl.DataFrame(daily, schema=DAILY_SCHEMA))
    conn.register(
        PROFILE,
        pl.DataFrame(
            profile if profile is not None else [_profile_row()],
            schema=PROFILE_SCHEMA,
        ),
    )
    conn.register(
        SPREAD,
        pl.DataFrame(
            spread if spread is not None else _spread_rows(48),
            schema=SPREAD_SCHEMA,
        ),
    )


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


def test_empty_tables_fail_the_not_empty_check(conn) -> None:
    # Arrange
    _register(conn, [], profile=[], spread=[])

    # Act
    result = check_not_empty(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_FAIL
    assert "daily" in result.detail


def test_populated_tables_pass_the_not_empty_check(conn) -> None:
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 1))])

    # Act
    result = check_not_empty(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_PASS


def test_a_day_with_47_time_codes_fails_completeness(conn) -> None:
    # Arrange
    _register(
        conn,
        [
            _daily_row(date(2026, 4, 1)),
            _daily_row(date(2026, 4, 2), time_code_count=47),
        ],
    )

    # Act
    result = check_time_code_completeness(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_FAIL
    assert result.actual == 1


def test_complete_days_pass_completeness(conn) -> None:
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 1))])

    # Act
    result = check_time_code_completeness(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_PASS


def test_consistent_row_counts_pass_the_cross_table_check(conn) -> None:
    # Arrange: one daily row of 48 slots, 3 of them split
    _register(
        conn,
        [_daily_row(date(2026, 4, 1), split_time_code_count=3)],
        profile=[_profile_row(split_observation_count=3)],
        spread=_spread_rows(48, split_count=3),
    )

    # Act
    results = check_cross_table_consistency(conn, RELATIONS)

    # Assert
    assert [r.status for r in results] == [STATUS_PASS] * len(results)
    assert results


def test_a_missing_spread_row_fails_the_cross_table_check(conn) -> None:
    # Arrange: area_spread has 47 rows where daily promises 48
    _register(conn, [_daily_row(date(2026, 4, 1))], spread=_spread_rows(47))

    # Act
    results = check_cross_table_consistency(conn, RELATIONS)

    # Assert
    assert any(r.status == STATUS_FAIL for r in results)


def test_split_count_disagreement_fails(conn) -> None:
    # Arrange: daily says 3 split slots, spread says 2
    _register(
        conn,
        [_daily_row(date(2026, 4, 1), split_time_code_count=3)],
        profile=[_profile_row(split_observation_count=3)],
        spread=_spread_rows(48, split_count=2),
    )

    # Act
    results = check_cross_table_consistency(conn, RELATIONS)

    # Assert
    assert any(r.status == STATUS_FAIL for r in results)


def test_an_unexplained_area_day_gap_fails(conn) -> None:
    # Arrange: kyushu is missing on the 2nd with no known suspension
    _register(
        conn,
        [
            _daily_row(date(2026, 4, 1), "tokyo"),
            _daily_row(date(2026, 4, 1), "kyushu"),
            _daily_row(date(2026, 4, 2), "tokyo"),
        ],
    )

    # Act
    result = check_area_day_gaps(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_FAIL
    assert result.actual == 1


def test_the_2011_tokyo_suspension_is_not_a_gap(conn) -> None:
    # Arrange: kyushu trades every day from 03-14 to 06-01; tokyo stops for
    # the suspension (03-15 .. 05-31) and trades on either side of it.
    rows: list[dict[str, object]] = []
    day = date(2011, 3, 14)
    while day <= date(2011, 6, 1):
        rows.append(_daily_row(day, "kyushu"))
        suspended = date(2011, 3, 15) <= day <= date(2011, 5, 31)
        if not suspended:
            rows.append(_daily_row(day, "tokyo"))
        day += timedelta(days=1)
    _register(conn, rows)

    # Act
    result = check_area_day_gaps(conn, RELATIONS)

    # Assert
    assert result.status == STATUS_PASS


def test_stale_data_fails_freshness(conn) -> None:
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 1))])

    # Act
    result = check_freshness(conn, RELATIONS, today=date(2026, 4, 10), max_age_days=3)

    # Assert
    assert result.status == STATUS_FAIL


def test_recent_data_passes_freshness(conn) -> None:
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 9))])

    # Act
    result = check_freshness(conn, RELATIONS, today=date(2026, 4, 10), max_age_days=3)

    # Assert
    assert result.status == STATUS_PASS


def test_a_large_day_over_day_move_warns_but_does_not_fail(conn) -> None:
    # Arrange
    _register(
        conn,
        [
            _daily_row(date(2026, 4, 1), avg_price="10.0"),
            _daily_row(date(2026, 4, 2), avg_price="40.0"),
        ],
    )

    # Act
    result = check_price_jumps(conn, RELATIONS, threshold=Decimal(20))

    # Assert
    assert result.status == STATUS_WARN
    assert not has_failures([result])


def test_run_all_checks_passes_on_a_clean_dataset(conn) -> None:
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 9))])

    # Act
    results = run_gold_quality_checks(
        conn, RELATIONS, today=date(2026, 4, 10), max_age_days=3
    )

    # Assert
    assert not has_failures(results)
    assert all(isinstance(r, QualityCheckResult) for r in results)


def test_a_date_missing_for_every_area_fails_the_gap_check(conn) -> None:
    # Arrange: both areas trade on the 1st and 3rd, nothing at all on the 2nd
    _register(
        conn,
        [
            _daily_row(date(2026, 4, 1), "tokyo"),
            _daily_row(date(2026, 4, 1), "kyushu"),
            _daily_row(date(2026, 4, 3), "tokyo"),
            _daily_row(date(2026, 4, 3), "kyushu"),
        ],
    )

    # Act
    result = check_area_day_gaps(conn, RELATIONS)

    # Assert: two areas x the one missing date
    assert result.status == STATUS_FAIL
    assert result.actual == 2


def test_a_future_newest_date_passes_freshness(conn) -> None:
    # Arrange: day-ahead prices are published before the delivery date
    _register(conn, [_daily_row(date(2026, 4, 11))])

    # Act
    result = check_freshness(conn, RELATIONS, today=date(2026, 4, 10), max_age_days=3)

    # Assert
    assert result.status == STATUS_PASS


# --- monthly and events cross-checks (docs/design/jepx-gold-monthly-events.md) ---

MONTHLY = "q_monthly"
EVENTS = "q_events"
DETAIL_RELATIONS = GoldRelations(
    daily=DAILY,
    profile=PROFILE,
    area_spread=SPREAD,
    monthly=MONTHLY,
    events=EVENTS,
)
DETAIL_DAILY_SCHEMA = {
    **DAILY_SCHEMA,
    "spike_time_code_count": pl.Int64,
    "floor_time_code_count": pl.Int64,
}
MONTHLY_SCHEMA = {"time_code_count": pl.Int64}
EVENTS_SCHEMA = {"event_type": pl.String, "duration_time_codes": pl.Int64}


def _register_detail(
    conn: duckdb.DuckDBPyConnection,
    *,
    daily_slots: int,
    spikes: int,
    floors: int,
    monthly_slots: int,
    events: list[tuple[str, int]],
) -> None:
    """Register one daily row and the monthly/events tables it should agree with."""
    daily_row = {
        **_daily_row(date(2026, 4, 1), time_code_count=daily_slots),
        "spike_time_code_count": spikes,
        "floor_time_code_count": floors,
    }
    conn.register(DAILY, pl.DataFrame([daily_row], schema=DETAIL_DAILY_SCHEMA))
    conn.register(PROFILE, pl.DataFrame([_profile_row()], schema=PROFILE_SCHEMA))
    conn.register(SPREAD, pl.DataFrame(_spread_rows(48), schema=SPREAD_SCHEMA))
    conn.register(
        MONTHLY,
        pl.DataFrame([{"time_code_count": monthly_slots}], schema=MONTHLY_SCHEMA),
    )
    conn.register(
        EVENTS,
        pl.DataFrame(
            [{"event_type": kind, "duration_time_codes": n} for kind, n in events],
            schema=EVENTS_SCHEMA,
        ),
    )


def _by_name(results: list[QualityCheckResult]) -> dict[str, QualityCheckResult]:
    return {result.name: result for result in results}


def test_monthly_and_events_that_agree_with_daily_pass(conn) -> None:
    """Slots and event durations that add up to the daily counters pass."""
    # Arrange
    _register_detail(
        conn,
        daily_slots=48,
        spikes=3,
        floors=2,
        monthly_slots=48,
        events=[("SPIKE", 2), ("SPIKE", 1), ("FLOOR", 2)],
    )

    # Act
    results = _by_name(check_monthly_and_events_consistency(conn, DETAIL_RELATIONS))

    # Assert
    assert {r.status for r in results.values()} == {STATUS_PASS}
    assert set(results) == {
        "monthly_slots_match_daily",
        "event_spikes_match_daily",
        "event_floors_match_daily",
    }


def test_monthly_slots_that_differ_from_daily_fail(conn) -> None:
    """A month that lost a day's slots no longer matches the daily total."""
    # Arrange
    _register_detail(
        conn, daily_slots=48, spikes=0, floors=0, monthly_slots=24, events=[]
    )

    # Act
    results = _by_name(check_monthly_and_events_consistency(conn, DETAIL_RELATIONS))

    # Assert
    assert results["monthly_slots_match_daily"].status == STATUS_FAIL


def test_event_durations_that_miss_a_spike_fail(conn) -> None:
    """A spike slot with no event row is a detection gap."""
    # Arrange
    _register_detail(
        conn,
        daily_slots=48,
        spikes=3,
        floors=0,
        monthly_slots=48,
        events=[("SPIKE", 2)],
    )

    # Act
    results = _by_name(check_monthly_and_events_consistency(conn, DETAIL_RELATIONS))

    # Assert
    assert results["event_spikes_match_daily"].status == STATUS_FAIL
    assert results["event_floors_match_daily"].status == STATUS_PASS


def test_a_quiet_market_with_no_events_passes(conn) -> None:
    """No spikes, no floors and no events is consistent, not a failure."""
    # Arrange
    _register_detail(
        conn, daily_slots=48, spikes=0, floors=0, monthly_slots=48, events=[]
    )

    # Act
    results = check_monthly_and_events_consistency(conn, DETAIL_RELATIONS)

    # Assert
    assert {r.status for r in results} == {STATUS_PASS}


def test_the_detail_checks_are_skipped_without_the_new_relations(conn) -> None:
    """Relations built without monthly/events keep the original three-table checks."""
    # Arrange
    _register(conn, [_daily_row(date(2026, 4, 1))])

    # Act
    results = check_monthly_and_events_consistency(conn, RELATIONS)

    # Assert
    assert results == []
