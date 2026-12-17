"""Unit tests for the JMA forecast bronze-to-silver pivots.

Bronze rows are built from the two real Tokyo snapshots in
tests/fixtures/jma_forecast with the bronze flattener itself, then registered
in DuckDB in place of iceberg_scan, so no object storage or catalog is needed.

What the fixtures pin down (Tokyo, 130000):
- 05:00 issuance of 2026-10-31: short temps ordered [10-31 09:00, 10-31 00:00,
  11-01 00:00, 11-01 09:00] = [25, 25, 13, 22] -- the 10-31 minimum repeats
  the maximum and is not a forecast; the weekly block is 10-30 17:00's.
- 17:00 issuance of 2026-10-31: short temps [11-01 00:00, 11-01 09:00] = [13, 22].
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
)

from common.duckdb_utils import create_duckdb_connection
from common.iceberg_window_write import column_bound
from pipeline.bronze.source_to_bronze_jma_forecast import (
    BRONZE_COLUMNS,
    flatten_forecast,
)
from pipeline.silver.bronze_to_silver_jma_forecast import (
    DAILY_KEY_COLUMNS,
    POP_KEY_COLUMNS,
    TEMP_KEY_COLUMNS,
    build_area_mapping_frame,
    build_forecast_date_window,
    extract_daily_frame,
    extract_pop_frame,
    extract_temp_frame,
)

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "jma_forecast"
SOURCE_RELATION = "bronze_source"
INGESTED = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
REPORT_0500 = datetime(2026, 10, 30, 20, 0, tzinfo=UTC)  # 10-31 05:00 JST
REPORT_1700 = datetime(2026, 10, 31, 8, 0, tzinfo=UTC)  # 10-31 17:00 JST


def _snapshot_rows(name: str, source_data: str, ingested: datetime) -> list[dict]:
    payload = json.loads((FIXTURE_DIR / name).read_text(encoding="utf-8"))
    return [
        {**row, "source_data": source_data, "ingestion_time": ingested}
        for row in flatten_forecast(payload, "130000")
    ]


def _bronze_frame(rows: list[dict]) -> pl.DataFrame:
    schema: dict[str, pl.DataType] = dict.fromkeys(
        (*BRONZE_COLUMNS, "source_data"), pl.Utf8()
    )
    schema["ingestion_time"] = pl.Datetime("us", "UTC")
    return pl.DataFrame(rows, schema=schema)


def _register(conn: duckdb.DuckDBPyConnection, rows: list[dict]) -> None:
    conn.register(SOURCE_RELATION, _bronze_frame(rows))


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


@pytest.fixture
def tokyo(conn: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    """Both real Tokyo snapshots as bronze."""
    _register(
        conn,
        _snapshot_rows("130000_0500.json", "raw/0500", INGESTED)
        + _snapshot_rows("130000_1700.json", "raw/1700", INGESTED),
    )
    return conn


def _extract(extract, conn, **kwargs) -> pl.DataFrame:
    return extract(conn, source_relation=SOURCE_RELATION, **kwargs)


# ---------------------------------------------------------------------------
# Temperature
# ---------------------------------------------------------------------------


def _temps(frame: pl.DataFrame, report: datetime, kind: str = "short") -> dict:
    rows = frame.filter(
        (pl.col("report_datetime") == report) & (pl.col("source_kind") == kind)
    ).sort("forecast_date")
    return {
        row["forecast_date"]: (row["temp_min_c"], row["temp_max_c"])
        for row in rows.iter_rows(named=True)
    }


def test_short_temps_follow_the_hour_not_the_position(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    temps = _extract(extract_temp_frame, tokyo)

    # 10-31's minimum (00:00) repeats the maximum at the 05:00 issuance: null
    assert _temps(temps, REPORT_0500) == {
        date(2026, 10, 31): (None, 25.0),
        date(2026, 11, 1): (13.0, 22.0),
    }
    assert _temps(temps, REPORT_1700) == {date(2026, 11, 1): (13.0, 22.0)}


def test_temps_use_the_representative_amedas_station(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    temps = _extract(extract_temp_frame, tokyo)

    assert set(temps["amedas_code"]) == {"44132"}
    assert set(temps["amedas_name"]) == {"東京"}
    assert set(temps["area_name"]) == {"tokyo"}


def test_weekly_temps_drop_the_empty_first_day_and_keep_the_bounds(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    weekly = _extract(extract_temp_frame, tokyo).filter(
        pl.col("source_kind") == "weekly"
    )

    # two weekly reports, seven days each, the first day all "" in both
    assert weekly.height == 12
    assert weekly.select(pl.col("temp_min_c").is_null().sum()).item() == 0
    first = weekly.sort("report_datetime", "forecast_date").row(0, named=True)
    assert first["forecast_date"] == date(2026, 11, 1)
    assert first["temp_min_lower_c"] <= first["temp_min_c"] <= first["temp_min_upper_c"]
    assert first["temp_max_lower_c"] <= first["temp_max_c"] <= first["temp_max_upper_c"]


# ---------------------------------------------------------------------------
# Daily weather
# ---------------------------------------------------------------------------


def test_daily_keeps_both_issuances_of_the_same_date(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    daily = _extract(extract_daily_frame, tokyo)
    short_1101 = daily.filter(
        (pl.col("source_kind") == "short")
        & (pl.col("forecast_date") == date(2026, 11, 1))
    )

    assert set(short_1101["report_datetime"]) == {REPORT_0500, REPORT_1700}


def test_short_daily_carries_the_texts_of_the_representative_area(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    short = _extract(extract_daily_frame, tokyo).filter(
        pl.col("source_kind") == "short"
    )

    # 05:00 has 2 days, 17:00 has 3
    assert short.height == 5
    assert set(short["class10_code"]) == {"130010"}
    assert short["weather_code"].null_count() == 0
    assert short["weather_text"].null_count() == 0
    assert short["wind_text"].null_count() == 0
    assert set(short["pop_pct"]) == {None}
    assert set(short["reliability"]) == {None}


def test_weekly_daily_has_pops_and_reliabilities_with_empty_first_day(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    weekly = _extract(extract_daily_frame, tokyo).filter(
        pl.col("source_kind") == "weekly"
    )

    assert weekly.height == 14
    assert set(weekly["class10_code"]) == {"130010"}
    first_days = weekly.sort("forecast_date").group_by("report_datetime").first()
    assert set(first_days["pop_pct"]) == {None}
    assert set(first_days["reliability"]) == {None}
    assert weekly["pop_pct"].drop_nulls().is_between(0, 100).all()
    assert set(weekly["weather_text"]) == {None}


# ---------------------------------------------------------------------------
# Probability of precipitation
# ---------------------------------------------------------------------------


def test_pop_is_one_row_per_six_hours_with_its_jst_date(
    tokyo: duckdb.DuckDBPyConnection,
) -> None:
    pop = _extract(extract_pop_frame, tokyo).filter(
        pl.col("report_datetime") == REPORT_0500
    )

    # 05:00 issuance: 10-31 06/12/18 and 11-01 00/06/12/18 JST
    assert pop.height == 7
    first = pop.sort("valid_from").row(0, named=True)
    assert first["valid_from"] == datetime(2026, 10, 30, 21, 0, tzinfo=UTC)
    assert first["forecast_date"] == date(2026, 10, 31)
    assert set(pop["class10_code"]) == {"130010"}
    assert pop["pop_pct"].is_between(0, 100).all()


# ---------------------------------------------------------------------------
# Keys, dedup, date range
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("extract", "key"),
    [
        (extract_daily_frame, DAILY_KEY_COLUMNS),
        (extract_pop_frame, POP_KEY_COLUMNS),
        (extract_temp_frame, TEMP_KEY_COLUMNS),
    ],
)
def test_the_same_snapshot_twice_collapses_to_one_row_per_key(
    conn: duckdb.DuckDBPyConnection, extract, key: tuple[str, ...]
) -> None:
    once = _snapshot_rows("130000_0500.json", "raw/a", INGESTED)
    _register(conn, once)
    expected = _extract(extract, conn).height

    again = _snapshot_rows("130000_0500.json", "raw/b", INGESTED + timedelta(hours=1))
    _register(conn, once + again)
    frame = _extract(extract, conn)

    assert frame.height == expected
    assert frame.select(key).n_unique() == frame.height


def test_a_date_range_limits_every_frame(tokyo: duckdb.DuckDBPyConnection) -> None:
    day = date(2026, 11, 1)
    for extract in (extract_daily_frame, extract_pop_frame, extract_temp_frame):
        frame = _extract(extract, tokyo, from_date=day, to_date=day)
        assert not frame.is_empty()
        assert set(frame["forecast_date"]) == {day}


# ---------------------------------------------------------------------------
# Weekly class10 fallback (trap 3)
# ---------------------------------------------------------------------------


def _weekly_row(office: str, area: str, source: str = "raw/x") -> dict:
    row = dict.fromkeys(BRONZE_COLUMNS)
    row.update(
        office_code=office,
        report_datetime="2026-11-01T17:00:00+09:00",
        block_index="1",
        series_index="0",
        area_code=area,
        element_name="weatherCodes",
        time_index="1",
        time_define="2026-11-03T00:00:00+09:00",
        area_name="x",
        value="100",
        publishing_office="x",
        source_data=source,
        ingestion_time=INGESTED,
    )
    return row


def test_weekly_falls_back_to_the_office_code(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    _register(conn, [_weekly_row("230000", "230000")])

    [row] = _extract(extract_daily_frame, conn).iter_rows(named=True)

    assert row["area_name"] == "chubu"
    assert row["class10_code"] == "230000"


def test_weekly_prefers_the_representative_class10(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    _register(
        conn,
        [
            _weekly_row("340000", "340000"),
            _weekly_row("340000", "340010"),
            _weekly_row("340000", "340020"),
        ],
    )

    [row] = _extract(extract_daily_frame, conn).iter_rows(named=True)

    assert row["area_name"] == "chugoku"
    assert row["class10_code"] == "340010"


# ---------------------------------------------------------------------------
# Mapping and window
# ---------------------------------------------------------------------------


def test_area_mapping_has_one_row_per_office() -> None:
    mapping = build_area_mapping_frame()

    assert mapping.height == 10
    assert mapping["area_name"].n_unique() == 10
    tokyo = mapping.filter(pl.col("area_name") == "tokyo").row(0, named=True)
    assert tokyo["office_code"] == "130000"
    assert tokyo["class10_code"] == "130010"
    assert tokyo["amedas_code"] == "44132"
    assert mapping.filter(~pl.col("has_jepx_area_price"))["area_name"].to_list() == [
        "okinawa"
    ]


def _between(lower: date, upper: date) -> BooleanExpression:
    return And(
        left=column_bound("forecast_date", GreaterThanOrEqual, lower),
        right=column_bound("forecast_date", LessThanOrEqual, upper),
    )


def test_window_is_none_when_nothing_is_staged() -> None:
    empty = pl.DataFrame(schema={"forecast_date": pl.Date})

    assert build_forecast_date_window(empty, from_date=None, to_date=None) is None


def test_window_defaults_to_the_staged_range() -> None:
    staged = pl.DataFrame({"forecast_date": [date(2026, 11, 7), date(2026, 11, 1)]})

    window = build_forecast_date_window(staged, from_date=None, to_date=None)

    assert window == _between(date(2026, 11, 1), date(2026, 11, 7))


def test_explicit_dates_win_over_the_staged_range() -> None:
    staged = pl.DataFrame({"forecast_date": [date(2026, 11, 1)]})

    window = build_forecast_date_window(
        staged, from_date=date(2026, 11, 3), to_date=None
    )

    assert window == _between(date(2026, 11, 3), date(2026, 11, 3))
