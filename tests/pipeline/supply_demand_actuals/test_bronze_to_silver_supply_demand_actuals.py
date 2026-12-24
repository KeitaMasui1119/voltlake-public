"""Unit tests for supply_demand_actuals bronze-to-silver (Tohoku, Chugoku, Shikoku).

Modeled on tests/test_bronze_to_silver_power_usage_hokuriku.py: the
transform SQL is exercised against a locally registered relation instead
of iceberg_scan, so these tests need neither object storage nor an Iceberg
catalog. Correctness against real live data (2026-08-14) was additionally
verified manually during development.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime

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
from common.iceberg_window_write import column_bound, date_window
from pipeline.supply_demand_actuals.bronze_to_silver_supply_demand_actuals import (
    TARGET_DATE_COLUMN,
    default_schema_path,
    extract_supply_demand_actuals_frame,
)
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SDA_COMPANIES,
    get_company,
)

SHIKOKU_EXTRA = ("supply_capacity_forecast_10k_kw",)

SOURCE_RELATION = "bronze_source"


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


def _bronze_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "target_date": "2026-08-14",
        "target_time": "00:00",
        "actual_demand_10k_kw": "676",
        "ingestion_time": datetime(2026, 8, 15, 3, 0, 0),
    }
    row.update(overrides)
    return row


def _register(conn: duckdb.DuckDBPyConnection, rows: list[dict[str, object]]) -> None:
    conn.register(SOURCE_RELATION, pl.DataFrame(rows))


def test_extract_frame_casts_and_derives_hour_of_day(conn) -> None:
    _register(conn, [_bronze_row(target_time="05:00")])

    frame = extract_supply_demand_actuals_frame(conn, source_relation=SOURCE_RELATION)

    assert frame["target_date"][0] == date(2026, 8, 14)
    assert frame["hour_of_day"][0] == 5
    assert frame["actual_demand_10k_kw"][0] == 676


def test_extract_frame_delivery_datetime_is_jst_converted_to_utc(conn) -> None:
    _register(conn, [_bronze_row(target_time="00:00")])

    frame = extract_supply_demand_actuals_frame(conn, source_relation=SOURCE_RELATION)

    # 2026-08-14 00:00 JST == 2026-08-13 15:00 UTC
    assert str(frame["delivery_datetime"][0]) == "2026-08-13 15:00:00+00:00"


@pytest.mark.parametrize(
    ("key", "expected"),
    [("tohoku", ()), ("chugoku", ()), ("shikoku", SHIKOKU_EXTRA)],
)
def test_extra_columns_per_company(key, expected):
    assert get_company(key).extra_columns == expected


def test_every_company_has_its_own_silver_table_and_schema():
    assert {c.key: c.silver_table for c in SDA_COMPANIES} == {
        "tohoku": "silver.supply_demand_actuals_tohoku",
        "chugoku": "silver.supply_demand_actuals_chugoku",
        "shikoku": "silver.supply_demand_actuals_shikoku",
    }
    assert default_schema_path("shikoku").endswith(
        "silver/supply_demand_actuals/supply_demand_actuals_shikoku.csv"
    )


def test_extract_frame_includes_supply_capacity_column(conn) -> None:
    _register(
        conn,
        [_bronze_row(supply_capacity_forecast_10k_kw="295")],
    )

    frame = extract_supply_demand_actuals_frame(
        conn, source_relation=SOURCE_RELATION, extra_columns=SHIKOKU_EXTRA
    )

    assert frame["supply_capacity_forecast_10k_kw"][0] == 295


def test_extract_frame_without_extra_columns_omits_supply_capacity(conn) -> None:
    _register(conn, [_bronze_row()])

    frame = extract_supply_demand_actuals_frame(conn, source_relation=SOURCE_RELATION)

    assert "supply_capacity_forecast_10k_kw" not in frame.columns


def test_extract_frame_keeps_latest_revision_per_hour(conn) -> None:
    _register(
        conn,
        [
            _bronze_row(
                actual_demand_10k_kw="100",
                ingestion_time=datetime(2026, 8, 15, 3, 0, 0),
            ),
            _bronze_row(
                actual_demand_10k_kw="200",
                ingestion_time=datetime(2026, 8, 15, 6, 0, 0),
            ),
        ],
    )

    frame = extract_supply_demand_actuals_frame(conn, source_relation=SOURCE_RELATION)

    assert frame.height == 1
    assert frame["actual_demand_10k_kw"][0] == 200


def test_extract_frame_treats_empty_string_as_null(conn) -> None:
    _register(conn, [_bronze_row(actual_demand_10k_kw="")])

    frame = extract_supply_demand_actuals_frame(conn, source_relation=SOURCE_RELATION)

    assert frame["actual_demand_10k_kw"][0] is None


def test_extract_frame_respects_target_date_filter(conn) -> None:
    _register(
        conn,
        [
            _bronze_row(target_date="2026-08-13"),
            _bronze_row(target_date="2026-08-14"),
        ],
    )

    frame = extract_supply_demand_actuals_frame(
        conn,
        source_relation=SOURCE_RELATION,
        from_date=date(2026, 8, 14),
        to_date=date(2026, 8, 14),
    )

    assert frame.height == 1
    assert frame["target_date"][0] == date(2026, 8, 14)


def _between(low: date, high: date) -> BooleanExpression:
    return And(
        left=column_bound(TARGET_DATE_COLUMN, GreaterThanOrEqual, low),
        right=column_bound(TARGET_DATE_COLUMN, LessThanOrEqual, high),
    )


def test_window_falls_back_to_the_staged_range() -> None:
    staged = pl.DataFrame({TARGET_DATE_COLUMN: [date(2026, 8, 7), date(2026, 8, 1)]})

    window = date_window(TARGET_DATE_COLUMN, staged)

    assert window == _between(date(2026, 8, 1), date(2026, 8, 7))


def test_window_prefers_explicit_from_date() -> None:
    staged = pl.DataFrame({TARGET_DATE_COLUMN: [date(2020, 1, 1)]})

    window = date_window(
        TARGET_DATE_COLUMN, staged, from_date=date(2026, 8, 1), to_date=date(2026, 8, 7)
    )

    assert window == _between(date(2026, 8, 1), date(2026, 8, 7))


def test_window_is_none_when_nothing_staged() -> None:
    empty = pl.DataFrame({TARGET_DATE_COLUMN: pl.Series([], dtype=pl.Date)})

    assert date_window(TARGET_DATE_COLUMN, empty) is None
