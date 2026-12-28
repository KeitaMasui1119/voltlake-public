"""Area supply-demand (eria_jukyu) bronze-to-silver: typing, slots, revisions.

The transform SQL runs against a locally registered relation instead of
iceberg_scan, so these tests need neither object storage nor an Iceberg
catalog.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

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
from pipeline.area_supply_demand.area_supply_demand_common import VALUE_COLUMN_NAMES
from pipeline.area_supply_demand.bronze_to_silver_area_supply_demand import (
    TARGET_DATE_COLUMN,
    extract_area_supply_demand_frame,
    find_newest_value_date,
)

SOURCE_RELATION = "bronze_rows"


@pytest.fixture
def conn():
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


def _bronze_row(
    target_date: str = "2024-10-01",
    target_time: str = "00:00",
    ingested: str = "2026-11-01T00:00:00",
    **values: str | None,
) -> dict[str, object]:
    row: dict[str, object] = {
        "target_date": target_date,
        "target_time": target_time,
        **dict.fromkeys(VALUE_COLUMN_NAMES),
        "ingestion_time": datetime.fromisoformat(ingested).replace(tzinfo=UTC),
    }
    row.update(values)
    return row


def _register(conn: duckdb.DuckDBPyConnection, rows: list[dict[str, object]]) -> None:
    schema = {c: pl.Utf8 for c in ("target_date", "target_time", *VALUE_COLUMN_NAMES)}
    conn.register(SOURCE_RELATION, pl.DataFrame(rows, schema_overrides=schema))


def _extract(conn, **kwargs) -> pl.DataFrame:
    return extract_area_supply_demand_frame(
        conn, source_relation=SOURCE_RELATION, **kwargs
    )


def test_values_are_typed_as_integers_in_mw(conn) -> None:
    _register(conn, [_bronze_row(demand_mw="30100", pumped_storage_mw="-500")])

    row = _extract(conn).row(0, named=True)

    assert row["demand_mw"] == 30100
    assert row["pumped_storage_mw"] == -500
    assert row["thermal_curtailment_mw"] is None  # absent in older files


def test_a_blank_or_unparsable_value_is_null_rather_than_an_error(conn) -> None:
    _register(conn, [_bronze_row(demand_mw="n/a", nuclear_mw=None)])

    row = _extract(conn).row(0, named=True)

    assert row["demand_mw"] is None
    assert row["nuclear_mw"] is None


@pytest.mark.parametrize(
    ("target_time", "slot"),
    [("00:00", 0), ("00:30", 1), ("01:00", 2), ("12:30", 25), ("23:30", 47)],
)
def test_slot_of_day_numbers_the_half_hours(conn, target_time: str, slot: int) -> None:
    _register(conn, [_bronze_row(target_time=target_time)])

    assert _extract(conn)["slot_of_day"].to_list() == [slot]


def test_delivery_datetime_is_the_slot_start_in_jst(conn) -> None:
    _register(conn, [_bronze_row(target_time="09:30")])

    delivery = _extract(conn)["delivery_datetime"][0]

    # 2024-10-01 09:30 JST is 00:30 UTC
    assert delivery.astimezone(UTC) == datetime(2024, 10, 1, 0, 30, tzinfo=UTC)


def test_the_latest_revision_of_a_slot_wins(conn) -> None:
    _register(
        conn,
        [
            _bronze_row(ingested="2026-11-01T00:00:00", demand_mw="1"),
            _bronze_row(ingested="2026-11-03T00:00:00", demand_mw="3"),
            _bronze_row(ingested="2026-11-02T00:00:00", demand_mw="2"),
        ],
    )

    frame = _extract(conn)

    assert frame.height == 1
    assert frame["demand_mw"].to_list() == [3]


def test_revisions_are_kept_apart_by_slot_and_by_date(conn) -> None:
    _register(
        conn,
        [
            _bronze_row(target_time="00:00", demand_mw="1"),
            _bronze_row(target_time="00:30", demand_mw="2"),
            _bronze_row(target_date="2024-10-02", target_time="00:00", demand_mw="3"),
        ],
    )

    frame = _extract(conn).sort("target_date", "slot_of_day")

    assert frame["demand_mw"].to_list() == [1, 2, 3]
    assert frame["target_date"].to_list() == [
        date(2024, 10, 1),
        date(2024, 10, 1),
        date(2024, 10, 2),
    ]


def test_the_date_range_limits_the_rows(conn) -> None:
    _register(
        conn,
        [
            _bronze_row(target_date="2024-10-01"),
            _bronze_row(target_date="2024-10-02"),
            _bronze_row(target_date="2024-10-03"),
        ],
    )

    frame = _extract(conn, from_date=date(2024, 10, 2), to_date=date(2024, 10, 2))

    assert frame["target_date"].to_list() == [date(2024, 10, 2)]


def _between(low: date, high: date) -> BooleanExpression:
    return And(
        left=column_bound(TARGET_DATE_COLUMN, GreaterThanOrEqual, low),
        right=column_bound(TARGET_DATE_COLUMN, LessThanOrEqual, high),
    )


def test_window_falls_back_to_the_staged_range() -> None:
    staged = pl.DataFrame({TARGET_DATE_COLUMN: [date(2026, 8, 7), date(2026, 8, 1)]})

    window = date_window(TARGET_DATE_COLUMN, staged)

    assert window == _between(date(2026, 8, 1), date(2026, 8, 7))


def test_window_is_none_when_nothing_staged() -> None:
    empty = pl.DataFrame({TARGET_DATE_COLUMN: pl.Series([], dtype=pl.Date)})

    assert date_window(TARGET_DATE_COLUMN, empty) is None


def test_the_newest_value_date_ignores_blank_and_zero_rows() -> None:
    """Hokkaido's file already holds blank rows up to the end of the month."""
    frame = pl.DataFrame(
        {
            "target_date": [date(2026, 12, d) for d in (26, 27, 28, 31)],
            "demand_mw": [4100, 4202, None, 0],
        }
    )

    assert find_newest_value_date(frame) == date(2026, 12, 27)
    assert find_newest_value_date(frame.tail(2)) is None
