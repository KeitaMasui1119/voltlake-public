"""OCCTO area demand actuals bronze-to-silver: unpivot, revisions, typing.

The transform SQL runs against a locally registered relation instead of
iceberg_scan, so these tests need neither object storage nor a catalog. The
bronze rows are the real 2026-12-13 file read by the bronze parser.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest

from common.duckdb_utils import create_duckdb_connection
from pipeline.occto.bronze_to_silver_occto_area_demand_actuals import (
    extract_occto_area_demand_frame,
)
from pipeline.occto.occto_area_demand_common import (
    AREA_CODES,
    DAILY_ENERGY_SLOT,
    DAILY_PEAK_SLOT,
    decode_csv,
)
from pipeline.occto.raw_to_bronze_occto_area_demand_actuals import (
    parse_demand_csv,
)

FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "occto_area_demand_actuals"
    / "demand_actuals_daily_2026-12-13.csv"
)
SOURCE_RELATION = "bronze_rows"


@pytest.fixture
def conn():
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


def _bronze(frame: pl.DataFrame, ingested: str) -> pl.DataFrame:
    stamp = datetime.fromisoformat(ingested).replace(tzinfo=UTC)
    return frame.with_columns(pl.lit(stamp).alias("ingestion_time"))


def _fixture_rows(ingested: str = "2026-12-15T20:45:00") -> pl.DataFrame:
    return _bronze(parse_demand_csv(decode_csv(FIXTURE.read_bytes())), ingested)


def _extract(
    conn: duckdb.DuckDBPyConnection, bronze: pl.DataFrame, **kwargs
) -> pl.DataFrame:
    conn.register(SOURCE_RELATION, bronze)
    return extract_occto_area_demand_frame(
        conn, source_relation=SOURCE_RELATION, **kwargs
    )


def test_one_day_becomes_24_hours_times_10_areas(conn) -> None:
    silver = _extract(conn, _fixture_rows())

    assert silver.height == 24 * 10
    assert silver.columns == [
        "target_date",
        "hour_of_day",
        "area",
        "delivery_datetime",
        "demand_mwh",
    ]
    assert sorted(silver["area"].unique().to_list()) == sorted(AREA_CODES)
    assert silver["hour_of_day"].min() == 0
    assert silver["hour_of_day"].max() == 23
    assert "ten_area_total" not in silver["area"].to_list()


def test_values_keep_their_decimals(conn) -> None:
    silver = _extract(conn, _fixture_rows())

    def at(area: str, hour: int) -> float:
        row = silver.filter((pl.col("area") == area) & (pl.col("hour_of_day") == hour))
        return row["demand_mwh"].item()

    assert at("kyushu", 0) == 7817.0
    assert at("hokuriku", 0) == 2501.5
    assert at("kansai", 0) == 12136.489
    assert at("okinawa", 23) == 830.1


def test_the_hours_add_up_to_the_published_daily_energy(conn) -> None:
    bronze = _fixture_rows()
    published = bronze.filter(pl.col("time_slot") == DAILY_ENERGY_SLOT).row(
        0, named=True
    )

    daily = (
        _extract(conn, bronze)
        .group_by("area")
        .agg(pl.col("demand_mwh").sum())
        .rows_by_key("area", unique=True)
    )

    for area in AREA_CODES:
        assert daily[area][0] == pytest.approx(float(published[area]), abs=0.01)
    assert DAILY_PEAK_SLOT in bronze["time_slot"].to_list()  # kept in bronze only


def test_delivery_datetime_is_the_start_of_the_hour_in_jst(conn) -> None:
    silver = _extract(conn, _fixture_rows()).filter(
        (pl.col("area") == "tokyo") & (pl.col("hour_of_day") == 23)
    )

    start = silver["delivery_datetime"].item()
    assert start.astimezone(UTC) == datetime(2026, 12, 13, 14, 0, tzinfo=UTC)
    assert silver["target_date"].item() == date(2026, 12, 13)


def test_the_latest_revision_wins(conn) -> None:
    first = _fixture_rows("2026-12-15T20:45:00")
    corrected = _bronze(
        first.filter(pl.col("time_slot") == "00:00~01:00").with_columns(
            pl.lit("9999.9").alias("kyushu")
        ),
        "2026-12-16T20:45:00",
    )

    silver = _extract(conn, pl.concat([first, corrected]))

    hour0 = silver.filter(pl.col("hour_of_day") == 0)
    assert hour0.height == 10  # one row per area, not one per revision
    kyushu = hour0.filter(pl.col("area") == "kyushu")["demand_mwh"].item()
    assert kyushu == 9999.9
    tokyo = hour0.filter(pl.col("area") == "tokyo")["demand_mwh"].item()
    assert tokyo == 25710.0  # the correction re-sent the row's other values


def test_an_unparsable_or_missing_value_is_null_not_dropped(conn) -> None:
    bronze = _fixture_rows().with_columns(
        pl.when(pl.col("time_slot") == "00:00~01:00")
        .then(pl.lit("n/a"))
        .otherwise(pl.col("kyushu"))
        .alias("kyushu"),
        pl.when(pl.col("time_slot") == "00:00~01:00")
        .then(pl.lit(None, dtype=pl.Utf8))
        .otherwise(pl.col("okinawa"))
        .alias("okinawa"),
    )

    hour0 = _extract(conn, bronze).filter(pl.col("hour_of_day") == 0)

    assert hour0.height == 10
    values = dict(zip(hour0["area"], hour0["demand_mwh"], strict=True))
    assert values["kyushu"] is None
    assert values["okinawa"] is None


def test_a_date_range_limits_the_rows(conn) -> None:
    rows = _fixture_rows()
    next_day = rows.with_columns(pl.lit("2026-12-14").alias("target_date"))

    silver = _extract(
        conn,
        pl.concat([rows, next_day]),
        from_date=date(2026, 12, 14),
        to_date=date(2026, 12, 14),
    )

    assert silver["target_date"].unique().to_list() == [date(2026, 12, 14)]
