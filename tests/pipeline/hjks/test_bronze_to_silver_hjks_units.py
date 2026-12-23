"""Unit tests for the HJKS unit-list bronze-to-silver transform."""

from __future__ import annotations

import csv
from datetime import UTC, date, datetime

import polars as pl
import pytest

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from pipeline.hjks.bronze_to_silver_hjks_units import (
    SILVER_KEY_COLUMNS,
    build_silver_frame,
)
from pipeline.hjks.hjks_common import UNIT_COLUMN_NAMES

AUDIT_COLUMNS = {
    "source_data",
    "status",
    "ingestion_time",
    "ingestion_date",
    "execution_id",
}


def _row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "area": "沖縄",
        "operator_name": "沖縄電力株式会社",
        "plant_code": "00101",
        "plant_name": "吉の浦1号",
        "plant_type": "火力（ガス）",
        "unit_name": "1号機",
        "authorized_output": "251000",
        "next_authorized_output": "",
        "next_output_start_date": "",
        "operation_start_date": "1900/01/01",
        "operation_end_date": "9999/12/31",
        "source_updated_at": "2016/04/12 17:44",
        "row_hash": "hash-a",
        "source_data": "raw/hjks/units/ingested_at=20261212T000000/hjks_units.csv.gz",
        "ingestion_time": datetime(2026, 12, 12, 8, 0, tzinfo=UTC),
    }
    row.update(overrides)
    return row


def _bronze(*rows: dict[str, object]) -> pl.DataFrame:
    return pl.from_dicts(list(rows))


def test_silver_types_and_converts_the_published_values() -> None:
    record = build_silver_frame(_bronze(_row())).row(0, named=True)

    assert record["area_name"] == "okinawa"
    assert record["authorized_output_kw"] == 251000
    assert record["next_authorized_output_kw"] is None
    assert record["next_output_start_date"] is None
    assert record["operation_start_date"] == date(1900, 1, 1)
    assert record["operation_end_date"] == date(9999, 12, 31)
    assert record["source_updated_at"] == datetime(2016, 4, 12, 8, 44, tzinfo=UTC)
    assert record["version_no"] == 1
    assert record["is_latest_version"] is True


def test_a_revision_becomes_version_two_and_the_old_row_is_not_latest() -> None:
    frame = build_silver_frame(
        _bronze(
            _row(),
            _row(
                row_hash="hash-b",
                authorized_output="260000",
                source_updated_at="2020/01/01 09:00",
            ),
        )
    ).sort("version_no")

    assert frame["version_no"].to_list() == [1, 2]
    assert frame["is_latest_version"].to_list() == [False, True]
    assert frame["authorized_output_kw"].to_list() == [251000, 260000]


def test_two_plants_sharing_a_plant_code_are_different_units() -> None:
    frame = build_silver_frame(
        _bronze(
            _row(plant_code="45002", plant_name="奥矢作第一発電所", row_hash="h1"),
            _row(plant_code="45002", plant_name="奥矢作第二発電所", row_hash="h2"),
        )
    )

    assert frame["version_no"].to_list() == [1, 1]
    assert frame["is_latest_version"].to_list() == [True, True]


def test_an_unknown_area_fails_the_run() -> None:
    with pytest.raises(ValueError, match="area"):
        build_silver_frame(_bronze(_row(area="火星")))


def test_a_row_with_no_plant_code_fails_the_run() -> None:
    with pytest.raises(ValueError, match="plant_code"):
        build_silver_frame(_bronze(_row(plant_code="  ")))


def test_the_source_snapshot_is_carried_to_every_row() -> None:
    frame = build_silver_frame(_bronze(_row(), _row(row_hash="hash-b")))

    assert frame["source_data"].null_count() == 0


def _schema_names(layer: str) -> list[str]:
    path = ICEBERG_SCHEMA_ROOT / layer / "hjks_units" / "hjks_units.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        return [row["name"] for row in csv.DictReader(handle)]


def test_the_bronze_schema_matches_what_the_reader_produces() -> None:
    assert _schema_names("bronze") == [*UNIT_COLUMN_NAMES, "row_hash"]


def test_the_silver_frame_has_exactly_the_schema_columns() -> None:
    frame = build_silver_frame(_bronze(_row()))

    assert set(frame.columns) == set(_schema_names("silver")) | {"source_data"}
    assert set(SILVER_KEY_COLUMNS) <= set(frame.columns)
    assert not (set(_schema_names("silver")) & AUDIT_COLUMNS)
