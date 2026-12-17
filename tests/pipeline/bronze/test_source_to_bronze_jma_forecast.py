"""Unit tests for flattening the JMA forecast JSON into bronze rows.

The fixtures are two real Tokyo (130000) snapshots from the dev bucket: the
05:00 issuance, whose short-term series have [2, 7, 4] time steps, and the
17:00 one, with [3, 5, 2]. The lengths change with the issuance time (trap 4
in docs/plan_jma_weather_forecast.md), which is why bronze is long rather
than wide and why the flattener must read every length from the data.

In both, the short-term block (0) and the weekly block (1) carry different
reportDatetime values: the 05:00 snapshot's weekly block is still the one
issued at 17:00 the day before.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

import pytest

from pipeline.bronze.source_to_bronze_jma_forecast import (
    BRONZE_COLUMNS,
    flatten_forecast,
    office_code_from_key,
)

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "jma_forecast"
OFFICE = "130000"


def _load(name: str) -> list[dict]:
    return json.loads((FIXTURE_DIR / name).read_text(encoding="utf-8"))


def _series_lengths(rows: list[dict], block: str) -> dict[str, int]:
    """Number of distinct time steps per series of one block."""
    steps: dict[str, set[str]] = {}
    for row in rows:
        if row["block_index"] == block and row["series_index"] != "normal":
            steps.setdefault(row["series_index"], set()).add(row["time_index"])
    return {series: len(indexes) for series, indexes in sorted(steps.items())}


@pytest.fixture
def rows_1700() -> list[dict]:
    return flatten_forecast(_load("130000_1700.json"), OFFICE)


@pytest.fixture
def rows_0500() -> list[dict]:
    return flatten_forecast(_load("130000_0500.json"), OFFICE)


def test_1700_issuance_flattens_to_the_measured_row_count(
    rows_1700: list[dict],
) -> None:
    # 277 was measured by hand for a Tokyo 17:00 snapshot (plan doc, Phase 2)
    assert len(rows_1700) == 277
    assert _series_lengths(rows_1700, "0") == {"0": 3, "1": 5, "2": 2}
    assert _series_lengths(rows_1700, "1") == {"0": 7, "1": 7}


def test_0500_issuance_reads_its_own_series_lengths(rows_0500: list[dict]) -> None:
    assert _series_lengths(rows_0500, "0") == {"0": 2, "1": 7, "2": 4}
    temps = [row for row in rows_0500 if row["element_name"] == "temps"]
    assert {row["time_index"] for row in temps} == {"0", "1", "2", "3"}


def test_every_row_has_exactly_the_bronze_columns(rows_0500: list[dict]) -> None:
    assert all(set(row) == set(BRONZE_COLUMNS) for row in rows_0500)


def test_office_code_is_on_every_row(rows_0500: list[dict]) -> None:
    assert {row["office_code"] for row in rows_0500} == {OFFICE}


def test_report_datetime_comes_from_each_block(rows_0500: list[dict]) -> None:
    by_block = {(row["block_index"], row["report_datetime"]) for row in rows_0500}
    assert by_block == {
        ("0", "2026-10-31T05:00:00+09:00"),
        ("1", "2026-10-30T17:00:00+09:00"),
    }
    assert {row["publishing_office"] for row in rows_0500} == {"気象庁"}


def test_value_row_carries_area_and_time_define(rows_0500: list[dict]) -> None:
    [row] = [
        row
        for row in rows_0500
        if row["block_index"] == "0"
        and row["element_name"] == "temps"
        and row["area_code"] == "44132"
        and row["time_index"] == "2"
    ]
    assert row["area_name"] == "東京"
    assert row["series_index"] == "2"
    assert row["value"] == "13"
    assert row["time_define"] is not None


def test_weekly_first_day_empty_string_stays_empty(rows_0500: list[dict]) -> None:
    first_day_pops = [
        row["value"]
        for row in rows_0500
        if row["block_index"] == "1"
        and row["element_name"] == "pops"
        and row["time_index"] == "0"
    ]
    assert first_day_pops == ["", "", ""]


def test_normals_are_rows_without_a_time_axis(rows_0500: list[dict]) -> None:
    normals = [row for row in rows_0500 if row["series_index"] == "normal"]
    assert Counter(row["element_name"] for row in normals) == {
        "tempAverage.min": 3,
        "tempAverage.max": 3,
        "precipAverage.min": 3,
        "precipAverage.max": 3,
    }
    assert {row["block_index"] for row in normals} == {"1"}
    assert {row["time_index"] for row in normals} == {""}
    assert {row["time_define"] for row in normals} == {None}
    [tokyo_min] = [
        row
        for row in normals
        if row["element_name"] == "tempAverage.min" and row["area_code"] == "44132"
    ]
    assert tokyo_min["value"] == "11.2"


def test_identifier_columns_are_unique_within_a_snapshot(
    rows_0500: list[dict],
) -> None:
    keys = [
        (
            row["block_index"],
            row["series_index"],
            row["area_code"],
            row["element_name"],
            row["time_index"],
        )
        for row in rows_0500
    ]
    assert len(keys) == len(set(keys))


def _minimal_payload(element_values: object) -> list[dict]:
    return [
        {
            "publishingOffice": "気象庁",
            "reportDatetime": "2026-11-01T05:00:00+09:00",
            "timeSeries": [
                {
                    "timeDefines": ["2026-11-01T00:00:00+09:00"],
                    "areas": [
                        {
                            "area": {"name": "東京", "code": "44132"},
                            "temps": element_values,
                        }
                    ],
                }
            ],
        }
    ]


def test_non_string_values_are_stored_as_json() -> None:
    rows = flatten_forecast(_minimal_payload([25, {"a": 1}, None]), OFFICE)

    assert [row["value"] for row in rows] == ["25", '{"a": 1}', None]
    # timeDefines has one entry; the extra values still become rows
    assert [row["time_define"] for row in rows] == [
        "2026-11-01T00:00:00+09:00",
        None,
        None,
    ]


def test_a_scalar_element_becomes_one_row_without_a_time_axis() -> None:
    [row] = flatten_forecast(_minimal_payload("晴れ"), OFFICE)

    assert row["value"] == "晴れ"
    assert row["time_index"] == ""
    assert row["time_define"] is None


@pytest.mark.parametrize("payload", [{"timeSeries": []}, "text", [1, 2]])
def test_a_payload_that_is_not_a_list_of_blocks_raises(payload: object) -> None:
    with pytest.raises(ValueError, match="list of blocks"):
        flatten_forecast(payload, OFFICE)


def test_office_code_is_read_from_the_object_key() -> None:
    key = "raw/jma/forecast/office=471000/ingested_at=20261031T155452/forecast.json"
    assert office_code_from_key(key) == "471000"


def test_a_key_without_an_office_raises() -> None:
    with pytest.raises(ValueError, match="office="):
        office_code_from_key("raw/jma/forecast/forecast.json")
