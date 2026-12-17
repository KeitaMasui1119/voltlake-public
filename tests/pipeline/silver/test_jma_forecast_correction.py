"""A JMA 訂正 (correction) must beat the 発表 (original) it corrects.

The two reports share a ReportDateTime and are read by one bronze run, so their
rows carry the same ingestion_time. Silver then has nothing but the file name to
tell them apart, and the later file (the correction) has to win whichever way
the rows happen to be laid out. Found on real data 2026-12-05: 3 of 12 corrected
values kept the original, because DuckDB breaks such a tie arbitrarily.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from common.duckdb_utils import create_duckdb_connection
from pipeline.bronze.jma_xml_flatten import flatten_xml_report
from pipeline.bronze.source_to_bronze_jma_forecast import BRONZE_COLUMNS
from pipeline.silver.bronze_to_silver_jma_forecast import (
    extract_daily_frame,
    extract_pop_frame,
    extract_temp_frame,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "jma_forecast_xml"
ORIGINAL = "20261204111640_0_VPFD51_130000.xml"
CORRECTION = "20261204111700_0_VPFD51_130000.xml"
KEY_PREFIX = "raw/jma/forecast_xml/office=130000/"
SOURCE_RELATION = "bronze_source"
SAME_RUN = datetime(2026, 12, 5, 0, 0, tzinfo=UTC)


def _rows(xml_text: str, file_name: str) -> list[dict]:
    return [
        {**row, "source_data": f"{KEY_PREFIX}{file_name}", "ingestion_time": SAME_RUN}
        for row in flatten_xml_report(xml_text, "130000")
    ]


def _corrected_text(pattern: str, replacement: str) -> str:
    text = (FIXTURES / ORIGINAL).read_text("utf-8")
    fixed, count = re.subn(pattern, replacement, text, count=1)
    assert count == 1, f"the fixture no longer matches {pattern!r}"
    return fixed


def _frame(rows: list[dict]) -> pl.DataFrame:
    schema: dict[str, pl.DataType] = dict.fromkeys(
        (*BRONZE_COLUMNS, "source_data"), pl.Utf8()
    )
    schema["ingestion_time"] = pl.Datetime("us", "UTC")
    return pl.DataFrame(rows, schema=schema)


def _extract(extract: Callable[..., pl.DataFrame], rows: list[dict]) -> pl.DataFrame:
    conn = create_duckdb_connection(configure_s3=False)
    conn.register(SOURCE_RELATION, _frame(rows))
    return extract(conn, source_relation=SOURCE_RELATION)


@pytest.mark.parametrize("original_first", [True, False])
@pytest.mark.parametrize(
    ("what", "pattern", "replacement", "extract", "column", "expected", "narrow"),
    [
        (
            "minimum temperature",
            r'(type="朝の最低気温"[^>]*>)7(<)',
            r"\g<1>8\g<2>",
            extract_temp_frame,
            "temp_min_c",
            8.0,
            lambda f: f.filter(pl.col("forecast_date") == date(2026, 12, 5)),
        ),
        (
            "weather code",
            r'(type="天気予報用テロップ番号">)100(<)',
            r"\g<1>101\g<2>",
            extract_daily_frame,
            "weather_code",
            "101",
            lambda f: f.filter(pl.col("forecast_date") == date(2026, 12, 4)),
        ),
        (
            "precipitation probability",
            r'(type="６時間降水確率"[^>]*>)10(<)',
            r"\g<1>20\g<2>",
            extract_pop_frame,
            "pop_pct",
            20,
            lambda f: f.filter(pl.col("pop_pct") != 0),
        ),
    ],
)
def test_the_correction_wins_a_tie_in_either_row_order(
    what, pattern, replacement, extract, column, expected, narrow, original_first
) -> None:
    original = _rows((FIXTURES / ORIGINAL).read_text("utf-8"), ORIGINAL)
    correction = _rows(_corrected_text(pattern, replacement), CORRECTION)
    rows = [*original, *correction] if original_first else [*correction, *original]

    frame = narrow(_extract(extract, rows)).filter(pl.col("area_name") == "tokyo")

    assert frame[column].to_list() == [expected], what


def test_the_later_load_still_beats_an_earlier_one() -> None:
    """The tie-break only applies to a tie: ingestion_time stays the first key."""
    older = [
        {**r, "ingestion_time": datetime(2026, 12, 4, tzinfo=UTC)}
        for r in _rows((FIXTURES / ORIGINAL).read_text("utf-8"), ORIGINAL)
    ]
    newer = [
        {**r, "ingestion_time": datetime(2026, 12, 5, tzinfo=UTC)}
        # a *later* load of the *earlier* file name: load time decides, not the name
        for r in _rows(
            _corrected_text(r'(type="朝の最低気温"[^>]*>)7(<)', r"\g<1>9\g<2>"),
            "20261204000000_0_VPFD51_130000.xml",
        )
    ]

    frame = _extract(extract_temp_frame, [*older, *newer]).filter(
        (pl.col("area_name") == "tokyo")
        & (pl.col("forecast_date") == date(2026, 12, 5))
    )

    assert frame["temp_min_c"].to_list() == [9.0]


@pytest.mark.parametrize("json_ingested_at", ["20261204T121000", "20261204T101000"])
@pytest.mark.parametrize("xml_first", [True, False])
def test_the_xml_beats_the_json_on_a_tie_whatever_the_json_fetch_time(
    json_ingested_at: str, xml_first: bool
) -> None:
    """JMA's XML is generated at publication and the JSON API lags it: on real
    data one JSON snapshot, fetched 71 s after a correction, still held the old
    value, and none was ever ahead of the XML. So the XML wins a tie even when
    the JSON was fetched later."""
    xml_rows = _rows((FIXTURES / ORIGINAL).read_text("utf-8"), ORIGINAL)  # min 7
    json_key = (
        f"raw/jma/forecast/office=130000/ingested_at={json_ingested_at}/forecast.json"
    )
    json_rows = [
        {**row, "source_data": json_key}
        for row in _rows(
            _corrected_text(r'(type="朝の最低気温"[^>]*>)7(<)', r"\g<1>9\g<2>"),
            ORIGINAL,
        )
    ]
    rows = [*xml_rows, *json_rows] if xml_first else [*json_rows, *xml_rows]

    frame = _extract(extract_temp_frame, rows).filter(
        (pl.col("area_name") == "tokyo")
        & (pl.col("forecast_date") == date(2026, 12, 5))
    )

    assert frame["temp_min_c"].to_list() == [7.0]


@pytest.mark.parametrize("later_first", [True, False])
def test_two_json_snapshots_on_a_tie_are_ordered_by_their_fetch_time(
    later_first: bool,
) -> None:
    """Within one source the time in the key is the order of the states."""
    base = (FIXTURES / ORIGINAL).read_text("utf-8")

    def snapshot(ingested_at: str, minimum: str) -> list[dict]:
        key = f"raw/jma/forecast/office=130000/ingested_at={ingested_at}/forecast.json"
        text = _corrected_text(
            r'(type="朝の最低気温"[^>]*>)7(<)', rf"\g<1>{minimum}\g<2>"
        )
        return [{**row, "source_data": key} for row in _rows(text, ORIGINAL)]

    earlier, later = snapshot("20261204T101000", "5"), snapshot("20261204T121000", "6")
    rows = [*later, *earlier] if later_first else [*earlier, *later]
    assert base  # the fixture is read once so a missing file fails loudly

    frame = _extract(extract_temp_frame, rows).filter(
        (pl.col("area_name") == "tokyo")
        & (pl.col("forecast_date") == date(2026, 12, 5))
    )

    assert frame["temp_min_c"].to_list() == [6.0]
