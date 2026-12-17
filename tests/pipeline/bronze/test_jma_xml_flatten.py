"""Unit tests for flattening JMA disaster-prevention XML into bronze rows.

The fixtures are real files from the long feed (Tokyo, issued 2026-12-04):
a VPFD51 (府県天気予報, short term) and a VPFW50 (府県週間天気予報, weekly).
Silver reads the rows by (block_index, element_name, area_code, time_define),
so these tests pin the element names and the codes it joins on, and that
the rows have the same shape the JSON flattener produces.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.bronze.jma_xml_flatten import flatten_xml_report
from pipeline.bronze.source_to_bronze_jma_forecast import BRONZE_COLUMNS

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "jma_forecast_xml"
TOKYO = "130000"
TOKYO_AREA = "130010"
TOKYO_STATION = "44132"
Row = dict[str, str | None]


@pytest.fixture(scope="module")
def short_rows() -> list[Row]:
    text = (FIXTURES / "20261204111640_0_VPFD51_130000.xml").read_text("utf-8")
    return flatten_xml_report(text, TOKYO)


@pytest.fixture(scope="module")
def weekly_rows() -> list[Row]:
    text = (FIXTURES / "20261204073828_0_VPFW50_130000.xml").read_text("utf-8")
    return flatten_xml_report(text, TOKYO)


def _values(
    rows: list[Row], element: str, area_code: str
) -> list[tuple[str | None, str | None]]:
    """(time_define, value) in time order for one element of one area."""
    picked = [
        r for r in rows if r["element_name"] == element and r["area_code"] == area_code
    ]
    picked.sort(key=lambda r: int(r["time_index"] or 0))
    return [(r["time_define"], r["value"]) for r in picked]


def test_rows_have_exactly_the_bronze_columns(short_rows, weekly_rows) -> None:
    for row in (*short_rows, *weekly_rows):
        assert tuple(row) == BRONZE_COLUMNS
        assert all(v is None or isinstance(v, str) for v in row.values())


def test_short_term_report_is_block_zero_with_its_own_report_time(short_rows) -> None:
    assert {r["block_index"] for r in short_rows} == {"0"}
    assert {r["report_datetime"] for r in short_rows} == {"2026-12-04T20:00:00+09:00"}
    assert {r["office_code"] for r in short_rows} == {TOKYO}
    assert {r["publishing_office"] for r in short_rows} == {"気象庁"}


def test_short_term_element_names_are_the_ones_silver_reads(short_rows) -> None:
    names = {r["element_name"] for r in short_rows}
    assert names == {"weatherCodes", "weathers", "winds", "waves", "pops", "temps"}


def test_weather_codes_follow_the_time_defines_of_the_area(short_rows) -> None:
    assert _values(short_rows, "weatherCodes", TOKYO_AREA) == [
        ("2026-12-04T17:00:00+09:00", "100"),
        ("2026-12-05T00:00:00+09:00", "100"),
        ("2026-12-06T00:00:00+09:00", "202"),
    ]


def test_weather_text_is_the_published_sentence_with_its_spacing(short_rows) -> None:
    weathers = dict(_values(short_rows, "weathers", TOKYO_AREA))
    assert weathers["2026-12-04T17:00:00+09:00"] == "晴れ"
    assert weathers["2026-12-06T00:00:00+09:00"] == "くもり　一時　雨"


def test_wind_and_wave_sentences_are_kept(short_rows) -> None:
    winds = _values(short_rows, "winds", TOKYO_AREA)
    assert winds[0][1] is not None and winds[0][1].startswith("南の風")
    assert any(r["element_name"] == "waves" for r in short_rows)


def test_precipitation_probability_is_six_hourly_by_area(short_rows) -> None:
    assert _values(short_rows, "pops", TOKYO_AREA) == [
        ("2026-12-04T18:00:00+09:00", "0"),
        ("2026-12-05T00:00:00+09:00", "0"),
        ("2026-12-05T06:00:00+09:00", "0"),
        ("2026-12-05T12:00:00+09:00", "0"),
        ("2026-12-05T18:00:00+09:00", "10"),
    ]


def test_short_term_temperatures_sit_at_the_hours_silver_selects_on(short_rows) -> None:
    """Silver takes the minimum at 00:00 and the maximum at 09:00."""
    assert _values(short_rows, "temps", TOKYO_STATION) == [
        ("2026-12-05T00:00:00+09:00", "7"),
        ("2026-12-05T09:00:00+09:00", "17"),
    ]


def test_three_hourly_and_station_only_blocks_are_not_loaded(short_rows) -> None:
    """Silver has no column for them; they stay in raw for later."""
    assert not any("３時間" in (r["element_name"] or "") for r in short_rows)
    assert {r["area_code"] for r in short_rows if r["element_name"] == "temps"} == {
        "44132",
        "44172",
        "44263",
        "44301",
    }


def test_weekly_report_is_block_one(weekly_rows) -> None:
    assert {r["block_index"] for r in weekly_rows} == {"1"}
    assert {r["report_datetime"] for r in weekly_rows} == {"2026-12-04T17:00:00+09:00"}


def test_weekly_element_names_are_the_ones_silver_reads(weekly_rows) -> None:
    assert {r["element_name"] for r in weekly_rows} == {
        "weatherCodes",
        "pops",
        "reliabilities",
        "tempsMin",
        "tempsMax",
        "tempsMinLower",
        "tempsMinUpper",
        "tempsMaxLower",
        "tempsMaxUpper",
    }


def test_weekly_missing_values_are_empty_strings_like_the_json(weekly_rows) -> None:
    """The first day carries no probability or minimum ('値なし')."""
    pops = _values(weekly_rows, "pops", TOKYO_AREA)
    assert len(pops) == 7
    assert pops[0] == ("2026-12-05T00:00:00+09:00", "")
    assert pops[1][1] == "50"


def test_weekly_temperature_range_ends_are_separate_elements(weekly_rows) -> None:
    assert _values(weekly_rows, "tempsMin", TOKYO_STATION)[1][1] == "9"
    assert _values(weekly_rows, "tempsMinUpper", TOKYO_STATION)[1][1] == "10"
    assert _values(weekly_rows, "tempsMinLower", TOKYO_STATION)[1][1] == "8"


def test_weekly_normals_are_not_loaded(weekly_rows) -> None:
    assert not any("平年" in (r["element_name"] or "") for r in weekly_rows)


def test_a_body_that_is_not_a_jma_report_is_rejected() -> None:
    with pytest.raises(ValueError, match="Report"):
        flatten_xml_report("<html><body>maintenance</body></html>", TOKYO)


def test_a_data_code_silver_does_not_use_is_rejected() -> None:
    """Only VPFD51 / VPFW50 are flattened; anything else must not be guessed at."""
    xml = (
        '<Report xmlns="http://xml.kishou.go.jp/jmaxml1/">'
        "<Control><Title>府県天気概況</Title></Control><Head><Title>x</Title>"
        "<ReportDateTime>2026-12-04T20:00:00+09:00</ReportDateTime>"
        "<InfoKind>府県天気概況</InfoKind></Head><Body/></Report>"
    )
    with pytest.raises(ValueError, match="InfoKind"):
        flatten_xml_report(xml, TOKYO)
