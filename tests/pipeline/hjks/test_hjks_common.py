"""Unit tests for the HJKS outage CSV reader shared by raw, bronze and silver.

The file is read from synthetic text, not the real download: what is worth
pinning is the header check, the handling of the trailing empty field and of
cells with line breaks, and the content hash that stands in for a row id.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from pipeline.hjks.hjks_common import (
    AREA_NAMES,
    COLUMN_NAMES,
    SOURCE_COLUMNS,
    parse_outages_csv,
    row_hash,
)

HEADER = ",".join(SOURCE_COLUMNS)


def _row(**overrides: str) -> str:
    values = {
        "area": "東京",
        "operator_name": "テスト発電株式会社",
        "plant_code": "99999",
        "plant_name": "テスト発電所",
        "plant_type": "水力",
        "unit_name": "1号機",
        "authorized_output": "300000",
        "outage_category": "計画停止",
        "outage_kind": "停止・設備故障",
        "reduced_output": "",
        "outage_start": "2026/12/12 14:50",
        "recovery_outlook": "あり",
        "recovery_date": "2026/12/20",
        "cause": "点検",
        "source_updated_at": "2026/12/12 15:31",
    }
    values.update(overrides)
    cells = [values[name] for name in COLUMN_NAMES]
    # The real file ends every data row with one more, empty field.
    return ",".join(f'"{cell}"' for cell in cells) + ","


def _text(*rows: str) -> str:
    return "\n".join([HEADER, *rows]) + "\n"


def test_the_column_lists_line_up() -> None:
    assert len(SOURCE_COLUMNS) == len(COLUMN_NAMES) == 15
    assert len(set(COLUMN_NAMES)) == len(COLUMN_NAMES)


def test_parse_reads_every_column_as_a_string_and_adds_the_hash() -> None:
    frame = parse_outages_csv(_text(_row()))

    assert frame.columns == [*COLUMN_NAMES, "row_hash"]
    assert frame.height == 1
    record = frame.row(0, named=True)
    assert record["area"] == "東京"
    assert record["authorized_output"] == "300000"
    assert record["reduced_output"] == ""
    assert record["source_updated_at"] == "2026/12/12 15:31"
    assert len(record["row_hash"]) == 64


def test_parse_keeps_line_breaks_inside_a_quoted_cause() -> None:
    frame = parse_outages_csv(_text(_row(cause="一行目\n二行目")))

    assert frame["cause"].to_list() == ["一行目\n二行目"]


def test_parse_collapses_rows_with_identical_content() -> None:
    frame = parse_outages_csv(_text(_row(), _row(), _row(unit_name="2号機")))

    assert frame["unit_name"].to_list() == ["1号機", "2号機"]


def test_a_revision_is_a_row_with_a_different_hash() -> None:
    frame = parse_outages_csv(_text(_row(), _row(source_updated_at="2026/12/13 09:00")))

    assert frame["row_hash"].n_unique() == 2


def test_the_hash_does_not_trim_whitespace() -> None:
    assert row_hash(["a ", "b"]) != row_hash(["a", "b"])


def test_the_hash_depends_on_field_boundaries() -> None:
    assert row_hash(["ab", "c"]) != row_hash(["a", "bc"])


@pytest.mark.parametrize(
    "header",
    [
        pytest.param(",".join(SOURCE_COLUMNS[:-1]), id="a-column-is-missing"),
        pytest.param(",".join([*SOURCE_COLUMNS, "新しい列"]), id="a-column-is-added"),
        pytest.param(
            ",".join([SOURCE_COLUMNS[1], SOURCE_COLUMNS[0], *SOURCE_COLUMNS[2:]]),
            id="two-columns-swap",
        ),
    ],
)
def test_parse_rejects_an_unexpected_header(header: str) -> None:
    with pytest.raises(ValueError, match="Unexpected HJKS outage CSV header"):
        parse_outages_csv(f"{header}\n{_row()}\n")


def test_parse_rejects_a_record_with_the_wrong_field_count() -> None:
    with pytest.raises(ValueError, match="record 2 has"):
        parse_outages_csv(_text("a,b,c"))


def test_parse_rejects_an_empty_file() -> None:
    with pytest.raises(ValueError, match="empty"):
        parse_outages_csv("")


def test_parse_of_a_header_only_file_is_an_empty_frame() -> None:
    assert parse_outages_csv(_text()).is_empty()


def test_area_names_are_unique_lowercase_english() -> None:
    values = list(AREA_NAMES.values())

    assert len(set(values)) == len(values) == 10
    assert all(value.isascii() and value.islower() for value in values)


def _schema_names(layer: str) -> list[str]:
    path: Path = ICEBERG_SCHEMA_ROOT / layer / "hjks_outages" / "hjks_outages.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        return [row["name"] for row in csv.DictReader(handle)]


def test_the_bronze_schema_matches_what_the_reader_produces() -> None:
    assert _schema_names("bronze") == [*COLUMN_NAMES, "row_hash"]


def test_the_unit_layout_reads_its_own_header() -> None:
    from pipeline.hjks.hjks_common import (
        UNIT_COLUMN_NAMES,
        UNIT_SOURCE_COLUMNS,
        parse_units_csv,
    )

    values = [f"v{i}" for i in range(len(UNIT_SOURCE_COLUMNS))]
    text = ",".join(UNIT_SOURCE_COLUMNS) + "\n" + ",".join(values) + ",\n"

    frame = parse_units_csv(text)

    assert frame.columns == [*UNIT_COLUMN_NAMES, "row_hash"]
    assert frame.height == 1
    assert len(UNIT_SOURCE_COLUMNS) == len(UNIT_COLUMN_NAMES) == 12


def test_the_unit_reader_rejects_the_outage_header() -> None:
    from pipeline.hjks.hjks_common import parse_units_csv

    with pytest.raises(ValueError, match="unit CSV header"):
        parse_units_csv(",".join(SOURCE_COLUMNS) + "\n")
