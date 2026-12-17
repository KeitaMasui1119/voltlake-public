"""Shared pieces of the area supply-demand (eria_jukyu) layers.

Includes the guard on the schema CSVs: there is one per company because the
provisioning walks files, but they are one schema, and a copy that drifts would
make one company's table differ from the others.
"""

from __future__ import annotations

import csv
from datetime import date

import pytest

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from pipeline.area_supply_demand_common import (
    AREAS,
    VALUE_COLUMN_NAMES,
    VALUE_COLUMNS,
    decode_csv,
    fiscal_year_of_month,
    iter_months,
    month_of,
    normalize_header,
    previous_month,
    validate_month,
)

SCHEMA_DIR = ICEBERG_SCHEMA_ROOT


def test_months_run_oldest_first_across_a_year_end() -> None:
    assert list(iter_months("202411", "202502")) == [
        "202411",
        "202412",
        "202501",
        "202502",
    ]


def test_an_empty_month_range_is_empty() -> None:
    assert list(iter_months("202503", "202502")) == []


def test_previous_month_crosses_the_year() -> None:
    assert previous_month("202601") == "202512"
    assert previous_month("202611") == "202610"


def test_month_of_a_date() -> None:
    assert month_of(date(2026, 11, 28)) == "202611"


@pytest.mark.parametrize("bad", ["2026-11", "20261", "202613", "202600", "abcdef"])
def test_validate_month_rejects_what_is_not_yyyymm(bad: str) -> None:
    with pytest.raises(ValueError, match="YYYYMM"):
        validate_month(bad)


@pytest.mark.parametrize(
    ("ym", "fiscal_year"),
    [("202403", 2023), ("202404", 2024), ("202503", 2024), ("202611", 2026)],
)
def test_fiscal_year_starts_in_april(ym: str, fiscal_year: int) -> None:
    assert fiscal_year_of_month(ym) == fiscal_year


def test_full_width_parentheses_are_normalized() -> None:
    assert normalize_header("火力（LNG）") == "火力(LNG)"
    assert normalize_header(" 火力(石炭) ") == "火力(石炭)"


def test_decode_reads_utf8_with_a_bom_and_cp932() -> None:
    text = "DATE,TIME,エリア需要"

    assert decode_csv(("﻿" + text).encode("utf-8")) == text
    assert decode_csv(text.encode("cp932")) == text


def test_chubu_urls_use_the_fiscal_year_zip() -> None:
    chubu = AREAS["chubu"]

    assert chubu.url("202611").endswith("/eria_jukyu_202611_04.csv")
    assert chubu.zip_url("202503") == (
        "https://powergrid.chuden.co.jp/denki_yoho_content_data/eria_jukyu_2024.zip"
    )
    assert AREAS["tokyo"].zip_url("202503") is None


def test_every_company_names_its_own_dataset() -> None:
    assert {c.dataset_name for c in AREAS.values()} == {
        "area_supply_demand_hokkaido",
        "area_supply_demand_tokyo",
        "area_supply_demand_chubu",
        "area_supply_demand_kansai",
    }
    assert AREAS["kansai"].file_name("202410") == "eria_jukyu_202410_06.csv"


def _schema_rows(layer: str, area: str) -> list[dict[str, str]]:
    path = SCHEMA_DIR / layer / "area_supply_demand" / f"{AREAS[area].dataset_name}.csv"
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_the_schema_csvs_of_all_companies_are_identical(layer: str) -> None:
    reference = _schema_rows(layer, "tokyo")

    for area in AREAS:
        assert _schema_rows(layer, area) == reference, f"{layer}/{area} drifted"


def test_bronze_schema_holds_every_column_of_the_map() -> None:
    rows = _schema_rows("bronze", "tokyo")

    assert [row["name"] for row in rows] == [
        "target_date",
        "target_time",
        *VALUE_COLUMN_NAMES,
    ]
    sources = {row["name"]: row["source_name"] for row in rows}
    assert all(sources[name] == source for source, name in VALUE_COLUMNS.items())


def test_silver_schema_keys_on_date_and_slot() -> None:
    rows = _schema_rows("silver", "tokyo")

    identifiers = [row["name"] for row in rows if row["is_identifier"] == "TRUE"]
    assert identifiers == ["target_date", "slot_of_day"]
    assert [row["name"] for row in rows][3:] == list(VALUE_COLUMN_NAMES)
    assert {row["type"] for row in rows[3:]} == {"long"}
