"""The power_usage company table.

Hokuriku's row must reproduce the constants its modules had before the table
existed, character for character: raw keys, the ingestion-log dataset name and
the table names are what the data already stored is found by.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from pipeline.power_usage.power_usage_common import AREAS, TABLE_NAMES

HOKURIKU = AREAS["hokuriku"]
DAY = date(2026, 8, 7)


def test_hokuriku_keeps_its_names() -> None:
    assert HOKURIKU.dataset_name == "power_usage_hokuriku"
    assert HOKURIKU.object_prefix == "raw/power_usage/hokuriku"
    assert HOKURIKU.file_name(DAY) == "juyo_05_20260807.csv"
    assert HOKURIKU.url(DAY) == (
        "https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_20260807.csv"
    )
    assert HOKURIKU.earliest_date == date(2020, 12, 31)
    assert HOKURIKU.monthly_zip(DAY) is None


def test_only_hokuriku_has_a_rejected_load() -> None:
    assert HOKURIKU.rejected_loads == ("20260815T",)
    assert all(
        not config.rejected_loads for config in AREAS.values() if config != HOKURIKU
    )


def test_hokuriku_keeps_its_table_names_and_schema_paths() -> None:
    assert HOKURIKU.table_identifier("bronze", "hourly") == (
        "bronze.power_usage_hokuriku_hourly"
    )
    assert HOKURIKU.table_identifier("silver", "daily_summary") == (
        "silver.power_usage_hokuriku_daily_summary"
    )
    assert HOKURIKU.schema_path("silver", "interval5") == str(
        ICEBERG_SCHEMA_ROOT
        / "silver"
        / "power_usage_hokuriku"
        / "power_usage_hokuriku_interval5.csv"
    )


def test_chubu_bundles_older_days_one_zip_per_month() -> None:
    chubu = AREAS["chubu"]

    assert chubu.url(date(2024, 10, 1)).endswith("/juyo_04_20241001.csv")
    assert chubu.monthly_zip(date(2019, 4, 1)) == (
        "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
        "download_csv/201904_power_usage.zip",
        "201904_power_usage/20190401_power_usage.csv",
    )


def test_chubu_uses_the_zip_only_before_its_daily_files_start() -> None:
    chubu = AREAS["chubu"]

    assert chubu.monthly_zip(date(2024, 9, 22)) is not None
    assert chubu.monthly_zip(date(2024, 9, 23)) is None
    assert chubu.monthly_zip(date(2026, 11, 27)) is None


def test_hokkaido_bundles_older_days_one_zip_per_quarter() -> None:
    hokkaido = AREAS["hokkaido"]

    assert hokkaido.url(DAY) == (
        "https://denkiyoho.hepco.co.jp/area/data/juyo_01_20260807.csv"
    )
    assert hokkaido.file_name(DAY) == "juyo_01_20260807.csv"
    assert hokkaido.earliest_date == date(2021, 4, 1)
    assert hokkaido.monthly_zip(date(2025, 4, 1)) == (
        "https://denkiyoho.hepco.co.jp/area/data/zip/202504-06_hokkaido_denkiyohou.zip",
        "juyo_01_20250401.csv",
    )


@pytest.mark.parametrize(
    ("day", "period"),
    [
        (date(2026, 1, 31), "202601-03"),
        (date(2026, 3, 31), "202601-03"),
        (date(2026, 4, 1), "202604-06"),
        (date(2026, 9, 30), "202607-09"),
        (date(2026, 12, 17), "202610-12"),
    ],
)
def test_hokkaido_zip_period_is_the_calendar_quarter(day: date, period: str) -> None:
    zip_url, member = AREAS["hokkaido"].monthly_zip(day)  # type: ignore[misc]

    assert zip_url.endswith(f"/{period}_hokkaido_denkiyohou.zip")
    assert member == f"juyo_01_{day:%Y%m%d}.csv"


def test_hokkaido_has_no_daily_files_from_so_any_day_may_use_the_zip() -> None:
    assert AREAS["hokkaido"].monthly_zip(date(2026, 12, 17)) is not None


def test_tokyo_has_daily_files_and_monthly_zips_and_an_extra_interval5_column() -> None:
    tokyo = AREAS["tokyo"]

    assert tokyo.url(DAY) == (
        "https://www.tepco.co.jp/forecast/html/images/juyo_03_20260807.csv"
    )
    assert tokyo.file_name(DAY) == "juyo_03_20260807.csv"
    assert tokyo.earliest_date == date(2022, 4, 1)
    assert tokyo.monthly_zip(date(2022, 4, 1)) == (
        "https://www.tepco.co.jp/forecast/html/images/202204_power_usage.zip",
        "20220401_power_usage.csv",
    )
    # Its 5-minute table carries a derived third value (solar as a share of demand)
    assert tokyo.interval5_ignored_columns == 1
    assert AREAS["hokuriku"].interval5_ignored_columns == 0


def test_okinawa_is_a_daily_file_without_a_zip() -> None:
    okinawa = AREAS["okinawa"]

    assert okinawa.url(DAY) == "https://www.okiden.co.jp/denki2/juyo_10_20260807.csv"
    assert okinawa.file_name(DAY) == "juyo_10_20260807.csv"
    assert okinawa.monthly_zip(DAY) is None


@pytest.mark.parametrize(
    ("area", "number", "url", "earliest"),
    [
        (
            "chugoku",
            "07",
            "https://www.energia.co.jp/nw/jukyuu/sys/juyo_07_20260807.csv",
            date(2023, 4, 1),
        ),
        (
            "kansai",
            "06",
            "https://www.kansai-td.co.jp/yamasou/juyo_06_20260807.csv",
            date(2026, 11, 1),
        ),
    ],
)
def test_chugoku_and_kansai_are_daily_files_without_a_zip(
    area: str, number: str, url: str, earliest: date
) -> None:
    config = AREAS[area]

    assert config.url(DAY) == url
    assert config.file_name(DAY) == f"juyo_{number}_20260807.csv"
    assert config.earliest_date == earliest
    assert config.monthly_zip(DAY) is None


def test_every_company_has_its_own_dataset_and_prefix() -> None:
    assert {c.dataset_name for c in AREAS.values()} == {
        "power_usage_hokuriku",
        "power_usage_chubu",
        "power_usage_okinawa",
        "power_usage_chugoku",
        "power_usage_kansai",
        "power_usage_hokkaido",
        "power_usage_tokyo",
    }
    assert len({c.object_prefix for c in AREAS.values()}) == len(AREAS)


@pytest.mark.parametrize("layer", ["bronze", "silver"])
@pytest.mark.parametrize("table", TABLE_NAMES)
def test_every_company_has_the_same_schema_csv(layer: str, table: str) -> None:
    """One schema per table, copied per company because provisioning walks
    files; a copy that drifted would make one company's table differ."""
    expected = Path(HOKURIKU.schema_path(layer, table)).read_text(encoding="utf-8")

    for config in AREAS.values():
        actual = Path(config.schema_path(layer, table)).read_text(encoding="utf-8")
        assert actual == expected, f"{config.area} {layer}/{table} drifted"
