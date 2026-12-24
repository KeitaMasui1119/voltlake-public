"""Unit tests for the HJKS outage bronze-to-silver transform.

``build_silver_frame`` is a pure function over a bronze-shaped frame, so these
tests build that frame by hand. What matters is the version numbering (the
reason silver keeps history), the JST-to-UTC conversion, and that an unknown
publisher value fails the run instead of passing through.
"""

from __future__ import annotations

import csv
from datetime import UTC, date, datetime

import polars as pl
import pytest

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from pipeline.hjks.bronze_to_silver_hjks_outages import (
    SILVER_KEY_COLUMNS,
    build_silver_frame,
)
from pipeline.hjks.hjks_common import COLUMN_NAMES

AUDIT_COLUMNS = {
    "source_data",
    "status",
    "ingestion_time",
    "ingestion_date",
    "execution_id",
}


RAW_PREFIX = "raw/hjks/outages/ingested_at=20261212T080254"


def _bronze_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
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
        "row_hash": "hash-a",
        "source_data": f"{RAW_PREFIX}/hjks_outages_20261212.csv.gz",
        "ingestion_time": datetime(2026, 12, 12, 8, 0, tzinfo=UTC),
    }
    row.update(overrides)
    return row


def _bronze(*rows: dict[str, object]) -> pl.DataFrame:
    return pl.from_dicts(list(rows))


def _silver(bronze: pl.DataFrame, *, listed: set[str] | None = None) -> pl.DataFrame:
    """Silver from ``bronze``, with every row still in the newest CSV by default."""
    hashes = set(bronze["row_hash"]) if listed is None else listed
    return build_silver_frame(bronze, latest_snapshot_hashes=hashes)


def test_silver_types_and_converts_the_published_values() -> None:
    frame = _silver(_bronze(_bronze_row()))

    record = frame.row(0, named=True)
    assert record["area_name"] == "tokyo"
    assert record["authorized_output_kw"] == 300000
    assert record["reduced_output_kw"] is None
    assert record["has_recovery_outlook"] is True
    assert record["recovery_date"] == date(2026, 12, 20)
    # Published in JST (UTC+9).
    assert record["outage_start"] == datetime(2026, 12, 12, 5, 50, tzinfo=UTC)
    assert record["source_updated_at"] == datetime(2026, 12, 12, 6, 31, tzinfo=UTC)


def test_blank_cells_become_null_and_text_is_trimmed() -> None:
    frame = _silver(
        _bronze(
            _bronze_row(
                plant_type="",
                outage_kind="  ",
                cause=" 点検\n継続 ",
                recovery_date="",
                recovery_outlook="なし",
                reduced_output="15000",
            )
        )
    )

    record = frame.row(0, named=True)
    assert record["plant_type"] is None
    assert record["outage_kind"] is None
    assert record["cause"] == "点検\n継続"
    assert record["recovery_date"] is None
    assert record["has_recovery_outlook"] is False
    assert record["reduced_output_kw"] == 15000


def test_the_same_outage_gets_versions_in_update_order() -> None:
    frame = _silver(
        _bronze(
            _bronze_row(
                row_hash="late", source_updated_at="2026/12/14 09:00", cause="延長"
            ),
            _bronze_row(row_hash="first", source_updated_at="2026/12/12 15:31"),
            _bronze_row(
                row_hash="other-unit",
                unit_name="2号機",
                source_updated_at="2026/12/13 10:00",
            ),
        )
    )

    by_hash = {row["row_hash"]: row for row in frame.to_dicts()}
    assert (by_hash["first"]["version_no"], by_hash["first"]["is_latest_version"]) == (
        1,
        False,
    )
    assert (by_hash["late"]["version_no"], by_hash["late"]["is_latest_version"]) == (
        2,
        True,
    )
    assert (
        by_hash["other-unit"]["version_no"],
        by_hash["other-unit"]["is_latest_version"],
    ) == (1, True)


def test_a_different_start_time_is_a_different_outage() -> None:
    frame = _silver(
        _bronze(
            _bronze_row(row_hash="a"),
            _bronze_row(row_hash="b", outage_start="2026/12/15 08:00"),
        )
    )

    assert frame["version_no"].to_list() == [1, 1]
    assert frame["is_latest_version"].to_list() == [True, True]


def test_two_plants_sharing_a_plant_code_are_different_outages() -> None:
    """Code 45002 is both 奥矢作第一 and 奥矢作第二; each has a 1号機."""
    frame = _silver(
        _bronze(
            _bronze_row(row_hash="first-plant", plant_name="奥矢作第一発電所"),
            _bronze_row(row_hash="second-plant", plant_name="奥矢作第二発電所"),
        )
    )

    assert frame["version_no"].to_list() == [1, 1]
    assert frame["is_latest_version"].to_list() == [True, True]


def test_ties_on_the_update_time_are_broken_by_first_seen_then_hash() -> None:
    earlier = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)
    later = datetime(2026, 12, 13, 8, 0, tzinfo=UTC)
    frame = _silver(
        _bronze(
            _bronze_row(row_hash="z", ingestion_time=earlier),
            _bronze_row(row_hash="a", ingestion_time=later),
            _bronze_row(row_hash="b", ingestion_time=later),
        )
    )

    ordered = frame.sort("version_no")
    assert ordered["row_hash"].to_list() == ["z", "a", "b"]
    assert ordered["is_latest_version"].to_list() == [False, False, True]


def test_a_year_9999_start_is_kept_as_published() -> None:
    frame = _silver(
        _bronze(
            _bronze_row(outage_start="9999/12/27 00:00", recovery_date="9999/12/27")
        )
    )

    record = frame.row(0, named=True)
    assert record["outage_start"].year == 9999
    assert record["recovery_date"] == date(9999, 12, 27)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        pytest.param({"area": "火星"}, "area", id="unknown-area"),
        pytest.param(
            {"recovery_outlook": "未定"}, "recovery_outlook", id="unknown-outlook"
        ),
        pytest.param({"plant_code": ""}, "no plant_code", id="missing-plant-code"),
        pytest.param({"unit_name": " "}, "no unit_name", id="blank-unit-name"),
        pytest.param({"outage_start": ""}, "no outage_start", id="missing-start"),
        pytest.param({"authorized_output": "30万"}, None, id="non-numeric-output"),
        pytest.param({"outage_start": "2026-12-12"}, None, id="unexpected-time-format"),
    ],
)
def test_a_value_it_cannot_read_fails_the_run(
    overrides: dict[str, object], message: str | None
) -> None:
    with pytest.raises((ValueError, pl.exceptions.PolarsError), match=message):
        _silver(_bronze(_bronze_row(**overrides)))


def test_no_row_is_dropped_and_the_key_is_unique() -> None:
    rows = [
        _bronze_row(row_hash=f"h{i}", source_updated_at=f"2026/12/1{i} 10:00")
        for i in range(1, 6)
    ]

    frame = _silver(_bronze(*rows))

    assert frame.height == 5
    assert frame.select(SILVER_KEY_COLUMNS).n_unique() == 5


def test_the_silver_schema_lists_exactly_the_columns_the_transform_builds() -> None:
    path = ICEBERG_SCHEMA_ROOT / "silver" / "hjks_outages" / "hjks_outages.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        schema = list(csv.DictReader(handle))
    names = [row["name"] for row in schema]
    frame = _silver(_bronze(_bronze_row()))

    # source_data is an audit field: the schema CSV must not declare it, and
    # the transform must still carry it from bronze.
    assert set(names) == set(frame.columns) - {"source_data"}
    assert frame["source_data"].null_count() == 0
    assert not AUDIT_COLUMNS & set(names)
    identifiers = {row["name"] for row in schema if row["is_identifier"] == "TRUE"}
    assert set(SILVER_KEY_COLUMNS) <= identifiers
    assert set(COLUMN_NAMES) - set(names)  # bronze names are renamed, not carried over


def test_a_row_the_newest_csv_dropped_is_flagged_but_keeps_its_version() -> None:
    """The publisher moved the start time: the old row left the CSV, not bronze."""
    bronze = _bronze(
        _bronze_row(row_hash="old-start", outage_start="2026/12/15 13:00"),
        _bronze_row(row_hash="new-start", outage_start="2026/12/15 12:22"),
    )

    frame = _silver(bronze, listed={"new-start"})

    rows = {row["row_hash"]: row for row in frame.to_dicts()}
    assert rows["old-start"]["is_in_latest_snapshot"] is False
    assert rows["new-start"]["is_in_latest_snapshot"] is True
    # Two start times are still two outages, each with its own latest version.
    assert [row["version_no"] for row in rows.values()] == [1, 1]
    assert all(row["is_latest_version"] for row in rows.values())


def test_an_older_version_can_still_be_in_the_newest_csv() -> None:
    """Two works starting together are both published; only one is the latest."""
    bronze = _bronze(
        _bronze_row(row_hash="a", cause="作業A"),
        _bronze_row(row_hash="b", cause="作業B", source_updated_at="2026/12/13 09:00"),
    )

    frame = _silver(bronze).sort("version_no")

    assert frame["is_latest_version"].to_list() == [False, True]
    assert frame["is_in_latest_snapshot"].to_list() == [True, True]


def test_a_newest_csv_row_missing_from_bronze_fails_the_run() -> None:
    with pytest.raises(ValueError, match="1 row"):
        _silver(_bronze(_bronze_row(row_hash="a")), listed={"a", "not-in-bronze"})
