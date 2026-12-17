"""rows_changed_since_latest(): which rows of a new file bronze does not hold yet."""

from __future__ import annotations

from datetime import UTC, datetime

import polars as pl

from common.revision_diff import rows_changed_since_latest

KEYS = ("day", "slot")
VALUES = ("a", "b")


def _new(*rows: tuple[str, str, str | None, str | None]) -> pl.DataFrame:
    return pl.DataFrame(
        list(rows), schema=dict.fromkeys((*KEYS, *VALUES), pl.Utf8), orient="row"
    )


def _existing(*rows: tuple[str, str, str | None, str | None, int]) -> pl.DataFrame:
    schema = {**dict.fromkeys((*KEYS, *VALUES), pl.Utf8), "hour": pl.Int64}
    frame = pl.DataFrame(list(rows), schema=schema, orient="row")
    return frame.with_columns(
        pl.col("hour")
        .map_elements(
            lambda h: datetime(2026, 12, 1, h, tzinfo=UTC),
            return_dtype=pl.Datetime("us", "UTC"),
        )
        .alias("ingestion_time")
    ).drop("hour")


def _diff(new: pl.DataFrame, existing: pl.DataFrame) -> pl.DataFrame:
    return rows_changed_since_latest(
        new, existing, key_columns=KEYS, value_columns=VALUES
    )


def test_everything_is_new_when_bronze_holds_nothing() -> None:
    new = _new(("d1", "s1", "1", "2"))

    assert _diff(new, _existing()).equals(new)


def test_unchanged_rows_are_dropped_and_changed_or_new_ones_kept() -> None:
    existing = _existing(("d1", "s1", "1", "2", 0), ("d1", "s2", "3", "4", 0))
    new = _new(
        ("d1", "s1", "1", "2"),  # unchanged
        ("d1", "s2", "3", "9"),  # corrected
        ("d1", "s3", "5", "6"),  # new
    )

    kept = _diff(new, existing)

    assert kept["slot"].to_list() == ["s2", "s3"]
    assert kept.columns == new.columns


def test_the_comparison_is_against_the_latest_revision() -> None:
    existing = _existing(("d1", "s1", "1", "2", 0), ("d1", "s1", "7", "2", 1))

    assert _diff(_new(("d1", "s1", "1", "2")), existing).height == 1
    assert _diff(_new(("d1", "s1", "7", "2")), existing).is_empty()


def test_nulls_compare_equal_and_a_value_turning_null_is_a_change() -> None:
    existing = _existing(("d1", "s1", None, "2", 0))

    assert _diff(_new(("d1", "s1", None, "2")), existing).is_empty()
    assert _diff(_new(("d1", "s1", None, None)), existing).height == 1
