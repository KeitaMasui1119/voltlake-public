"""Unit tests for the HJKS outage raw-to-bronze ingestion.

Bronze appends only the rows whose content hash it does not hold. The Iceberg
append itself is exercised by the end-to-end runs; here the decision of which
rows are new is tested on frames.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import polars as pl

from pipeline.bronze.source_to_bronze_hjks_outages import (
    DEFAULT_SCHEMA_PATH,
    TABLE_IDENTIFIER,
    run_source_to_bronze_hjks_outages,
    unseen_rows,
)


def _frame(*hashes: str) -> pl.DataFrame:
    return pl.DataFrame({"unit_name": [f"u-{h}" for h in hashes], "row_hash": hashes})


def test_every_row_is_new_when_bronze_is_empty() -> None:
    assert unseen_rows(_frame("a", "b"), set()).height == 2


def test_rows_bronze_already_holds_are_left_out() -> None:
    new = unseen_rows(_frame("a", "b", "c"), {"a", "c"})

    assert new["row_hash"].to_list() == ["b"]


def test_nothing_is_new_when_the_snapshot_is_a_subset_of_bronze() -> None:
    assert unseen_rows(_frame("a"), {"a", "b"}).is_empty()


def test_the_table_and_schema_follow_the_dataset_name() -> None:
    assert TABLE_IDENTIFIER == "bronze.hjks_outages"
    assert DEFAULT_SCHEMA_PATH.endswith("bronze/hjks_outages/hjks_outages.csv")


def test_a_run_with_no_pending_snapshot_touches_nothing() -> None:
    client = MagicMock()
    with (
        patch(
            "pipeline.bronze.source_to_bronze_hjks_outages.list_unprocessed_raw_objects",
            return_value=[],
        ),
        patch(
            "pipeline.bronze.source_to_bronze_hjks_outages.get_catalog"
        ) as get_catalog,
    ):
        appended = run_source_to_bronze_hjks_outages(client, "bucket", "catalog")

    assert appended == 0
    get_catalog.assert_not_called()
