"""JMA forecast raw -> bronze on a moto S3 server (issue #145).

Two real Tokyo snapshots (tests/fixtures/jma_forecast) are put in the fake
bucket where the scraper would have saved them, each with its ingestion log
row (the `raw_snapshots` fixture in conftest.py), and the bronze run picks
them up from the log. The 05:00 snapshot's log
row is no longer is_latest by then, as on dev, so this also checks that a
superseded issuance is not skipped.
"""

from __future__ import annotations

import polars as pl
from pyiceberg.catalog import Catalog

from common.raw_ingestion_log import load_ingestion_log
from common.storage_client import ObjectStorageClient
from pipeline.bronze.source_to_bronze_jma_forecast import (
    DEFAULT_TABLE,
    run_source_to_bronze_jma_forecast,
)

ROWS_PER_SNAPSHOT = 277  # either Tokyo fixture (see the bronze unit tests)


def _bronze(catalog: Catalog) -> pl.DataFrame:
    arrow = catalog.load_table(DEFAULT_TABLE).scan().to_arrow()
    return pl.from_arrow(arrow)  # type: ignore[return-value]


def test_pending_snapshots_are_loaded_and_marked_processed(
    raw_snapshots: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    client = ObjectStorageClient()

    rows = run_source_to_bronze_jma_forecast(client, bucket_name)

    assert rows == ROWS_PER_SNAPSHOT * len(raw_snapshots)
    bronze = _bronze(jma_catalog)
    assert bronze.height == rows
    assert set(bronze["source_data"]) == set(raw_snapshots)
    assert set(bronze["status"]) == {"new"}
    assert bronze["execution_id"].n_unique() == 1
    # "" survives the Iceberg round trip rather than turning into null
    first_day_pops = bronze.filter(
        (pl.col("block_index") == "1")
        & (pl.col("element_name") == "pops")
        & (pl.col("time_index") == "0")
    )["value"]
    assert first_day_pops.to_list() == [""] * 6

    log = load_ingestion_log(client, bucket_name)
    assert set(log["bronze_status"]) == {"processed"}


def test_a_second_run_loads_nothing(
    raw_snapshots: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    client = ObjectStorageClient()
    run_source_to_bronze_jma_forecast(client, bucket_name)

    assert run_source_to_bronze_jma_forecast(client, bucket_name) == 0
    assert _bronze(jma_catalog).height == ROWS_PER_SNAPSHOT * len(raw_snapshots)


def test_already_loaded_snapshot_is_skipped_and_marked(
    raw_snapshots: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    # The append succeeded but the log was not updated (a failed mark)
    client = ObjectStorageClient()
    run_source_to_bronze_jma_forecast(client, bucket_name, object_key=raw_snapshots[0])
    assert set(load_ingestion_log(client, bucket_name)["bronze_status"]) == {
        "processed",
        "pending",
    }

    rows = run_source_to_bronze_jma_forecast(client, bucket_name)

    assert rows == ROWS_PER_SNAPSHOT
    assert _bronze(jma_catalog).height == ROWS_PER_SNAPSHOT * len(raw_snapshots)
    assert set(load_ingestion_log(client, bucket_name)["bronze_status"]) == {
        "processed"
    }


def test_allow_duplicate_source_reloads_one_object(
    raw_snapshots: list[str], jma_catalog: Catalog, bucket_name: str
) -> None:
    client = ObjectStorageClient()
    run_source_to_bronze_jma_forecast(client, bucket_name)

    rows = run_source_to_bronze_jma_forecast(
        client, bucket_name, object_key=raw_snapshots[1], skip_if_exists=False
    )

    assert rows == ROWS_PER_SNAPSHOT
    assert _bronze(jma_catalog).height == ROWS_PER_SNAPSHOT * (len(raw_snapshots) + 1)
