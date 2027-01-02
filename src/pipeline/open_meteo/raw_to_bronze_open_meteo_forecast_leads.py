"""Open-Meteo's history of forecasts: raw to ``bronze.open_meteo_forecast_leads``.

One row per point, lead and hour. Two kinds of value are left out, and come with
a later fetch of the same month: those whose forecast was not settled yet when
they were fetched (open_meteo_common), and those the service had nothing for.
What bronze holds is never changed, so a forecast trained on it can be repeated.
Columns are strings, as in every bronze table; the price forecast casts them.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import json
import logging

import polars as pl
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual
from pyiceberg.table import Table

from analysis.jepx.weather_leads import LEAD_VARIABLES, lead_rows
from common.iceberg.catalog import get_catalog, provision_table
from common.iceberg.commit_retry import retry_read_then_write
from common.iceberg_window_write import column_bound
from common.polars_utils import add_metadata
from common.raw_ingestion_log import (
    list_unprocessed_raw_objects,
    mark_raw_objects_processed,
)
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from pipeline.open_meteo.open_meteo_common import SETTLE_AFTER, LeadsObject
from pipeline.open_meteo.source_to_raw_open_meteo_forecast_leads import DATASET_NAME

logger = logging.getLogger(__name__)

TABLE_IDENTIFIER = f"bronze.{DATASET_NAME}"
DEFAULT_SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "bronze" / DATASET_NAME / f"{DATASET_NAME}.csv"
)
KEY_COLUMNS = ("area_name", "lead_days", "target_datetime")
# As the service writes an hour. Text in this form sorts in time order.
HOUR_FORMAT = "%Y-%m-%dT%H:%M"


def _read_object(
    client: ObjectStorageClient, bucket_name: str, key: str
) -> pl.DataFrame:
    """Every value of one raw answer, settled or not; hours in JST."""
    saved = LeadsObject.from_key(key)
    hourly = json.loads(client.get_object(bucket_name, key))["hourly"]
    return lead_rows(hourly, saved.area).select(
        "area_name",
        pl.col("lead").alias("lead_days"),
        pl.col("time").dt.replace_time_zone("Asia/Tokyo").alias("target_datetime"),
        *LEAD_VARIABLES,
        pl.lit(saved.fetched_at).alias("fetched_at"),
        pl.lit(key).alias("source_data"),
    )


def rows_to_keep(values: pl.DataFrame) -> pl.DataFrame:
    """The settled and complete values as text, each once: the earliest fetch's."""
    settled_at = (
        pl.col("target_datetime") - pl.duration(days="lead_days") + SETTLE_AFTER
    )
    settled = values.filter(
        settled_at.dt.convert_time_zone("UTC") <= pl.col("fetched_at")
    )
    complete = settled.drop_nulls(LEAD_VARIABLES)
    if missing := settled.height - complete.height:
        logger.warning("Left out %d settled hour(s) without a value", missing)
    return (
        complete.sort("fetched_at")
        .unique(KEY_COLUMNS, keep="first")
        .with_columns(
            pl.col("target_datetime").dt.strftime(HOUR_FORMAT),
            pl.col("fetched_at").dt.strftime("%Y-%m-%dT%H:%M:%S%:z"),
            pl.col("lead_days", *LEAD_VARIABLES).cast(pl.String),
        )
    )


def _held(table: Table, rows: pl.DataFrame) -> pl.DataFrame:
    """What the table holds for the hours ``rows`` covers."""
    hours = rows["target_datetime"]
    scan = table.scan(
        row_filter=And(
            left=column_bound("target_datetime", GreaterThanOrEqual, str(hours.min())),
            right=column_bound("target_datetime", LessThanOrEqual, str(hours.max())),
        ),
        selected_fields=(*KEY_COLUMNS, *LEAD_VARIABLES),
    )
    frame = pl.from_arrow(scan.to_arrow())
    if not isinstance(frame, pl.DataFrame):
        raise TypeError(f"{TABLE_IDENTIFIER} did not read as a table")
    return frame


def _warn_about_changes(rows: pl.DataFrame, held: pl.DataFrame) -> None:
    """Say when a value thought settled was answered differently this time."""
    both = rows.join(held, on=KEY_COLUMNS, suffix="_held")
    changed = both.filter(
        pl.any_horizontal(
            pl.col(name) != pl.col(f"{name}_held") for name in LEAD_VARIABLES
        )
    )
    if not changed.is_empty():
        logger.warning(
            "%d of %d settled value(s) differ from what bronze holds; kept as they"
            " were. The 24-hour rule may be too short (docs/design/"
            "jepx-forecast-daily.md)",
            changed.height,
            both.height,
        )


def run_raw_to_bronze_open_meteo_forecast_leads(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    execution_id: str | None = None,
    schema_path: str = DEFAULT_SCHEMA_PATH,
) -> int:
    """Append what the pending raw answers add, in one commit; return the rows."""
    keys = list_unprocessed_raw_objects(client, bucket_name, DATASET_NAME)
    if not keys:
        logger.info("No pending %s answer", DATASET_NAME)
        return 0
    rows = rows_to_keep(
        pl.concat(_read_object(client, bucket_name, key) for key in keys)
    )
    catalog = get_catalog(catalog_name)
    provision_table(catalog, TABLE_IDENTIFIER, schema_path)

    def append_new(table: Table) -> int:
        held = _held(table, rows)
        _warn_about_changes(rows, held)
        new = rows.join(held, on=KEY_COLUMNS, how="anti").sort(KEY_COLUMNS)
        if new.is_empty():
            return 0
        frame = add_metadata(
            new.with_columns(pl.lit("new").alias("status")), execution_id=execution_id
        )
        target = table.schema().as_arrow()
        table.append(frame.select(target.names).to_arrow().cast(target))
        return new.height

    appended = (
        0
        if rows.is_empty()
        else retry_read_then_write(catalog, TABLE_IDENTIFIER, append_new)
    )
    marked = mark_raw_objects_processed(client, bucket_name, keys)
    logger.info(
        "Appended %d row(s) to %s from %d answer(s)", appended, TABLE_IDENTIFIER, marked
    )
    return appended
